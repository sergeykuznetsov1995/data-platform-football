"""Focused unit tests for scrapers.fotmob.wave_memory (no host data)."""

from __future__ import annotations

import pickle
import tempfile
import weakref
from dataclasses import dataclass
from typing import Any, Mapping

import pytest

from scrapers.fotmob.domain import ScopeDecision, ScopeRef, SeasonBundle
from scrapers.fotmob.planner import RunMode, TransportBudget
from scrapers.fotmob.repository import MemoryFotMobRepository
from scrapers.fotmob.service import FotMobIngestService
from scrapers.fotmob.transport import canonicalize_target
from scrapers.fotmob.wave_memory import (
    WaveMap,
    WaveProfiles,
    WaveStore,
    WaveStoreError,
    compact_late_bundle,
)

from tests.unit.scrapers.test_fotmob_service import StubTransport, _competition_payload, _service


# Structural stand-in for the frozen FetchResult used by the service: the
# wave helpers only need a picklable object whose .data aliases .json_data.
@dataclass(frozen=True, slots=True)
class FetchStub:
    json_data: Mapping[str, Any]

    @property
    def data(self) -> Mapping[str, Any]:
        return self.json_data


def test_file_is_opened_lazily_on_first_write() -> None:
    with WaveStore() as store:
        assert store._file is None  # no file before any write
        offset = store.dump("x")
        assert store._file is not None  # exactly one file, opened on demand
        first = store._file
        store.dump("y")
        assert store._file is first  # still the same single file
        assert isinstance(offset, int) and offset == 0
    assert store._file is None  # closed on context exit


def test_exact_type_round_trip() -> None:
    values = [
        42,
        "text",
        b"\x00\x01",
        3.5,
        None,
        True,
        {"a": [1, 2], "b": {"c": None}},
        [1, "two", (3, 4)],
        (1, ("nested", 2.0)),
        ScopeRef(47, "2025/2026", "st-1"),
    ]
    with WaveStore() as store:
        offsets = [store.dump(v) for v in values]
        loaded = [store.load(o) for o in offsets]
    for original, restored in zip(values, loaded):
        assert type(restored) is type(original)
        assert restored == original


def test_interleaved_append_and_read_keeps_offsets_valid() -> None:
    with WaveStore() as store:
        off_a = store.dump({"n": 1})
        off_b = store.dump({"n": 2})
        assert store.load(off_a) == {"n": 1}  # read moves the file position
        off_c = store.dump({"n": 3})  # append must seek to END first
        assert store.load(off_b) == {"n": 2}
        assert store.load(off_c) == {"n": 3}
        assert store.load(off_a) == {"n": 1}  # earlier offsets stay valid
        assert len({off_a, off_b, off_c}) == 3  # strictly distinct offsets


def test_load_before_any_write_raises() -> None:
    with WaveStore() as store:
        with pytest.raises(ValueError):
            store.load(0)


def test_compact_late_bundle_keeps_only_late_data() -> None:
    scope = ScopeRef(47, "2025/2026")
    bundle = SeasonBundle(
        scope=scope,
        details={"name": "league"},
        capabilities={"has_standings": True},
        matches=({"id": 1}, {"id": 2}),
        standings=({"row": 1},),
        stages=({"stage": 1},),
        playoffs=({"tie": 1},),
        teams=({"team": 1}, {"team": 2}),
        player_categories=("scorers",),
        team_categories=("goals",),
        json_paths=("/tmp/a.json",),
        issues=("issue-1",),
    )
    compact = compact_late_bundle(bundle)
    # Retained, identical and unshared copies of the original values.
    assert compact.scope is scope
    assert compact.matches == bundle.matches
    assert compact.teams == bundle.teams
    assert compact.player_categories == bundle.player_categories
    assert compact.team_categories == bundle.team_categories
    # Dropped.
    assert compact.details == {}
    assert compact.capabilities == {}
    assert compact.standings == ()
    assert compact.stages == ()
    assert compact.playoffs == ()
    assert compact.json_paths == ()
    assert compact.issues == ()
    # The original bundle is untouched (frozen dataclass semantics).
    assert bundle.details == {"name": "league"}
    assert bundle.standings == ({"row": 1},)
    # The compact projection round-trips through the wave store exactly.
    with WaveStore() as store:
        assert store.load(store.dump(compact)) == compact


def test_store_closes_file_when_block_raises() -> None:
    store = WaveStore()
    with pytest.raises(RuntimeError, match="boom"):
        with store:
            store.dump("payload")
            opened = store._file
            assert opened is not None
            raise RuntimeError("boom")
    assert store._file is None
    assert opened.closed


def test_spool_failures_propagate_as_wave_store_error(monkeypatch: pytest.MonkeyPatch) -> None:
    # Open failure (e.g. a full tempdir): the original error is kept as the cause.
    def _broken_open(*args: Any, **kwargs: Any) -> Any:
        raise OSError("no temp space")

    monkeypatch.setattr(tempfile, "TemporaryFile", _broken_open)
    with WaveStore() as store:
        with pytest.raises(WaveStoreError, match="cannot be opened") as excinfo:
            store.dump("x")
    assert isinstance(excinfo.value.__cause__, OSError)
    monkeypatch.undo()

    # A failure while writing the pickled bytes.
    failure = OSError("spool write failed")

    def _broken_dump(*args: Any, **kwargs: Any) -> Any:
        raise failure

    monkeypatch.setattr(pickle, "dump", _broken_dump)
    with WaveStore() as store:
        with pytest.raises(WaveStoreError, match="write failed") as excinfo:
            store.dump("x")
        assert excinfo.value.__cause__ is failure
    monkeypatch.undo()

    # A truncated or foreign payload is reported on load, never returned as data.
    with WaveStore() as store:
        offset = store.dump("payload")
        assert store.load(offset) == "payload"
        with pytest.raises(WaveStoreError, match="read failed"):
            store.load(1)

    # Being a BaseException, it escapes the ordinary per-target failure handlers.
    with pytest.raises(WaveStoreError):
        try:
            with WaveStore() as store:
                store.dump("payload")
                store.load(1)
        except Exception:  # noqa: BLE001 - the point of the assertion
            pytest.fail("an ordinary handler swallowed the spool failure")


def test_catalog_spool_failure_is_not_committed_as_a_source_failure(monkeypatch):
    """A local spool failure inside discover_catalog escapes; nothing is committed."""
    competition_ids = [11, 22, 33]
    responses = {
        canonicalize_target("allLeagues").canonical_url: {
            "countries": [
                {"leagues": [{"id": cid, "name": f"League {cid}"} for cid in competition_ids]}
            ]
        }
    }
    for cid in competition_ids:
        responses[canonicalize_target("leagues", {"id": cid}).canonical_url] = (
            _competition_payload(cid, f"League {cid}")
        )
    service, _, repository = _service(responses)
    original_dump = WaveStore.dump

    def failing_dump(self, value):
        if isinstance(value, object) and type(value).__name__ == "FetchResult":
            raise WaveStoreError("synthetic spool write failure")
        return original_dump(self, value)

    monkeypatch.setattr(WaveStore, "dump", failing_dump)
    with WaveStore() as wave_store:
        with pytest.raises(WaveStoreError, match="synthetic spool write failure"):
            service.discover_catalog(wave_store=wave_store)
        assert wave_store._file is None or wave_store._file.closed is False

    source_failures = [
        (commit.target_type, commit.status)
        for commit in repository.commits
        if commit.target_type in {"all_leagues", "competition_profile"}
        and commit.status != "success"
    ]
    assert source_failures == []


def test_runner_reports_a_spool_failure_without_a_source_observation(monkeypatch):
    """The runner's top level turns a spool failure into a red run and salvages."""
    from dags.scripts import run_fotmob_scraper as runner

    salvaged = []
    monkeypatch.setattr(runner, "_salvage_flush", lambda: salvaged.append(True))

    def interrupted(*args, **kwargs):
        raise WaveStoreError("synthetic spool write failure")

    monkeypatch.setattr(runner, "_run_native", interrupted)
    args = runner._argument_parser().parse_args([
        "--mode", "refresh", "--catalog-contract", "fotmob-catalog-v1",
        "--entities", "season,matches", "--run-id", "spool-failure",
    ])
    rc, report = runner._run_native_unfenced(args)
    assert rc == 1
    assert any("WaveStoreError" in error and "synthetic spool write failure" in error
               for error in report["errors"]), report["errors"]
    assert salvaged == [True]


class _CloseFails:
    """File stand-in whose close fails like a full disk flushing dirty bytes."""

    def __init__(self, inner):
        self._inner = inner

    def close(self):
        raise OSError("No space left on device")


def test_close_failure_neither_replaces_an_unwinding_error_nor_fails_a_finished_run(
    monkeypatch,
):
    # The buffered writer reports a full disk only when it is closed.  The
    # expectation wraps the with-block, so the spool error is still unwinding
    # when __exit__ closes the file.
    store = WaveStore()
    with pytest.raises(WaveStoreError, match="synthetic"):
        with store:
            store.dump("payload")
            monkeypatch.setattr(store, "_file", _CloseFails(store._file))
            raise WaveStoreError("synthetic spool failure")
    assert store._file is None

    # The same during the explicit close of a finished run.
    store = WaveStore()
    store.dump("payload")
    monkeypatch.setattr(store, "_file", _CloseFails(store._file))
    store.close()
    assert store._file is None


def test_wave_map_link_aliases_stored_bytes_without_appending() -> None:
    with WaveStore() as store:
        fetches = WaveMap(store)
        fetches["47"] = FetchStub({"name": "league"})
        end = store._file.seek(0, 2)  # type: ignore[union-attr]
        base = fetches.offset("47")
        fetches.link("48", base)  # alias the same bytes, no second dump
        assert store._file.seek(0, 2) == end  # type: ignore[union-attr]
        assert fetches.offset("48") == base
        assert fetches["48"] == fetches["47"] == FetchStub({"name": "league"})
        # The alias stays valid after further appends to the same file.
        fetches["49"] = FetchStub({"name": "cup"})
        assert fetches["48"] == FetchStub({"name": "league"})
        assert len({fetches.offset(k) for k in ("47", "48", "49")}) == 2


def test_wave_map_retains_exceptions_without_pickling() -> None:
    class TransportError(RuntimeError):
        def __reduce__(self) -> Any:  # pragma: no cover - must never run
            raise AssertionError("transport exceptions must not be pickled")

    try:
        raise TransportError("transport blew up")
    except TransportError as exc:
        assert exc.__traceback__ is not None
        with WaveStore() as store:
            fetches = WaveMap(store)
            fetches["bad"] = exc
            assert store._file is None  # nothing was spooled for it
            restored = fetches["bad"]
            assert type(restored) is TransportError
            assert str(restored) == "transport blew up"
            assert restored.__traceback__ is None  # traceback cleared
            with pytest.raises(KeyError):
                fetches.offset("bad")  # exception keys have no offset
            fetches["good"] = FetchStub({"ok": True})
            assert type(fetches["good"]) is FetchStub
            assert store._file is not None  # only real values hit the file


def test_wave_map_live_keys_and_key_only_access(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with WaveStore() as store:
        fetches = WaveMap(store)
        fetches["a"] = FetchStub({"n": 1})
        fetches["err"] = ValueError("nope")
        fetches["a"] = FetchStub({"n": 2})  # live overwrite of a spooled key

        def _no_load(offset: int) -> Any:  # pragma: no cover - must never run
            raise AssertionError("containment/iteration must not load values")

        monkeypatch.setattr(store, "load", _no_load)
        assert "a" in fetches and "err" in fetches and "zz" not in fetches
        assert list(fetches) == ["a", "err"]  # live keys only
        assert len(fetches) == 2
        monkeypatch.undo()
        assert fetches["a"] == FetchStub({"n": 2})
        del fetches["a"]
        del fetches["err"]
        assert len(fetches) == 0 and "a" not in fetches
        with pytest.raises(KeyError):
            fetches["a"]
        with pytest.raises(KeyError):
            del fetches["a"]


def test_wave_profiles_view_maps_ids_to_lazy_payloads() -> None:
    with WaveStore() as store:
        fetches = WaveMap(store)
        fetches["47"] = FetchStub({"name": "league"})
        fetches["48"] = FetchStub({"name": "cup"})
        profiles = WaveProfiles(fetches, store)
        assert profiles.store is store and profiles.fetches is fetches
        assert 47 in profiles and 48 in profiles and 49 not in profiles
        assert len(profiles) == 2 and set(profiles) == {47, 48}
        assert profiles[47] == {"name": "league"}  # FetchResult.data view
        assert profiles.get(48) == {"name": "cup"}
        assert profiles.get(49) is None
        with pytest.raises(KeyError):
            profiles[49]


def test_bounded_wave_reuses_male_then_revalidates_female_same_repository():
    competition_id = 47
    all_leagues = {
        "countries": [
            {"leagues": [{"id": competition_id, "name": "Premier League"}]}
        ]
    }
    catalog_url = canonicalize_target("allLeagues").canonical_url
    profile_url = canonicalize_target(
        "leagues", {"id": competition_id}
    ).canonical_url

    with WaveStore() as wave_store:
        service, transport, repository = _service(
            {
                catalog_url: all_leagues,
                profile_url: _competition_payload(
                    competition_id, "Premier League", gender="male"
                ),
            }
        )
        catalog = service.discover_catalog(wave_store=wave_store)
        discovered = list(
            service.discover_competitions(
                catalog.classifications,
                profile_payloads=catalog.profile_payloads,
                wave_store=wave_store,
            )
        )

        assert catalog.classifications[0].decision is ScopeDecision.INCLUDED
        assert discovered[0].seasons
        # First-seen male root is probed exactly once; the stored fetch is
        # reused from the wave store, never re-requested.
        assert sum(url == profile_url for url, _ in transport.calls) == 1

        stale_view = catalog.profile_payloads

        second_transport = StubTransport(
            {
                catalog_url: all_leagues,
                profile_url: _competition_payload(
                    competition_id, "Premier League", gender="female"
                ),
            }
        )
        second_service = FotMobIngestService(
            transport=second_transport,
            repository=repository,
            budget=TransportBudget(max_requests=100, max_direct_bytes=10_000_000),
            run_id="bounded-female-revalidation",
        )
        cached = second_service.discover_catalog(wave_store=wave_store)
        assert isinstance(cached.profile_payloads, WaveProfiles)
        assert len(cached.profile_payloads) == 0
        rediscovered = list(
            second_service.discover_competitions(
                cached.classifications,
                profile_payloads=cached.profile_payloads,
                wave_store=wave_store,
            )
        )

        # Cached male evidence was revalidated against the fresh female
        # profile: excluded, no seasons, no season fan-out commits.
        assert rediscovered[0].classification.decision is ScopeDecision.EXCLUDED
        assert rediscovered[0].classification.policy_rule == "exclude_female"
        assert rediscovered[0].seasons == ()
        assert sum(url == profile_url for url, _ in second_transport.calls) == 1
        assert not any(
            commit.run_id == "bounded-female-revalidation"
            and commit.target_type == "competition_seasons"
            for commit in repository.commits
        )

        # A stale/foreign view from an older generation of the same store must
        # fail closed instead of reusing obsolete male evidence.
        with pytest.raises(ValueError):
            list(
                second_service.discover_competitions(
                    cached.classifications,
                    profile_payloads=stale_view,
                    wave_store=wave_store,
                )
            )
        # A new catalog generation on the same service invalidates even its
        # own previously returned view.
        second_service.discover_catalog(wave_store=wave_store)
        with pytest.raises(ValueError):
            list(
                second_service.discover_competitions(
                    cached.classifications,
                    profile_payloads=cached.profile_payloads,
                    wave_store=wave_store,
                )
            )


def test_bounded_wave_caps_live_root_fetches_during_collection():
    class NonRetainingTransport(StubTransport):
        def __init__(self, responses):
            super().__init__(responses)
            self.fetch_refs = []
            self.peak_live = 0

        def _get(self, endpoint, params, replay=False):
            result = super()._get(endpoint, params, replay=replay)
            self._results.clear()
            if endpoint == "leagues":
                self.fetch_refs.append(weakref.ref(result))
                self.peak_live = max(self.peak_live, sum(ref() is not None for ref in self.fetch_refs))
            return result

    competition_ids = [11, 22, 33, 44, 55, 66, 77, 88]
    responses = {
        canonicalize_target("allLeagues").canonical_url: {
            "countries": [
                {
                    "leagues": [
                        {"id": cid, "name": "League %s" % cid}
                        for cid in competition_ids
                    ]
                }
            ]
        }
    }
    for cid in competition_ids:
        responses[
            canonicalize_target("leagues", {"id": cid}).canonical_url
        ] = _competition_payload(cid, "League %s" % cid)

    max_workers = 2
    transport = NonRetainingTransport(responses)
    service = FotMobIngestService(
        transport=transport,
        repository=MemoryFotMobRepository(),
        mode=RunMode.DAILY,
        budget=TransportBudget(max_requests=100, max_direct_bytes=10_000_000),
        run_id="bounded-live-count",
        max_workers=max_workers,
    )

    with WaveStore() as wave_store:
        catalog = service.discover_catalog(wave_store=wave_store)
        seen_ids = []
        max_live = 0
        for discovered in service.discover_competitions(
            catalog.classifications,
            profile_payloads=catalog.profile_payloads,
            wave_store=wave_store,
        ):
            seen_ids.append(discovered.competition.competition_id)
            live = sum(ref() is not None for ref in transport.fetch_refs)
            max_live = max(max_live, live)

    # Bounded collection spills to the wave store: only the in-flight batch of
    # FetchResults may stay live, never one per discovered scope.
    assert max_live <= 3 * max_workers
    assert transport.peak_live <= 3 * max_workers
    # Every scope is still discovered exactly once, in catalog order.
    assert seen_ids == competition_ids


def test_bounded_wave_preexisting_ban_submits_no_profile_fetch():
    class BannedTransport(StubTransport):
        def __init__(self, responses):
            super().__init__(responses)
            self.stop_reason = "ban"

    competition_ids = [11, 22, 33, 44]
    responses = {
        canonicalize_target("allLeagues").canonical_url: {
            "countries": [
                {
                    "leagues": [
                        {"id": cid, "name": "League %s" % cid}
                        for cid in competition_ids
                    ]
                }
            ]
        }
    }
    profile_urls = set()
    for cid in competition_ids:
        url = canonicalize_target("leagues", {"id": cid}).canonical_url
        profile_urls.add(url)
        responses[url] = _competition_payload(cid, "League %s" % cid)

    transport = BannedTransport(responses)
    service = FotMobIngestService(
        transport=transport,
        repository=MemoryFotMobRepository(),
        mode=RunMode.DAILY,
        budget=TransportBudget(max_requests=100, max_direct_bytes=10_000_000),
        run_id="bounded-preexisting-ban",
        max_workers=2,
    )

    with WaveStore() as wave_store:
        catalog = service.discover_catalog(wave_store=wave_store)
        discovered = list(
            service.discover_competitions(
                catalog.classifications,
                profile_payloads=catalog.profile_payloads,
                wave_store=wave_store,
            )
        )

    # The ban was advertised before the first bounded batch: no profile target
    # may be submitted; every scope still surfaces once, in order, carrying an
    # existing cancellation result instead of a synthetic first fetch.
    assert not any(url in profile_urls for url, _ in transport.calls)
    assert [d.competition.competition_id for d in discovered] == competition_ids
    assert all(
        d.fetch is None or getattr(d.fetch, "stop_reason", None) == "ban"
        for d in discovered
    )


def test_native_refresh_closes_its_spool_when_catalog_raises(monkeypatch):
    from dags.scripts import run_fotmob_scraper as runner
    from tests.unit.scrapers.test_run_fotmob_scraper import _run_native_admitted

    service, _, _ = _service({})
    handles = []

    def interrupted_catalog(*, wave_store):
        wave_store.dump("synthetic calendar")
        handles.append(wave_store._file)
        raise OSError("interrupted catalog")

    monkeypatch.setattr(service, "discover_catalog", interrupted_catalog)
    args = runner._argument_parser().parse_args([
        "--mode", "refresh", "--catalog-contract", "fotmob-catalog-v1",
        "--entities", "season,matches", "--run-id", "spool-cleanup",
    ])
    try:
        with pytest.raises(OSError, match="interrupted catalog"):
            _run_native_admitted(runner, args, service=service)
    finally:
        runner._deactivate_native_service(service)
    assert len(handles) == 1 and handles[0].closed


def test_bounded_discovery_keeps_the_grouped_inventory_reads(monkeypatch):
    """The spooled path pays the same grouped inventory reads as the plain one.

    Mirrors ``test_catalog_discovery_reads_published_inventory_in_small_groups``
    from the service tests: 34 competitions whose season datasets all need
    writing are preloaded in groups of ``DISCOVERY_INVENTORY_SCOPES``.  Catalog
    roots held in a dict and roots spooled to the wave store must produce the
    same queries and the same discoveries.
    """
    from scrapers.fotmob.parsers import inventory_json_paths
    from scrapers.fotmob.repository import (
        DISCOVERY_INVENTORY_SCOPES,
        PARSER_VERSION,
        FotMobRepository,
    )
    from tests.unit.scrapers.test_fotmob_repository import SeedWriter, SqliteInventory

    leagues = []
    all_leagues = {"countries": [{"leagues": leagues}]}
    responses = {canonicalize_target("allLeagues").canonical_url: all_leagues}
    for cid in range(1, 35):
        name = f"League {cid}"
        leagues.append({"id": cid, "name": name})
        responses[canonicalize_target("leagues", {"id": cid}).canonical_url] = (
            _competition_payload(cid, name)
        )

    def build(wave_store=None):
        service, _, _ = _service(responses)
        catalog = service.discover_catalog(wave_store=wave_store)
        assert len(catalog.classifications) == 34
        trino = SqliteInventory()
        repo = FotMobRepository(writer=SeedWriter(trino), batch_size=1000)
        # Every root needs its datasets processed, as after its profile was refreshed.
        monkeypatch.setattr(
            repo, "latest_entity_success", lambda target_type, entity_id: None
        )
        service.repository = repo
        trino.db.execute(
            "INSERT INTO fotmob_ingest_manifest VALUES ('published', ?, 'success')",
            (PARSER_VERSION,),
        )
        profile = responses[canonicalize_target("leagues", {"id": 1}).canonical_url]
        inventory, _ = service._inventory_rows(
            "league_season", inventory_json_paths(profile)
        )
        trino.db.executemany(
            "INSERT INTO fotmob_field_inventory VALUES "
            "('league_season', ?, '2025/2026', ?, ?, 'published')",
            [
                (str(cid), row["json_path"], row["disposition"])
                for cid in range(1, 35)
                for row in inventory
            ],
        )
        return service, trino, catalog

    plain_service, plain_trino, plain_catalog = build()
    plain = plain_service.discover_competitions(
        plain_catalog.classifications, profile_payloads=plain_catalog.profile_payloads
    )

    with WaveStore() as wave_store:
        bounded_service, bounded_trino, bounded_catalog = build(wave_store)
        assert isinstance(bounded_catalog.profile_payloads, WaveProfiles)
        bounded = list(
            bounded_service.discover_competitions(
                bounded_catalog.classifications,
                profile_payloads=bounded_catalog.profile_payloads,
                wave_store=wave_store,
            )
        )

    assert [result.competition for result in bounded] == [
        result.competition for result in plain
    ]
    assert [(result.operation.ok, len(result.seasons)) for result in bounded] == [
        (result.operation.ok, len(result.seasons)) for result in plain
    ]
    assert all(result.operation.ok and result.seasons for result in bounded)
    # 34 scopes in groups of DISCOVERY_INVENTORY_SCOPES: five full groups and a
    # grouped tail, exactly the grouped reads the plain path pays.
    assert DISCOVERY_INVENTORY_SCOPES == 6
    assert len(plain_trino.queries) == 6
    assert bounded_trino.queries == plain_trino.queries
    assert not any(
        key[0] == "fotmob_field_inventory" for key in bounded_service.repository._pending
    )
    plain_trino.db.close()
    bounded_trino.db.close()


class _TracingTransport(StubTransport):
    """StubTransport that remembers weak references to every fetched root."""

    def __init__(self, responses):
        super().__init__(responses)
        self.root_refs: list = []

    def _get(self, endpoint, params, replay=False):
        result = super()._get(endpoint, params, replay=replay)
        self._results.clear()
        if endpoint == "leagues" and "season" not in (params or {}):
            self.root_refs.append(weakref.ref(result))
        return result


class _TracedDetails(dict):
    """dict subclass with a per-season payload; weak-referenceable."""


@pytest.mark.parametrize("mode", ["refresh", "daily", "backfill"])
def test_bounded_wave_holds_no_roots_or_season_packages_at_first_late(mode):
    """Nothing fetched for the primary pass stays alive once the late pass starts.

    The unbounded wave kept one root FetchResult per competition and one
    season package per scope alive until the late pass, so peak memory grew
    with the catalog.  The bounded wave keeps them only in the spool across
    refresh, daily and backfill modes (#2548).
    """
    import gc
    from contextlib import ExitStack
    from dataclasses import replace
    from datetime import datetime, timezone
    import socket
    from unittest.mock import patch

    from dags.scripts import run_fotmob_scraper as runner
    from scrapers.fotmob import repository as repository_module
    from scrapers.fotmob import service as service_module
    from tests.unit.scrapers.test_run_fotmob_scraper import _run_native_admitted

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            value = datetime(2026, 11, 21, 0, 25, 0)
            return value.replace(tzinfo=timezone.utc) if tz else value

    competition_ids = list(range(11, 27))
    responses = {
        canonicalize_target("allLeagues").canonical_url: {
            "countries": [{"leagues": [{"id": cid, "name": f"League {cid}"} for cid in competition_ids]}]
        }
    }
    for cid in competition_ids:
        profile = _competition_payload(cid, f"League {cid}")
        match_id = 20000 + cid
        profile["fixtures"]["allMatches"][0].update(
            id=match_id, pageUrl=f"/matches/a-vs-b/test#{match_id}"
        )
        responses[canonicalize_target("leagues", {"id": cid}).canonical_url] = profile
        responses[
            canonicalize_target("matchDetails", {"matchId": str(match_id)}).canonical_url
        ] = {
            "general": {"matchId": match_id},
            "content": {"matchFacts": {"events": []}, "stats": {"x": 1}},
        }
        if mode == "backfill":
            prev = _competition_payload(cid, f"League {cid}")
            prev["details"]["selectedSeason"] = "2024/2025"
            prev_match_id = 30000 + cid
            prev["fixtures"]["allMatches"][0].update(
                id=prev_match_id, pageUrl=f"/matches/a-vs-b/prev#{prev_match_id}"
            )
            responses[
                canonicalize_target("leagues", {"id": cid, "season": "2024/2025"}).canonical_url
            ] = prev
            responses[
                canonicalize_target("matchDetails", {"matchId": str(prev_match_id)}).canonical_url
            ] = {
                "general": {"matchId": prev_match_id},
                "content": {"matchFacts": {"events": []}, "stats": {"x": 1}},
            }

    transport = _TracingTransport(responses)
    repository = MemoryFotMobRepository()
    service = FotMobIngestService(
        transport=transport,
        repository=repository,
        mode=RunMode.BACKFILL if mode == "backfill" else RunMode.DAILY,
        budget=TransportBudget(max_requests=10_000, max_direct_bytes=100_000_000),
        run_id="late-retention",
        max_workers=1,
    )
    season_refs: list = []
    late_phases: list = []
    first_late: dict = {}
    base_season, base_match = service.sync_season, service.sync_match_payloads

    def tag_season(*args, **kwargs):
        operation, bundle = base_season(*args, **kwargs)
        if bundle is not None:
            details = _TracedDetails(bundle.details)
            season_refs.append(weakref.ref(details))
            bundle = replace(bundle, details=details)
        return operation, bundle

    def trace_match(bundle, **kwargs):
        phase = kwargs.get("phase")
        if phase == "late":
            late_phases.append(list(bundle.scope.identity[:2]))
            if not first_late:
                gc.collect()
                first_late.update(
                    roots=sum(ref() is not None for ref in transport.root_refs),
                    season_packages=sum(ref() is not None for ref in season_refs),
                )
        return base_match(bundle, **kwargs)

    service.sync_season, service.sync_match_payloads = tag_season, trace_match
    args = runner._argument_parser().parse_args([
        "--mode", mode, "--catalog-contract", "fotmob-catalog-v1",
        "--entities", "season,matches", "--run-id", "late-retention",
    ])
    with ExitStack() as stack:
        stack.enter_context(patch.object(runner, "datetime", Clock))
        stack.enter_context(patch.object(service_module, "utc_now", lambda: Clock.now()))
        stack.enter_context(patch.object(repository_module, "utc_now", lambda: Clock.now()))
        network = stack.enter_context(
            patch.object(socket.socket, "connect", side_effect=AssertionError("offline only"))
        )
        rc, report = _run_native_admitted(runner, args, service=service)
    assert not network.called

    assert rc == 0 and report["status"] == "success", report["errors"]
    assert len(season_refs) == len(competition_ids)
    assert len(transport.root_refs) == len(competition_ids)
    assert len(late_phases) == len(competition_ids)
    assert first_late == {"roots": 0, "season_packages": 0}


def test_bounded_recovery_spills_each_stored_scope_once(monkeypatch):
    """Recovery stores one compact bundle per stored scope, not a duplicate pair."""
    from dags.scripts import run_fotmob_scraper as runner
    from tests.unit.scrapers.test_run_fotmob_scraper import _run_native_admitted

    class CatalogReached(Exception):
        pass

    service, _, repository = _service({})
    rows = [
        {"competition_id": cid, "source_season_key": "2025/2026", "match_id": 100 + cid}
        for cid in (11, 22)
    ]
    monkeypatch.setattr(repository, "stored_match_rows", lambda *a, **k: [dict(r) for r in rows])
    spilled: list = []
    original_dump = WaveStore.dump

    def counting_dump(self, value):
        if isinstance(value, SeasonBundle):
            spilled.append(tuple(value.scope.identity[:2]))
        return original_dump(self, value)

    monkeypatch.setattr(WaveStore, "dump", counting_dump)

    def stop_before_catalog(*, wave_store):
        raise CatalogReached()

    monkeypatch.setattr(service, "discover_catalog", stop_before_catalog)
    args = runner._argument_parser().parse_args([
        "--mode", "refresh", "--catalog-contract", "fotmob-catalog-v1",
        "--entities", "season,matches", "--run-id", "single-spill",
    ])
    with pytest.raises(CatalogReached):
        _run_native_admitted(runner, args, service=service)
    assert sorted(spilled) == [(11, "2025/2026"), (22, "2025/2026")]


def test_wave_memory_line_reports_the_known_owners(caplog):
    """The wave logs its memory and the size of its owners in one fixed line (#2548)."""
    import logging
    from datetime import datetime, timedelta
    from types import SimpleNamespace

    from dags.scripts import run_fotmob_scraper as runner

    repository = SimpleNamespace(
        _manifest_index={"a": 1, "b": 2},
        _match_source_index={"a": 1},
        match_source_shared=1,
        _pending_rows=0,
        _seen_keys={"fotmob_field_inventory": {("x",), ("y",)}},
        _submitted_datasets=set(),
    )
    service = SimpleNamespace(_catalog_profile_fetches={"55": object()})
    started = datetime(2026, 12, 6, 14, 0, 0)

    with caplog.at_level(logging.INFO, logger="dags.scripts.run_fotmob_scraper"):
        runner._log_wave_memory(
            repository, service, [1, 2], started, now=started + timedelta(seconds=300)
        )
        # A repository without the attributes (the in-memory test double) is n/a.
        runner._log_wave_memory(SimpleNamespace(), SimpleNamespace(), [], started, now=started)

    first, second = [record.getMessage() for record in caplog.records]
    head = "FotMob wave memory: elapsed_s=300 rss_mib="
    assert first.startswith(head)
    rss_mib = int(first[len(head):first.index(" manifest_index=")])
    assert rss_mib > 0
    assert first[first.index(" manifest_index="):] == (
        " manifest_index=2 match_source_index=1 match_source_shared=1 pending_rows=0"
        " late_bundles=2 profile_fetches=1 submitted_datasets=0 seen_keys=2"
    )
    assert second.startswith("FotMob wave memory: elapsed_s=0 rss_mib=")
    assert second.endswith(
        " manifest_index=n/a match_source_index=n/a match_source_shared=n/a"
        " pending_rows=n/a late_bundles=0 profile_fetches=n/a submitted_datasets=n/a"
        " seen_keys=n/a"
    )


def test_bounded_refresh_wave_logs_its_memory_before_the_final_flush(caplog):
    """A wave reports its memory at its start and once more right before finish().

    The production end-of-wave growth was not reproduced offline, so the line
    is what attributes it after delivery (#2548).
    """
    import logging
    from contextlib import ExitStack
    from datetime import datetime, timezone
    import socket
    from unittest.mock import patch

    from dags.scripts import run_fotmob_scraper as runner
    from scrapers.fotmob import repository as repository_module
    from scrapers.fotmob import service as service_module
    from tests.unit.scrapers.test_run_fotmob_scraper import _run_native_admitted

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            value = datetime(2026, 11, 21, 0, 25, 0)
            return value.replace(tzinfo=timezone.utc) if tz else value

    competition_ids = [31, 32]
    responses = {
        canonicalize_target("allLeagues").canonical_url: {
            "countries": [{"leagues": [{"id": cid, "name": f"League {cid}"} for cid in competition_ids]}]
        }
    }
    for cid in competition_ids:
        profile = _competition_payload(cid, f"League {cid}")
        match_id = 20000 + cid
        profile["fixtures"]["allMatches"][0].update(
            id=match_id, pageUrl=f"/matches/a-vs-b/test#{match_id}"
        )
        responses[canonicalize_target("leagues", {"id": cid}).canonical_url] = profile
        responses[
            canonicalize_target("matchDetails", {"matchId": str(match_id)}).canonical_url
        ] = {
            "general": {"matchId": match_id},
            "content": {"matchFacts": {"events": []}, "stats": {"x": 1}},
        }
    service = FotMobIngestService(
        transport=StubTransport(responses),
        repository=MemoryFotMobRepository(),
        mode=RunMode.DAILY,
        budget=TransportBudget(max_requests=1_000, max_direct_bytes=10_000_000),
        run_id="wave-memory-line",
        max_workers=1,
    )
    args = runner._argument_parser().parse_args([
        "--mode", "refresh", "--catalog-contract", "fotmob-catalog-v1",
        "--entities", "season,matches", "--run-id", "wave-memory-line",
    ])
    with ExitStack() as stack:
        stack.enter_context(patch.object(runner, "datetime", Clock))
        stack.enter_context(patch.object(service_module, "utc_now", lambda: Clock.now()))
        stack.enter_context(patch.object(repository_module, "utc_now", lambda: Clock.now()))
        network = stack.enter_context(
            patch.object(socket.socket, "connect", side_effect=AssertionError("offline only"))
        )
        with caplog.at_level(logging.INFO, logger="dags.scripts.run_fotmob_scraper"):
            rc, report = _run_native_admitted(runner, args, service=service)
    assert not network.called

    assert rc == 0 and report["status"] == "success", report["errors"]
    lines = [
        record.getMessage()
        for record in caplog.records
        if record.getMessage().startswith("FotMob wave memory:")
    ]
    # The first scope of the wave and the moment before the final flush; a
    # wave this short logs nothing in between, whatever the host's uptime is.
    assert len(lines) == 2
    first_scope, last = lines[0], lines[-1]
    assert " late_bundles=0 " in first_scope
    assert " late_bundles=2 " in last
    assert last.startswith("FotMob wave memory: elapsed_s=0 rss_mib=")
    assert " manifest_index=n/a match_source_index=n/a " in last
