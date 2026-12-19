from __future__ import annotations

import importlib.util
from dataclasses import replace
import json
import sys
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from dags.utils.transfermarkt_approval import (
    ApprovalJournal,
    ApprovalPacket,
    load_standing_policy,
)
from scrapers.transfermarkt.models import (
    FetchOutcome,
    FetchStatus,
    LeaseTrafficSnapshot,
    stable_payload_hash,
)
from scrapers.transfermarkt.registry import (
    AgeCategory,
    ClassificationEvidence,
    CompetitionRecord,
    CompetitionType,
    EditionRecord,
    EvidenceOrigin,
    Gender,
    RegistryPage,
    SeasonFormat,
    TeamType,
)


ROOT = Path(__file__).resolve().parents[3]
SCRIPT = ROOT / "dags" / "scripts" / "run_transfermarkt_discovery.py"
NOW = datetime(2026, 7, 11, 12, 0, tzinfo=timezone.utc)
SNAPSHOT_ID = "tm-discovery-" + "a" * 24


def _load():
    name = "run_transfermarkt_discovery_test_module"
    spec = importlib.util.spec_from_file_location(name, SCRIPT)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def _evidence() -> tuple[ClassificationEvidence, ...]:
    return (
        ClassificationEvidence(
            source_field="catalog_section",
            source_value="National leagues | Men",
            source_url="https://www.transfermarkt.com/wettbewerbe/europa",
            origin=EvidenceOrigin.STRUCTURED,
            competition_type=CompetitionType.DOMESTIC_LEAGUE,
            gender=Gender.MEN,
            team_type=TeamType.CLUB,
            age_category=AgeCategory.SENIOR,
        ),
        ClassificationEvidence(
            source_field="edition_selector",
            source_value="2025/26",
            source_url="https://www.transfermarkt.com/premier-league/startseite/wettbewerb/GB1",
            origin=EvidenceOrigin.STRUCTURED,
            season_format=SeasonFormat.SPLIT_YEAR,
        ),
    )


def _page(*, page_number: int = 1, page_count: int = 1) -> RegistryPage:
    eligible = CompetitionRecord(
        competition_id="GB1",
        slug="premier-league",
        name="Premier League",
        country="England",
        confederation="UEFA",
        competition_type=CompetitionType.DOMESTIC_LEAGUE,
        gender=Gender.MEN,
        team_type=TeamType.CLUB,
        age_category=AgeCategory.SENIOR,
        season_format=SeasonFormat.SPLIT_YEAR,
        active=True,
        source_url="https://www.transfermarkt.com/premier-league/startseite/wettbewerb/GB1",
        discovered_at=NOW,
        evidence=_evidence(),
        registry_snapshot_id=SNAPSHOT_ID,
        source_body_hash="1" * 64,
    )
    unknown = CompetitionRecord(
        competition_id="UNK",
        slug="unknown-cup",
        name="Unknown Cup",
        country="World",
        confederation="Unknown",
        competition_type=CompetitionType.UNKNOWN,
        gender=Gender.UNKNOWN,
        team_type=TeamType.UNKNOWN,
        age_category=AgeCategory.UNKNOWN,
        season_format=SeasonFormat.SPLIT_YEAR,
        active=True,
        source_url="https://www.transfermarkt.com/unknown-cup/startseite/pokalwettbewerb/UNK",
        discovered_at=NOW,
        evidence=(
            ClassificationEvidence(
                source_field="edition_selector",
                source_value="2025/26",
                source_url="https://www.transfermarkt.com/unknown-cup/startseite/pokalwettbewerb/UNK",
                origin=EvidenceOrigin.STRUCTURED,
                season_format=SeasonFormat.SPLIT_YEAR,
            ),
        ),
        registry_snapshot_id=SNAPSHOT_ID,
        source_body_hash="2" * 64,
    )
    editions = tuple(
        EditionRecord(
            competition_id=competition_id,
            edition_id="2025",
            edition_label="2025/26",
            canonical_season="2526",
            season_format=SeasonFormat.SPLIT_YEAR,
            start_date="2025-08-01",
            end_date="2026-05-31",
            active=True,
            current=True,
            participant_count=20,
            participant_hash=body_hash,
            source_url=f"https://www.transfermarkt.com/{competition_id}/saison_id/2025",
            discovered_at=NOW,
            registry_snapshot_id=SNAPSHOT_ID,
            source_body_hash=body_hash,
        )
        for competition_id, body_hash in (("GB1", "3" * 64), ("UNK", "4" * 64))
    )
    return RegistryPage(
        snapshot_id=SNAPSHOT_ID,
        page_number=page_number,
        page_count=page_count,
        source_url="https://www.transfermarkt.com/wettbewerbe/europa",
        source_body_hash="5" * 64,
        competitions=(eligible, unknown),
        editions=editions,
    )


class _FakeClient:
    instances: list["_FakeClient"] = []

    def __init__(self, **kwargs):
        self.ledger = kwargs["traffic_ledger"]
        self.retry_budget = kwargs["retry_budget"]
        self.cache = kwargs["cache"]
        self.rate_limiter = kwargs.get("rate_limiter")
        self.fetch_calls: list[dict] = []
        self.retries = 0
        self.request_budget = None
        self.closed = False
        type(self).instances.append(self)

    def begin_request_scope(self, *, request_attempt_budget):
        self.request_budget = request_attempt_budget

    def get_traffic_stats(self):
        return {"retries": self.retries}

    def fetch(self, url, **kwargs):
        self.fetch_calls.append({"url": url, **kwargs})
        body = "<html><body><main>catalog</main></body></html>"
        self.ledger.observe_lease(
            "fake-lease",
            LeaseTrafficSnapshot(up_bytes=10, down_bytes=90),
        )
        self.ledger.record_attempt(
            entity="competition_registry",
            decoded_bytes=len(body.encode()),
            provider_up_bytes=10,
            provider_down_bytes=90,
            retry=False,
            duration_seconds=0.25,
        )
        self.cache[kwargs["cache_key"]] = {
            "cache_version": 1,
            "expires_at": 9999999999,
            "outcome": {},
        }
        return FetchOutcome(
            status=FetchStatus.OK,
            value=body,
            status_code=200,
            attempts=1,
            label="competition_registry",
            decoded_body_bytes=len(body.encode()),
            provider_metered_bytes=100,
            payload_hash=stable_payload_hash(body),
        )

    def close(self):
        self.closed = True


class _HttpZeroClient(_FakeClient):
    def fetch(self, url, **kwargs):
        self.fetch_calls.append({"url": url, **kwargs})
        self.ledger.observe_lease(
            "failed-lease",
            LeaseTrafficSnapshot(up_bytes=50, down_bytes=150),
        )
        for attempt in range(3):
            self.ledger.record_attempt(
                entity="competition_registry",
                decoded_bytes=0,
                provider_up_bytes=50 if attempt == 0 else 0,
                provider_down_bytes=150 if attempt == 0 else 0,
                retry=attempt > 0,
                duration_seconds=0.25,
            )
        self.retries = 2
        return FetchOutcome(
            status=FetchStatus.RETRY_EXHAUSTED,
            status_code=None,
            attempts=3,
            label="competition_registry",
            error="proxy preflight returned HTTP 0",
            provider_metered_bytes=200,
        )


class _FakeWriter:
    def __init__(self):
        self.calls: list[dict] = []

    def write_dataframe(self, frame, **kwargs):
        self.calls.append({"frame": frame.copy(), **kwargs})
        return f"iceberg.{kwargs['database']}.{kwargs['table']}"


class _FailingWriter(_FakeWriter):
    def write_dataframe(self, frame, **kwargs):
        super().write_dataframe(frame, **kwargs)
        raise RuntimeError("Iceberg append failed")


def _raw_args(tmp_path: Path, *, dry_run: bool, approval: bool) -> list[str]:
    values = [
        "--cycle-id",
        "tm-registry-20260711",
        "--dag-id",
        "dag_discover_transfermarkt",
        "--run-id",
        "manual__2026-07-11",
        "--task-id",
        "discover",
        "--proxy-control-url",
        "http://proxy-filter:8890",
        "--checkpoint",
        str(tmp_path / "checkpoint.json"),
        "--cache",
        str(tmp_path / "cache.json"),
        "--output-root",
        str(tmp_path / "manifests"),
        "--request-limit",
        "10",
        "--retry-limit",
        "2",
    ]
    if approval:
        values.extend(
            (
                "--paid-proxy-approval-packet",
                str(tmp_path / "paid-packet.json"),
                "--approval-journal",
                str(tmp_path / "journal.json"),
            )
        )
        if not dry_run:
            values.extend((
                "--production-write-approval-packet",
                str(tmp_path / "write-packet.json"),
            ))
    if dry_run:
        values.append("--dry-run")
    return values


def _approved_args(mod, tmp_path, monkeypatch, *, dry_run=False, **packet_changes):
    raw = _raw_args(tmp_path, dry_run=dry_run, approval=True)
    execution = (str(SCRIPT), *raw)
    values = {
        "packet_id": "tm-discovery-paid-approval",
        "action": "paid_proxy",
        "argv": execution,
        "byte_cap_bytes": 15_728_640,
        "byte_cap_mib": Decimal("15"),
        "request_limit": 10,
        "retry_limit": 2,
        "concurrency": 1,
        "expected_duration_seconds": 600,
        "affected_tables": (),
        "affected_files": (
            str((tmp_path / "checkpoint.json").resolve()),
            str((tmp_path / "cache.json").resolve()),
            str((tmp_path / "manifests").resolve()),
            str((tmp_path / "journal.json").resolve()),
        ),
        "stop_conditions": (
            "provider bytes reach 14680064",
            "HTTP status is 0, 404 or 5xx",
            "source hash or schema validation fails",
        ),
        "backup_commands": (("trino", "--execute", "SELECT 1"),),
        "rollback_commands": (("trino", "--execute", "SELECT 1"),),
    }
    values.update(packet_changes)
    paid_packet = ApprovalPacket(**values)
    (tmp_path / "paid-packet.json").write_text(
        json.dumps(paid_packet.payload()), encoding="utf-8"
    )
    journal = ApprovalJournal(tmp_path / "journal.json")
    expiry = datetime.now(timezone.utc) + timedelta(minutes=10)
    journal.issue(paid_packet, expires_at=expiry)
    journal.approve(paid_packet, presented_hash=paid_packet.packet_hash)
    monkeypatch.setenv(mod.PAID_PRESENTED_HASH_ENV, paid_packet.packet_hash)
    write_packet = None
    if not dry_run:
        write_values = dict(values)
        write_values.update(
            packet_id="tm-discovery-write-approval",
            action="production_write",
            affected_tables=mod.TARGET_TABLES,
        )
        write_packet = ApprovalPacket(**write_values)
        (tmp_path / "write-packet.json").write_text(
            json.dumps(write_packet.payload()), encoding="utf-8"
        )
        journal.issue(write_packet, expires_at=expiry)
        journal.approve(write_packet, presented_hash=write_packet.packet_hash)
        monkeypatch.setenv(
            mod.WRITE_PRESENTED_HASH_ENV, write_packet.packet_hash,
        )
    return (
        mod._parser().parse_args(raw), execution, paid_packet, write_packet,
        journal,
    )


def _discovery(*, call_fetch: bool, incomplete: bool = False):
    def run(*, fetch, checkpoint, traffic_ledger, clock, **_options):
        del traffic_ledger, clock
        if call_fetch:
            url = "https://www.transfermarkt.com/wettbewerbe/europa"
            outcome = fetch(url)
            checkpoint[url] = {
                "status": outcome.status.value,
                "status_code": outcome.status_code,
                "body": outcome.value,
                "payload_hash": outcome.payload_hash,
                "attempts": outcome.attempts,
                "decoded_body_bytes": outcome.decoded_body_bytes,
            }
        return (_page(page_count=2 if incomplete else 1),)

    return run


def _http_zero_discovery(*, fetch, checkpoint, traffic_ledger, clock, **_options):
    del checkpoint, traffic_ledger, clock
    outcome = fetch("https://www.transfermarkt.com/wettbewerbe/europa")
    raise RuntimeError(
        "required discovery page failed: "
        f"status={outcome.status.value}, http={outcome.status_code or 0}"
    )


def _reported_failure_discovery(
    *, fetch, checkpoint, traffic_ledger, clock, **options
):
    del fetch, checkpoint, traffic_ledger, clock
    options["report"].update(
        {
            "daily_html_fallback_competition_ids": ["GB1"],
            "daily_html_fallback_rejected": {"FAC": "title-only"},
        }
    )
    raise RuntimeError("carried share exceeds 10%")


def test_cached_dry_run_quarantines_unknown_and_never_emits_its_scope(tmp_path):
    mod = _load()
    (tmp_path / "checkpoint.json").write_text(
        json.dumps({"resume": {"status": "ok"}}), encoding="utf-8"
    )
    raw = _raw_args(tmp_path, dry_run=True, approval=False)
    args = mod._parser().parse_args(raw)

    result = mod.execute(
        args,
        execution_argv=(str(SCRIPT), *raw),
        discovery_fn=_discovery(call_fetch=False),
        previous_reader=lambda snapshot_id: None,
        lease_provider_factory=lambda url: object(),
        http_client_factory=_FakeClient,
        writer_factory=lambda: pytest.fail("dry-run created an Iceberg writer"),
        utcnow=lambda: NOW,
        monotonic=iter((10.0, 12.0)).__next__,
    )

    # The unknown competition is quarantined out of the snapshot (#1390).
    assert result.manifest["rows"] == {
        "competitions": 1,
        "competition_editions": 1,
    }
    assert result.manifest["classification_counts"] == {"eligible": 1}
    assert result.manifest["blocked_competition_ids"] == []
    assert result.manifest["quarantined_competition_ids"] == ["UNK"]
    assert result.manifest["promotable"] is True
    assert result.manifest["crawl_scope_count"] == 1
    assert result.manifest["crawl_scopes"][0]["competition_id"] == "GB1"
    assert result.manifest["writes"] == []
    assert result.manifest["traffic"]["requests"] == 0
    assert result.manifest["checkpoint_resume"]["resumed"] is True
    envelope = json.loads(Path(result.manifest_path).read_text(encoding="utf-8"))
    assert envelope["manifest_hash"] == result.manifest_hash
    assert mod.stable_payload_hash(envelope["manifest"]) == result.manifest_hash
    assert result.manifest_hash in Path(result.manifest_path).name


def test_unapproved_paid_fetch_fails_before_client_io_or_write(tmp_path):
    mod = _load()
    _FakeClient.instances.clear()
    raw = _raw_args(tmp_path, dry_run=True, approval=False)
    args = mod._parser().parse_args(raw)

    with pytest.raises(mod.DiscoveryRunnerError, match="paid proxy I/O"):
        mod.execute(
            args,
            execution_argv=(str(SCRIPT), *raw),
            discovery_fn=_discovery(call_fetch=True),
            previous_reader=lambda snapshot_id: None,
            lease_provider_factory=lambda url: object(),
            http_client_factory=_FakeClient,
            writer_factory=lambda: pytest.fail("writer must not be created"),
            utcnow=lambda: NOW,
        )

    assert _FakeClient.instances[-1].fetch_calls == []


def test_production_requires_separate_write_approval_before_client(tmp_path):
    mod = _load()
    _FakeClient.instances.clear()
    raw = _raw_args(tmp_path, dry_run=False, approval=False)
    args = mod._parser().parse_args(raw)
    with pytest.raises(mod.DiscoveryRunnerError, match='paid_proxy packet'):
        mod.execute(
            args,
            execution_argv=(str(SCRIPT), *raw),
            discovery_fn=_discovery(call_fetch=True),
            previous_reader=lambda snapshot_id: None,
            lease_provider_factory=lambda url: object(),
            http_client_factory=_FakeClient,
            utcnow=lambda: NOW,
        )
    assert _FakeClient.instances == []


def test_approved_production_is_metered_and_writes_one_batch_per_table(
    tmp_path, monkeypatch
):
    mod = _load()
    _FakeClient.instances.clear()
    args, execution, paid_packet, write_packet, journal = _approved_args(
        mod, tmp_path, monkeypatch
    )
    writer = _FakeWriter()

    result = mod.execute(
        args,
        execution_argv=execution,
        discovery_fn=_discovery(call_fetch=True),
        previous_reader=lambda snapshot_id: None,
        lease_provider_factory=lambda url: object(),
        http_client_factory=_FakeClient,
        writer_factory=lambda: writer,
        utcnow=lambda: NOW,
        monotonic=iter((20.0, 23.5)).__next__,
    )

    assert journal.get(paid_packet.packet_hash).status == "consumed"
    assert write_packet is not None
    assert journal.get(write_packet.packet_hash).status == "consumed"
    assert len(writer.calls) == 2
    assert [call["table"] for call in writer.calls] == [
        "transfermarkt_competitions",
        "transfermarkt_competition_editions",
    ]
    assert all(call["add_metadata"] is False for call in writer.calls)
    assert all(call["mode"] == "append" for call in writer.calls)
    assert all(call["delete_filter"].endswith(f"'{SNAPSHOT_ID}'") for call in writer.calls)
    assert tuple(writer.calls[0]["frame"].columns) == mod.COMPETITION_COLUMNS
    assert tuple(writer.calls[1]["frame"].columns) == mod.EDITION_COLUMNS
    assert set(writer.calls[0]["frame"]["competition_id"]) == {"GB1"}
    assert result.manifest["traffic"]["requests"] == 1
    assert result.manifest["traffic"]["provider_metered_bytes"] == 100
    assert result.manifest["traffic"]["by_entity"]["competition_registry"][
        "provider_mib"
    ] == pytest.approx(100 / 1024 / 1024, abs=1e-6)
    assert result.manifest["duration_seconds"] == 3.5
    assert _FakeClient.instances[-1].retry_budget == 2
    assert _FakeClient.instances[-1].ledger.snapshot()["retry_limit"] == 2
    assert _FakeClient.instances[-1].fetch_calls[0]["max_attempts"] == 3
    limiter = _FakeClient.instances[-1].rate_limiter
    assert limiter is not None
    assert limiter.config.max_requests == mod.REQUESTS_PER_MINUTE
    assert limiter.config.window_seconds == 60


def test_incomplete_reconciliation_happens_before_all_writes_and_closes_packet(
    tmp_path, monkeypatch
):
    mod = _load()
    args, execution, paid_packet, write_packet, journal = _approved_args(
        mod, tmp_path, monkeypatch
    )
    writer = _FakeWriter()

    with pytest.raises(Exception, match="incomplete pagination"):
        mod.execute(
            args,
            execution_argv=execution,
            discovery_fn=_discovery(call_fetch=True, incomplete=True),
            previous_reader=lambda snapshot_id: None,
            lease_provider_factory=lambda url: object(),
            http_client_factory=_FakeClient,
            writer_factory=lambda: writer,
            utcnow=lambda: NOW,
        )

    assert writer.calls == []
    assert journal.get(paid_packet.packet_hash).status == "failed"
    assert write_packet is not None
    assert journal.get(write_packet.packet_hash).status == "failed"
    with pytest.raises(Exception, match="cannot consume"):
        journal.consume(
            write_packet,
            presented_hash=write_packet.packet_hash,
            execution_argv=write_packet.argv,
        )
    persisted = json.loads((tmp_path / "checkpoint.json").read_text(encoding="utf-8"))
    assert "https://www.transfermarkt.com/wettbewerbe/europa" in persisted


def test_http_zero_writes_atomic_terminal_manifest_and_never_touches_bronze(
    tmp_path, monkeypatch
):
    mod = _load()
    _HttpZeroClient.instances.clear()
    args, execution, paid_packet, write_packet, journal = _approved_args(
        mod, tmp_path, monkeypatch
    )
    writer = _FakeWriter()

    with pytest.raises(RuntimeError, match="http=0") as raised:
        mod.execute(
            args,
            execution_argv=execution,
            discovery_fn=_http_zero_discovery,
            previous_reader=lambda snapshot_id: None,
            lease_provider_factory=lambda url: object(),
            http_client_factory=_HttpZeroClient,
            writer_factory=lambda: writer,
            utcnow=lambda: NOW,
            monotonic=iter((30.0, 34.0)).__next__,
        )

    assert writer.calls == []
    assert write_packet is not None
    assert journal.get(paid_packet.packet_hash).status == "failed"
    assert journal.get(write_packet.packet_hash).status == "failed"
    failure = raised.value.manifest
    assert failure["status"] == "failed"
    assert failure["cycle_id"] == "tm-registry-20260711"
    assert failure["run_id"] == "manual__2026-07-11"
    assert failure["scope"] == {
        "cycle_id": "tm-registry-20260711",
        "dag_id": "dag_discover_transfermarkt",
        "run_id": "manual__2026-07-11",
        "task_id": "discover",
        "scope_id": "tm-registry-20260711",
        "entity": "competition_registry",
    }
    assert failure["expected_entities"] == [
        "competitions",
        "competition_editions",
    ]
    assert failure["rows"] == {
        "competitions": None,
        "competition_editions": None,
    }
    assert failure["hashes"] == {
        "competitions": None,
        "competition_editions": None,
    }
    assert failure["authoritative_empty"] is False
    assert failure["not_applicable"] is False
    assert failure["source_status"] == "failed"
    assert failure["dq"] == {
        "status": "failed",
        "source_complete": False,
        "schema_validation": "failed",
        "classification_validation": "failed",
    }
    assert failure["write_status"] == {
        "status": "blocked_source_failure",
        "authorized": False,
        "attempted": False,
        "completed": False,
        "affected_tables": list(mod.TARGET_TABLES),
    }
    assert failure["writes"] == []
    assert failure["traffic"]["requests"] == 3
    assert failure["traffic"]["retries"] == 2
    assert failure["traffic"]["cache_hits"] == 0
    assert failure["traffic"]["cache_hit_rate"] == 0.0
    assert failure["traffic"]["decoded_bytes"] == 0
    assert failure["traffic"]["wire_bytes"] == 150
    assert failure["traffic"]["provider_metered_bytes"] == 200
    assert failure["duration_seconds"] == 4.0

    envelope = json.loads(
        Path(raised.value.manifest_path).read_text(encoding="utf-8")
    )
    assert envelope == {
        "manifest_hash": raised.value.manifest_hash,
        "manifest": failure,
    }
    assert mod.stable_payload_hash(failure) == raised.value.manifest_hash
    assert list((tmp_path / "manifests").rglob("*.tmp")) == []


def test_source_failure_manifest_keeps_the_discovery_report(tmp_path):
    mod = _load()
    raw = _raw_args(tmp_path, dry_run=True, approval=False)

    with pytest.raises(RuntimeError, match="carried share") as raised:
        mod.execute(
            mod._parser().parse_args(raw),
            execution_argv=(str(SCRIPT), *raw),
            discovery_fn=_reported_failure_discovery,
            previous_reader=lambda snapshot_id: None,
            lease_provider_factory=lambda url: object(),
            http_client_factory=_FakeClient,
            writer_factory=lambda: pytest.fail("failure created an Iceberg writer"),
            utcnow=lambda: NOW,
            monotonic=iter((30.0, 34.0)).__next__,
        )

    assert raised.value.manifest["discovery_report"] == {
        "daily_html_fallback_competition_ids": ["GB1"],
        "daily_html_fallback_rejected": {"FAC": "title-only"},
    }


def test_post_validation_write_failure_keeps_exact_row_hashes(
    tmp_path, monkeypatch
):
    mod = _load()
    args, execution, _, _, _ = _approved_args(mod, tmp_path, monkeypatch)
    writer = _FailingWriter()

    with pytest.raises(RuntimeError, match="Iceberg append failed") as raised:
        mod.execute(
            args,
            execution_argv=execution,
            discovery_fn=_discovery(call_fetch=True),
            previous_reader=lambda snapshot_id: None,
            lease_provider_factory=lambda url: object(),
            http_client_factory=_FakeClient,
            writer_factory=lambda: writer,
            utcnow=lambda: NOW,
            monotonic=iter((40.0, 45.0)).__next__,
        )

    snapshot = mod.reconcile_registry_pages((_page(),))
    competition_rows, edition_rows, _ = mod._flatten_snapshot(
        snapshot,
        cycle_id="tm-registry-20260711",
        fetched_at=NOW,
    )
    failure = raised.value.manifest
    assert failure["rows"] == {
        "competitions": 1,
        "competition_editions": 1,
    }
    assert failure["hashes"] == {
        "competitions": mod.stable_payload_hash(competition_rows),
        "competition_editions": mod.stable_payload_hash(edition_rows),
    }
    assert failure["source_status"] == "success"
    assert failure["dq"]["status"] == "passed"
    assert failure["write_status"]["status"] == "failed_or_partial"
    assert failure["authoritative_empty"] is False
    assert failure["not_applicable"] is False
    assert len(writer.calls) == 1


def _excluded_record() -> CompetitionRecord:
    # Declared gender=women with no men's signal: EXCLUDED by the audience
    # dimension even though its editions could not be read (#2274).
    return CompetitionRecord(
        competition_id="GB1W",
        slug="womens-super-league",
        name="Women's Super League",
        country="England",
        confederation="UEFA",
        competition_type=CompetitionType.DOMESTIC_LEAGUE,
        gender=Gender.WOMEN,
        team_type=TeamType.CLUB,
        age_category=AgeCategory.SENIOR,
        season_format=SeasonFormat.SPLIT_YEAR,
        active=True,
        source_url=(
            "https://www.transfermarkt.com/womens-super-league/"
            "startseite/wettbewerb/GB1W"
        ),
        discovered_at=NOW,
        evidence=(
            ClassificationEvidence(
                source_field="competition_audience",
                source_value="women:senior",
                source_url="https://www.transfermarkt.com/wettbewerbe/europa",
                origin=EvidenceOrigin.STRUCTURED,
                gender=Gender.WOMEN,
                age_category=AgeCategory.SENIOR,
            ),
        ),
        registry_snapshot_id=SNAPSHOT_ID,
        source_body_hash="6" * 64,
    )


def _page_with_editionless_excluded(*, quarantined: bool) -> RegistryPage:
    page = _page()
    return replace(
        page,
        competitions=page.competitions + (_excluded_record(),),
        quarantined_competitions=(
            (("GB1W", "edition selector must mark exactly one current edition"),)
            if quarantined
            else ()
        ),
    )


def test_flatten_still_rejects_an_editionless_excluded_competition_without_quarantine():
    mod = _load()
    snapshot = mod.reconcile_registry_pages(
        (_page_with_editionless_excluded(quarantined=False),)
    )

    # The defect itself: the EXCLUDED row survives reconciliation.
    assert "GB1W" in {item.competition_id for item in snapshot.competitions}
    with pytest.raises(mod.DiscoveryRunnerError, match="at least one edition"):
        mod._flatten_snapshot(
            snapshot,
            cycle_id="tm-registry-20260711",
            fetched_at=NOW,
        )


def test_flatten_publishes_when_the_page_quarantined_the_editionless_record():
    mod = _load()
    snapshot = mod.reconcile_registry_pages(
        (_page_with_editionless_excluded(quarantined=True),)
    )
    assert "GB1W" in snapshot.quarantined_competition_ids

    competition_rows, edition_rows, scopes = mod._flatten_snapshot(
        snapshot,
        cycle_id="tm-registry-20260711",
        fetched_at=NOW,
    )
    assert {row["competition_id"] for row in competition_rows} == {"GB1"}
    assert {row["competition_id"] for row in edition_rows} == {"GB1"}
    assert scopes


def test_approval_asset_drift_fails_before_proxy_and_state_mutation(
    tmp_path, monkeypatch
):
    mod = _load()
    _FakeClient.instances.clear()
    args, execution, _, _, _ = _approved_args(
        mod,
        tmp_path,
        monkeypatch,
        affected_tables=(mod.COMPETITIONS_TABLE,),
    )

    with pytest.raises(mod.DiscoveryRunnerError, match="table assets"):
        mod.execute(
            args,
            execution_argv=execution,
            discovery_fn=_discovery(call_fetch=True),
            previous_reader=lambda snapshot_id: None,
            lease_provider_factory=lambda url: object(),
            http_client_factory=_FakeClient,
            utcnow=lambda: NOW,
        )

    assert _FakeClient.instances == []
    assert not (tmp_path / "checkpoint.json").exists()


def _standing_policy_file(mod, tmp_path: Path, **overrides) -> Path:
    now = datetime.now(timezone.utc)
    value = {
        "policy_version": 1,
        "dag_id": "dag_discover_transfermarkt_registry",
        "approved_by": "sergeykuznetsov1995",
        "approved_at": (now - timedelta(days=1)).isoformat(),
        "expires_at": (now + timedelta(days=30)).isoformat(),
        "paid_proxy": {
            "byte_cap_bytes": mod.HARD_PROVIDER_BYTE_BUDGET,
            # The wrapper limits of the test argv (_raw_args), not the DAG's.
            "request_limit": 10,
            "retry_limit": 2,
            "concurrency": 1,
        },
        "production_write": {
            "byte_cap_bytes": 0,
            "request_limit": 0,
            "retry_limit": 0,
            "concurrency": 1,
        },
        "allowed_write_tables": sorted(mod.TARGET_TABLES),
    }
    value.update(overrides)
    path = tmp_path / "standing-registry-policy.json"
    path.write_text(json.dumps(value), encoding="utf-8")
    return path


def _standing_args(mod, tmp_path: Path, *, dry_run: bool = False, **overrides):
    policy_path = _standing_policy_file(mod, tmp_path, **overrides)
    policy = load_standing_policy(policy_path)
    raw = _raw_args(tmp_path, dry_run=dry_run, approval=False)
    raw.extend(
        (
            "--standing-policy",
            str(policy_path),
            "--standing-policy-sha256",
            policy.policy_hash,
        )
    )
    return raw, policy


def _execute_standing(mod, tmp_path, raw, *, writer, discovery=None):
    return mod.execute(
        mod._parser().parse_args(raw),
        execution_argv=(str(SCRIPT), *raw),
        discovery_fn=discovery or _discovery(call_fetch=True),
        previous_reader=lambda snapshot_id: None,
        lease_provider_factory=lambda url: object(),
        http_client_factory=_FakeClient,
        writer_factory=lambda: writer,
        utcnow=lambda: NOW,
        monotonic=iter((20.0, 23.5)).__next__,
    )


def test_standing_policy_run_writes_bronze_without_journal(
    tmp_path, monkeypatch
):
    mod = _load()
    _FakeClient.instances.clear()
    monkeypatch.setenv(mod.STANDING_POLICY_ENV_GATE, "true")
    raw, policy = _standing_args(mod, tmp_path)
    writer = _FakeWriter()

    result = _execute_standing(mod, tmp_path, raw, writer=writer)

    assert [call["table"] for call in writer.calls] == [
        "transfermarkt_competitions",
        "transfermarkt_competition_editions",
    ]
    manifest = result.manifest
    assert manifest["approval_mode"] == "standing_policy"
    assert manifest["standing_policy_hash"] == policy.policy_hash
    assert manifest["fetched_at"] == NOW.isoformat()
    assert manifest["paid_proxy_approval_packet_hash"] is None
    assert manifest["production_write_approval_packet_hash"] is None
    assert not (tmp_path / "journal.json").exists()
    record = json.loads(
        (
            tmp_path
            / "manifests"
            / "tm-registry-20260711"
            / "standing-authorization.json"
        ).read_text(encoding="utf-8")
    )
    assert record == {
        "status": "complete",
        "cycle_id": "tm-registry-20260711",
        "run_id": "manual__2026-07-11",
        "manifest_hash": result.manifest_hash,
        "approval_mode": "standing_policy",
        "standing_policy": {
            "policy_hash": policy.policy_hash,
            "policy_version": 1,
        },
    }


def test_dry_run_standing_writes_no_authorization_record(
    tmp_path, monkeypatch
):
    # The record attests an authorized production write; a dry run writes
    # nothing to production, so leaving no record is the honest state.
    mod = _load()
    _FakeClient.instances.clear()
    monkeypatch.setenv(mod.STANDING_POLICY_ENV_GATE, "true")
    raw, policy = _standing_args(mod, tmp_path, dry_run=True)

    result = mod.execute(
        mod._parser().parse_args(raw),
        execution_argv=(str(SCRIPT), *raw),
        discovery_fn=_discovery(call_fetch=True),
        previous_reader=lambda snapshot_id: None,
        lease_provider_factory=lambda url: object(),
        http_client_factory=_FakeClient,
        writer_factory=lambda: pytest.fail("dry-run created an Iceberg writer"),
        utcnow=lambda: NOW,
        monotonic=iter((20.0, 23.5)).__next__,
    )

    assert result.manifest["approval_mode"] == "standing_policy"
    assert result.manifest["standing_policy_hash"] == policy.policy_hash
    assert result.manifest["write_status"]["status"] == "not_applicable"
    assert not (
        tmp_path
        / "manifests"
        / "tm-registry-20260711"
        / "standing-authorization.json"
    ).exists()


def test_standing_policy_requires_env_gate(tmp_path, monkeypatch):
    mod = _load()
    _FakeClient.instances.clear()
    monkeypatch.delenv("TM_STANDING_POLICY_ENABLED", raising=False)
    raw, _ = _standing_args(mod, tmp_path)

    with pytest.raises(
        mod.DiscoveryRunnerError,
        match="TM_STANDING_POLICY_ENABLED must be true",
    ):
        _execute_standing(
            mod,
            tmp_path,
            raw,
            writer=None,
            discovery=_discovery(call_fetch=True),
        )

    assert _FakeClient.instances == []
    assert not (tmp_path / "checkpoint.json").exists()


def test_standing_policy_sha_drift_fails_before_client_io(
    tmp_path, monkeypatch
):
    mod = _load()
    _FakeClient.instances.clear()
    monkeypatch.setenv(mod.STANDING_POLICY_ENV_GATE, "true")
    raw, _ = _standing_args(mod, tmp_path)
    raw[raw.index("--standing-policy-sha256") + 1] = "0" * 64

    with pytest.raises(
        mod.DiscoveryRunnerError, match="differs from the pinned sha256"
    ) as raised:
        _execute_standing(mod, tmp_path, raw, writer=None)

    assert _FakeClient.instances == []
    assert not (tmp_path / "checkpoint.json").exists()
    # The evidence names the mode the run *attempted*, even though the
    # enforcement failed before any authorization object existed.
    assert raised.value.manifest["approval_mode"] == "standing_policy"
    assert raised.value.manifest["standing_policy_hash"] is None
    assert raised.value.manifest["traffic"]["requests"] == 0


@pytest.mark.parametrize(
    "paid_override",
    [
        {"byte_cap_bytes": 16 * 1024 * 1024},
        {"request_limit": 11},
        {"retry_limit": 3},
        {"concurrency": 2},
    ],
)
def test_standing_policy_caps_must_match_wrapper_argv(
    tmp_path, monkeypatch, paid_override
):
    mod = _load()
    _FakeClient.instances.clear()
    monkeypatch.setenv(mod.STANDING_POLICY_ENV_GATE, "true")
    paid = {
        "byte_cap_bytes": mod.HARD_PROVIDER_BYTE_BUDGET,
        "request_limit": 10,
        "retry_limit": 2,
        "concurrency": 1,
    }
    paid.update(paid_override)
    raw, _ = _standing_args(mod, tmp_path, paid_proxy=paid)

    with pytest.raises(
        mod.DiscoveryRunnerError, match="caps differ from discovery limits"
    ):
        _execute_standing(mod, tmp_path, raw, writer=None)

    assert _FakeClient.instances == []


def test_standing_policy_expired_fails_before_client_io(tmp_path, monkeypatch):
    mod = _load()
    _FakeClient.instances.clear()
    monkeypatch.setenv(mod.STANDING_POLICY_ENV_GATE, "true")
    now = datetime.now(timezone.utc)
    raw, _ = _standing_args(
        mod,
        tmp_path,
        approved_at=(now - timedelta(days=2)).isoformat(),
        expires_at=(now - timedelta(days=1)).isoformat(),
    )

    with pytest.raises(Exception, match="expired"):
        _execute_standing(mod, tmp_path, raw, writer=None)

    assert _FakeClient.instances == []


def test_standing_policy_wrong_dag_id_fails_before_client_io(
    tmp_path, monkeypatch
):
    mod = _load()
    _FakeClient.instances.clear()
    monkeypatch.setenv(mod.STANDING_POLICY_ENV_GATE, "true")
    raw, _ = _standing_args(mod, tmp_path, dag_id="dag_ingest_transfermarkt")

    with pytest.raises(mod.DiscoveryRunnerError, match="dag_id mismatch"):
        _execute_standing(mod, tmp_path, raw, writer=None)

    assert _FakeClient.instances == []


def test_standing_policy_missing_bronze_table_fails_before_client_io(
    tmp_path, monkeypatch
):
    mod = _load()
    _FakeClient.instances.clear()
    monkeypatch.setenv(mod.STANDING_POLICY_ENV_GATE, "true")
    raw, _ = _standing_args(
        mod, tmp_path, allowed_write_tables=[mod.COMPETITIONS_TABLE]
    )

    with pytest.raises(mod.DiscoveryRunnerError, match="omits write tables"):
        _execute_standing(mod, tmp_path, raw, writer=None)

    assert _FakeClient.instances == []


def test_standing_and_one_shot_flags_are_mutually_exclusive(
    tmp_path, monkeypatch
):
    mod = _load()
    _FakeClient.instances.clear()
    monkeypatch.setenv(mod.STANDING_POLICY_ENV_GATE, "true")
    raw, _ = _standing_args(mod, tmp_path)
    raw.extend(("--approval-journal", str(tmp_path / "journal.json")))

    with pytest.raises(
        mod.DiscoveryRunnerError, match="mutually exclusive"
    ):
        _execute_standing(mod, tmp_path, raw, writer=None)

    assert _FakeClient.instances == []


@pytest.mark.parametrize(
    "dropped", ["--standing-policy", "--standing-policy-sha256"]
)
def test_standing_policy_needs_both_flags(tmp_path, monkeypatch, dropped):
    mod = _load()
    _FakeClient.instances.clear()
    monkeypatch.setenv(mod.STANDING_POLICY_ENV_GATE, "true")
    raw, _ = _standing_args(mod, tmp_path)
    index = raw.index(dropped)
    del raw[index:index + 2]

    with pytest.raises(mod.DiscoveryRunnerError, match="is required"):
        _execute_standing(mod, tmp_path, raw, writer=None)

    assert _FakeClient.instances == []


def test_failed_rerun_does_not_clobber_standing_authorization(
    tmp_path, monkeypatch
):
    mod = _load()
    _FakeClient.instances.clear()
    monkeypatch.setenv(mod.STANDING_POLICY_ENV_GATE, "true")
    raw, _ = _standing_args(mod, tmp_path)
    _execute_standing(mod, tmp_path, raw, writer=_FakeWriter())
    record_path = (
        tmp_path
        / "manifests"
        / "tm-registry-20260711"
        / "standing-authorization.json"
    )
    original = record_path.read_text(encoding="utf-8")

    drifted = list(raw)
    drifted[drifted.index("--standing-policy-sha256") + 1] = "0" * 64
    with pytest.raises(
        mod.DiscoveryRunnerError, match="differs from the pinned sha256"
    ) as raised:
        _execute_standing(mod, tmp_path, drifted, writer=None)

    assert record_path.read_text(encoding="utf-8") == original
    assert Path(raised.value.manifest_path) != record_path
    assert Path(raised.value.manifest_path).is_file()


def test_corrupt_checkpoint_fails_closed_without_proxy_io(tmp_path):
    mod = _load()
    _FakeClient.instances.clear()
    (tmp_path / "checkpoint.json").write_text("{broken", encoding="utf-8")
    raw = _raw_args(tmp_path, dry_run=True, approval=False)
    args = mod._parser().parse_args(raw)

    with pytest.raises(mod.DiscoveryRunnerError, match="unreadable") as raised:
        mod.execute(
            args,
            execution_argv=(str(SCRIPT), *raw),
            discovery_fn=_discovery(call_fetch=False),
            previous_reader=lambda snapshot_id: None,
            lease_provider_factory=lambda url: object(),
            http_client_factory=_FakeClient,
            utcnow=lambda: NOW,
        )

    assert _FakeClient.instances == []
    assert raised.value.manifest["status"] == "failed"
    assert raised.value.manifest["source_status"] == "not_started"
    assert raised.value.manifest["traffic"]["requests"] == 0
    assert raised.value.manifest["traffic"]["by_entity"][
        "competition_registry"
    ]["provider_bytes"] == 0
    assert Path(raised.value.manifest_path).is_file()


# --------------------------------------------------------------------- #1391


def _previous_registry(*, last_full_at):
    from scrapers.transfermarkt.discovery import PreviousRegistry

    page = _page()
    competition = next(
        item for item in page.competitions if item.competition_id == "GB1"
    ).as_dict()
    competition["discovered_at"] = last_full_at
    return PreviousRegistry.from_rows(
        SNAPSHOT_ID,
        [competition],
        [item.as_dict() for item in page.editions if item.competition_id == "GB1"],
    )


@pytest.mark.parametrize(
    ("age", "mode"),
    [(None, "full"), (timedelta(days=3), "daily"), (timedelta(days=7), "full")],
)
def test_auto_mode_runs_full_once_the_last_full_crawl_is_a_week_old(age, mode):
    mod = _load()
    last_full_at = None if age is None else NOW - age

    assert mod.resolve_mode("auto", last_full_at, NOW) == mode
    assert mod.resolve_mode("daily", None, NOW) == "daily"


def test_scaled_limits_follow_the_formula_with_the_policy_floors():
    mod = _load()
    policy = load_standing_policy(
        Path(__file__).resolve().parents[3]
        / "dags" / "configs" / "transfermarkt" / "standing_registry_policy.json"
    )

    daily = mod.discovery_limits(
        policy, mod.DiscoverySizing("daily", previous_competitions=803, country_pages=211)
    )
    full = mod.discovery_limits(
        policy, mod.DiscoverySizing("full", previous_competitions=803, country_pages=211)
    )
    tiny = mod.discovery_limits(
        policy, mod.DiscoverySizing("daily", previous_competitions=10, country_pages=0)
    )

    # ceil(1.5 * (803 + 211 + 6)) and, with the committed full floors
    # (#2145), ceil(1.5 * (2 * max(803, 2041) + max(211, 512) + 6 + 609)).
    assert daily.request_limit == 1530
    assert full.request_limit == 7814
    assert full.retry_limit == 782
    assert full.byte_cap_bytes == 256049152
    assert tiny == mod.DiscoveryLimits(1024, 103, 1024 * 32 * 1024)
    assert mod.discovery_limits(policy, None) == mod.DiscoveryLimits(
        1024, 96, mod.HARD_PROVIDER_BYTE_BUDGET
    )


def test_full_mode_committed_floors_give_the_authorized_capacity():
    # #2145: settled portion 13 measured 2041 candidates, 486 valid listing
    # documents + 26 listing errors = 512 outcomes and 609 canonical
    # second-profile requests.  Required estimated attempts are
    # 2*2041+512+6+609 = 5209; the multiplier 1.5 yields the exact authorized
    # caps 7814/782/256049152.
    import math

    mod = _load()
    policy = load_standing_policy(
        Path(__file__).resolve().parents[3]
        / "dags" / "configs" / "transfermarkt" / "standing_registry_policy.json"
    )

    full = mod.discovery_limits(
        policy, mod.DiscoverySizing("full", previous_competitions=938, country_pages=211)
    )
    assert (full.request_limit, full.retry_limit, full.byte_cap_bytes) == (
        7814, 782, 256049152
    )
    # The floors are lower bounds, not fixed values: a larger registry grows.
    grown = mod.discovery_limits(
        policy, mod.DiscoverySizing("full", previous_competitions=3000, country_pages=600)
    )
    assert grown.request_limit == math.ceil(1.5 * (2 * 3000 + 600 + 6 + 609))
    # Daily calculations remain unchanged.
    daily = mod.discovery_limits(
        policy, mod.DiscoverySizing("daily", previous_competitions=803, country_pages=211)
    )
    assert daily.request_limit == 1530
    assert daily.retry_limit == 153
    assert daily.byte_cap_bytes == 1530 * 32 * 1024


def test_full_work_fits_the_thirteen_slot_timetable():
    """Production-shaped capacity contract (#2145, authorization 2026-11-10).

    The committed policy's canonical extra and the continuation timetable are
    tied together: the full work derived from the policy (including the 609
    canonical second-profile requests) must fit the thirteen slots at the
    measured conditional rate, and the timetable must keep all three
    four-hour delivery gaps strictly above the mandatory drain, delivery and
    rollback budget.
    """
    from dags.utils.transfermarkt_discovery_continuation import (
        RUN_SECONDS,
        SLOT_HOURS,
        WORK_SECONDS,
    )

    mod = _load()
    policy = load_standing_policy(
        Path(__file__).resolve().parents[3]
        / "dags" / "configs" / "transfermarkt" / "standing_registry_policy.json"
    )
    scaling = policy.scaling
    work = (
        scaling.full_requests_per_competition * scaling.full_min_competitions
        + scaling.full_listing_pages
        + scaling.seed_pages
        + scaling.full_canonical_profile_requests
    )
    assert work == 5209  # 2*2041 + 512 + 6 + 609
    full = mod.discovery_limits(
        policy, mod.DiscoverySizing("full", previous_competitions=0, country_pages=0)
    )
    assert (full.request_limit, full.retry_limit, full.byte_cap_bytes) == (
        7814, 782, 256049152
    )
    assert RUN_SECONDS == 57 * 60
    assert WORK_SECONDS == 52 * 60
    # A worker keeps min(WORK_SECONDS, RUN_SECONDS - 300) minus the one-minute
    # portion guard: 51 effective minutes per slot; thirteen slots cover the
    # scenario.
    assert len(SLOT_HOURS) == 13
    capacity_minutes = len(SLOT_HOURS) * (
        min(WORK_SECONDS, RUN_SECONDS - 300) // 60 - 1
    )
    assert capacity_minutes == 663
    rate_attempts_per_minute = 8.0648875609956
    scenario_minutes = work / rate_attempts_per_minute
    assert scenario_minutes == pytest.approx(645.886, abs=0.01)
    assert capacity_minutes - scenario_minutes == pytest.approx(17.114, abs=0.01)
    assert capacity_minutes > scenario_minutes
    # Strict delivery contract: all three four-hour gaps (07→11, 15→19 and
    # 23→03) keep more than the mandatory 9460 s after discovery — drain
    # 3600 s, delivery budget 5260 s and rollback 600 s combined.
    starts = [datetime(2026, 11, 10, hour, tzinfo=timezone.utc) for hour in SLOT_HOURS]
    ends = [start + timedelta(seconds=RUN_SECONDS) for start in starts]
    next_starts = starts[1:] + [starts[0].replace(day=11)]
    gaps = [(nxt - end).total_seconds() for end, nxt in zip(ends, next_starts)]
    delivery_gaps = [gap for gap in gaps if gap >= 3600 + 5260 + 600]
    assert delivery_gaps == [10980, 10980, 10980]


def test_scaling_floors_are_validated_and_hashed(tmp_path):
    from dags.utils.transfermarkt_approval import (
        ApprovalValidationError,
        StandingPolicyScaling,
    )

    base = dict(
        request_multiplier=1.5, seed_pages=6, full_requests_per_competition=2,
        daily_requests_per_competition=1, retry_share=0.1,
        provider_bytes_per_request=32768,
        full_min_competitions=2041, full_listing_pages=512,
        full_canonical_profile_requests=609,
    )
    scaling = StandingPolicyScaling(**base)
    # All three bounds are part of the committed payload (and hence the hash).
    assert scaling.payload()["full_min_competitions"] == 2041
    assert scaling.payload()["full_listing_pages"] == 512
    assert scaling.payload()["full_canonical_profile_requests"] == 609
    for field in ("full_min_competitions", "full_listing_pages",
                  "full_canonical_profile_requests"):
        for bad in (-1, True, 1.5, "2041", None):
            with pytest.raises(ApprovalValidationError):
                StandingPolicyScaling(**{**base, field: bad})

    committed_path = (
        Path(__file__).resolve().parents[3]
        / "dags" / "configs" / "transfermarkt" / "standing_registry_policy.json"
    )
    policy = load_standing_policy(committed_path)
    drifted = json.loads(committed_path.read_text("utf-8"))
    drifted["scaling"]["full_min_competitions"] = 2042
    drifted_path = tmp_path / "standing_registry_policy.json"
    drifted_path.write_text(json.dumps(drifted), encoding="utf-8")
    assert load_standing_policy(drifted_path).policy_hash != policy.policy_hash
    drifted["scaling"]["full_canonical_profile_requests"] = 610
    drifted_path.write_text(json.dumps(drifted), encoding="utf-8")
    assert load_standing_policy(drifted_path).policy_hash != policy.policy_hash


def test_run_passes_previous_mode_and_budget_guard_and_reports(tmp_path):
    mod = _load()
    seen = {}

    def discovery(*, fetch, checkpoint, traffic_ledger, clock, **options):
        del fetch, checkpoint, traffic_ledger, clock
        seen.update(options)
        options["report"].update({"carried_competition_ids": [], "mode": "daily"})
        return (_page(),)

    raw = _raw_args(tmp_path, dry_run=True, approval=False)
    previous = _previous_registry(last_full_at=NOW - timedelta(days=2))
    result = mod.execute(
        mod._parser().parse_args(raw),
        execution_argv=(str(SCRIPT), *raw),
        discovery_fn=discovery,
        previous_reader=lambda snapshot_id: previous,
        lease_provider_factory=lambda url: object(),
        http_client_factory=_FakeClient,
        writer_factory=lambda: pytest.fail("dry-run created an Iceberg writer"),
        utcnow=lambda: NOW,
        monotonic=iter((10.0, 12.0)).__next__,
    )

    assert seen["mode"] == "daily"
    assert seen["previous"] is previous
    assert seen["countries"] == ()
    assert callable(seen["fetch_json"]) and callable(seen["can_spend"])
    # A dry run of 10 requests with 2 spare retries: 8 fit, 9 do not.
    assert seen["can_spend"](8) is True
    assert seen["can_spend"](9) is False
    assert result.manifest["mode"] == "daily"
    assert result.manifest["previous_snapshot_id"] == SNAPSHOT_ID
    assert result.manifest["discovery_report"]["carried_competition_ids"] == []


def test_regulation_fetch_is_json_with_a_short_cache_and_one_405_retry(
    tmp_path, monkeypatch
):
    mod = _load()
    _FakeClient.instances.clear()
    args, execution, *_ = _approved_args(mod, tmp_path, monkeypatch)

    def discovery(*, fetch, checkpoint, traffic_ledger, clock, **options):
        del checkpoint, traffic_ledger, clock
        fetch("https://www.transfermarkt.com/wettbewerbe/europa")
        options["fetch_json"](
            "https://tmapi.transfermarkt.technology/competition/GB1/regulation"
        )
        return (_page(),)

    mod.execute(
        args,
        execution_argv=execution,
        discovery_fn=discovery,
        previous_reader=lambda snapshot_id: None,
        lease_provider_factory=lambda url: object(),
        http_client_factory=_FakeClient,
        writer_factory=_FakeWriter,
        utcnow=lambda: NOW,
        monotonic=iter((10.0, 12.0)).__next__,
    )

    html, regulation = _FakeClient.instances[-1].fetch_calls
    assert html["as_json"] is False and regulation["as_json"] is True
    assert html["max_405_attempts"] == regulation["max_405_attempts"] == 2
    assert regulation["cache_ttl_seconds"] == mod.REGULATION_CACHE_TTL_SECONDS


class _RegistryScanner:
    def __init__(self, canonical_id):
        self.canonical_id = canonical_id
        self.scans = []

    def scan_keys(self, database, table, columns, scope_filter=None):
        import pyarrow as pa

        self.scans.append((database, table, tuple(columns), dict(scope_filter or {})))
        if "registry_state" in table:
            if self.canonical_id is None:
                return pa.Table.from_arrays(
                    [pa.array([], type=pa.string()) for _ in columns], names=list(columns)
                )
            return pa.Table.from_pylist(
                [
                    {
                        "registry_snapshot_id": self.canonical_id,
                        "state_key": "canonical",
                        "status": "promoted",
                    }
                ]
            ).select(list(columns))
        page = _page()
        if "competition_editions" in table:
            items = [item.as_dict() for item in page.editions if item.competition_id == "GB1"]
        else:
            items = [
                item.as_dict() for item in page.competitions if item.competition_id == "GB1"
            ]
        for item in items:
            item.setdefault("is_current", item.pop("current", False))
            if str(scope_filter.get("registry_snapshot_id")) != self.canonical_id:
                items = []
                break
        if not items:
            return pa.Table.from_arrays(
                [pa.array([], type=pa.string()) for _ in columns], names=list(columns)
            )
        projected = [{col: item.get(col) for col in columns} for item in items]
        return pa.Table.from_pylist(projected)


def test_pinned_previous_snapshot_is_checked_against_the_live_canonical():
    mod = _load()
    moved = _RegistryScanner("tm-discovery-" + "e" * 24)

    with pytest.raises(mod.DiscoveryRunnerError, match="drifted"):
        mod.read_previous_registry(moved, SNAPSHOT_ID)
    # Only canonical state + competition facts were scanned; no full snapshot rows fetched.
    assert len(moved.scans) == 2

    live = _RegistryScanner(SNAPSHOT_ID)
    previous = mod.read_previous_registry(live, SNAPSHOT_ID)
    assert previous.snapshot_id == SNAPSHOT_ID
    assert set(previous.competitions) == {"GB1"}
    assert live.scans[2][3] == {"registry_snapshot_id": SNAPSHOT_ID}

    with pytest.raises(mod.DiscoveryRunnerError, match="drifted"):
        mod.read_previous_registry(_RegistryScanner(None), SNAPSHOT_ID)
    assert mod.read_previous_registry(_RegistryScanner(None), None) is None


def test_previous_snapshot_drift_fails_before_client_io(tmp_path):
    mod = _load()
    _FakeClient.instances.clear()
    raw = _raw_args(tmp_path, dry_run=True, approval=False)
    raw.extend(("--previous-snapshot-id", "tm-discovery-" + "d" * 24))

    with pytest.raises(mod.DiscoveryRunnerError, match="drifted"):
        mod.execute(
            mod._parser().parse_args(raw),
            execution_argv=(str(SCRIPT), *raw),
            discovery_fn=_discovery(call_fetch=False),
            previous_reader=lambda snapshot_id: _previous_registry(
                last_full_at=NOW
            ),
            lease_provider_factory=lambda url: object(),
            http_client_factory=_FakeClient,
            utcnow=lambda: NOW,
        )
    assert _FakeClient.instances == []



def _portion_args(mod, tmp_path, raw):
    from dags.utils.transfermarkt_discovery_continuation import select_job, identity_for, cohort_day
    raw += ['--portion-seconds', '1200', '--deadline-at', (NOW + timedelta(minutes=55)).isoformat(),
            '--job-path', str(tmp_path / 'cohorts' / 'active.json')]
    args = mod._parser().parse_args(raw)
    job = select_job(Path(args.job_path), identity_for(previous_snapshot_id=None, mode='full',
        policy_hash=args.standing_policy_sha256, request_limit=args.request_limit,
        retry_limit=args.retry_limit, byte_cap_bytes=args.byte_cap_bytes,
        day=cohort_day(NOW), dry_run=args.dry_run), now=NOW, write=mod._atomic_json_write)
    args.checkpoint = job['checkpoint_path']
    return args

def test_settled_portion_resumes_checkpoint_with_cumulative_budget(tmp_path, monkeypatch):
    mod = _load()
    monkeypatch.setenv(mod.STANDING_POLICY_ENV_GATE, 'true')
    raw, _ = _standing_args(mod, tmp_path, dry_run=True)
    args = _portion_args(mod, tmp_path, raw)
    clock = [0.0]
    clients = []
    class Client(_FakeClient):
        def __init__(self, **kwargs):
            super().__init__(**kwargs)
            self.options = kwargs
            clients.append(self)
        def fetch(self, url, **kwargs):
            return replace(super().fetch(url, **kwargs), raw_uri='s3://raw/original',
                           raw_fetched_at=NOW.isoformat(), raw_capture_id='original-capture',
                           raw_attempt_envelope_ids=('original-envelope',))
    def first(**kw):
        kw['fetch']('https://www.transfermarkt.com/wettbewerbe/europa')
        kw['checkpoint']['finished-first-page'] = {'proof': 'fixture'}
        clock[0] = 1140
        kw['fetch']('https://www.transfermarkt.com/second')
        pytest.fail('deadline must yield before second fetch')
    common = dict(execution_argv=(str(SCRIPT), *raw), previous_reader=lambda _: None,
                  lease_provider_factory=lambda _: object(), http_client_factory=Client,
                  utcnow=lambda: NOW, monotonic=lambda: clock[0],
                  writer_factory=lambda: pytest.fail('incomplete portion must not write'))
    paused = mod.execute(args, discovery_fn=first, **common)
    assert paused.manifest['status'] == 'paused'
    assert paused.manifest['traffic']['requests'] == 1
    assert paused.manifest['rows']['competitions'] is None
    assert clients[0].closed
    assert clients[0].options['request_deadline_monotonic'] == 1200
    clock[0] = 4000
    args.run_id = 'next-calendar-run'
    args.cycle_id = 'next-calendar-cycle'
    args.deadline_at = (NOW + timedelta(hours=4, minutes=55)).isoformat()
    common['utcnow'] = lambda: NOW + timedelta(hours=4)
    def second(**kw):
        assert kw['checkpoint']['finished-first-page'] == {'proof': 'fixture'}
        replay = kw['fetch']('https://www.transfermarkt.com/wettbewerbe/europa')
        assert replay.status is FetchStatus.OK
        assert replay.payload_hash == stable_payload_hash(replay.value)
        assert clients[1].fetch_calls == []
        assert replay.raw_uri == 's3://raw/original'
        assert replay.raw_fetched_at == NOW.isoformat()
        assert replay.raw_capture_id == 'original-capture'
        assert replay.raw_attempt_envelope_ids == ('original-envelope',)
        assert kw['traffic_ledger'].snapshot()['requests'] == 1
        assert kw['traffic_ledger'].snapshot()['provider_metered_bytes'] == 100
        return (_page(),)
    complete = mod.execute(args, discovery_fn=second, **common)
    assert complete.manifest['status'] == 'success'
    assert complete.manifest['traffic']['requests'] == 1
    assert clients[1].request_budget == args.request_limit - 1
    assert complete.manifest['traffic']['provider_metered_bytes'] == 100
    with pytest.raises(ValueError, match='not settled and resumable'):
        mod.execute(args, discovery_fn=second, **common)


def test_unsettled_portion_cannot_resume_or_publish(tmp_path, monkeypatch):
    mod = _load()
    monkeypatch.setenv(mod.STANDING_POLICY_ENV_GATE, 'true')
    raw, _ = _standing_args(mod, tmp_path, dry_run=True)
    args = _portion_args(mod, tmp_path, raw)
    clock = [0.0]
    class Client(_FakeClient):
        def close(self):
            raise RuntimeError('unsettled provider counters')
    def discovery(**kw):
        clock[0] = 1140
        kw['fetch']('https://www.transfermarkt.com/second')
    common = dict(execution_argv=(str(SCRIPT), *raw), discovery_fn=discovery,
                  previous_reader=lambda _: None, lease_provider_factory=lambda _: object(),
                  http_client_factory=Client, utcnow=lambda: NOW, monotonic=lambda: clock[0],
                  writer_factory=lambda: pytest.fail('unsettled portion must not write'))
    with pytest.raises(RuntimeError, match='unsettled provider counters'):
        mod.execute(args, **common)
    with pytest.raises(ValueError, match='not settled and resumable'):
        mod.execute(args, **common)


def test_continuation_identity_drift_rejects_before_paid_client(tmp_path, monkeypatch):
    mod = _load()
    monkeypatch.setenv(mod.STANDING_POLICY_ENV_GATE, 'true')
    raw, _ = _standing_args(mod, tmp_path, dry_run=True)
    args = _portion_args(mod, tmp_path, raw)
    clock = [0.0]
    def discovery(**kw):
        clock[0] = 1140
        kw['fetch']('https://www.transfermarkt.com/second')
    common = dict(execution_argv=(str(SCRIPT), *raw), discovery_fn=discovery,
                  previous_reader=lambda _: None, lease_provider_factory=lambda _: object(),
                  http_client_factory=_FakeClient, utcnow=lambda: NOW, monotonic=lambda: clock[0])
    mod.execute(args, **common)
    from dags.utils.transfermarkt_discovery_continuation import read_job, write_job
    saved = read_job(Path(args.job_path))
    saved['identity']['policy_hash'] = '0' * 64
    write_job(Path(args.job_path), saved, mod._atomic_json_write)
    common['http_client_factory'] = lambda **kw: pytest.fail('identity drift must fail before client')
    with pytest.raises(ValueError, match='identity differs'):
        mod.execute(args, **common)


def test_delayed_pool_start_cannot_create_fresh_work_budget(tmp_path, monkeypatch):
    mod = _load()
    monkeypatch.setenv(mod.STANDING_POLICY_ENV_GATE, 'true')
    raw, _ = _standing_args(mod, tmp_path, dry_run=True)
    args = _portion_args(mod, tmp_path, raw)
    with pytest.raises(mod.DiscoveryRunnerError, match='slot expired'):
        mod.execute(args, execution_argv=(str(SCRIPT), *raw),
            previous_reader=lambda _: None, utcnow=lambda: NOW + timedelta(minutes=50),
            http_client_factory=lambda **kw: pytest.fail('expired slot must not acquire proxy'))


def test_aged_cohort_resumes_next_day_without_renewal(tmp_path, monkeypatch):
    mod = _load()
    monkeypatch.setenv(mod.STANDING_POLICY_ENV_GATE, 'true')
    raw, _ = _standing_args(mod, tmp_path, dry_run=True)
    args = _portion_args(mod, tmp_path, raw)
    original = Path(args.job_path).read_bytes()
    args.deadline_at = (NOW + timedelta(days=1, minutes=55)).isoformat()

    def broken_factory(**kwargs):
        raise RuntimeError('client setup boom')

    with pytest.raises(RuntimeError, match='client setup boom'):
        mod.execute(args, execution_argv=(str(SCRIPT), *raw),
            previous_reader=lambda _: None, utcnow=lambda: NOW + timedelta(days=1),
            lease_provider_factory=lambda _: object(),
            http_client_factory=broken_factory)
    from dags.utils.transfermarkt_discovery_continuation import read_job
    saved = read_job(Path(args.job_path))
    # Age never blocks the resume and never renews the cohort: the aged
    # marker is taken up untouched, no fresh grant or budget reset happened,
    # and the setup failure left it resumable.
    assert saved['status'] == 'ready'
    assert saved['portion'] == 0
    assert saved['traffic'] is None
    assert Path(args.job_path).read_bytes() == original
    # No rollover side evidence: an aged cohort is never archived.
    assert not (Path(args.job_path).parent / saved['job_id'] / 'expired.json').exists()
    assert not (Path(args.job_path).parent / saved['job_id'] / 'unused.json').exists()


def test_manual_runner_drain_refuses_before_paid_client(tmp_path, monkeypatch):
    from dags.utils import transfermarkt_discovery_continuation as cohorts
    mod = _load()
    raw = _raw_args(tmp_path, dry_run=True, approval=False)
    args = mod._parser().parse_args(raw)
    args.dag_id = cohorts.MANUAL_DAG_ID
    flag = tmp_path / 'drain'
    flag.write_text(str(int((NOW + timedelta(minutes=10)).timestamp())))
    monkeypatch.setattr(cohorts, 'DELIVERY_DRAIN_PATH', flag)
    with pytest.raises(ValueError, match='delivery drain'):
        mod.execute(args, execution_argv=(str(SCRIPT), *raw),
            previous_reader=lambda _: None, utcnow=lambda: NOW,
            http_client_factory=lambda **kw: pytest.fail('manual drain must refuse before client'))


def test_resumed_portion_real_client_contract_gets_total_retry_limit(
    tmp_path, monkeypatch
):
    """Resumed cohort passes the total shared retry limit, not the remainder.

    Fake I/O sits on top of the real TransfermarktHttpClient constructor,
    whose contract rejects a retry_budget that differs from the shared
    ledger's limit (production total 314, consumed 1, remainder 313).
    """
    from scrapers.transfermarkt.client import TransfermarktHttpClient

    mod = _load()
    monkeypatch.setenv(mod.STANDING_POLICY_ENV_GATE, "true")
    raw, _ = _standing_args(mod, tmp_path, dry_run=True)
    args = _portion_args(mod, tmp_path, raw)
    clock = [0.0]
    clients = []

    class Client(TransfermarktHttpClient):
        spend_retry = True

        def __init__(self, **kwargs):
            super().__init__(**kwargs)
            self.kwargs = kwargs
            self.fetch_calls: list[dict] = []
            self.request_budget = None
            self.closed = False
            clients.append(self)

        def begin_request_scope(self, *, request_attempt_budget):
            self.request_budget = request_attempt_budget

        def fetch(self, url, **kwargs):
            self.fetch_calls.append({"url": url, **kwargs})
            body = "<html><body><main>catalog</main></body></html>"
            ledger = self._traffic_ledger
            ledger.observe_lease(
                "fake-lease", LeaseTrafficSnapshot(up_bytes=10, down_bytes=90)
            )
            ledger.record_attempt(
                entity="competition_registry",
                decoded_bytes=len(body.encode()),
                provider_up_bytes=10,
                provider_down_bytes=90,
                retry=False,
                duration_seconds=0.25,
            )
            if Client.spend_retry:
                # The first portion settles with one cumulative retry spent.
                Client.spend_retry = False
                ledger.record_attempt(
                    entity="competition_registry",
                    decoded_bytes=0,
                    provider_up_bytes=0,
                    provider_down_bytes=0,
                    retry=True,
                    duration_seconds=0.25,
                )
            return FetchOutcome(
                status=FetchStatus.OK,
                value=body,
                status_code=200,
                attempts=2,
                label="competition_registry",
                decoded_body_bytes=len(body.encode()),
                provider_metered_bytes=100,
                payload_hash=stable_payload_hash(body),
            )

        def close(self):
            self.closed = True

    def first(**kw):
        kw["fetch"]("https://www.transfermarkt.com/wettbewerbe/europa")
        kw["checkpoint"]["finished-first-page"] = {"proof": "fixture"}
        clock[0] = 1140
        kw["fetch"]("https://www.transfermarkt.com/second")
        pytest.fail("deadline must yield before second fetch")

    common = dict(
        execution_argv=(str(SCRIPT), *raw),
        previous_reader=lambda _: None,
        lease_provider_factory=lambda _: object(),
        http_client_factory=Client,
        utcnow=lambda: NOW,
        monotonic=lambda: clock[0],
        writer_factory=lambda: pytest.fail("dry run must not write"),
    )
    paused = mod.execute(args, discovery_fn=first, **common)
    assert paused.manifest["status"] == "paused"
    assert paused.manifest["traffic"]["requests"] == 2
    assert paused.manifest["traffic"]["retries"] == 1
    assert paused.manifest["traffic"]["provider_metered_bytes"] == 100

    clock[0] = 4000
    args.run_id = "next-calendar-run"
    args.cycle_id = "next-calendar-cycle"
    args.deadline_at = (NOW + timedelta(hours=4, minutes=55)).isoformat()
    common["utcnow"] = lambda: NOW + timedelta(hours=4)

    def second(**kw):
        assert kw["checkpoint"]["finished-first-page"] == {"proof": "fixture"}
        replay = kw["fetch"]("https://www.transfermarkt.com/wettbewerbe/europa")
        assert replay.status is FetchStatus.OK
        assert clients[1].fetch_calls == []
        cumulative = kw["traffic_ledger"].snapshot()
        assert cumulative["requests"] == 2
        assert cumulative["retries"] == 1
        return (_page(),)

    complete = mod.execute(args, discovery_fn=second, **common)
    assert complete.manifest["status"] == "success"
    assert complete.manifest["traffic"]["requests"] == 2
    assert complete.manifest["traffic"]["retries"] == 1
    assert complete.manifest["traffic"]["provider_metered_bytes"] == 100
    # One retry is already consumed, yet the client contract requires the
    # total shared limit; per-fetch max_attempts enforces the remainder.
    assert clients[1].kwargs["retry_budget"] == args.retry_limit
    assert (
        clients[1].kwargs["retry_budget"]
        == clients[1]._traffic_ledger.retry_limit
    )
    assert clients[1].request_budget == args.request_limit - 2


def test_resumed_portion_rejects_exhausted_cumulative_retries(
    tmp_path, monkeypatch
):
    mod = _load()
    monkeypatch.setenv(mod.STANDING_POLICY_ENV_GATE, "true")
    raw, _ = _standing_args(mod, tmp_path, dry_run=True)
    args = _portion_args(mod, tmp_path, raw)
    clock = [0.0]

    class Client(_FakeClient):
        def fetch(self, url, **kwargs):
            self.fetch_calls.append({"url": url, **kwargs})
            body = "<html><body><main>catalog</main></body></html>"
            self.ledger.observe_lease(
                "fake-lease", LeaseTrafficSnapshot(up_bytes=10, down_bytes=90)
            )
            for attempt in range(4):
                # Settled evidence over-spent the shared retry budget.
                self.ledger.record_attempt(
                    entity="competition_registry",
                    decoded_bytes=len(body.encode()) if attempt == 0 else 0,
                    provider_up_bytes=10 if attempt == 0 else 0,
                    provider_down_bytes=90 if attempt == 0 else 0,
                    retry=attempt > 0,
                    duration_seconds=0.25,
                )
            return FetchOutcome(
                status=FetchStatus.OK,
                value=body,
                status_code=200,
                attempts=4,
                label="competition_registry",
                decoded_body_bytes=len(body.encode()),
                provider_metered_bytes=100,
                payload_hash=stable_payload_hash(body),
            )

    def first(**kw):
        kw["fetch"]("https://www.transfermarkt.com/wettbewerbe/europa")
        clock[0] = 1140
        kw["fetch"]("https://www.transfermarkt.com/second")
        pytest.fail("deadline must yield before second fetch")

    common = dict(
        execution_argv=(str(SCRIPT), *raw),
        previous_reader=lambda _: None,
        lease_provider_factory=lambda _: object(),
        utcnow=lambda: NOW,
        monotonic=lambda: clock[0],
        writer_factory=lambda: pytest.fail("dry run must not write"),
    )
    paused = mod.execute(args, discovery_fn=first, http_client_factory=Client, **common)
    assert paused.manifest["status"] == "paused"
    assert paused.manifest["traffic"]["retries"] == 3

    clock[0] = 4000
    args.run_id = "next-calendar-run"
    args.cycle_id = "next-calendar-cycle"
    args.deadline_at = (NOW + timedelta(hours=4, minutes=55)).isoformat()
    common["utcnow"] = lambda: NOW + timedelta(hours=4)
    with pytest.raises(
        mod.DiscoveryRunnerError,
        match="budget exhausted",
    ) as caught:
        mod.execute(
            args,
            discovery_fn=first,
            http_client_factory=lambda **kw: pytest.fail(
                "exhausted retries must fail before client setup"
            ),
            **common,
        )
    # No budget renewal: the cohort settles terminal 'exhausted' instead of
    # resetting its caps, and the terminal evidence carries the restored
    # cumulative traffic rather than zeros.
    from dags.utils.transfermarkt_discovery_continuation import read_job

    saved = read_job(Path(args.job_path))
    assert saved["status"] == "exhausted"
    assert saved["traffic"]["retries"] == 3
    assert "no renewal" in str(caught.value)
    failure = caught.value.manifest
    assert failure["status"] == "failed"
    assert failure["traffic"]["retries"] == 3


def test_client_setup_failure_keeps_settled_cohort_resumable(
    tmp_path, monkeypatch
):
    mod = _load()
    monkeypatch.setenv(mod.STANDING_POLICY_ENV_GATE, "true")
    raw, _ = _standing_args(mod, tmp_path, dry_run=True)
    args = _portion_args(mod, tmp_path, raw)
    clock = [0.0]
    _FakeClient.instances.clear()

    def first(**kw):
        kw["fetch"]("https://www.transfermarkt.com/wettbewerbe/europa")
        kw["checkpoint"]["finished-first-page"] = {"proof": "fixture"}
        clock[0] = 1140
        kw["fetch"]("https://www.transfermarkt.com/second")
        pytest.fail("deadline must yield before second fetch")

    def second(**kw):
        assert kw["checkpoint"]["finished-first-page"] == {"proof": "fixture"}
        replay = kw["fetch"]("https://www.transfermarkt.com/wettbewerbe/europa")
        assert replay.status is FetchStatus.OK
        return (_page(),)

    common = dict(
        execution_argv=(str(SCRIPT), *raw),
        previous_reader=lambda _: None,
        lease_provider_factory=lambda _: object(),
        utcnow=lambda: NOW,
        monotonic=lambda: clock[0],
        writer_factory=lambda: pytest.fail("dry run must not write"),
    )
    paused = mod.execute(
        args, discovery_fn=first, http_client_factory=_FakeClient, **common
    )
    assert paused.manifest["status"] == "paused"
    assert paused.manifest["traffic"]["requests"] == 1

    clock[0] = 4000
    args.run_id = "next-calendar-run"
    args.cycle_id = "next-calendar-cycle"
    args.deadline_at = (NOW + timedelta(hours=4, minutes=55)).isoformat()
    common["utcnow"] = lambda: NOW + timedelta(hours=4)

    def broken_factory(**kwargs):
        raise RuntimeError("client setup boom")

    with pytest.raises(RuntimeError, match="client setup boom") as caught:
        mod.execute(
            args, discovery_fn=second, http_client_factory=broken_factory, **common
        )
    from dags.utils.transfermarkt_discovery_continuation import read_job

    # The setup failure happened before any paid work: the cohort keeps its
    # settled state instead of being stranded in 'running'.
    assert read_job(Path(args.job_path))["status"] == "paused"
    # Restored cumulative traffic is consumed budget; terminal evidence must
    # not read zeros.
    failure = caught.value.manifest
    assert failure["status"] == "failed"
    assert failure["traffic"]["requests"] == 1
    assert failure["traffic"]["provider_metered_bytes"] == 100

    # Safe subsequent resumption of the same settled cohort and checkpoint.
    args.run_id = "third-calendar-run"
    args.cycle_id = "third-calendar-cycle"
    complete = mod.execute(
        args, discovery_fn=second, http_client_factory=_FakeClient, **common
    )
    assert complete.manifest["status"] == "success"
    assert complete.manifest["traffic"]["requests"] == 1
    assert complete.manifest["traffic"]["provider_metered_bytes"] == 100


def test_request_scope_failure_keeps_settled_cohort_resumable(
    tmp_path, monkeypatch
):
    mod = _load()
    monkeypatch.setenv(mod.STANDING_POLICY_ENV_GATE, "true")
    raw, _ = _standing_args(mod, tmp_path, dry_run=True)
    args = _portion_args(mod, tmp_path, raw)
    clock = [0.0]

    class Client(_FakeClient):
        refuse_scope = False

        def begin_request_scope(self, *, request_attempt_budget):
            if Client.refuse_scope:
                raise RuntimeError("request scope admission refused")
            super().begin_request_scope(
                request_attempt_budget=request_attempt_budget
            )

    def first(**kw):
        kw["fetch"]("https://www.transfermarkt.com/wettbewerbe/europa")
        kw["checkpoint"]["finished-first-page"] = {"proof": "fixture"}
        clock[0] = 1140
        kw["fetch"]("https://www.transfermarkt.com/second")
        pytest.fail("deadline must yield before second fetch")

    def second(**kw):
        assert kw["checkpoint"]["finished-first-page"] == {"proof": "fixture"}
        replay = kw["fetch"]("https://www.transfermarkt.com/wettbewerbe/europa")
        assert replay.status is FetchStatus.OK
        return (_page(),)

    common = dict(
        execution_argv=(str(SCRIPT), *raw),
        previous_reader=lambda _: None,
        lease_provider_factory=lambda _: object(),
        http_client_factory=Client,
        utcnow=lambda: NOW,
        monotonic=lambda: clock[0],
        writer_factory=lambda: pytest.fail("dry run must not write"),
    )
    paused = mod.execute(args, discovery_fn=first, **common)
    assert paused.manifest["status"] == "paused"

    clock[0] = 4000
    args.run_id = "next-calendar-run"
    args.cycle_id = "next-calendar-cycle"
    args.deadline_at = (NOW + timedelta(hours=4, minutes=55)).isoformat()
    common["utcnow"] = lambda: NOW + timedelta(hours=4)
    # Scope admission is the last setup step: failing there must not claim
    # the slot, so the settled cohort stays resumable instead of being
    # stranded in 'running'.
    Client.refuse_scope = True
    with pytest.raises(RuntimeError, match="request scope admission refused"):
        mod.execute(args, discovery_fn=second, **common)
    from dags.utils.transfermarkt_discovery_continuation import read_job

    assert read_job(Path(args.job_path))["status"] == "paused"

    args.run_id = "third-calendar-run"
    args.cycle_id = "third-calendar-cycle"
    Client.refuse_scope = False
    complete = mod.execute(args, discovery_fn=second, **common)
    assert complete.manifest["status"] == "success"
