"""Unit tests for the source-native FotMob runner."""

from __future__ import annotations

import importlib
import json
import sys
import time
from contextlib import contextmanager, nullcontext
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from scrapers.fotmob.repository import MemoryFotMobRepository


@pytest.mark.parametrize("recovered", [True, False])
def test_catalog_exit_republishes_pending_pause_without_another_fetch(monkeypatch, recovered):
    import psycopg2
    from dags.scripts import run_fotmob_scraper as mod
    from scrapers.fotmob.shared_rate_limiter import CompositeRateLimiter, RefundableRateLimiter
    from tests.unit.scrapers.test_fotmob_shared_rate_limiter import _limiter
    from tests.unit.scrapers.test_fotmob_transport import FakeResponse, _transport
    from tests.unit.scrapers.test_fotmob_service import _service

    shared, connection = _limiter(rows=[(3.0,)] * 4)
    original_pause = shared.pause
    calls = []

    def interrupted_pause(until, reason):
        calls.append((until, reason))
        if len(calls) == 1 or not recovered:
            raise psycopg2.OperationalError("metadb unavailable")
        original_pause(until, reason)

    monkeypatch.setattr(shared, "pause", interrupted_pause)
    first, session = _transport([FakeResponse(429, headers={"Retry-After": "7200"})])
    first.rate_limiter = CompositeRateLimiter(
        RefundableRateLimiter(max_requests=60, window_seconds=60, burst_size=4), shared,
    )
    service, _, repository = _service({})
    service.transport = first
    repository.ensure_current_views = MagicMock(return_value=[])
    args = mod._argument_parser().parse_args(["--mode", "discover"])

    rc, report = _run_native_admitted(mod, args, service=service)

    assert rc == 1
    assert len(session.calls) == 1
    assert len(calls) == 2
    assert calls[0] == calls[1]
    if not recovered:
        assert any("pause flush" in error for error in report["errors"])
        assert first._pause_pending
        return
    until = first.blocked_until
    assert connection.pause == (until, "retry_after")
    assert not first._pause_pending
    second, second_session = _transport([FakeResponse(200, b'{}')])
    second.rate_limiter = CompositeRateLimiter(
        RefundableRateLimiter(max_requests=60, window_seconds=60, burst_size=4),
        type(shared)("ignored", connection=connection),
    )
    result = second.fetch_json("allLeagues")
    assert result.stop_reason == "retry_after"
    assert result.blocked_until == until
    assert second_session.calls == []


def _transfer_cli():
    return [
        "--mode",
        "transfers",
        "--catalog-contract",
        "fotmob-catalog-v1",
        "--entities",
        "transfers",
        "--max-requests",
        "6000",
        "--max-direct-mib",
        "512",
        "--requests-per-minute",
        "60",
        "--deadline",
        "2026-10-10T02:00:00Z",
    ]


@pytest.fixture
def transfer_runner(monkeypatch, tmp_path):
    from dags.scripts import run_fotmob_scraper as mod
    import scrapers.fotmob.service as service_module
    import scrapers.fotmob.repository as repository_module

    instant = datetime(2026, 10, 10, 0, 30)

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return instant.replace(tzinfo=timezone.utc) if tz else instant

    monkeypatch.setattr(mod, "datetime", Clock)
    monkeypatch.setattr(service_module, "utc_now", lambda: instant)
    monkeypatch.setattr(repository_module, "utc_now", lambda: instant)
    monkeypatch.setenv(
        "FOTMOB_TRANSFER_STATE_PATH", str(tmp_path / "transfers.sqlite3")
    )
    parser = mod._argument_parser()
    args = parser.parse_args(_transfer_cli())
    mod._validate_args(parser, args)
    return mod, args, instant


def _transfer_service(ids=(47,)):
    from scrapers.fotmob.transport import canonicalize_target
    from tests.unit.scrapers.test_fotmob_service import _league_payload, _service

    responses = {
        canonicalize_target("allLeagues").canonical_url: {
            "countries": [
                {"leagues": [{"id": value, "name": f"League {value}"} for value in ids]}
            ]
        }
    }
    for value in ids:
        profile = _league_payload()
        profile["details"]["id"] = value
        profile["details"]["name"] = f"League {value}"
        responses[canonicalize_target("leagues", {"id": value}).canonical_url] = profile
        responses[
            canonicalize_target(
                "transfers", {"leagueIds": str(value), "page": 1, "last": "1year"}
            ).canonical_url
        ] = {
            "hits": 0,
            "page": 1,
            "transfers": [],
        }
    return _service(responses)


def test_transfer_only_collects_catalog_profiles_and_transfers(transfer_runner):
    from scrapers.fotmob.transfer_contract import validate_transfer_report
    from scripts.fotmob_catalog_acceptance import validate_report

    mod, args, instant = transfer_runner
    service, transport, repository = _transfer_service()
    rc, report = _run_native_admitted(mod, args, service=service)
    assert rc == 0, report["errors"]
    assert report["complete"]
    assert report["family_summary"]["status"] == "green"
    assert report["selection"]["completed_transfer_competition_ids"] == [47]
    assert report["selection"]["planned_scopes"] == []
    assert report["selection"]["catalog_contract"]["entities"] == ["transfers"]
    assert {commit.target_type for commit in repository.commits} <= {
        "all_leagues",
        "competition_profile",
        "transfers_page",
        "competition_completion",
    }
    assert len(transport.calls) == 3
    assert validate_transfer_report(report) == []
    accepted = validate_report(
        report, now=instant.replace(tzinfo=timezone.utc), require_full_completion=False
    )
    assert accepted.ok, accepted.as_dict()


def test_transfer_retry_skips_today_and_keeps_own_consumed_budget(transfer_runner):
    mod, args, instant = transfer_runner
    service, transport, repository = _transfer_service()
    _, first = _run_native_admitted(mod, args, service=service)
    _, second = _run_native_admitted(mod, args, service=service)
    transfers = [url for url, _ in transport.calls if "/transfers?" in url]
    assert len(transfers) == 1
    assert second["selection"]["completed_transfer_competition_ids"] == [47]
    assert second["daily_budget"]["requests"] == len(transport.calls)
    assert second["budget"]["max_requests"] == 6000 - first["daily_budget"]["requests"]


def test_transfer_page_bound_is_partial_and_retry_finishes_from_checkpoint(
    transfer_runner,
):
    from scrapers.fotmob.transfer_contract import validate_transfer_report
    from scripts.fotmob_catalog_acceptance import validate_report
    from tests.unit.scrapers.test_fotmob_service import _daily_transfer_pages

    mod, args, instant = transfer_runner
    service, transport, _ = _transfer_service()
    pages, responses = _daily_transfer_pages()
    transport.responses.update(responses)
    args.transfer_max_pages = 2
    rc, first = _run_native_admitted(mod, args, service=service)
    assert rc == 0, first["errors"]
    assert first["status"] == "partial_success"
    assert not first["complete"]
    assert first["selection"]["completed_transfer_competition_ids"] == []
    assert validate_transfer_report(first) == []
    verdict = validate_report(
        first, now=instant.replace(tzinfo=timezone.utc), require_full_completion=False
    )
    assert verdict.ok, verdict.as_dict()
    args.transfer_max_pages = 1
    rc, second = _run_native_admitted(mod, args, service=service)
    assert rc == 0, second["errors"]
    assert second["complete"]
    assert second["daily_budget"]["requests"] == 7
    assert validate_transfer_report(second) == []
    transfer_calls = [
        (url, replay) for url, replay in transport.calls if "/transfers?" in url
    ]
    assert transfer_calls == [
        (pages[1], False),
        (pages[2], False),
        (pages[1], True),
        (pages[2], True),
        (pages[3], False),
    ]


def test_transfer_missing_hits_remains_hard_failure_at_page_bound(transfer_runner):
    from tests.unit.scrapers.test_fotmob_service import _daily_transfer_pages

    mod, args, instant = transfer_runner
    service, transport, _ = _transfer_service()
    pages, responses = _daily_transfer_pages()
    responses[pages[1]].pop("hits")
    transport.responses.update(responses)
    args.transfer_max_pages = 1
    rc, report = _run_native_admitted(mod, args, service=service)
    assert rc == 1
    assert report["status"] != "partial_success"
    assert not report["complete"]


@pytest.mark.parametrize(
    "outcome, stale",
    [("stale_replay", True), ("stale_replay", False), ("success", True)],
)
def test_transfer_stale_network_fallback_cannot_refresh_completion(
    transfer_runner, outcome, stale
):
    from scrapers.fotmob.transport import FetchOutcome, canonicalize_target

    mod, args, instant = transfer_runner
    service, transport, repository = _transfer_service()
    url = canonicalize_target(
        "transfers", {"leagueIds": "47", "page": 1, "last": "1year"}
    ).canonical_url
    cached = transport.fetch_json(url)
    transport.calls.clear()
    transport._results.clear()
    transport.responses[url] = replace(
        cached,
        outcome=FetchOutcome(outcome),
        http_status=503,
        stale=stale,
        cache_hit=True,
        fetched_at="2026-10-01T00:00:00Z",
        error="HTTP503",
    )
    rc, report = _run_native_admitted(mod, args, service=service)
    assert rc == 1
    assert not report["complete"]
    assert report["family_summary"]["status"] == "red"
    assert report["selection"]["completed_transfer_competition_ids"] == []
    assert not any(
        commit.target_type == "competition_completion" for commit in repository.commits
    )


@pytest.mark.parametrize("stale_page", [1, 2])
def test_transfer_stale_checkpoint_requires_fresh_network_validation(
    transfer_runner, stale_page
):
    from tests.unit.scrapers.test_fotmob_service import _daily_transfer_pages

    mod, args, instant = transfer_runner
    service, transport, repository = _transfer_service()
    pages, responses = _daily_transfer_pages()
    transport.responses.update(responses)
    cutoff = instant.replace(hour=0, minute=0, second=0, microsecond=0)
    assert not service.sync_transfers(
        47, max_pages=2, recent_only=True, resume_since=cutoff
    ).ok
    repository.commits = [
        replace(commit, stale=True)
        if commit.target_type == "transfers_page"
        and commit.entity_id == f"1year:{stale_page}"
        else commit
        for commit in repository.commits
    ]
    transport.calls.clear()
    args.transfer_max_pages = 1
    rc, report = _run_native_admitted(mod, args, service=service)
    assert rc == 0, report["errors"]
    assert not report["complete"]
    assert report["family_summary"]["status"] == "red"
    assert report["selection"]["completed_transfer_competition_ids"] == []
    assert (pages[stale_page], False) in transport.calls
    assert (pages[stale_page], True) not in transport.calls
    # The newly network-validated checkpoint is safe to replay on the retry.
    rc, completed = _run_native_admitted(mod, args, service=service)
    assert rc == 0, completed["errors"]
    assert completed["complete"]
    assert completed["family_summary"]["status"] == "green"


def test_transfer_deadline_inside_page_is_soft_deferral(transfer_runner, monkeypatch):
    mod, args, instant = transfer_runner
    service, transport, _ = _transfer_service()
    real_fetch = service._fetch

    def fetch(endpoint, params=None, **kwargs):
        if "/transfers?" in endpoint:
            raise RuntimeError("FotMob ingestion deadline reached")
        return real_fetch(endpoint, params, **kwargs)

    monkeypatch.setattr(service, "_fetch", fetch)
    rc, report = _run_native_admitted(mod, args, service=service)
    assert rc == 0, report["errors"]
    assert report["status"] == "partial_success"
    assert not report["complete"]
    assert report["selection"]["deferrals"][0]["kind"] == "deadline"


def test_transfer_oldest_first(transfer_runner):
    from scrapers.fotmob.transfers import TransferState

    mod, args, instant = transfer_runner
    state = TransferState()
    state.record_catalog([47, 48, 49], instant, complete=True)
    state.record_completion(47, instant - timedelta(days=1))
    state.record_completion(48, instant - timedelta(days=3))
    service, transport, _ = _transfer_service((47, 48, 49))
    rc, report = _run_native_admitted(mod, args, service=service)
    assert rc == 0, report["errors"]
    assert [
        op["metadata"]["competition_id"]
        for op in report["operations"]
        if op["entity"] == "transfer_events"
    ] == [49, 48, 47]


def test_transfer_flush_failure_does_not_mark_empty_stream_complete(transfer_runner):
    from scrapers.fotmob.transfers import read_transfer_status

    mod, args, instant = transfer_runner
    service, _, repository = _transfer_service()
    repository.flush = MagicMock(side_effect=RuntimeError("flush failed"))
    rc, report = _run_native_admitted(mod, args, service=service)
    assert rc == 1
    assert not report["complete"]
    assert report["selection"]["completed_transfer_competition_ids"] == []
    assert not read_transfer_status(instant)["daily_complete"]


def test_transfer_profile_failure_cannot_shrink_into_complete(transfer_runner):
    mod, args, instant = transfer_runner
    service, transport, repository = _transfer_service((47, 48))
    service.discover_catalog()
    from scrapers.fotmob.transport import canonicalize_target

    transport.responses[canonicalize_target("leagues", {"id": 48}).canonical_url] = {}
    rc, report = _run_native_admitted(mod, args, service=service)
    assert rc == 1
    assert not report["transfer_status"]["daily_complete"]
    assert report["family_summary"]["status"] == "red"
    assert not any("/transfers?" in url for url, _ in transport.calls)


def test_transfer_run_outside_window_does_no_network(transfer_runner):
    mod, args, instant = transfer_runner
    service, transport, _ = _transfer_service()
    args.deadline_at += timedelta(days=1)
    with pytest.raises(ValueError, match="00:00"):
        _run_native_admitted(mod, args, service=service)
    assert transport.calls == []


@pytest.mark.parametrize(
    "extra",
    [
        ["--entities", "season,transfers"],
        ["--max-requests", "6001"],
        ["--catalog-contract", ""],
        ["--deadline", "2026-10-10T03:00:00Z"],
        ["--season-limit", "1"],
        ["--scope", "47=2025/2026"],
    ],
)
def test_transfer_admission_rejects_widened_or_wrong_profile(extra):
    from dags.scripts import run_fotmob_scraper as mod

    parser = mod._argument_parser()
    args = parser.parse_args(_transfer_cli() + extra)
    with pytest.raises(SystemExit):
        mod._validate_args(parser, args)


PUBLICATION_SHA = "a" * 40


def _publication_cli(monkeypatch):
    from utils import fotmob_publication as publication

    monkeypatch.setenv(publication.FOTMOB_RUNTIME_FINGERPRINT_ENV, PUBLICATION_SHA)
    binding = publication.make_publication_binding(
        owner="isolated",
        data_interval_start="2026-07-20T14:00:00+00:00",
        data_interval_end="2026-07-21T14:00:00+00:00",
        fingerprint=PUBLICATION_SHA,
    )
    generation_id = publication.make_generation_id(binding)
    arguments = ["--publication-generation-id", generation_id]
    for field, option in (
        ("schema", "--publication-schema"),
        ("source", "--publication-source"),
        ("owner", "--publication-owner"),
        ("data_interval_start", "--publication-data-interval-start"),
        ("data_interval_end", "--publication-data-interval-end"),
        ("runtime_fingerprint", "--publication-runtime-fingerprint"),
    ):
        arguments.extend((option, binding[field]))
    return arguments, {"generation_id": generation_id, "binding": binding}


def _daily_cli(monkeypatch):
    """Point the exact container contract at the same repo bytes in host tests."""

    from utils import fotmob_publication as publication

    scope_file = (
        Path(__file__).resolve().parents[3]
        / "configs"
        / "fotmob"
        / "issue-930-scopes.txt"
    )
    monkeypatch.setattr(
        publication,
        "FOTMOB_DAILY_SCOPE_FILE",
        str(scope_file),
    )
    return [
        "--daily-contract",
        publication.FOTMOB_DAILY_CONTRACT_SCHEMA,
        "--competition-scope-file",
        str(scope_file),
        "--competition-scope-sha256",
        publication.FOTMOB_DAILY_SCOPE_SHA256,
        "--competition-ids-sha256",
        publication.FOTMOB_DAILY_COMPETITION_IDS_SHA256,
        "--entities",
        ",".join(publication.FOTMOB_DAILY_ENTITIES),
        "--max-requests",
        str(publication.FOTMOB_DAILY_MAX_REQUESTS),
        "--max-direct-mib",
        str(publication.FOTMOB_DAILY_MAX_DIRECT_MIB),
        "--requests-per-minute",
        str(publication.FOTMOB_DAILY_REQUESTS_PER_MINUTE),
    ]


def _source_refresh_cli():
    from scrapers.fotmob.source_refresh import (
        PLAYER_SOURCE_REFRESH_MAX_DIRECT_MIB,
        PLAYER_SOURCE_REFRESH_MAX_REQUESTS,
        PLAYER_SOURCE_REFRESH_PROFILE,
        PLAYER_SOURCE_REFRESH_SHA256,
    )

    return [
        "--source-refresh-profile",
        PLAYER_SOURCE_REFRESH_PROFILE,
        "--source-refresh-targets-sha256",
        PLAYER_SOURCE_REFRESH_SHA256,
        "--entities",
        "players",
        "--max-requests",
        str(PLAYER_SOURCE_REFRESH_MAX_REQUESTS),
        "--max-direct-mib",
        str(PLAYER_SOURCE_REFRESH_MAX_DIRECT_MIB),
    ]


def _player_collector_cli():
    from scrapers.fotmob.player_collector import (
        PLAYER_COLLECTOR_MAX_DIRECT_MIB,
        PLAYER_COLLECTOR_MAX_REQUESTS,
        PLAYER_COLLECTOR_PLAYER_LIMIT,
        PLAYER_COLLECTOR_REQUESTS_PER_MINUTE,
    )

    return [
        "--entities",
        "players",
        "--max-requests",
        str(PLAYER_COLLECTOR_MAX_REQUESTS),
        "--max-direct-mib",
        str(PLAYER_COLLECTOR_MAX_DIRECT_MIB),
        "--player-limit",
        str(PLAYER_COLLECTOR_PLAYER_LIMIT),
        "--requests-per-minute",
        str(PLAYER_COLLECTOR_REQUESTS_PER_MINUTE),
    ]


def _run_native_admitted(mod, args, **kwargs):
    """Exercise native planning under an explicit test-only active identity."""

    generation_id = "11111111-1111-4111-8111-111111111111"
    assert mod._ACTIVE_PUBLICATION_GENERATION is None
    args.publication_generation_id = generation_id
    mod._ACTIVE_PUBLICATION_GENERATION = generation_id
    try:
        return mod._run_native(args, **kwargs)
    finally:
        mod._ACTIVE_PUBLICATION_GENERATION = None


@pytest.fixture(autouse=True)
def _writer_lock_disabled(monkeypatch):
    """У юнит-тестов нет Postgres, а замок писателя (B7) молча не обходится.

    Поэтому в сьюте он выключается явно — ровно тем же выключателем, что и в
    офлайн-реплее. Тесты самого замка ставят переменную сами.
    """

    from dags.scripts.run_fotmob_scraper import WRITER_LOCK_ENV

    monkeypatch.setenv(WRITER_LOCK_ENV, "0")


class TestFotmobNativeRunner:
    """Source-native mode is explicit and preserves exact source identities."""

    @staticmethod
    def _module():
        sys.modules.pop("dags.scripts.run_fotmob_scraper", None)
        return importlib.import_module("dags.scripts.run_fotmob_scraper")

    @pytest.mark.unit
    def test_retired_legacy_scraper_is_not_a_package_export(self):
        import scrapers
        import scrapers.fotmob

        assert "FotMobScraper" not in scrapers.__all__
        assert not hasattr(scrapers.fotmob, "FotMobScraper")

    @pytest.mark.unit
    def test_scope_parser_requires_numeric_id_and_preserves_exact_season(self):
        mod = self._module()

        assert mod._parse_scopes(
            ["47=2025/2026,230=2025 Apertura", "47=2025/2026"]
        ) == (
            (47, "2025/2026"),
            (230, "2025 Apertura"),
        )
        with pytest.raises(ValueError, match="ASCII decimal"):
            mod._parse_scopes(["ENG-Premier League=2025/2026"])
        with pytest.raises(ValueError, match="source season key"):
            mod._parse_scopes(["47="])

    @pytest.mark.unit
    def test_scope_parser_normalizes_only_the_optional_empty_scope_sentinel(self):
        mod = self._module()

        assert mod._parse_scopes([""]) == ()
        with pytest.raises(ValueError, match="empty scope fragment"):
            mod._parse_scopes(["230=2025,"])

    @pytest.mark.unit
    def test_runner_and_daily_evidence_share_ordered_deduplicated_scopes(self):
        mod = self._module()
        # This focused scraper suite does not collect tests/unit/dags, whose
        # conftest normally installs the host-side Airflow API stubs.
        from tests.unit.dags.conftest import _install_airflow_stubs

        _install_airflow_stubs()
        daily = importlib.import_module("dag_ingest_fotmob")
        expected_pairs = ((230, "2025 Apertura"), (47, "2024/2025"))
        expected_tokens = ("230=2025 Apertura", "47=2024/2025")
        raw_groups = ["230=2025 Apertura,47=2024/2025", "230=2025 Apertura"]

        assert mod._parse_scopes(raw_groups) == expected_pairs
        assert daily.validate_scope_tokens(
            [*expected_tokens, expected_tokens[0]]
        ) == expected_tokens
        assert daily._validated_exact_scope_evidence(list(expected_tokens)) == (
            expected_tokens
        )

    @pytest.mark.unit
    def test_max_buffered_rows_defaults_high_and_rejects_non_positive(self):
        # The repository's 20k default flushed every ~4 matches once
        # field-inventory rows piled up, defeating --commit-batch-size (#930).
        mod = self._module()

        parser = mod._argument_parser()
        assert parser.parse_args(["--mode", "daily"]).max_buffered_rows == 100_000
        with pytest.raises(SystemExit):
            mod._validate_args(
                parser,
                parser.parse_args(["--mode", "daily", "--max-buffered-rows", "0"]),
            )
        with pytest.raises(SystemExit):
            mod._validate_args(
                parser,
                parser.parse_args(["--mode", "daily", "--commit-batch-size", "0"]),
            )

    @pytest.mark.unit
    def test_cli_requires_native_mode_and_rejects_removed_legacy_flags(self):
        mod = self._module()
        parser = mod._argument_parser()

        with pytest.raises(SystemExit):
            parser.parse_args([])
        for flag, value in (
            ("--leagues", "ENG-Premier League"),
            ("--season", "2025"),
            ("--force-replace", None),
            ("--full-players", None),
        ):
            argv = ["--mode", "daily", flag]
            if value is not None:
                argv.append(value)
            with pytest.raises(SystemExit):
                parser.parse_args(argv)

    @pytest.mark.unit
    def test_automatic_catalog_profile_never_loads_issue930_scope_file(
        self, monkeypatch
    ):
        mod = self._module()
        parser = mod._argument_parser()
        from utils import fotmob_publication as publication

        monkeypatch.setattr(
            publication,
            "load_fotmob_daily_competition_contract",
            lambda *_args, **_kwargs: pytest.fail("legacy scope file was read"),
        )
        args = parser.parse_args(
            [
                "--mode",
                "refresh",
                "--catalog-contract",
                "fotmob-catalog-v1",
                "--deadline",
                "2026-08-08T12:00:00Z",
            ]
        )

        assert mod._validate_args(parser, args) is None
        assert args.catalog_contract == "fotmob-catalog-v1"
        assert args.deadline_at == datetime(2026, 8, 8, 12)

    @pytest.mark.unit
    def test_automatic_catalog_profile_rejects_legacy_contract_fields(self):
        mod = self._module()
        parser = mod._argument_parser()
        with pytest.raises(SystemExit):
            mod._validate_args(
                parser,
                parser.parse_args(
                    [
                        "--mode",
                        "refresh",
                        "--catalog-contract",
                        "fotmob-catalog-v1",
                        "--daily-contract",
                        "fotmob-daily-v1",
                    ]
                ),
            )

    @pytest.mark.unit
    def test_automatic_catalog_discover_fails_before_service_construction(
        self, monkeypatch
    ):
        from utils import fotmob_publication as publication

        mod = self._module()
        monkeypatch.delenv(
            publication.FOTMOB_DEPLOYMENT_REPORT_PATH_ENV, raising=False
        )
        monkeypatch.delenv(
            publication.FOTMOB_SHARED_DEPLOYMENT_REPORT_PATH_ENV, raising=False
        )
        build_service = MagicMock()
        monkeypatch.setattr(mod, "_build_native_service", build_service)
        monkeypatch.setattr(
            sys,
            "argv",
            [
                "run_fotmob_scraper.py",
                "--mode",
                "discover",
                "--catalog-contract",
                "fotmob-catalog-v1",
            ],
        )

        with pytest.raises(SystemExit):
            mod.main()

        build_service.assert_not_called()

    @pytest.mark.unit
    def test_automatic_runner_emits_classifier_bound_contract_and_attempts(self):
        from scrapers.fotmob.catalog_contract import catalog_contract_from_dict
        from scrapers.fotmob.transport import canonicalize_target
        from tests.unit.scrapers.test_fotmob_service import _league_payload, _service

        mod = self._module()
        responses = {
            canonicalize_target("allLeagues").canonical_url: {
                "countries": [{"leagues": [{"id": 47, "name": "Premier League"}]}]
            },
            canonicalize_target("leagues", {"id": 47}).canonical_url: _league_payload(),
        }
        service, _, _ = _service(responses)
        args = mod._argument_parser().parse_args(
            [
                "--mode",
                "refresh",
                "--catalog-contract",
                "fotmob-catalog-v1",
                "--entities",
                "season",
            ]
        )

        rc, report = _run_native_admitted(mod, args, service=service)

        assert rc == 0, report["errors"]
        selection = report["selection"]
        contract = catalog_contract_from_dict(selection["catalog_contract"])
        assert contract.classifier_version == "fotmob-men-v1"
        assert contract.included_ids == (47,)
        assert contract.scopes == ("47=2025/2026",)
        assert selection["scope_lane"] == "current"
        assert selection["catalog_ids"] == [47]
        assert selection["catalog_decisions"][0]["decision"] == "included"
        assert selection["scope_attempts"][0]["outcome"] == "success"

    @pytest.mark.unit
    def test_automatic_history_contract_accepts_work_after_advancing_a_cycle(self):
        from scripts.fotmob_catalog_acceptance import validate_report
        from scrapers.fotmob.catalog_contract import catalog_contract_from_dict
        from scrapers.fotmob.planner import RunMode, TransportBudget
        from scrapers.fotmob.repository import MemoryFotMobRepository
        from scrapers.fotmob.service import FotMobIngestService
        from scrapers.fotmob.transport import canonicalize_target
        from tests.unit.scrapers.test_fotmob_service import (
            StubTransport,
            _league_payload,
        )

        mod = self._module()
        root = _league_payload()
        root["allAvailableSeasons"] = [
            "2025/2026",
            "2024/2025",
            "2023/2024",
        ]
        responses = {
            canonicalize_target("allLeagues").canonical_url: {
                "countries": [{"leagues": [{"id": 47, "name": "Premier League"}]}]
            },
            canonicalize_target("leagues", {"id": 47}).canonical_url: root,
            canonicalize_target(
                "leagues", {"id": 47, "season": "2024/2025"}
            ).canonical_url: _league_payload("2024/2025"),
            canonicalize_target(
                "leagues", {"id": 47, "season": "2023/2024"}
            ).canonical_url: _league_payload("2023/2024"),
        }
        repository = MemoryFotMobRepository()

        def run(run_id):
            service = FotMobIngestService(
                transport=StubTransport(dict(responses)),
                repository=repository,
                mode=RunMode.BACKFILL,
                budget=TransportBudget(
                    max_requests=100,
                    max_direct_bytes=10_000_000,
                ),
                run_id=run_id,
                max_workers=2,
            )
            args = mod._argument_parser().parse_args(
                [
                    "--mode",
                    "backfill",
                    "--catalog-contract",
                    "fotmob-catalog-v1",
                    "--entities",
                    "season",
                    "--run-id",
                    run_id,
                ]
            )
            return _run_native_admitted(mod, args, service=service)

        first_rc, first_report = run("season-cycle-1")
        second_rc, second_report = run("season-cycle-2")

        assert first_rc == 0, first_report["errors"]
        assert second_rc == 0, second_report["errors"]
        assert first_report["selection"]["planned_scopes"] == ["47=2024/2025"]
        assert second_report["selection"]["planned_scopes"] == ["47=2023/2024"]
        obligation = {"47=2024/2025", "47=2023/2024"}
        for report in (first_report, second_report):
            contract = catalog_contract_from_dict(
                report["selection"]["catalog_contract"]
            )
            assert set(contract.scopes) == obligation
        assert {
            (
                attempt["competition_id"],
                attempt["source_season_key"],
            )
            for attempt in second_report["selection"]["scope_attempts"]
        } == {(47, "2023/2024")}

        accepted = validate_report(
            second_report,
            require_full_completion=False,
        )
        assert accepted.ok, accepted.errors

    @staticmethod
    def _season_work_plan(report):
        """Операция плана сезонов из отчёта — источник чисел очереди."""

        return next(
            operation
            for operation in report["operations"]
            if operation["entity"] == "season_work_plan"
        )

    def _history_lane(
        self,
        mod,
        *,
        historical_seasons=("2024/2025", "2023/2024"),
    ):
        """Полоса истории на одном турнире с тремя сезонами.

        Общая фикстура барьера продвижения: первая волна закрывает
        `47=2024/2025`, вторая ставит `47=2023/2024` на остывание после
        повтора, третья планирует ноль скоупов при непустой очереди — ровно
        состояние 06.09 (`1c53cb66`), которое старый барьер красил по размеру
        плана.
        """

        from scrapers.fotmob.planner import RunMode, TransportBudget
        from scrapers.fotmob.repository import MemoryFotMobRepository
        from scrapers.fotmob.service import FotMobIngestService, OperationResult
        from scrapers.fotmob.transport import canonicalize_target
        from tests.unit.scrapers.test_fotmob_service import (
            StubTransport,
            _league_payload,
        )

        root = _league_payload()
        root["allAvailableSeasons"] = ["2025/2026", *historical_seasons]
        responses = {
            canonicalize_target("allLeagues").canonical_url: {
                "countries": [{"leagues": [{"id": 47, "name": "Premier League"}]}]
            },
            canonicalize_target("leagues", {"id": 47}).canonical_url: root,
        }
        responses.update(
            {
                canonicalize_target(
                    "leagues", {"id": 47, "season": season}
                ).canonical_url: _league_payload(season)
                for season in historical_seasons
            }
        )
        repository = MemoryFotMobRepository()

        def run(run_id, *, retryable=False, deadline_at=None, sync_season=None):
            service = FotMobIngestService(
                transport=StubTransport(dict(responses)),
                repository=repository,
                mode=RunMode.BACKFILL,
                budget=TransportBudget(
                    max_requests=100,
                    max_direct_bytes=10_000_000,
                ),
                run_id=run_id,
                max_workers=2,
            )
            if sync_season is not None:
                service.sync_season = sync_season
            elif retryable:
                service.sync_season = MagicMock(
                    return_value=(
                        OperationResult(
                            "season_bundle",
                            attempted=1,
                            retryable=["HTTP 503 from FotMob"],
                        ),
                        None,
                    )
                )
            args = mod._argument_parser().parse_args(
                [
                    "--mode",
                    "backfill",
                    "--catalog-contract",
                    "fotmob-catalog-v1",
                    "--entities",
                    "season",
                    "--run-id",
                    run_id,
                ]
            )
            args.deadline_at = deadline_at
            return _run_native_admitted(mod, args, service=service)

        return repository, run

    def _age_lane_journal(
        self,
        repository,
        report,
        *,
        hours_ago,
        source_season_key="2024/2025",
        outcome=None,
        reason=None,
        age_completions=True,
    ):
        """Состарить попытку и парное закрытие под подписью волны.

        Карта состояний выбирает САМУЮ СВЕЖУЮ запись скоупа, поэтому «старую»
        попытку нельзя дописать поверх новой — старится сама запись, ровно как
        в манифесте живёт одна строка последнего исхода скоупа.
        """

        from datetime import timezone

        journal = self._season_work_plan(report)["metadata"][
            "journal_plan_signature"
        ]
        aged_at = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(
            hours=hours_ago
        )
        matched = 0
        for commit in repository.commits:
            if (
                commit.target_type != "scope_attempt"
                or commit.entity_id != journal
                or commit.source_season_key != source_season_key
            ):
                continue
            commit.capabilities["last_attempt_at"] = aged_at.isoformat()
            if outcome is not None:
                commit.capabilities["outcome"] = outcome
            if reason is not None:
                commit.capabilities["reason"] = reason
            matched += 1
        assert matched, f"журнал не содержит попытки {source_season_key}"
        if age_completions:
            repository.commits = [
                replace(commit, completed_at=aged_at)
                if commit.target_type == "scope_completion"
                and commit.entity_id == journal
                and commit.source_season_key == source_season_key
                else commit
                for commit in repository.commits
            ]

    @pytest.mark.unit
    def test_confirmed_source_gap_in_review_cooldown_is_not_pending(self):
        """Подтверждённая молодая дыра источника не является долгом E4."""

        from datetime import timezone

        mod = self._module()
        repository, run = self._history_lane(mod)
        first_rc, first_report = run("source-gap-cooldown-1")
        assert first_rc == 0, first_report["errors"]
        self._age_lane_journal(repository, first_report, hours_ago=42)

        _second_rc, second_report = run("source-gap-cooldown-2", retryable=True)
        self._age_lane_journal(
            repository,
            second_report,
            hours_ago=42,
            source_season_key="2023/2024",
        )
        journal = self._season_work_plan(second_report)["metadata"][
            "journal_plan_signature"
        ]
        for observation, hours_ago in ((1, 41), (2, 40)):
            repository.record_scope_attempt(
                run_id=f"source-gap-confirmation-{observation}",
                competition_id=47,
                source_season_key="2023/2024",
                plan_signature=journal,
                outcome="source_gap",
                reason="source-advertised finished match payloads absent",
                last_attempt_at=datetime.now(timezone.utc).replace(tzinfo=None)
                - timedelta(hours=hours_ago),
                attempt_identities=("source-observation-a", "source-observation-b"),
            )

        rc, report = run("source-gap-cooldown-3")

        assert report["selection"]["planned_scopes"] == []
        assert rc == 0, (mod._wave_metrics_line(report, rc), report["errors"])
        work_plan = self._season_work_plan(report)
        assert work_plan["metadata"]["pending_candidate_scopes"] == 0
        assert work_plan["metadata"]["cooling_source_gap_scopes"] == ["47=2023/2024"]

    @pytest.mark.unit
    def test_fresh_completion_without_fresh_attempt_resets_lane_idle(self):
        """Crash после completion, но до attempt не создаёт ложный E4 red."""

        mod = self._module()
        repository, run = self._history_lane(mod)
        first_rc, first_report = run("completion-activity-1")
        assert first_rc == 0, first_report["errors"]
        _second_rc, second_report = run("completion-activity-2", retryable=True)
        self._age_lane_journal(
            repository,
            second_report,
            hours_ago=40,
            age_completions=False,
        )

        rc, report = run("completion-activity-3")

        assert report["selection"]["planned_scopes"] == []
        assert rc == 0, (mod._wave_metrics_line(report, rc), report["errors"])
        work_plan = self._season_work_plan(report)
        assert work_plan["errors"] == []
        assert work_plan["metadata"]["lane_idle_hours"] == 0

    @pytest.mark.unit
    def test_automatic_backfill_empty_plan_stays_green_while_the_lane_progresses(self):
        """Пустой план истории при живой полосе — ЗЕЛЁНАЯ волна (#1255).

        Старый барьер красил по размеру плана и потому красил штатное
        остывание: единственный кандидат новейшего цикла ждёт повтора, план
        пуст, а полоса закрыла скоуп три часа назад. Волна 1c53cb66 06.09.
        """

        mod = self._module()
        repository, run = self._history_lane(mod)

        first_rc, first_report = run("stalled-cycle-1")
        assert first_rc == 0, first_report["errors"]
        assert first_report["selection"]["planned_scopes"] == ["47=2024/2025"]
        # Волна, закрывшая скоуп прямо сейчас, рапортует нулевой простой, а не
        # часы «до себя»; доказанный ноль кандидатов печатается как 0, не n/a.
        first_metrics = mod._wave_metrics_line(first_report, first_rc)
        assert "lane_idle_h=0" in first_metrics
        assert "gap_candidate=0" in first_metrics

        second_rc, second_report = run("stalled-cycle-2", retryable=True)
        assert second_rc == 1
        assert second_report["selection"]["planned_scopes"] == ["47=2023/2024"]

        assert timedelta(hours=3) < mod.LANE_STALL_AFTER
        self._age_lane_journal(repository, second_report, hours_ago=3)
        third_rc, third_report = run("stalled-cycle-3")

        assert third_report["selection"]["planned_scopes"] == []
        assert third_rc == 0, third_report["errors"]
        assert third_report["status"] == "success"
        work_plan = self._season_work_plan(third_report)
        assert work_plan["metadata"]["pending_candidate_scopes"] == 1
        assert work_plan["errors"] == []
        assert "lane_idle_h=3" in mod._wave_metrics_line(third_report, third_rc)

    @pytest.mark.unit
    def test_automatic_backfill_turns_red_when_the_lane_closed_nothing_for_days(self):
        """Полоса без единого закрытия дольше порога — КРАСНАЯ волна (#1227).

        Именно это шесть суток 26.08–01.09 притворялось здоровым: план пуст,
        попыток в ране нет, очередь обязательства не пуста, и никакой другой
        барьер такую волну не красит.
        """

        mod = self._module()
        repository, run = self._history_lane(mod)

        run("stalled-cycle-1")
        _second_rc, second_report = run("stalled-cycle-2", retryable=True)
        # Возраст считается ОТ порога, а не числом: смена LANE_STALL_AFTER не
        # должна оставлять тест зелёным на старой константе (урок 100).
        stalled_hours = int(mod.LANE_STALL_AFTER.total_seconds() // 3600) + 4
        self._age_lane_journal(repository, second_report, hours_ago=stalled_hours)

        third_rc, third_report = run("stalled-cycle-3")

        assert third_report["selection"]["planned_scopes"] == []
        assert third_rc == 1
        assert third_report["status"] != "success"
        assert third_report["complete"] is False
        work_plan = self._season_work_plan(third_report)
        assert work_plan["metadata"]["pending_candidate_scopes"] == 1
        stall = [
            error
            for error in work_plan["errors"]
            if error.startswith("no_progress:")
        ]
        assert stall, work_plan["errors"]
        assert f"{stalled_hours}h" in stall[0]
        assert f"lane_idle_h={stalled_hours}" in mod._wave_metrics_line(
            third_report, third_rc
        )

    @pytest.mark.unit
    def test_planned_scope_without_a_closure_stays_red_on_a_stalled_lane(self):
        """Красное решает продвижение полосы, а не пустота плана.

        Волна ЗАПЛАНИРОВАЛА скоуп, отдала его штатной дедлайн-отсрочке и не
        закрыла ничего, пока полоса стоит дольше порога. Старый барьер
        требовал `planned=0` и такую волну пропускал зелёной; тест закрепляет,
        что возврат этого ограничения красноту не выключит.
        """

        from datetime import timezone

        mod = self._module()
        repository, run = self._history_lane(mod)

        first_rc, first_report = run("planned-stall-1")
        assert first_rc == 0, first_report["errors"]
        stalled_hours = int(mod.LANE_STALL_AFTER.total_seconds() // 3600) + 4
        self._age_lane_journal(repository, first_report, hours_ago=stalled_hours)

        second_rc, second_report = run(
            "planned-stall-2",
            deadline_at=datetime.now(timezone.utc).replace(tzinfo=None)
            - timedelta(seconds=1),
        )

        assert second_report["selection"]["planned_scope_count"] == 1
        assert second_report["selection"]["scope_outcome_counts"] == {"deferred": 1}
        assert second_rc == 1
        assert second_report["status"] == "incomplete"
        stall = [
            error
            for error in self._season_work_plan(second_report)["errors"]
            if error.startswith("no_progress:")
        ]
        assert stall, self._season_work_plan(second_report)["errors"]
        metrics = mod._wave_metrics_line(second_report, second_rc)
        assert "planned=1" in metrics and "success=0" in metrics
        assert "deferred=1" in metrics
        assert f"lane_idle_h={stalled_hours}" in metrics

    @pytest.mark.unit
    def test_calendar_recheck_does_not_hide_a_stalled_history_lane(self):
        """Перепроверка сезона без календаря (#2700) — не работа полосы.

        Полоса стоит дольше порога, в плане один известный сезон без календаря.
        Послабление цвета не должно выключить барьер простоя (#1227): волна,
        не закрывшая ни одного скоупа, остаётся красной.
        """

        from scrapers.fotmob.planner import ScopeAttemptState
        from scrapers.fotmob.service import OperationResult

        mod = self._module()
        repository, run = self._history_lane(mod)
        first_rc, first_report = run("calendar-stall-1")
        assert first_rc == 0, first_report["errors"]
        stalled_hours = int(mod.LANE_STALL_AFTER.total_seconds() // 3600) + 4
        self._age_lane_journal(repository, first_report, hours_ago=stalled_hours)

        now = datetime.now(timezone.utc).replace(tzinfo=None)
        scope = "47=2023/2024"
        unavailable = MagicMock(
            return_value=(
                OperationResult(
                    "season_bundle",
                    attempted=1,
                    retryable=[
                        f"source_calendar_unavailable: {scope}; "
                        "source publishes season metadata only"
                    ],
                    metadata={
                        "competition_id": 47,
                        "source_season_key": "2023/2024",
                        "calendar_unavailability": {
                            "reason": "source_calendar_unavailable"
                        },
                    },
                ),
                None,
            )
        )
        repository.scope_attempt_states = lambda *args, **kwargs: {
            (47, "2023/2024"): ScopeAttemptState(
                47, "2023/2024", "journal", 3,
                now - timedelta(hours=25), now - timedelta(hours=1),
                "retryable", "source_calendar_unavailable", ("old-1", "old-2", "old-3"),
            )
        }

        rc, report = run("calendar-stall-2", sync_season=unavailable)

        assert report["selection"]["calendar_recheck_scopes"] == [scope]
        assert report["selection"]["scope_outcome_counts"] == {"retryable": 1}
        assert rc == 1
        assert report["status"] == "incomplete"
        stall = [
            error
            for error in self._season_work_plan(report)["errors"]
            if error.startswith("no_progress:")
        ]
        assert stall, self._season_work_plan(report)["errors"]

    @pytest.mark.unit
    def test_lane_stall_threshold_is_pinned_at_thirty_six_hours(self):
        """Само значение порога — замер, а не вкус, и оно закреплено тестом.

        Замер 08.09 по 27 backfill-волнам за 21 сутки: 24 ч максимального
        бэкоффа (`_scope_retry_due`, `planner.TERMINAL_RETRY_AFTER`) плюс ~12 ч
        самой длинной волны. При 24 ч ложно покраснела бы здоровая волна
        37cb5061 (27.08, простой 35,9 ч). Час ДО порога обязан быть зелёным.
        """

        mod = self._module()
        assert mod.LANE_STALL_AFTER == timedelta(hours=36)

        repository, run = self._history_lane(mod)
        run("stalled-cycle-1")
        _second_rc, second_report = run("stalled-cycle-2", retryable=True)
        below_threshold = int(mod.LANE_STALL_AFTER.total_seconds() // 3600) - 1
        self._age_lane_journal(
            repository, second_report, hours_ago=below_threshold
        )

        third_rc, third_report = run("stalled-cycle-3")

        assert third_report["selection"]["planned_scopes"] == []
        assert third_rc == 0, third_report["errors"]
        assert self._season_work_plan(third_report)["errors"] == []
        assert f"lane_idle_h={below_threshold}" in mod._wave_metrics_line(
            third_report, third_rc
        )

    @pytest.mark.unit
    def test_source_gap_candidate_counts_as_lane_activity(self):
        """Кандидат в дыру источника — это работа полосы, а не простой.

        Источник ответил и сказал «матчей нет»; закрытия ещё нет (нужно второе
        наблюдение), но полоса жива. Считать такие часы простоем — вернуть
        ложную красноту с другой стороны.
        """

        mod = self._module()
        repository, run = self._history_lane(mod)

        run("stalled-cycle-1")
        _second_rc, second_report = run("stalled-cycle-2", retryable=True)
        self._age_lane_journal(
            repository,
            second_report,
            hours_ago=int(mod.LANE_STALL_AFTER.total_seconds() // 3600) + 4,
        )
        self._age_lane_journal(
            repository,
            second_report,
            hours_ago=2,
            source_season_key="2023/2024",
            outcome="retryable",
            reason="source-advertised finished match payloads absent",
        )

        third_rc, third_report = run("stalled-cycle-3")

        assert third_report["selection"]["planned_scopes"] == []
        assert third_rc == 0, third_report["errors"]
        assert self._season_work_plan(third_report)["errors"] == []
        assert "lane_idle_h=2" in mod._wave_metrics_line(third_report, third_rc)

    @pytest.mark.unit
    def test_automatic_backfill_empty_plan_with_empty_queue_stays_green(self):
        """Законно пустая очередь остаётся зелёной и проходит приёмку.

        Ложный красный на «всё уже собрано» хуже молчания: он приучает
        оператора не смотреть на цвет. Отчёт судит НАСТОЯЩАЯ приёмка каталога,
        не синтетика.
        """

        from scripts.fotmob_catalog_acceptance import validate_report
        from scrapers.fotmob.planner import RunMode, TransportBudget
        from scrapers.fotmob.repository import MemoryFotMobRepository
        from scrapers.fotmob.service import FotMobIngestService
        from scrapers.fotmob.transport import canonicalize_target
        from tests.unit.scrapers.test_fotmob_service import (
            StubTransport,
            _league_payload,
        )

        mod = self._module()
        root = _league_payload()
        root["allAvailableSeasons"] = ["2025/2026", "2024/2025", "2023/2024"]
        responses = {
            canonicalize_target("allLeagues").canonical_url: {
                "countries": [{"leagues": [{"id": 47, "name": "Premier League"}]}]
            },
            canonicalize_target("leagues", {"id": 47}).canonical_url: root,
            canonicalize_target(
                "leagues", {"id": 47, "season": "2024/2025"}
            ).canonical_url: _league_payload("2024/2025"),
            canonicalize_target(
                "leagues", {"id": 47, "season": "2023/2024"}
            ).canonical_url: _league_payload("2023/2024"),
        }
        repository = MemoryFotMobRepository()

        def run(run_id):
            service = FotMobIngestService(
                transport=StubTransport(dict(responses)),
                repository=repository,
                mode=RunMode.BACKFILL,
                budget=TransportBudget(
                    max_requests=100,
                    max_direct_bytes=10_000_000,
                ),
                run_id=run_id,
                max_workers=2,
            )
            args = mod._argument_parser().parse_args(
                [
                    "--mode",
                    "backfill",
                    "--catalog-contract",
                    "fotmob-catalog-v1",
                    "--entities",
                    "season",
                    "--run-id",
                    run_id,
                ]
            )
            return _run_native_admitted(mod, args, service=service)

        first_rc, first_report = run("drained-cycle-1")
        second_rc, second_report = run("drained-cycle-2")
        assert first_rc == 0, first_report["errors"]
        assert second_rc == 0, second_report["errors"]

        third_rc, third_report = run("drained-cycle-3")

        assert third_rc == 0, third_report["errors"]
        assert third_report["status"] == "success"
        assert third_report["selection"]["planned_scope_count"] == 0
        work_plan = self._season_work_plan(third_report)
        assert work_plan["counts"]["planned_scopes"] == 0
        assert work_plan["metadata"]["already_complete_scopes"] == 2
        assert work_plan["errors"] == []

        accepted = validate_report(third_report, require_full_completion=False)
        assert accepted.ok, accepted.errors

    @pytest.mark.unit
    def test_wave_metrics_line_reads_the_wave_without_sql(self):
        """Одна строка чисел волны: числа взяты с настоящей волны 9247c244.

        Замер 02.09.2026: отчёт волны 31.08 12:54–16:03 UTC (backfill, история)
        нёс planned_scopes=0, already_complete_scopes=589, rows=6075,
        transport.attempts=450/not_modified=367, budget 450 из 20000 — и
        прочитать это можно было только jq по десятимегабайтному логу.
        """

        mod = self._module()
        payload = {
            "mode": "backfill",
            "status": "incomplete",
            "complete": False,
            "rows": {
                "commit_flush": 1,
                "competition_catalog": 558,
                "competition_discovery_plan": 0,
                "competition_seasons": 5500,
                "current_views": 16,
                "scope_attempts": 0,
                "season_work_plan": 0,
                "transfer_work_plan": 0,
            },
            "transport": {
                "attempts": 450,
                "not_modified": 367,
                "encoded_bytes": 3438525,
            },
            "budget": {"max_requests": 20000, "requests": 450},
            "selection": {
                "scope_lane": "history",
                "planned_scope_count": 0,
                "scope_outcome_counts": {},
            },
            "operations": [
                {"entity": "competition_catalog", "metadata": {}},
                {
                    "entity": "season_work_plan",
                    "counts": {"planned_scopes": 0},
                    "metadata": {
                        "already_complete_scopes": 589,
                        "obligation_scopes": 5066,
                        "pending_candidate_scopes": 4477,
                    },
                },
            ],
        }

        line = mod._wave_metrics_line(payload, 1)

        assert "\n" not in line
        assert line == (
            "mode=backfill lane=history status=incomplete rc=1 planned=0 "
            "obligation=5066 already_complete=589 pending=4477 success=0 "
            "source_gap=0 retryable=0 terminal=0 deferred=0 rows_total=6075 "
            "requests=450 not_modified=367 encoded_bytes=3438525 "
            "gap_candidate=n/a source_parked=n/a calendar_unavailable=n/a "
            "lane_idle_h=n/a budget_requests_left=19550"
        )

    @pytest.mark.unit
    def test_wave_metrics_line_never_throws_on_a_truncated_report(self):
        """Строка метрик — не источник новых отказов: нет поля — печатаем n/a."""

        mod = self._module()

        line = mod._wave_metrics_line({"mode": "refresh"})

        keys = [field.split("=", 1)[0] for field in line.split(" ")]
        assert keys == [
            "mode",
            "lane",
            "status",
            "rc",
            "planned",
            "obligation",
            "already_complete",
            "pending",
            "success",
            "source_gap",
            "retryable",
            "terminal",
            "deferred",
            "rows_total",
            "requests",
            "not_modified",
            "encoded_bytes",
            "gap_candidate",
            "source_parked",
            "calendar_unavailable",
            "lane_idle_h",
            "budget_requests_left",
        ]
        assert "mode=refresh" in line
        assert "lane=n/a" in line
        assert "planned=n/a" in line
        assert "success=n/a" in line
        assert "retryable=n/a" in line
        assert "rows_total=n/a" in line
        assert "budget_requests_left=n/a" in line
        assert "calendar_unavailable=n/a" in line
        assert "rc=n/a" in line

    @pytest.mark.unit
    def test_automatic_runner_removes_now_female_cached_inclusion_before_fanout(
        self,
    ):
        from scrapers.fotmob.catalog_contract import catalog_contract_from_dict
        from scrapers.fotmob.planner import RunMode, TransportBudget
        from scrapers.fotmob.repository import MemoryFotMobRepository
        from scrapers.fotmob.service import FotMobIngestService, OperationResult
        from scrapers.fotmob.transport import canonicalize_target
        from tests.unit.scrapers.test_fotmob_service import (
            StubTransport,
            _competition_payload,
        )

        mod = self._module()
        competition_id = 47
        all_leagues = {
            "countries": [
                {
                    "leagues": [
                        {"id": competition_id, "name": "Premier League"}
                    ]
                }
            ]
        }
        catalog_url = canonicalize_target("allLeagues").canonical_url
        profile_url = canonicalize_target(
            "leagues", {"id": competition_id}
        ).canonical_url
        repository = MemoryFotMobRepository()
        seed_service = FotMobIngestService(
            transport=StubTransport(
                {
                    catalog_url: all_leagues,
                    profile_url: _competition_payload(
                        competition_id, "Premier League", gender="male"
                    ),
                }
            ),
            repository=repository,
            mode=RunMode.DAILY,
            budget=TransportBudget(
                max_requests=100, max_direct_bytes=10_000_000
            ),
            run_id="seed-male-evidence",
        )
        seed_service.discover_catalog()

        service = FotMobIngestService(
            transport=StubTransport(
                {
                    catalog_url: all_leagues,
                    profile_url: _competition_payload(
                        competition_id, "Premier League", gender="female"
                    ),
                }
            ),
            repository=repository,
            mode=RunMode.DAILY,
            budget=TransportBudget(
                max_requests=100, max_direct_bytes=10_000_000
            ),
            run_id="fresh-female-evidence",
        )
        service.sync_transfers = MagicMock(
            return_value=OperationResult(
                "transfer_events",
                attempted=1,
                succeeded=1,
                counts={"events": 0},
                metadata={"source_hits": 0},
            )
        )
        args = mod._argument_parser().parse_args(
            [
                "--mode",
                "refresh",
                "--catalog-contract",
                "fotmob-catalog-v1",
                "--entities",
                "season,transfers",
            ]
        )

        rc, report = _run_native_admitted(mod, args, service=service)

        contract = catalog_contract_from_dict(
            report["selection"]["catalog_contract"]
        )
        assert rc == 0, report["errors"]
        assert contract.included_ids == ()
        assert contract.scopes == ()
        assert report["selection"]["planned_scopes"] == []
        assert report["selection"]["catalog_decisions"][0]["decision"] == "excluded"
        assert report["selection"]["catalog_decisions"][0]["source_gender"] == "female"
        service.sync_transfers.assert_not_called()

    @pytest.mark.unit
    @pytest.mark.parametrize("automatic_catalog", [True, False])
    def test_transfer_waits_for_fresh_profile_validation(
        self, automatic_catalog
    ):
        from scrapers.fotmob.planner import RunMode, TransportBudget
        from scrapers.fotmob.repository import MemoryFotMobRepository
        from scrapers.fotmob.service import FotMobIngestService, OperationResult
        from scrapers.fotmob.transport import canonicalize_target
        from tests.unit.scrapers.test_fotmob_service import (
            StubTransport,
            _competition_payload,
        )

        mod = self._module()
        competition_ids = (47, 48)
        all_leagues = {
            "countries": [
                {
                    "leagues": [
                        {"id": competition_id, "name": f"League {competition_id}"}
                        for competition_id in competition_ids
                    ]
                }
            ]
        }
        catalog_url = canonicalize_target("allLeagues").canonical_url

        def profile(competition_id: int, *, gender: str = "male"):
            payload = _competition_payload(
                competition_id,
                f"League {competition_id}",
                gender=gender,
            )
            payload["allAvailableSeasons"] = []
            return payload

        repository = MemoryFotMobRepository()
        seed_service = FotMobIngestService(
            transport=StubTransport(
                {
                    catalog_url: all_leagues,
                    **{
                        canonicalize_target(
                            "leagues", {"id": competition_id}
                        ).canonical_url: profile(competition_id)
                        for competition_id in competition_ids
                    },
                }
            ),
            repository=repository,
            mode=RunMode.BACKFILL,
            budget=TransportBudget(
                max_requests=100, max_direct_bytes=10_000_000
            ),
            run_id="seed-two-male-profiles",
        )
        seed_service.discover_catalog()

        deferred_profile_url = canonicalize_target(
            "leagues", {"id": 48}
        ).canonical_url
        current_transport = StubTransport(
            {
                catalog_url: all_leagues,
                canonicalize_target(
                    "leagues", {"id": 47}
                ).canonical_url: profile(47),
                deferred_profile_url: profile(48, gender="female"),
            }
        )
        service = FotMobIngestService(
            transport=current_transport,
            repository=repository,
            mode=RunMode.BACKFILL,
            budget=TransportBudget(
                max_requests=100, max_direct_bytes=10_000_000
            ),
            run_id="bounded-profile-validation",
        )
        repository.completed_competition_ids = MagicMock(return_value={47})
        service.sync_transfers = MagicMock(
            return_value=OperationResult(
                "transfer_events",
                attempted=1,
                succeeded=1,
                counts={"events": 0},
                metadata={"source_hits": 0},
            )
        )
        argv = [
            "--mode",
            "backfill",
            "--entities",
            "transfers",
            "--competition-limit",
            "1",
        ]
        if automatic_catalog:
            argv.extend(("--catalog-contract", "fotmob-catalog-v1"))
        args = mod._argument_parser().parse_args(argv)

        rc, report = _run_native_admitted(mod, args, service=service)

        assert rc == 0, report["errors"]
        service.sync_transfers.assert_not_called()
        assert not any(
            url == deferred_profile_url for url, _replay in current_transport.calls
        )
        if automatic_catalog:
            transfer_deferrals = [
                item
                for item in report["selection"]["deferrals"]
                if item["target_type"] == "transfer"
            ]
            assert [item["targets"] for item in transfer_deferrals] == [[48]]
        transfer_plan = next(
            item
            for item in report["operations"]
            if item["entity"] == "transfer_work_plan"
        )
        assert transfer_plan["metadata"][
            "profile_validation_deferred_competition_ids"
        ] == [48]

    @pytest.mark.unit
    def test_automatic_deadline_deferral_is_partial_success_with_evidence(self):
        from scrapers.fotmob.transport import canonicalize_target
        from tests.unit.scrapers.test_fotmob_service import _league_payload, _service

        mod = self._module()
        responses = {
            canonicalize_target("allLeagues").canonical_url: {
                "countries": [{"leagues": [{"id": 47, "name": "Premier League"}]}]
            },
            canonicalize_target("leagues", {"id": 47}).canonical_url: _league_payload(),
        }
        service, _, _ = _service(responses)
        service.sync_season = MagicMock(wraps=service.sync_season)
        args = mod._argument_parser().parse_args(
            [
                "--mode",
                "refresh",
                "--catalog-contract",
                "fotmob-catalog-v1",
                "--entities",
                "season",
            ]
        )
        args.deadline_at = datetime(2020, 1, 1)

        rc, report = _run_native_admitted(mod, args, service=service)

        assert rc == 0
        assert report["status"] == "partial_success"
        assert report["complete"] is False
        assert report["selection"]["scope_attempts"][0]["outcome"] == "deferred"
        service.sync_season.assert_not_called()

    @pytest.mark.unit
    def test_automatic_schema_failure_remains_hard(self):
        from scrapers.fotmob.service import OperationResult
        from scrapers.fotmob.transport import canonicalize_target
        from tests.unit.scrapers.test_fotmob_service import _league_payload, _service

        mod = self._module()
        responses = {
            canonicalize_target("allLeagues").canonical_url: {
                "countries": [{"leagues": [{"id": 47, "name": "Premier League"}]}]
            },
            canonicalize_target("leagues", {"id": 47}).canonical_url: _league_payload(),
        }
        service, _, _ = _service(responses)
        service.sync_season = MagicMock(
            return_value=(
                OperationResult(
                    "season_bundle",
                    attempted=1,
                    errors=["schema drift: missing required match identity"],
                ),
                None,
            )
        )
        args = mod._argument_parser().parse_args(
            [
                "--mode",
                "refresh",
                "--catalog-contract",
                "fotmob-catalog-v1",
                "--entities",
                "season",
            ]
        )

        rc, report = _run_native_admitted(mod, args, service=service)

        assert rc == 1
        assert report["status"] == "incomplete"
        assert report["selection"]["scope_attempts"][0]["outcome"] == "terminal"

    @pytest.mark.unit
    def test_automatic_http_retry_remains_incomplete_and_nonzero(self):
        from scrapers.fotmob.service import OperationResult
        from scrapers.fotmob.transport import canonicalize_target
        from tests.unit.scrapers.test_fotmob_service import _league_payload, _service

        mod = self._module()
        responses = {
            canonicalize_target("allLeagues").canonical_url: {
                "countries": [{"leagues": [{"id": 47, "name": "Premier League"}]}]
            },
            canonicalize_target("leagues", {"id": 47}).canonical_url: _league_payload(),
        }
        service, _, _ = _service(responses)
        service.sync_season = MagicMock(
            return_value=(
                OperationResult(
                    "season_bundle",
                    attempted=1,
                    retryable=["HTTP 503 from FotMob"],
                ),
                None,
            )
        )
        args = mod._argument_parser().parse_args(
            [
                "--mode",
                "refresh",
                "--catalog-contract",
                "fotmob-catalog-v1",
                "--entities",
                "season",
            ]
        )

        rc, report = _run_native_admitted(mod, args, service=service)

        assert rc == 1
        assert report["status"] == "incomplete"
        assert report["complete"] is False
        assert report["selection"]["scope_attempts"][0]["outcome"] == "retryable"

    @pytest.mark.unit
    def test_automatic_source_gap_requires_two_distinct_missing_match_runs(
        self, monkeypatch
    ):
        from scrapers.fotmob import planner
        from scrapers.fotmob.planner import RunMode, TransportBudget
        from scrapers.fotmob.repository import MemoryFotMobRepository
        from scrapers.fotmob.service import FotMobIngestService
        from scrapers.fotmob.transport import canonicalize_target
        from tests.unit.scrapers.test_fotmob_service import StubTransport, _league_payload

        mod = self._module()
        missing_match = {"error": True, "message": "Data not found", "matchId": "100"}
        responses = {
            canonicalize_target("allLeagues").canonical_url: {
                "countries": [{"leagues": [{"id": 47, "name": "Premier League"}]}]
            },
            canonicalize_target("leagues", {"id": 47}).canonical_url: _league_payload(),
            canonicalize_target("matchDetails", {"matchId": "100"}).canonical_url: missing_match,
        }
        repository = MemoryFotMobRepository()

        def make_service(run_id):
            return FotMobIngestService(
                transport=StubTransport(dict(responses)),
                repository=repository,
                mode=RunMode.DAILY,
                budget=TransportBudget(max_requests=100, max_direct_bytes=10_000_000),
                run_id=run_id,
                max_workers=2,
            )

        args = mod._argument_parser().parse_args(
            [
                "--mode",
                "refresh",
                "--catalog-contract",
                "fotmob-catalog-v1",
                "--entities",
                "season,matches",
                "--run-id",
                "missing-match-1",
            ]
        )
        first_rc, first_report = _run_native_admitted(
            mod, args, service=make_service("missing-match-1")
        )

        # Первое наблюдение дыры источника — кандидат, а не отказ волны (#1255):
        # источник ответил и сказал «матчей нет», ран красить нечем. Но и
        # зелёной волна быть не может — ни одного скоупа она не закрыла.
        assert first_rc == 0, first_report["errors"]
        assert first_report["status"] == "partial_success"
        assert first_report["complete"] is False
        first_attempt = first_report["selection"]["scope_attempts"][0]
        assert first_attempt["outcome"] == "retryable"
        assert (
            first_attempt["reason"]
            == "source-advertised finished match payloads absent"
        )
        assert first_report["selection"]["source_gap_candidate_scopes"] == [
            "47=2025/2026"
        ]
        assert not first_report["errors"]
        assert "gap_candidate=1" in mod._wave_metrics_line(first_report, first_rc)

        from scripts.fotmob_catalog_acceptance import validate_report

        first_continuous = validate_report(first_report, require_full_completion=False)
        assert first_continuous.ok is True, first_continuous.errors

        real_datetime = datetime

        class FutureDatetime(datetime):
            @classmethod
            def now(cls, tz=None):
                value = real_datetime.now(tz)
                return value + timedelta(hours=1)

        monkeypatch.setattr(planner, "datetime", FutureDatetime)
        args.run_id = "missing-match-2"
        second_rc, second_report = _run_native_admitted(
            mod, args, service=make_service("missing-match-2")
        )

        assert second_rc == 0, second_report["errors"]
        assert second_report["status"] == "success"
        attempt = second_report["selection"]["scope_attempts"][0]
        assert attempt["outcome"] == "source_gap"
        assert attempt["attempt_count"] == 2
        assert len(attempt["attempt_identities"]) == 2
        assert len(set(attempt["attempt_identities"])) == 2
        # Живой 07.09 03:09 (c24436fc): planned=1, success=0, source_gap=1 —
        # зелёная волна с названной причиной в строке метрик.
        assert "source_gap=1" in mod._wave_metrics_line(second_report, second_rc)

    @staticmethod
    def _source_gap_attempts(mod, monkeypatch, kickoff, runs, second_match=False,
                             later_match_limit=None, future_kickoff=None):
        """Прогоняет скоуп с матчем «данных нет» `runs` раз, сдвигая часы планера.

        `second_match` добавляет второй такой же матч 101 после 100;
        `later_match_limit` — `--match-limit` со второго рана;
        `future_kickoff` добавляет несыгранный матч 102 с этим временем начала.
        """

        from scrapers.fotmob import planner
        from scrapers.fotmob.planner import RunMode, TransportBudget
        from scrapers.fotmob.service import FotMobIngestService
        from scrapers.fotmob.transport import canonicalize_target
        from tests.unit.scrapers.test_fotmob_service import StubTransport, _league_payload

        league = _league_payload()
        league["fixtures"]["allMatches"][0]["status"]["utcTime"] = kickoff
        if second_match:
            extra = json.loads(json.dumps(league["fixtures"]["allMatches"][0]))
            extra["id"] = 101
            extra["pageUrl"] = "/matches/alpha-vs-beta/y#101"
            league["fixtures"]["allMatches"].append(extra)
        if future_kickoff is not None:
            upcoming = json.loads(json.dumps(league["fixtures"]["allMatches"][0]))
            upcoming["id"] = 102
            upcoming["pageUrl"] = "/matches/alpha-vs-beta/z#102"
            upcoming["status"] = {"finished": False, "utcTime": future_kickoff}
            league["fixtures"]["allMatches"].append(upcoming)
        responses = {
            canonicalize_target("allLeagues").canonical_url: {
                "countries": [{"leagues": [{"id": 47, "name": "Premier League"}]}]
            },
            canonicalize_target("leagues", {"id": 47}).canonical_url: league,
            canonicalize_target("matchDetails", {"matchId": "100"}).canonical_url: {
                "error": True,
                "message": "Data not found",
                "matchId": "100",
            },
            canonicalize_target("matchDetails", {"matchId": "101"}).canonical_url: {
                "error": True,
                "message": "Data not found",
                "matchId": "101",
            },
        }
        repository = MemoryFotMobRepository()
        args = mod._argument_parser().parse_args(
            [
                "--mode",
                "refresh",
                "--catalog-contract",
                "fotmob-catalog-v1",
                "--entities",
                "season,matches",
                "--run-id",
                "gap-run-1",
            ]
        )
        real_datetime = datetime
        attempts = []
        for index, shift_hours in enumerate(runs):

            class ShiftedDatetime(datetime):
                @classmethod
                def now(cls, tz=None, _shift=shift_hours):
                    return real_datetime.now(tz) + timedelta(hours=_shift)

            monkeypatch.setattr(planner, "datetime", ShiftedDatetime)
            args.run_id = f"gap-run-{index + 1}"
            if index and later_match_limit is not None:
                args.match_limit = later_match_limit
            service = FotMobIngestService(
                transport=StubTransport(dict(responses)),
                repository=repository,
                mode=RunMode.DAILY,
                budget=TransportBudget(max_requests=100, max_direct_bytes=10_000_000),
                run_id=args.run_id,
                max_workers=2,
            )
            rc, report = _run_native_admitted(mod, args, service=service)
            # Отрезанный лимитом матч — честный retryable с rc=1; остальное зелёное.
            assert rc == 0 or (index and later_match_limit), report["errors"]
            if not report["selection"]["scope_attempts"]:
                # Скоуп не дошёл до срока — в этом ране его не планировали.
                attempts.append(None)
                continue
            attempt = report["selection"]["scope_attempts"][0]
            attempt["delay"] = datetime.fromisoformat(
                attempt["next_retry_at"]
            ) - datetime.fromisoformat(attempt["last_attempt_at"])
            attempts.append(attempt)
        return attempts

    @pytest.mark.unit
    def test_unconfirmed_source_gap_match_is_retried_in_two_hours(self, monkeypatch):
        """#1450: «данных нет» по свежему матчу — повтор через 2 ч, а не через 48.

        23.09 13 переигровок Кубка Англии ушли на +48 ч после первого же ответа
        «данных нет», потому что признак source_gap уже висел на скоупе. Пока дыра
        не подтверждена (два рана с разбросом ≥ 2 ч или три рана), срок — 2 ч.
        """

        from datetime import timezone

        mod = self._module()
        kickoff = (datetime.now(timezone.utc) - timedelta(hours=5)).strftime(
            "%Y-%m-%dT%H:%M:%S.000Z"
        )
        first, second, third = self._source_gap_attempts(
            mod, monkeypatch, kickoff, runs=(0, 1, 3)
        )

        assert first["outcome"] == "retryable"
        assert first["delay"] <= timedelta(hours=2)
        # Два рана, но за минуты друг от друга: дыра не подтверждена.
        assert second["outcome"] == "source_gap"
        assert timedelta(hours=1) < second["delay"] <= timedelta(hours=2)
        # Третий ран — потолок попыток: дыра признана, обычные 48 ч.
        assert third["outcome"] == "source_gap"
        assert third["delay"] > timedelta(hours=47)

    @pytest.mark.unit
    def test_candidate_cut_by_the_limit_does_not_shorten_the_retry(self, monkeypatch):
        """Astra р2: матч 101, не запрошенный из-за лимита, не держит скоуп на 2 ч.

        Со второго рана лимит пускает только матч 100. К третьему рану 100
        подтверждён (три рана), а 101 с одной старой попыткой новых попыток не
        набирает — короткий возврат ради него шёл бы до истечения 72 ч.
        """

        from datetime import timezone

        mod = self._module()
        kickoff = (datetime.now(timezone.utc) - timedelta(hours=5)).strftime(
            "%Y-%m-%dT%H:%M:%S.000Z"
        )
        first, second, third = self._source_gap_attempts(
            mod,
            monkeypatch,
            kickoff,
            runs=(0, 1, 3),
            second_match=True,
            later_match_limit=1,
        )

        assert first["outcome"] == "retryable"
        assert second is not None and third is not None
        # Обычная лестница повтора (третья попытка — 6 ч), не 2 ч ради 101.
        assert third["delay"] > timedelta(hours=5)

    @pytest.mark.unit
    def test_source_gap_of_an_old_match_keeps_the_long_retry(self, monkeypatch):
        """Трое суток от начала матча прошли — переспрашивать нечего, +48 ч как было."""

        mod = self._module()
        _first, second = self._source_gap_attempts(
            mod, monkeypatch, "2026-01-01T12:00:00.000Z", runs=(0, 1)
        )

        assert second["outcome"] == "source_gap"
        assert second["delay"] > timedelta(hours=47)

    @pytest.mark.unit
    def test_confirmed_source_gap_returns_after_the_next_scheduled_match(
        self, monkeypatch
    ):
        """#1546: признанная дыра не держит турнир 48 ч, если впереди матч.

        Источник не отдаёт старый товарищеский матч; дыра признана, но ближайший
        матч турнира через 10 ч — скоуп возвращается вскоре после него
        (10 ч + запас на доигрывание), как в ветке успеха (#1193).
        """

        from datetime import timezone

        mod = self._module()
        # Сдвиг рана двигает только часы планера; observed_at раннера — настоящее
        # «сейчас», от него и считается срок.
        future_kickoff = (datetime.now(timezone.utc) + timedelta(hours=10)).strftime(
            "%Y-%m-%dT%H:%M:%S.000Z"
        )
        _first, second = self._source_gap_attempts(
            mod,
            monkeypatch,
            "2026-01-01T12:00:00.000Z",
            runs=(0, 1),
            future_kickoff=future_kickoff,
        )

        assert second["outcome"] == "source_gap"
        assert timedelta(hours=12) < second["delay"] <= timedelta(hours=13)

    @pytest.mark.unit
    def test_unconfirmed_gap_matches_counts_runs_spread_and_success(self):
        mod = self._module()
        now = datetime(2026, 9, 24, 12, 0)
        recent = "2026-09-23T18:00:00Z"
        matches = [
            {"match_id": match_id, "finished": True, "utc_time": recent}
            for match_id in ("one", "close", "spread", "three", "won", "other")
        ] + [
            {"match_id": "old", "finished": True, "utc_time": "2026-09-20T18:00:00Z"},
            {"match_id": "live", "finished": False, "utc_time": recent},
        ]

        def gap(entity_id, run_id, hour, **extra):
            row = {
                "entity_id": entity_id,
                "run_id": run_id,
                "status": "not_available",
                "error_code": "source_data_not_found",
                "completed_at": datetime(2026, 9, 24, hour, 0),
            }
            row.update(extra)
            return row

        rows = [
            gap("one", "r1", 10),
            gap("one", "r1", 11),
            gap("close", "r1", 10),
            gap("close", "r2", 11),
            gap("spread", "r1", 8),
            gap("spread", "r2", 10),
            gap("three", "r1", 10),
            gap("three", "r2", 10),
            gap("three", "r3", 11),
            gap("won", "r1", 10),
            {"entity_id": "won", "run_id": "r2", "status": "success"},
            gap("other", "r1", 10, error_code="http_404"),
            gap("old", "r1", 10),
            gap("live", "r1", 10),
        ]
        asked = []

        class Repository:
            def entity_attempt_rows(self, target_type, entity_ids):
                asked.append((target_type, set(entity_ids)))
                return [row for row in rows if row["entity_id"] in set(entity_ids)]

        assert mod._unconfirmed_gap_matches(matches, Repository(), now, "r1") == [
            "close",
            "one",
        ]
        # Кандидат, не спрошенный в текущем ране, короткого возврата не даёт.
        assert mod._unconfirmed_gap_matches(matches, Repository(), now, "r2") == [
            "close"
        ]
        # Старый и несыгранный матчи в запрос не попадают вовсе.
        assert asked[0] == (
            "match",
            {"one", "close", "spread", "three", "won", "other"},
        )
        # Нечего проверять — Trino не спрашиваем.
        assert mod._unconfirmed_gap_matches(matches[-2:], Repository(), now, "r1") == []
        assert len(asked) == 2

    @pytest.mark.unit
    def test_automatic_run_with_progress_defers_retry_without_failing(self):
        """Отложенный повтор рядом с закрытым скоупом — жёлтый ран, не красный.

        Непрерывная полоса обходит ~450 скоупов под временным бюджетом и не может
        закрыть их все за одно окно. Пока ран продвигается (хотя бы один скоуп
        закрыт), скоуп, поставленный на повтор, — штатное промежуточное
        состояние: rc=0 и partial_success, иначе silver никогда не триггерится.
        Парный инвариант «ран без единого закрытого скоупа остаётся красным»
        держит test_automatic_http_retry_remains_incomplete_and_nonzero.
        """

        from scrapers.fotmob.planner import RunMode, TransportBudget
        from scrapers.fotmob.repository import MemoryFotMobRepository
        from scrapers.fotmob.service import FotMobIngestService
        from scrapers.fotmob.transport import canonicalize_target
        from tests.unit.scrapers.test_fotmob_service import (
            StubTransport,
            _competition_payload,
        )

        mod = self._module()
        healthy = _competition_payload(48, "Second League")
        healthy["fixtures"]["allMatches"][0]["id"] = 200
        healthy["fixtures"]["allMatches"][0]["pageUrl"] = "/matches/alpha-vs-beta/x#200"
        responses = {
            canonicalize_target("allLeagues").canonical_url: {
                "countries": [
                    {
                        "leagues": [
                            {"id": 47, "name": "Premier League"},
                            {"id": 48, "name": "Second League"},
                        ]
                    }
                ]
            },
            canonicalize_target("leagues", {"id": 47}).canonical_url: (
                _competition_payload(47, "Premier League")
            ),
            canonicalize_target("leagues", {"id": 48}).canonical_url: healthy,
            canonicalize_target(
                "matchDetails", {"matchId": "100"}
            ).canonical_url: {
                "error": True,
                "message": "Data not found",
                "matchId": "100",
            },
            canonicalize_target(
                "matchDetails", {"matchId": "200"}
            ).canonical_url: {"general": {"matchId": 200},
                "content": {"matchFacts": {"events": []}, "stats": {"x": 1}}
            },
        }
        service = FotMobIngestService(
            transport=StubTransport(dict(responses)),
            repository=MemoryFotMobRepository(),
            mode=RunMode.DAILY,
            budget=TransportBudget(max_requests=100, max_direct_bytes=10_000_000),
            run_id="mixed-1",
            max_workers=2,
        )
        args = mod._argument_parser().parse_args(
            [
                "--mode",
                "refresh",
                "--catalog-contract",
                "fotmob-catalog-v1",
                "--entities",
                "season,matches",
                "--run-id",
                "mixed-1",
            ]
        )

        rc, report = _run_native_admitted(mod, args, service=service)

        outcomes = {
            attempt["competition_id"]: attempt["outcome"]
            for attempt in report["selection"]["scope_attempts"]
        }
        assert outcomes[47] == "retryable"
        assert outcomes[48] == "success"
        assert rc == 0, report["errors"]
        assert report["status"] == "partial_success"
        assert report["complete"] is False
        assert report["selection"]["scope_outcome_counts"] == {
            "retryable": 1,
            "success": 1,
        }
        assert report["selection"]["planned_scope_count"] == 2

        # Гейт раннера и приёмка отчёта — два независимых барьера на пути к
        # silver: покрасить может любой. Поэтому НАСТОЯЩИЙ отчёт этого рана
        # прогоняется через тот же валидатор, что зовёт validate_data.
        from scripts.fotmob_catalog_acceptance import validate_report

        assert validate_report(report, require_full_completion=True).ok is False
        continuous = validate_report(report, require_full_completion=False)
        assert continuous.ok is True, continuous.errors

    @pytest.mark.unit
    def test_source_gap_candidate_does_not_shield_a_dead_source_in_the_same_wave(self):
        """Послабление для кандидата в дыру не прикрывает мёртвый источник.

        Кандидат (источник ответил «матчей нет») перестал красить волну, но
        рядом с ним живёт скоуп с настоящим сетевым отказом и ни одного
        закрытия. Такая волна обязана остаться красной — иначе послабление
        воспроизводит ровно ту слепоту «зелёное при нулевом сборе» (#1227),
        ради которой гейт исходов и вводился.
        """

        from scrapers.fotmob.planner import RunMode, TransportBudget
        from scrapers.fotmob.repository import MemoryFotMobRepository
        from scrapers.fotmob.service import FotMobIngestService, OperationResult
        from scrapers.fotmob.transport import canonicalize_target
        from tests.unit.scrapers.test_fotmob_service import (
            StubTransport,
            _competition_payload,
        )

        mod = self._module()
        responses = {
            canonicalize_target("allLeagues").canonical_url: {
                "countries": [
                    {
                        "leagues": [
                            {"id": 47, "name": "Premier League"},
                            {"id": 48, "name": "Second League"},
                        ]
                    }
                ]
            },
            canonicalize_target("leagues", {"id": 47}).canonical_url: (
                _competition_payload(47, "Premier League")
            ),
            canonicalize_target("leagues", {"id": 48}).canonical_url: (
                _competition_payload(48, "Second League")
            ),
            canonicalize_target(
                "matchDetails", {"matchId": "100"}
            ).canonical_url: {
                "error": True,
                "message": "Data not found",
                "matchId": "100",
            },
        }
        service = FotMobIngestService(
            transport=StubTransport(dict(responses)),
            repository=MemoryFotMobRepository(),
            mode=RunMode.DAILY,
            budget=TransportBudget(max_requests=100, max_direct_bytes=10_000_000),
            run_id="gap-and-dead-1",
            max_workers=2,
        )
        real_sync_season = service.sync_season

        def sync_season(competition_id, source_season_key, **kwargs):
            if int(competition_id) == 48:
                return (
                    OperationResult(
                        "season_bundle",
                        attempted=1,
                        retryable=["HTTP 503 from FotMob"],
                    ),
                    None,
                )
            return real_sync_season(competition_id, source_season_key, **kwargs)

        service.sync_season = sync_season
        args = mod._argument_parser().parse_args(
            [
                "--mode",
                "refresh",
                "--catalog-contract",
                "fotmob-catalog-v1",
                "--entities",
                "season,matches",
                "--run-id",
                "gap-and-dead-1",
            ]
        )

        rc, report = _run_native_admitted(mod, args, service=service)

        assert report["selection"]["source_gap_candidate_scopes"] == ["47=2025/2026"]
        assert report["selection"]["scope_outcome_counts"].get("success", 0) == 0
        assert rc == 1
        assert report["status"] == "incomplete"
        assert report["complete"] is False

    @staticmethod
    def _season_server_error_fetch(competition_id, source_season_key, status=502):
        """Точная страница сезона, которую источник отдаёт с HTTP 5xx."""

        from scrapers.fotmob.transport import (
            FetchOutcome,
            FetchResult,
            canonicalize_target,
        )

        season = canonicalize_target(
            "leagues", {"id": competition_id, "season": source_season_key}
        )
        return FetchResult(
            outcome=FetchOutcome.RETRYABLE_FAILURE,
            target_key=season.target_key,
            url=season.canonical_url,
            http_status=status,
            json_data=None,
            body=None,
            attempts=4,
            retries=3,
            cache_hit=False,
            stale=False,
            terminal=False,
            etag=None,
            last_modified=None,
            raw_uri=None,
            content_hash=None,
            fetched_at="2026-12-16T06:27:07+00:00",
            encoded_bytes=0,
            decoded_bytes=0,
            direct_bytes=0,
            proxy_bytes=0,
            error=f"FotMob returned retryable HTTP {status}",
        )

    @staticmethod
    def _season_server_error_wave(
        mod, monkeypatch, repository, *, run_id, competitions=(47,), shift_days=0,
        before_run=None,
    ):
        """Волна refresh: у перечисленных лиг источник отдаёт сезон 2025/2026 с 502.

        `shift_days` сдвигает часы планера, `before_run(repository)` сидит
        журнал попыток до рана. Возвращает `(rc, report)`.
        """

        from scrapers.fotmob import planner
        from scrapers.fotmob.planner import RunMode, TransportBudget
        from scrapers.fotmob.service import FotMobIngestService
        from scrapers.fotmob.transport import canonicalize_target
        from tests.unit.scrapers.test_fotmob_service import (
            StubTransport,
            _competition_payload,
        )

        responses = {
            canonicalize_target("allLeagues").canonical_url: {
                "countries": [
                    {
                        "leagues": [
                            {"id": competition_id, "name": f"League {competition_id}"}
                            for competition_id in competitions
                        ]
                    }
                ]
            },
            **{
                canonicalize_target("leagues", {"id": competition_id}).canonical_url: (
                    _competition_payload(competition_id, f"League {competition_id}")
                )
                for competition_id in competitions
            },
            **{
                fetch.url: fetch
                for fetch in (
                    TestFotmobNativeRunner._season_server_error_fetch(
                        competition_id, "2025/2026"
                    )
                    for competition_id in competitions
                )
            },
        }
        real_datetime = datetime

        class ShiftedDatetime(datetime):
            @classmethod
            def now(cls, tz=None):
                return real_datetime.now(tz) + timedelta(days=shift_days)

        monkeypatch.setattr(planner, "datetime", ShiftedDatetime)
        if before_run is not None:
            before_run(repository)
        service = FotMobIngestService(
            transport=StubTransport(responses),
            repository=repository,
            mode=RunMode.DAILY,
            budget=TransportBudget(max_requests=100, max_direct_bytes=10_000_000),
            run_id=run_id,
            max_workers=2,
        )
        # Discovery получает сезон из `leagues?id=`; волна обязана идти за точной
        # страницей сезона — её источник и отказывает.
        sync_season = service.sync_season

        def failing_sync_season(competition_id, source_season_key, **kwargs):
            kwargs.pop("prefetched", None)
            return sync_season(competition_id, source_season_key, **kwargs)

        service.sync_season = failing_sync_season
        args = mod._argument_parser().parse_args(
            [
                "--mode",
                "refresh",
                "--catalog-contract",
                "fotmob-catalog-v1",
                "--entities",
                "season",
                "--run-id",
                run_id,
            ]
        )
        return _run_native_admitted(mod, args, service=service)

    @staticmethod
    def _scope_attempt_report(report, competition_id):
        """Попытка скоупа лиги и её задержка повтора (`next_retry_at - last_attempt_at`)."""

        attempt = dict(
            next(
                entry
                for entry in report["selection"]["scope_attempts"]
                if entry["competition_id"] == competition_id
            )
        )
        attempt["delay"] = (
            datetime.fromisoformat(attempt["next_retry_at"])
            - datetime.fromisoformat(attempt["last_attempt_at"])
        )
        return attempt

    @pytest.mark.unit
    def test_season_http_5xx_is_parked_after_repeated_failures(self, monkeypatch):
        """#2697: стойкий HTTP 5xx по одному сезону не красит волны бесконечно.

        Живой случай: лига 9138, сезоны 2013/2014–2016/2017, сайт три недели
        отвечает 502, а общий потолок повтора 24 ч возвращал сезон каждый день —
        по красной волне backfill на сезон. Первые четыре отказа видны как
        раньше, с пятого сезон отложен: повтор через 3 сут, волна жёлтая.
        """

        mod = self._module()
        repository = MemoryFotMobRepository()
        runs = []
        for index, shift_days in enumerate((0, 30, 60, 90, 120, 150)):
            rc, report = self._season_server_error_wave(
                mod, monkeypatch, repository,
                run_id=f"server-error-{index}", shift_days=shift_days,
            )
            runs.append((rc, report, self._scope_attempt_report(report, 47)))

        expected = (
            timedelta(minutes=15), timedelta(hours=1), timedelta(hours=6),
            timedelta(hours=24), timedelta(days=3), timedelta(days=3),
        )
        for (_, _, attempt), delay in zip(runs, expected):
            # Срок отсчитывается от начала работы над скоупом, а штамп попытки
            # ставится в её конце — расхождение в доли секунды.
            assert delay - timedelta(seconds=5) <= attempt["delay"] <= delay
        assert [rc for rc, _, _ in runs] == [1, 1, 1, 1, 0, 0]
        assert [report["status"] for _, report, _ in runs] == (
            ["incomplete"] * 4 + ["partial_success"] * 2
        )
        assert [attempt["reason"] for _, _, attempt in runs] == [
            f"source_server_error: 47=2025/2026; HTTP 502; streak={streak}"
            for streak in (1, 2, 3, 4, 5, 6)
        ]
        assert [attempt["outcome"] for _, _, attempt in runs] == ["retryable"] * 6
        assert [len(attempt["attempt_identities"]) for _, _, attempt in runs] == [
            1, 2, 3, 4, 5, 6,
        ]
        assert [report["selection"]["source_parked_scopes"] for _, report, _ in runs] == (
            [[]] * 4 + [["47=2025/2026"]] * 2
        )
        # Первая неудача остаётся видной как раньше; отложенная оставляет в
        # отчёте только адрес, который источник снова отказал.
        assert any("has no season bundle" in error for error in runs[0][1]["errors"])
        assert runs[4][1]["errors"] == [
            "retryable: https://www.fotmob.com/api/data/leagues?id=47&season=2025%2F2026"
        ]
        assert runs[4][1]["complete"] is False
        assert "source_parked=1" in mod._wave_metrics_line(runs[4][1], 0)
        season_operation = next(
            operation
            for operation in runs[4][1]["operations"]
            if operation["entity"] == "season_bundle"
        )
        assert season_operation["metadata"]["season_fetch"] == {
            "http_status": 502,
            "outcome": "retryable_failure",
            "error": "FotMob returned retryable HTTP 502",
        }

        from scripts.fotmob_catalog_acceptance import validate_report

        continuous = validate_report(runs[4][1], require_full_completion=False)
        assert continuous.ok is True, continuous.errors

    @pytest.mark.unit
    def test_legacy_502_chain_parks_the_season_on_the_first_new_wave(self, monkeypatch):
        """До #2697 отказ записывался общей причиной; его цепочка считается.

        Иначе после доставки уже отказанные 12 раз сезоны начали бы отсчёт
        заново: ещё четыре красные волны, прежде чем сезон отложат.
        """

        mod = self._module()
        repository = MemoryFotMobRepository()
        self._season_server_error_wave(mod, monkeypatch, repository, run_id="before")

        def seed_legacy_chain(repository):
            signature = {
                commit.entity_id
                for commit in repository.commits
                if commit.target_type == "scope_attempt"
            }.pop()
            assert (47, "2025/2026") in repository.scope_attempt_states(signature)
            now = datetime.now(timezone.utc)
            repository.record_scope_attempt(
                run_id="legacy-502",
                competition_id=47,
                source_season_key="2025/2026",
                plan_signature=signature,
                outcome="retryable",
                reason="scope 47=2025/2026 incomplete; outstanding={'season_bundle': 1}",
                last_attempt_at=now,
                next_retry_at=now + timedelta(hours=1),
                attempt_identities=tuple(
                    f"old-{index}:47=2025/2026" for index in range(12)
                ),
            )

        rc, report = self._season_server_error_wave(
            mod, monkeypatch, repository, run_id="after",
            shift_days=30, before_run=seed_legacy_chain,
        )
        attempt = self._scope_attempt_report(report, 47)

        assert attempt["outcome"] == "retryable"
        assert attempt["reason"] == "source_server_error: 47=2025/2026; HTTP 502; streak=13"
        assert attempt["delay"] > timedelta(days=29, hours=23)
        assert report["selection"]["source_parked_scopes"] == ["47=2025/2026"]
        assert report["errors"] == [
            "retryable: https://www.fotmob.com/api/data/leagues?id=47&season=2025%2F2026"
        ]
        assert rc == 0
        assert report["status"] == "partial_success"

    @pytest.mark.unit
    def test_parked_season_does_not_shield_a_dead_source_in_the_same_wave(
        self, monkeypatch
    ):
        """Послабление для отложенного сезона не прикрывает мёртвый источник.

        Рядом с ним лига 48 отказана впервые — это настоящий отказ рана, и волна
        без единого закрытия обязана остаться красной (#1227).
        """

        mod = self._module()
        repository = MemoryFotMobRepository()
        self._season_server_error_wave(
            mod, monkeypatch, repository, run_id="before", competitions=(47, 48),
        )

        def seed_legacy_chain(repository):
            signature = {
                commit.entity_id
                for commit in repository.commits
                if commit.target_type == "scope_attempt"
            }.pop()
            now = datetime.now(timezone.utc)
            repository.record_scope_attempt(
                run_id="legacy-502",
                competition_id=47,
                source_season_key="2025/2026",
                plan_signature=signature,
                outcome="retryable",
                reason="scope 47=2025/2026 incomplete; outstanding={'season_bundle': 1}",
                last_attempt_at=now,
                next_retry_at=now + timedelta(hours=1),
                attempt_identities=tuple(
                    f"old-{index}:47=2025/2026" for index in range(12)
                ),
            )

        rc, report = self._season_server_error_wave(
            mod, monkeypatch, repository, run_id="after", competitions=(47, 48),
            shift_days=30, before_run=seed_legacy_chain,
        )

        assert report["selection"]["source_parked_scopes"] == ["47=2025/2026"]
        assert self._scope_attempt_report(report, 48)["outcome"] == "retryable"
        assert rc == 1
        assert report["status"] == "incomplete"
        assert report["complete"] is False

    @pytest.mark.unit
    def test_source_server_error_backoff_counts_consecutive_failures(self):
        """Лестница повтора — по подряд идущим отказам, а не по всем попыткам."""

        from scrapers.fotmob.planner import SOURCE_GAP_REVIEW_AFTER, ScopeAttemptState

        mod = self._module()
        now = datetime(2026, 12, 17, 6, 27)
        fresh = [
            mod._source_server_error_retry_due(streak, streak - 1, now) - now
            for streak in (1, 2, 3, 4, 5, 7, 8, 11, 12, 13, 40)
        ]
        assert fresh == [
            timedelta(minutes=15), timedelta(hours=1), timedelta(hours=6),
            timedelta(hours=24), timedelta(days=3), timedelta(days=3),
            timedelta(days=7), timedelta(days=7), timedelta(days=30),
            timedelta(days=30), timedelta(days=30),
        ]
        # Потолок — тот же срок пересмотра, что у признанной дыры источника.
        assert fresh[-1] == SOURCE_GAP_REVIEW_AFTER
        # До отложения ступени общие: сезон с историей после первого отказа
        # ждёт столько же, сколько ждал до #2697, а не 3 сут.
        assert (
            mod._source_server_error_retry_due(4, 30, now) - now
            == timedelta(hours=24)
        )
        assert (
            mod._source_server_error_retry_due(5, 30, now) - now == timedelta(days=3)
        )

        scope = "9138=2016/2017"

        def previous(outcome, reason, identities):
            return ScopeAttemptState(
                competition_id=9138,
                source_season_key="2016/2017",
                plan_signature="journal",
                attempt_count=30,
                last_attempt_at=now,
                next_retry_at=now,
                outcome=outcome,
                reason=reason,
                attempt_identities=tuple(
                    f"run-{index}:{scope}" for index in range(identities)
                ),
            )

        # Успех обнуляет счётчик.
        assert mod._consecutive_source_server_errors(None, scope) == 1
        assert mod._consecutive_source_server_errors(
            previous("success", "scope completion committed", 1), scope
        ) == 1
        assert mod._consecutive_source_server_errors(
            previous("retryable", mod._source_server_error_reason(scope, 502, 4), 5),
            scope,
        ) == 5
        # До #2697 отказ записывался общей причиной: цепочка оценивается по
        # числу её попыток.
        assert mod._consecutive_source_server_errors(
            previous(
                "retryable",
                f"scope {scope} incomplete; outstanding={{'season_bundle': 1}}",
                12,
            ),
            scope,
        ) == 13
        # Другой класс отказа — и отказ другого сезона — цепочку не продолжает.
        for reason in (
            "source_calendar_unavailable",
            "source-advertised finished match payloads absent",
            mod._source_server_error_reason("9138=2015/2016", 502, 9),
        ):
            assert mod._consecutive_source_server_errors(
                previous("retryable", reason, 20), scope
            ) == 1

    @pytest.mark.unit
    def test_only_season_bundle_http_5xx_is_a_source_server_error(self):
        from scrapers.fotmob.planner import ScopeAttemptState
        from scrapers.fotmob.service import OperationResult

        mod = self._module()
        scope = "9138=2016/2017"
        now = datetime(2026, 12, 17, 6, 27)

        def operation(entity, http_status=None, outcome="retryable_failure"):
            metadata = (
                {"season_fetch": {"http_status": http_status, "outcome": outcome}}
                if http_status is not None or outcome != "retryable_failure"
                else {}
            )
            return OperationResult(
                entity,
                attempted=1,
                retryable=["https://www.fotmob.com/api/data/leagues?id=9138"],
                metadata=metadata,
            )

        def chain(streak):
            return ScopeAttemptState(
                competition_id=9138,
                source_season_key="2016/2017",
                plan_signature="journal",
                attempt_count=30,
                last_attempt_at=now,
                next_retry_at=now,
                outcome="retryable",
                reason=mod._source_server_error_reason(scope, 502, streak),
                attempt_identities=tuple(f"run-{index}:{scope}" for index in range(streak)),
            )

        assert mod._season_server_error_status([operation("season_bundle", 502)]) == 502
        assert (
            mod._season_server_error_status(
                [operation("season_bundle_dependency", 503)]
            )
            == 503
        )
        for not_server_error in (
            operation("season_bundle"),  # так отказ выглядел до #2697
            operation("season_bundle", 403),
            operation("season_bundle", 429),
            operation("match_payloads", 502),
            operation("season_bundle", 502, outcome="terminal_failure"),
        ):
            assert mod._season_server_error_status([not_server_error]) is None
            assert not mod._is_parked_source_error(
                chain(12), scope, [not_server_error]
            )
        assert mod._is_parked_source_error(chain(4), scope, [operation("season_bundle", 502)])
        assert not mod._is_parked_source_error(
            chain(3), scope, [operation("season_bundle", 502)]
        )

    @pytest.mark.unit
    def test_season_fetch_failure_keeps_http_status_for_scope_scheduling(self):
        from scrapers.fotmob.planner import RunMode, TransportBudget
        from scrapers.fotmob.service import FotMobIngestService
        from scrapers.fotmob.transport import canonicalize_target
        from tests.unit.scrapers.test_fotmob_service import StubTransport

        season = canonicalize_target("leagues", {"id": 9138, "season": "2016/2017"})
        service = FotMobIngestService(
            transport=StubTransport(
                {
                    season.canonical_url: (
                        TestFotmobNativeRunner._season_server_error_fetch(
                            9138, "2016/2017"
                        )
                    )
                }
            ),
            repository=MemoryFotMobRepository(),
            mode=RunMode.BACKFILL,
            budget=TransportBudget(max_requests=10, max_direct_bytes=1_000_000),
            run_id="season-502",
        )

        result, bundle = service.sync_season(9138, "2016/2017")

        assert bundle is None
        assert result.retryable == [season.canonical_url]
        assert result.errors == [] and result.terminal == []
        assert result.metadata["season_fetch"] == {
            "http_status": 502,
            "outcome": "retryable_failure",
            "error": "FotMob returned retryable HTTP 502",
        }

    @pytest.mark.unit
    def test_schedule_cooldown_returns_after_the_next_kickoff_not_in_two_days(self):
        """Главный случай — матч, который на момент обхода ЕЩЁ БУДУЩИЙ.

        Обход утром видит вечерний матч не начавшимся; при фиксированных 48 часах
        никто не пришёл бы за его флагом двое суток, а без флага не качается
        карточка (#1193). Срок обязан приземлиться вскоре ПОСЛЕ матча.
        """

        from datetime import datetime, timedelta

        mod = self._module()
        now = datetime(2026, 8, 20, 9, 0)

        vecherniy = [{"utc_time": "2026-08-20T18:00:00Z"}]
        assert mod._schedule_cooldown(vecherniy, now) == timedelta(hours=12)

        # Матч уже идёт — обязательство висит прямо сейчас.
        idet = [{"utc_time": "2026-08-20T08:00:00Z"}]
        assert mod._schedule_cooldown(idet, now) == timedelta(hours=2)

        # Ближайший матч так далеко, что срок упирается в общий потолок.
        daleko = [{"utc_time": "2026-08-30T18:00:00Z"}]
        assert mod._schedule_cooldown(daleko, now) == timedelta(hours=48)

        # Матч через полчаса: срок = до него плюс запас на доигрывание.
        skoro = [{"utc_time": "2026-08-20T09:30:00Z"}]
        assert mod._schedule_cooldown(skoro, now) == timedelta(hours=3, minutes=30)

        # Считается БЛИЖАЙШИЙ будущий, а не первый по списку.
        vperemeshku = [
            {"utc_time": "2026-08-25T18:00:00Z"},
            {"utc_time": "2026-08-20T18:00:00Z"},
        ]
        assert mod._schedule_cooldown(vperemeshku, now) == timedelta(hours=12)

    @pytest.mark.unit
    def test_schedule_cooldown_ignores_settled_and_undated_matches(self):
        """Закрытый матч обязательством не делает, мусорная дата — тоже.

        `postponed` и `awarded` парсер сохраняет наравне с `finished`/`cancelled`
        (`scrapers/fotmob/parsers.py:143-146`). Без них прошедший перенесённый или
        присуждённый матч висел бы обязательством вечно, и турнир опрашивался бы
        каждые два часа бесконечно.
        """

        from datetime import datetime, timedelta

        mod = self._module()
        now = datetime(2026, 8, 20, 12, 0)
        proshedshiy = "2026-08-20T09:00:00Z"

        assert mod._schedule_cooldown([], now) == timedelta(hours=48)
        for terminal in ("finished", "cancelled", "postponed", "awarded"):
            assert mod._schedule_cooldown(
                [{"utc_time": proshedshiy, terminal: True}], now
            ) == timedelta(hours=48), terminal
        assert mod._schedule_cooldown([{"utc_time": None}], now) == timedelta(hours=48)
        assert mod._schedule_cooldown([{"utc_time": "не дата"}], now) == timedelta(
            hours=48
        )
        assert mod._schedule_cooldown([{}], now) == timedelta(hours=48)

    @pytest.mark.unit
    def test_closed_current_scope_comes_back_for_the_evening_match(self):
        """Тот же переход «будущий → сыгранный», но через настоящий ран.

        Один и тот же турнир закрывается дважды: в расписании либо только
        давно сыгранный матч (возвращаться незачем — 48 ч), либо ещё и матч
        сегодня вечером (вернуться надо вскоре после него).
        """

        import copy
        from datetime import datetime, timedelta, timezone

        from scrapers.fotmob.planner import RunMode, TransportBudget
        from scrapers.fotmob.repository import MemoryFotMobRepository
        from scrapers.fotmob.service import FotMobIngestService
        from scrapers.fotmob.transport import canonicalize_target
        from tests.unit.scrapers.test_fotmob_service import (
            StubTransport,
            _competition_payload,
        )

        mod = self._module()

        def _attempt_for(*, evening_kickoff):
            payload = _competition_payload(47, "Premier League")
            if evening_kickoff is not None:
                extra = copy.deepcopy(payload["fixtures"]["allMatches"][0])
                extra["id"] = 300
                extra["pageUrl"] = "/matches/alpha-vs-beta/x#300"
                extra["status"]["finished"] = False
                extra["status"]["utcTime"] = evening_kickoff
                payload["fixtures"]["allMatches"].append(extra)
            responses = {
                canonicalize_target("allLeagues").canonical_url: {
                    "countries": [{"leagues": [{"id": 47, "name": "Premier League"}]}]
                },
                canonicalize_target("leagues", {"id": 47}).canonical_url: payload,
                canonicalize_target(
                    "matchDetails", {"matchId": "100"}
                ).canonical_url: {"general": {"matchId": 100},
                    "content": {"matchFacts": {"events": []}, "stats": {"x": 1}}
                },
            }
            service = FotMobIngestService(
                transport=StubTransport(responses),
                repository=MemoryFotMobRepository(),
                mode=RunMode.DAILY,
                budget=TransportBudget(max_requests=100, max_direct_bytes=10_000_000),
                run_id="cooldown-1",
                max_workers=1,
            )
            args = mod._argument_parser().parse_args(
                [
                    "--mode",
                    "refresh",
                    "--catalog-contract",
                    "fotmob-catalog-v1",
                    "--entities",
                    "season,matches",
                    "--run-id",
                    "cooldown-1",
                ]
            )
            _rc, report = _run_native_admitted(mod, args, service=service)
            return {
                attempt["competition_id"]: attempt
                for attempt in report["selection"]["scope_attempts"]
            }[47]

        def _cooldown(attempt):
            # Срок отсчитывается от начала работы над скоупом, а метка попытки
            # ставится в её конце, поэтому номинал недостижим на миллисекунды.
            started = datetime.fromisoformat(attempt["last_attempt_at"])
            due = datetime.fromisoformat(attempt["next_retry_at"])
            return due - started

        # Матч через 9 часов от «сейчас» — срок обязан лечь примерно на +12 ч.
        soon = (datetime.now(timezone.utc) + timedelta(hours=9)).strftime(
            "%Y-%m-%dT%H:%M:%S.000Z"
        )
        settled = _attempt_for(evening_kickoff=None)
        owing = _attempt_for(evening_kickoff=soon)

        assert settled["outcome"] == "success"
        assert owing["outcome"] == "success"
        assert timedelta(hours=47) < _cooldown(settled) <= timedelta(hours=48)
        assert timedelta(hours=11) < _cooldown(owing) <= timedelta(hours=12)

    @pytest.mark.unit
    def test_terminal_scope_is_counted_in_the_run_report(self):
        """Терминальный скоуп обязан быть виден числом, а не только цветом рана.

        Тихое терминальное выпадение турнира (B5) распознаётся по отчёту: если
        terminal только красит ран, но не попадает в scope_outcome_counts,
        мониторинг не отличит «один скоуп выпал» от «полоса не доехала».
        """

        from scrapers.fotmob.planner import RunMode, TransportBudget
        from scrapers.fotmob.repository import MemoryFotMobRepository
        from scrapers.fotmob.service import FotMobIngestService
        from scrapers.fotmob.transport import canonicalize_target
        from tests.unit.scrapers.test_fotmob_service import (
            StubTransport,
            _competition_payload,
        )

        mod = self._module()
        healthy = _competition_payload(48, "Second League")
        healthy["fixtures"]["allMatches"][0]["id"] = 200
        healthy["fixtures"]["allMatches"][0]["pageUrl"] = "/matches/alpha-vs-beta/x#200"
        responses = {
            canonicalize_target("allLeagues").canonical_url: {
                "countries": [
                    {
                        "leagues": [
                            {"id": 47, "name": "Premier League"},
                            {"id": 48, "name": "Second League"},
                        ]
                    }
                ]
            },
            canonicalize_target("leagues", {"id": 47}).canonical_url: (
                _competition_payload(47, "Premier League")
            ),
            canonicalize_target("leagues", {"id": 48}).canonical_url: healthy,
            canonicalize_target("matchDetails", {"matchId": "100"}).canonical_url: {"general": {"matchId": 100},
                "content": {"matchFacts": {"events": []}, "stats": {"x": 1}}
            },
            canonicalize_target("matchDetails", {"matchId": "200"}).canonical_url: {"general": {"matchId": 200},
                "content": {"matchFacts": {"events": []}, "stats": {"x": 1}}
            },
        }

        class BrokenCompletionService(FotMobIngestService):
            """Коммит завершения скоупа 47 срывается — ровно так рождается terminal."""

            def record_scope_completion(self, competition_id, *args, **kwargs):
                if int(competition_id) == 47:
                    raise RuntimeError("commit conflict")
                return super().record_scope_completion(
                    competition_id, *args, **kwargs
                )

        service = BrokenCompletionService(
            transport=StubTransport(dict(responses)),
            repository=MemoryFotMobRepository(),
            mode=RunMode.DAILY,
            budget=TransportBudget(max_requests=100, max_direct_bytes=10_000_000),
            run_id="terminal-1",
            max_workers=2,
        )
        args = mod._argument_parser().parse_args(
            [
                "--mode",
                "refresh",
                "--catalog-contract",
                "fotmob-catalog-v1",
                "--entities",
                "season,matches",
                "--run-id",
                "terminal-1",
            ]
        )

        rc, report = _run_native_admitted(mod, args, service=service)

        outcomes = {
            attempt["competition_id"]: attempt["outcome"]
            for attempt in report["selection"]["scope_attempts"]
        }
        assert outcomes[47] == "terminal"
        assert outcomes[48] == "success"
        assert report["selection"]["scope_outcome_counts"] == {
            "success": 1,
            "terminal": 1,
        }
        # Терминальный исход по-прежнему красит ран — счётчик его не смягчает.
        assert rc == 1
        assert report["status"] == "incomplete"

    @pytest.mark.unit
    def test_automatic_transport_absence_defers_scope_instead_of_killing_it(self):
        """404 по одной цели — повтор, а не смерть скоупа и цвета рана.

        Транспортное 204/404 не доказывает отсутствия сущности: tombstone
        ставит только entity-aware парсер по scoped-доказательству. Значит
        такой исход не может ни красить продвинувшийся ран, ни закрывать
        скоуп терминально с next_retry_at=None. 12.08 ровно так 134 × 404 по
        игрокам унесли скоуп 59=2026 и весь ран целиком (#1169).
        """

        from scrapers.fotmob.planner import RunMode, TransportBudget
        from scrapers.fotmob.repository import MemoryFotMobRepository
        from scrapers.fotmob.service import FotMobIngestService
        from scrapers.fotmob.transport import FetchOutcome, FetchResult, canonicalize_target
        from tests.unit.scrapers.test_fotmob_service import (
            StubTransport,
            _competition_payload,
        )

        mod = self._module()
        healthy = _competition_payload(48, "Second League")
        healthy["fixtures"]["allMatches"][0]["id"] = 200
        healthy["fixtures"]["allMatches"][0]["pageUrl"] = "/matches/alpha-vs-beta/x#200"
        absent_target = canonicalize_target("matchDetails", {"matchId": "100"})
        absent_match = FetchResult(
            outcome=FetchOutcome.NOT_AVAILABLE,
            target_key=absent_target.target_key,
            url=absent_target.canonical_url,
            http_status=404,
            json_data=None,
            body=None,
            attempts=1,
            retries=0,
            cache_hit=False,
            stale=False,
            terminal=True,
            etag=None,
            last_modified=None,
            raw_uri=None,
            content_hash=None,
            fetched_at=None,
            encoded_bytes=0,
            decoded_bytes=0,
            direct_bytes=0,
            proxy_bytes=0,
            error="FotMob returned 404",
        )
        responses = {
            canonicalize_target("allLeagues").canonical_url: {
                "countries": [
                    {
                        "leagues": [
                            {"id": 47, "name": "Premier League"},
                            {"id": 48, "name": "Second League"},
                        ]
                    }
                ]
            },
            canonicalize_target("leagues", {"id": 47}).canonical_url: (
                _competition_payload(47, "Premier League")
            ),
            canonicalize_target("leagues", {"id": 48}).canonical_url: healthy,
            absent_target.canonical_url: absent_match,
            canonicalize_target(
                "matchDetails", {"matchId": "200"}
            ).canonical_url: {"general": {"matchId": 200},
                "content": {"matchFacts": {"events": []}, "stats": {"x": 1}}
            },
        }
        service = FotMobIngestService(
            transport=StubTransport(dict(responses)),
            repository=MemoryFotMobRepository(),
            mode=RunMode.DAILY,
            budget=TransportBudget(max_requests=100, max_direct_bytes=10_000_000),
            run_id="absence-1",
            max_workers=2,
        )
        args = mod._argument_parser().parse_args(
            [
                "--mode",
                "refresh",
                "--catalog-contract",
                "fotmob-catalog-v1",
                "--entities",
                "season,matches",
                "--run-id",
                "absence-1",
            ]
        )

        rc, report = _run_native_admitted(mod, args, service=service)

        attempts = {
            attempt["competition_id"]: attempt
            for attempt in report["selection"]["scope_attempts"]
        }
        assert attempts[47]["outcome"] == "retryable"
        assert attempts[47]["next_retry_at"] is not None
        assert attempts[48]["outcome"] == "success"
        assert rc == 0, report["errors"]
        assert report["status"] == "partial_success"
        assert any(
            "unscoped transport absence (404)" in error for error in report["errors"]
        )
        assert not any(error.startswith("terminal:") for error in report["errors"])

    @pytest.mark.unit
    def test_automatic_competition_budget_rotates_after_repeated_failed_attempts(self):
        from scrapers.fotmob.planner import RunMode, TransportBudget
        from scrapers.fotmob.repository import MemoryFotMobRepository
        from scrapers.fotmob.service import FotMobIngestService
        from scrapers.fotmob.transport import canonicalize_target
        from tests.unit.scrapers.test_fotmob_service import (
            StubTransport,
            _competition_payload,
        )

        mod = self._module()
        payloads = {
            competition_id: _competition_payload(
                competition_id, f"Competition {competition_id}"
            )
            for competition_id in (47, 48, 49)
        }
        payloads[47]["allAvailableSeasons"] = "invalid"
        responses = {
            canonicalize_target("allLeagues").canonical_url: {
                "countries": [
                    {
                        "leagues": [
                            {"id": competition_id, "name": f"Competition {competition_id}"}
                            for competition_id in (47, 48, 49)
                        ]
                    }
                ]
            },
            **{
                canonicalize_target("leagues", {"id": competition_id}).canonical_url: payload
                for competition_id, payload in payloads.items()
            },
        }
        repository = MemoryFotMobRepository()
        single_attempt = MagicMock(wraps=repository.latest_entity_attempt)
        repository.latest_entity_attempt = single_attempt
        batch = MagicMock(wraps=repository.competition_discovery_times)
        repository.competition_discovery_times = batch
        attempted_prefixes = []

        def run_once(index, max_requests):
            service = FotMobIngestService(
                transport=StubTransport(dict(responses)),
                repository=repository,
                mode=RunMode.DAILY,
                budget=TransportBudget(
                    max_requests=max_requests,
                    max_direct_bytes=10_000_000,
                ),
                run_id=f"fair-{index}",
                max_workers=3,
            )
            discover = service.discover_competitions

            def capture(candidates, **kwargs):
                attempted_prefixes.append(
                    [item.competition.competition_id for item in candidates]
                )
                return discover(candidates, **kwargs)

            service.discover_competitions = MagicMock(side_effect=capture)
            args = mod._argument_parser().parse_args(
                [
                    "--mode",
                    "refresh",
                    "--catalog-contract",
                    "fotmob-catalog-v1",
                    "--entities",
                    "season",
                    "--run-id",
                    f"fair-{index}",
                ]
            )
            return _run_native_admitted(mod, args, service=service)

        results = [run_once(1, 5), *(run_once(index, 2) for index in range(2, 6))]

        assert attempted_prefixes == [[47], [48], [49], [47], [48]]
        assert single_attempt.call_count == 0
        assert batch.call_count == len(results)
        assert results[0][0] == 1  # malformed low-ID root is still a hard failure
        assert repository.latest_entity_attempt("competition_seasons", 47)[
            "status"
        ] == "schema_drift"

    @pytest.mark.unit
    def test_attempt_journal_survives_a_catalog_composition_change(self, monkeypatch):
        """История попыток обязана пережить появление нового турнира в каталоге.

        Контрактная подпись хеширует состав каталога, поэтому в августе, когда
        источник открывает сезоны пачками, она менялась почти каждый ран. Пока
        журнал жил под ней, второй попытки не наступало никогда: дыра источника
        не подтверждалась, скоуп оставался вечно retryable, а обход каждый раз
        начинал с головы очереди.
        """

        from scrapers.fotmob import planner
        from scrapers.fotmob.catalog_contract import catalog_contract_from_dict
        from scrapers.fotmob.planner import RunMode, TransportBudget
        from scrapers.fotmob.repository import MemoryFotMobRepository
        from scrapers.fotmob.service import FotMobIngestService
        from scrapers.fotmob.transport import canonicalize_target
        from tests.unit.scrapers.test_fotmob_service import (
            StubTransport,
            _competition_payload,
            _league_payload,
        )

        mod = self._module()
        missing_match = {"error": True, "message": "Data not found", "matchId": "100"}
        first_catalog = {
            "countries": [{"leagues": [{"id": 47, "name": "Premier League"}]}]
        }
        second_catalog = {
            "countries": [
                {
                    "leagues": [
                        {"id": 47, "name": "Premier League"},
                        {"id": 48, "name": "Championship"},
                    ]
                }
            ]
        }
        base_responses = {
            canonicalize_target("leagues", {"id": 47}).canonical_url: _league_payload(),
            canonicalize_target("leagues", {"id": 48}).canonical_url: (
                _competition_payload(48, "Championship")
            ),
            canonicalize_target(
                "matchDetails", {"matchId": "100"}
            ).canonical_url: missing_match,
        }
        repository = MemoryFotMobRepository()

        def run(catalog, run_id):
            responses = dict(base_responses)
            responses[canonicalize_target("allLeagues").canonical_url] = catalog
            service = FotMobIngestService(
                transport=StubTransport(responses),
                repository=repository,
                mode=RunMode.DAILY,
                budget=TransportBudget(max_requests=200, max_direct_bytes=10_000_000),
                run_id=run_id,
                max_workers=2,
            )
            args = mod._argument_parser().parse_args(
                [
                    "--mode",
                    "refresh",
                    "--catalog-contract",
                    "fotmob-catalog-v1",
                    "--entities",
                    "season,matches",
                    "--run-id",
                    run_id,
                ]
            )
            return _run_native_admitted(mod, args, service=service)

        first_rc, first_report = run(first_catalog, "composition-1")

        assert first_rc == 0, first_report["errors"]
        assert first_report["selection"]["scope_attempts"][0]["outcome"] == "retryable"

        real_datetime = datetime

        class FutureDatetime(datetime):
            @classmethod
            def now(cls, tz=None):
                return real_datetime.now(tz) + timedelta(hours=1)

        monkeypatch.setattr(planner, "datetime", FutureDatetime)
        second_rc, second_report = run(second_catalog, "composition-2")

        first_contract = catalog_contract_from_dict(
            first_report["selection"]["catalog_contract"]
        )
        second_contract = catalog_contract_from_dict(
            second_report["selection"]["catalog_contract"]
        )
        assert first_contract.plan_signature != second_contract.plan_signature

        attempts = {
            (attempt["competition_id"], attempt["source_season_key"]): attempt
            for attempt in second_report["selection"]["scope_attempts"]
        }
        gap = attempts[(47, "2025/2026")]
        assert gap["outcome"] == "source_gap"
        assert gap["attempt_count"] == 2
        # Наружу отчёт отдаёт контрактную подпись, под которой стартовал ран,
        # даже когда состояние прочитано из журнала прошлого рана.
        assert gap["plan_signature"] == second_contract.plan_signature
        assert second_rc == 0, second_report["errors"]

    @pytest.mark.unit
    def test_scope_attempts_evidence_is_bounded_by_the_current_contract(self):
        """Скоуп, выпавший из каталога, не тащит свою историю в отчёт.

        Журнал теперь общий для всех ранов полосы, а отчёт отвечает ровно за то
        обязательство, под которым ран стартовал: чужой скоуп в selection —
        это «scope attempt вне контракта» и красная приёмка.
        """

        from scrapers.fotmob.planner import RunMode, TransportBudget
        from scrapers.fotmob.repository import MemoryFotMobRepository
        from scrapers.fotmob.service import FotMobIngestService
        from scrapers.fotmob.transport import canonicalize_target
        from tests.unit.scrapers.test_fotmob_service import (
            StubTransport,
            _competition_payload,
            _league_payload,
        )

        mod = self._module()
        base_responses = {
            canonicalize_target("leagues", {"id": 47}).canonical_url: _league_payload(),
            canonicalize_target("leagues", {"id": 48}).canonical_url: (
                _competition_payload(48, "Championship")
            ),
        }
        repository = MemoryFotMobRepository()

        def run(leagues, run_id):
            responses = dict(base_responses)
            responses[canonicalize_target("allLeagues").canonical_url] = {
                "countries": [{"leagues": leagues}]
            }
            service = FotMobIngestService(
                transport=StubTransport(responses),
                repository=repository,
                mode=RunMode.DAILY,
                budget=TransportBudget(max_requests=200, max_direct_bytes=10_000_000),
                run_id=run_id,
                max_workers=2,
            )
            args = mod._argument_parser().parse_args(
                [
                    "--mode",
                    "refresh",
                    "--catalog-contract",
                    "fotmob-catalog-v1",
                    "--entities",
                    "season",
                    "--run-id",
                    run_id,
                ]
            )
            return _run_native_admitted(mod, args, service=service)

        first_rc, first_report = run(
            [{"id": 47, "name": "Premier League"}], "bounded-1"
        )
        assert first_rc == 0, first_report["errors"]
        assert [
            attempt["competition_id"]
            for attempt in first_report["selection"]["scope_attempts"]
        ] == [47]

        second_rc, second_report = run(
            [{"id": 48, "name": "Championship"}], "bounded-2"
        )

        assert second_rc == 0, second_report["errors"]
        assert [
            attempt["competition_id"]
            for attempt in second_report["selection"]["scope_attempts"]
        ] == [48]
        assert second_report["selection"]["deferrals"] == []

    @pytest.mark.unit
    def test_journal_signature_separates_the_two_automatic_lanes(self):
        """У полос `current` и `history` разные журналы, и это не случайность."""

        from scrapers.fotmob.catalog_contract import catalog_contract_from_dict
        from scrapers.fotmob.planner import (
            RunMode,
            TransportBudget,
            deterministic_plan_signature,
        )
        from scrapers.fotmob.repository import MemoryFotMobRepository
        from scrapers.fotmob.service import FotMobIngestService
        from scrapers.fotmob.transport import canonicalize_target
        from tests.unit.scrapers.test_fotmob_service import StubTransport, _league_payload

        mod = self._module()
        responses = {
            canonicalize_target("allLeagues").canonical_url: {
                "countries": [{"leagues": [{"id": 47, "name": "Premier League"}]}]
            },
            canonicalize_target("leagues", {"id": 47}).canonical_url: _league_payload(),
            canonicalize_target(
                "leagues", {"id": 47, "season": "2024/2025"}
            ).canonical_url: _league_payload("2024/2025"),
        }
        repository = MemoryFotMobRepository()

        def run(mode, run_id):
            service = FotMobIngestService(
                transport=StubTransport(dict(responses)),
                repository=repository,
                mode=RunMode.DAILY if mode == "refresh" else RunMode.BACKFILL,
                budget=TransportBudget(max_requests=200, max_direct_bytes=10_000_000),
                run_id=run_id,
                max_workers=2,
            )
            args = mod._argument_parser().parse_args(
                [
                    "--mode",
                    mode,
                    "--catalog-contract",
                    "fotmob-catalog-v1",
                    "--entities",
                    "season",
                    "--run-id",
                    run_id,
                ]
            )
            return _run_native_admitted(mod, args, service=service)

        current_rc, current_report = run("refresh", "lane-current")
        history_rc, history_report = run("backfill", "lane-history")

        assert current_rc == 0, current_report["errors"]
        assert history_rc == 0, history_report["errors"]
        assert current_report["selection"]["scope_lane"] == "current"
        assert history_report["selection"]["scope_lane"] == "history"

        contract = catalog_contract_from_dict(
            current_report["selection"]["catalog_contract"]
        )
        journals = {
            lane: deterministic_plan_signature(
                contract.entities,
                policy={**contract.entity_policy, "scope_lane": lane},
            )
            for lane in ("current", "history")
        }
        assert journals["current"] != journals["history"]
        # Сезон, закрытый текущей полосой, историческая не видит как закрытый:
        # у полос раздельная память, иначе после смены сезона история молча
        # пропускала бы то, что собиралось текущей.
        assert repository.completed_scope_keys(journals["current"]) == {
            (47, "2025/2026")
        }
        assert repository.completed_scope_keys(journals["history"]) == {
            (47, "2024/2025")
        }

    @pytest.mark.unit
    def test_automatic_history_credits_campaign_only_for_season_matches(self):
        """Три волны не повторяют закрытые кампанией семейства (#1287)."""

        from scrapers.fotmob.planner import (
            RunMode,
            TransportBudget,
            deterministic_plan_signature,
        )
        from scrapers.fotmob.repository import MemoryFotMobRepository
        from scrapers.fotmob.service import FotMobIngestService
        from scrapers.fotmob.transport import canonicalize_target
        from tests.unit.scrapers.test_fotmob_service import StubTransport, _league_payload

        mod = self._module()
        policy = {
            "match_policy": "finished_only",
            "leaderboard_policy": "all_advertised",
            "team_policy": "global_observed_snapshot",
            "player_policy": "global_observed_snapshot",
        }
        campaign_signature = deterministic_plan_signature(
            {"season", "matches"}, policy=policy
        )
        assert campaign_signature == (
            "fmplan1-15baa7dff09f3aae879da775d8684bc4c4b4d6803e821f40c79f36a7cae7054b"
        )
        root = _league_payload()
        root["allAvailableSeasons"] = ["2025/2026", "2024/2025"]
        responses = {
            canonicalize_target("allLeagues").canonical_url: {
                "countries": [{"leagues": [{"id": 47, "name": "Premier League"}]}]
            },
            canonicalize_target("leagues", {"id": 47}).canonical_url: root,
            canonicalize_target(
                "leagues", {"id": 47, "season": "2024/2025"}
            ).canonical_url: _league_payload("2024/2025"),
            "https://data.fotmob.com/stats/47/season/goals.json": {"TopLists": []},
        }
        repository = MemoryFotMobRepository()
        campaign_service = FotMobIngestService(
            transport=StubTransport({}),
            repository=repository,
            mode=RunMode.BACKFILL,
            budget=TransportBudget(max_requests=0, max_direct_bytes=0),
            run_id="campaign-completion",
        )
        campaign_service.record_scope_completion(
            47,
            "2024/2025",
            plan_signature=campaign_signature,
            coverage={"scope_entities": ["matches", "season"]},
            counts={"matches": 1},
        )
        original_campaign_commits = [
            commit
            for commit in repository.commits
            if commit.target_type == "scope_completion"
            and commit.entity_id == campaign_signature
        ]

        exact_reports = []
        exact_transports = []
        for wave in range(1, 4):
            transport = StubTransport(dict(responses))
            service = FotMobIngestService(
                transport=transport,
                repository=repository,
                mode=RunMode.BACKFILL,
                budget=TransportBudget(
                    max_requests=100,
                    max_direct_bytes=10_000_000,
                ),
                run_id=f"history-exact-bridge-{wave}",
                max_workers=2,
            )
            args = mod._argument_parser().parse_args(
                [
                    "--mode",
                    "backfill",
                    "--catalog-contract",
                    "fotmob-catalog-v1",
                    "--entities",
                    "season,matches",
                    "--run-id",
                    f"history-exact-bridge-{wave}",
                ]
            )
            rc, report = _run_native_admitted(mod, args, service=service)
            assert rc == 0, report["errors"]
            exact_reports.append(report)
            exact_transports.append(transport)

        assert all(
            report["selection"]["planned_scopes"] == []
            for report in exact_reports
        )
        assert all(
            not any("matchDetails" in url for url, _replay in transport.calls)
            for transport in exact_transports
        )
        for report in exact_reports:
            bridge = self._season_work_plan(report)["metadata"][
                "campaign_completion_bridge"
            ]
            assert bridge["credited_family_scopes"] == {
                "matches": 1,
                "season": 1,
            }
            assert bridge["replanned_family_scopes"] == {
                "matches": 0,
                "season": 0,
            }

        reports = []
        transports = []
        services = []
        for wave in range(1, 4):
            transport = StubTransport(dict(responses))
            service = FotMobIngestService(
                transport=transport,
                repository=repository,
                mode=RunMode.BACKFILL,
                budget=TransportBudget(
                    max_requests=100,
                    max_direct_bytes=10_000_000,
                ),
                run_id=f"history-bridge-{wave}",
                max_workers=2,
            )
            original_sync_leaderboards = service.sync_leaderboards
            service.sync_leaderboards = MagicMock(
                side_effect=original_sync_leaderboards
            )
            original_sync_season = service.sync_season
            service.sync_season = MagicMock(side_effect=original_sync_season)
            original_read_dependency = service.read_season_dependency
            service.read_season_dependency = MagicMock(
                side_effect=original_read_dependency
            )
            args = mod._argument_parser().parse_args(
                [
                    "--mode",
                    "backfill",
                    "--catalog-contract",
                    "fotmob-catalog-v1",
                    "--entities",
                    "season,leaderboards,matches",
                    "--run-id",
                    f"history-bridge-{wave}",
                ]
            )
            rc, report = _run_native_admitted(mod, args, service=service)
            assert rc == 0, report["errors"]
            reports.append(report)
            transports.append(transport)
            services.append(service)

        assert reports[0]["selection"]["planned_scopes"] == ["47=2024/2025"]
        assert reports[1]["selection"]["planned_scopes"] == []
        assert reports[2]["selection"]["planned_scopes"] == []
        assert services[0].sync_leaderboards.call_count == 1
        assert all(service.sync_season.call_count == 0 for service in services)
        assert [
            service.read_season_dependency.call_count for service in services
        ] == [1, 0, 0]
        assert all(
            not any("matchDetails" in url for url, _replay in transport.calls)
            for transport in transports
        )
        for report in reports:
            bridge = self._season_work_plan(report)["metadata"][
                "campaign_completion_bridge"
            ]
            assert bridge["plan_signature"] == campaign_signature
            assert bridge["scope_entities"] == ["matches", "season"]
            assert bridge["replanned_family_scopes"] == {
                "matches": 0,
                "season": 0,
            }
            assert bridge["replanned_family_scope_tokens"] == {
                "matches": [],
                "season": [],
            }
        assert [
            self._season_work_plan(report)["metadata"]["campaign_completion_bridge"][
                "planned_for_remaining_families"
            ]
            for report in reports
        ] == [1, 0, 0]
        assert not [
            commit
            for commit in repository.commits
            if commit.target_type == "league_season"
        ]

        campaign_commits = [
            commit
            for commit in repository.commits
            if commit.target_type == "scope_completion"
            and commit.entity_id == campaign_signature
        ]
        assert campaign_commits == original_campaign_commits
        history_signature = self._season_work_plan(reports[0])["metadata"][
            "journal_plan_signature"
        ]
        assert history_signature != campaign_signature
        assert repository.completed_scope_keys(history_signature) == {(47, "2024/2025")}
        history_completion = next(
            commit
            for commit in repository.commits
            if commit.target_type == "scope_completion"
            and commit.entity_id == history_signature
        )
        assert history_completion.capabilities["coverage"]["scope_entities"] == [
            "leaderboards",
            "matches",
            "season",
        ]

    @pytest.mark.unit
    def test_automatic_history_does_not_credit_another_completion_signature(self):
        """Bridge не превращается в безусловный union журналов."""

        from scrapers.fotmob.planner import (
            RunMode,
            TransportBudget,
            deterministic_plan_signature,
        )
        from scrapers.fotmob.repository import (
            ManifestStatus,
            MemoryFotMobRepository,
            TargetCommit,
        )
        from scrapers.fotmob.service import FotMobIngestService
        from scrapers.fotmob.transport import canonicalize_target
        from tests.unit.scrapers.test_fotmob_service import (
            StubTransport,
            _league_payload,
        )

        mod = self._module()
        policy = {
            "match_policy": "finished_only",
            "leaderboard_policy": "all_advertised",
            "team_policy": "global_observed_snapshot",
            "player_policy": "global_observed_snapshot",
        }
        wrong_signature = deterministic_plan_signature({"season"}, policy=policy)
        root = _league_payload()
        root["allAvailableSeasons"] = ["2025/2026", "2024/2025"]
        responses = {
            canonicalize_target("allLeagues").canonical_url: {
                "countries": [{"leagues": [{"id": 47, "name": "Premier League"}]}]
            },
            canonicalize_target("leagues", {"id": 47}).canonical_url: root,
            canonicalize_target(
                "leagues", {"id": 47, "season": "2024/2025"}
            ).canonical_url: _league_payload("2024/2025"),
            canonicalize_target("matchDetails", {"matchId": "100"}).canonical_url: {"general": {"matchId": 100},
                "content": {"matchFacts": {"events": []}}
            },
        }
        repository = MemoryFotMobRepository()
        repository.record(
            TargetCommit(
                run_id="other-plan",
                target_type="scope_completion",
                target_key="a" * 64,
                status=ManifestStatus.SUCCESS,
                competition_id="47",
                source_season_key="2024/2025",
                entity_id=wrong_signature,
                content_hash="b" * 64,
                capabilities={"coverage": {"scope_entities": ["season"]}},
            )
        )
        transport = StubTransport(responses)
        service = FotMobIngestService(
            transport=transport,
            repository=repository,
            mode=RunMode.BACKFILL,
            budget=TransportBudget(max_requests=100, max_direct_bytes=10_000_000),
            run_id="history-no-union",
            max_workers=2,
        )
        args = mod._argument_parser().parse_args(
            [
                "--mode",
                "backfill",
                "--catalog-contract",
                "fotmob-catalog-v1",
                "--entities",
                "season,matches",
                "--run-id",
                "history-no-union",
            ]
        )

        rc, report = _run_native_admitted(mod, args, service=service)

        assert rc == 0, report["errors"]
        assert any("matchDetails" in url for url, _replay in transport.calls)
        bridge = self._season_work_plan(report)["metadata"][
            "campaign_completion_bridge"
        ]
        assert bridge["eligible_scopes"] == 0

    @pytest.mark.unit
    def test_stale_deferrals_do_not_leak_into_the_next_runs_evidence(self):
        """Отсрочка прошлого окна не должна становиться доказательством этого.

        Журнал переживает раны, поэтому скоуп, отложенный по бюджету вчера,
        так и лежит в карте состояний со статусом `deferred`. Если отчёт
        возьмёт его из карты, приёмка справедливо ответит «deferred scope
        lacks explicit budget/deadline evidence»: в этом ране такой отсрочки
        не было, обосновать её нечем.
        """

        from scripts.fotmob_catalog_acceptance import validate_report
        from scrapers.fotmob.planner import RunMode, TransportBudget
        from scrapers.fotmob.repository import MemoryFotMobRepository
        from scrapers.fotmob.service import FotMobIngestService
        from scrapers.fotmob.transport import canonicalize_target
        from tests.unit.scrapers.test_fotmob_service import (
            StubTransport,
            _competition_payload,
            _league_payload,
        )

        mod = self._module()
        responses = {
            canonicalize_target("allLeagues").canonical_url: {
                "countries": [
                    {
                        "leagues": [
                            {"id": 47, "name": "Premier League"},
                            {"id": 48, "name": "Championship"},
                        ]
                    }
                ]
            },
            canonicalize_target("leagues", {"id": 47}).canonical_url: _league_payload(),
            canonicalize_target("leagues", {"id": 48}).canonical_url: (
                _competition_payload(48, "Championship")
            ),
        }
        repository = MemoryFotMobRepository()

        def run(run_id, season_limit):
            service = FotMobIngestService(
                transport=StubTransport(dict(responses)),
                repository=repository,
                mode=RunMode.DAILY,
                budget=TransportBudget(max_requests=200, max_direct_bytes=10_000_000),
                run_id=run_id,
                max_workers=2,
            )
            args = mod._argument_parser().parse_args(
                [
                    "--mode",
                    "refresh",
                    "--catalog-contract",
                    "fotmob-catalog-v1",
                    "--entities",
                    "season",
                    "--season-limit",
                    str(season_limit),
                    "--run-id",
                    run_id,
                ]
            )
            return _run_native_admitted(mod, args, service=service)

        first_rc, first_report = run("stale-deferral-1", 1)
        assert first_rc == 0, first_report["errors"]
        first_outcomes = {
            attempt["competition_id"]: attempt["outcome"]
            for attempt in first_report["selection"]["scope_attempts"]
        }
        assert sorted(first_outcomes.values()) == ["deferred", "success"]

        # Второй ран стартует раньше, чем наступил повтор отложенного скоупа:
        # планировать ему нечего, и своих отсрочек у него нет.
        second_rc, second_report = run("stale-deferral-2", 0)

        assert second_rc == 0, second_report["errors"]
        assert second_report["selection"]["deferrals"] == []
        assert second_report["selection"]["scope_attempts"] == []
        accepted = validate_report(second_report, require_full_completion=False)
        assert accepted.ok, accepted.errors

    @pytest.mark.unit
    def test_drained_transfer_lane_reports_durable_coverage(self):
        """Дренированный бэкфил обязан доказать покрытие уже закрытых потоков.

        Под стабильной подписью бэкфил больше не перезабирает завершённые
        трансферы, поэтому список этого рана перестал совпадать с included_ids.
        Приёмка спрашивает именно про обязательство: без накопительного
        доказательства зелёный ран дренированной полосы краснел бы на
        «transfer completion evidence is incomplete».
        """

        from scrapers.fotmob.planner import RunMode, TransportBudget
        from scrapers.fotmob.repository import MemoryFotMobRepository
        from scrapers.fotmob.service import FotMobIngestService
        from scrapers.fotmob.transport import canonicalize_target
        from tests.unit.scrapers.test_fotmob_service import (
            StubTransport,
            _league_payload,
        )

        mod = self._module()
        responses = {
            canonicalize_target("allLeagues").canonical_url: {
                "countries": [{"leagues": [{"id": 47, "name": "Premier League"}]}]
            },
            canonicalize_target("leagues", {"id": 47}).canonical_url: _league_payload(),
            canonicalize_target(
                "leagues", {"id": 47, "season": "2024/2025"}
            ).canonical_url: _league_payload("2024/2025"),
            canonicalize_target(
                "transfers", {"leagueIds": "47", "page": 1}
            ).canonical_url: {"hits": 0, "page": 1, "transfers": []},
        }
        repository = MemoryFotMobRepository()

        def run(run_id):
            service = FotMobIngestService(
                transport=StubTransport(dict(responses)),
                repository=repository,
                mode=RunMode.BACKFILL,
                budget=TransportBudget(max_requests=200, max_direct_bytes=10_000_000),
                run_id=run_id,
                max_workers=2,
            )
            args = mod._argument_parser().parse_args(
                [
                    "--mode",
                    "backfill",
                    "--catalog-contract",
                    "fotmob-catalog-v1",
                    "--entities",
                    "season,transfers",
                    "--run-id",
                    run_id,
                ]
            )
            return _run_native_admitted(mod, args, service=service)

        first_rc, first_report = run("drained-1")
        assert first_rc == 0, first_report["errors"]
        assert first_report["selection"]["completed_transfer_competition_ids"] == [47]

        second_rc, second_report = run("drained-2")

        assert second_rc == 0, second_report["errors"]
        assert second_report["selection"]["completed_transfer_competition_ids"] == [47]

    @pytest.mark.unit
    def test_automatic_backfill_filters_retired_transfer_completions_and_uses_buffered_catalog_evidence(
        self, monkeypatch
    ):
        from scrapers.fotmob.planner import RunMode, TransportBudget
        from scrapers.fotmob.repository import MemoryFotMobRepository
        from scrapers.fotmob.service import FotMobIngestService
        from scrapers.fotmob.transport import canonicalize_target
        from scripts.fotmob_catalog_acceptance import validate_report
        from tests.unit.scrapers.test_fotmob_service import (
            StubTransport,
            _league_payload,
        )

        mod = self._module()

        def league_payload(competition_id: int, name: str, *, gender: str | None = "male"):
            payload = _league_payload()
            payload["details"]["id"] = competition_id
            payload["details"]["name"] = name
            payload["details"]["gender"] = gender
            return payload

        season_2024 = _league_payload("2024/2025")
        season_2024_276 = league_payload(276, "Super Cup")
        season_2024_276["details"]["selectedSeason"] = "2024/2025"
        responses = {
            canonicalize_target("allLeagues").canonical_url: {
                "countries": [
                    {
                        "leagues": [
                            {"id": 47, "name": "Premier League"},
                            {"id": 276, "name": "Super Cup"},
                        ]
                    }
                ]
            },
            canonicalize_target("leagues", {"id": 47}).canonical_url: league_payload(
                47, "Premier League"
            ),
            canonicalize_target(
                "leagues", {"id": 47, "season": "2024/2025"}
            ).canonical_url: season_2024,
            canonicalize_target("leagues", {"id": 276}).canonical_url: league_payload(
                276, "Super Cup"
            ),
            canonicalize_target(
                "leagues", {"id": 276, "season": "2024/2025"}
            ).canonical_url: season_2024_276,
            canonicalize_target(
                "transfers", {"leagueIds": "47", "page": 1}
            ).canonical_url: {"hits": 0, "page": 1, "transfers": []},
            canonicalize_target(
                "transfers", {"leagueIds": "276", "page": 1}
            ).canonical_url: {"hits": 0, "page": 1, "transfers": []},
        }
        repository = MemoryFotMobRepository()

        def run(run_id: str):
            service = FotMobIngestService(
                transport=StubTransport(dict(responses)),
                repository=repository,
                mode=RunMode.BACKFILL,
                budget=TransportBudget(max_requests=200, max_direct_bytes=10_000_000),
                run_id=run_id,
                max_workers=2,
            )
            args = mod._argument_parser().parse_args(
                [
                    "--mode",
                    "backfill",
                    "--catalog-contract",
                    "fotmob-catalog-v1",
                    "--entities",
                    "season,transfers",
                    "--run-id",
                    run_id,
                ]
            )
            return _run_native_admitted(mod, args, service=service)

        first_rc, first_report = run("shrink-1")
        assert first_rc == 0, first_report["errors"]
        assert first_report["selection"]["completed_transfer_competition_ids"] == [47, 276]

        # Simulate upstream dropping gender metadata on 276 while repository
        # reads still see the pre-flush snapshot until flush() runs.
        responses[
            canonicalize_target("leagues", {"id": 276}).canonical_url
        ] = league_payload(276, "Super Cup", gender=None)
        pre_flush_evidence = repository.latest_scope_evidence({47, 276})
        flushed = False
        real_latest = repository.latest_scope_evidence
        real_flush = repository.flush

        def wrapped_latest(ids):
            if flushed:
                return real_latest(ids)
            return {
                cid: pre_flush_evidence[cid]
                for cid in ids
                if cid in pre_flush_evidence
            }

        def wrapped_flush(*args, **kwargs):
            nonlocal flushed
            flushed = True
            return real_flush(*args, **kwargs)

        monkeypatch.setattr(repository, "latest_scope_evidence", wrapped_latest)
        monkeypatch.setattr(repository, "flush", wrapped_flush)
        monkeypatch.setattr(mod, "BACKFILL_DISCOVERY_REUSE_TTL", None)

        second_rc, second_report = run("shrink-2")

        assert second_rc == 0, second_report["errors"]
        assert second_report["selection"]["catalog_contract"]["included_ids"] == [47]
        assert second_report["selection"]["completed_transfer_competition_ids"] == [47]
        assert {
            d["competition_id"]
            for d in second_report["selection"]["catalog_decisions"]
            if d["decision"] == "included"
        } == {47}
        accepted = validate_report(second_report, require_full_completion=False)
        assert accepted.ok is True, accepted.errors

    @pytest.mark.unit
    def test_automatic_transfer_completion_uses_catalog_contract_signature(self):
        from scrapers.fotmob.catalog_contract import catalog_contract_from_dict
        from scrapers.fotmob.planner import deterministic_plan_signature
        from scrapers.fotmob.transport import canonicalize_target
        from tests.unit.scrapers.test_fotmob_service import _league_payload, _service

        mod = self._module()
        responses = {
            canonicalize_target("allLeagues").canonical_url: {
                "countries": [{"leagues": [{"id": 47, "name": "Premier League"}]}]
            },
            canonicalize_target("leagues", {"id": 47}).canonical_url: _league_payload(),
            canonicalize_target(
                "transfers", {"leagueIds": "47", "page": 1, "last": "1year"}
            ).canonical_url: {"hits": 0, "page": 1, "transfers": []},
        }
        service, _, repository = _service(responses)
        args = mod._argument_parser().parse_args(
            [
                "--mode",
                "refresh",
                "--catalog-contract",
                "fotmob-catalog-v1",
                "--entities",
                "season,transfers",
            ]
        )

        rc, report = _run_native_admitted(mod, args, service=service)

        assert rc == 0, report["errors"]
        selection = report["selection"]
        contract = catalog_contract_from_dict(selection["catalog_contract"])
        assert contract.entities == ("season", "transfers")
        assert contract.entity_policy["transfer_policy"] == {
            "window": "1year",
            "pagination": "unique_hits",
            "completion_scope": "included_ids",
            "completion_signature": "catalog_contract",
        }
        assert selection["transfer_plan_signature"] == contract.plan_signature
        assert selection["completed_transfer_competition_ids"] == [47]
        # Отчёт доказывает контракт, а журнал живёт под стабильной подписью:
        # контентная менялась бы при каждом изменении состава каталога и
        # обнуляла бы историю завершений.
        journal_signature = deterministic_plan_signature(
            contract.entities,
            policy={**contract.entity_policy, "scope_lane": "current"},
        )
        assert journal_signature != contract.plan_signature
        assert repository.completed_competition_ids(journal_signature) == {47}
        assert repository.completed_competition_ids(contract.plan_signature) == set()

    @pytest.mark.unit
    def test_direct_cli_requires_exact_publication_and_matching_run_id(
        self, monkeypatch
    ):
        mod = self._module()
        parser = mod._argument_parser()

        with pytest.raises(SystemExit):
            mod._validate_args(parser, parser.parse_args(["--mode", "daily"]))

        publication_args, publication = _publication_cli(monkeypatch)
        daily_args = _daily_cli(monkeypatch)
        args = parser.parse_args(["--mode", "daily", *daily_args, *publication_args])
        assert mod._validate_args(parser, args) == publication

        args = parser.parse_args(
            [
                "--mode",
                "daily",
                *daily_args,
                *publication_args,
                "--run-id",
                "11111111-1111-4111-8111-111111111111",
            ]
        )
        with pytest.raises(SystemExit):
            mod._validate_args(parser, args)

    @pytest.mark.unit
    def test_daily_contract_path_drift_fails_before_writer_or_service(
        self, monkeypatch, tmp_path
    ):
        mod = self._module()
        publication_args, _publication = _publication_cli(monkeypatch)
        daily_args = _daily_cli(monkeypatch)
        alternate = tmp_path / "same-bytes.txt"
        alternate.write_bytes(
            Path(
                daily_args[daily_args.index("--competition-scope-file") + 1]
            ).read_bytes()
        )
        daily_args[daily_args.index("--competition-scope-file") + 1] = str(alternate)
        writer = MagicMock()
        service = MagicMock()
        monkeypatch.setattr(mod, "_native_writer_fence", writer)
        monkeypatch.setattr(mod, "_build_native_service", service)
        monkeypatch.setattr(
            sys,
            "argv",
            [
                "run_fotmob_scraper.py",
                "--mode",
                "daily",
                *daily_args,
                *publication_args,
            ],
        )

        with pytest.raises(SystemExit):
            mod.main()

        writer.assert_not_called()
        service.assert_not_called()

    @pytest.mark.unit
    def test_source_refresh_cli_rejects_profile_or_scope_widening(self, monkeypatch):
        mod = self._module()
        publication_args, publication = _publication_cli(monkeypatch)
        parser = mod._argument_parser()
        args = parser.parse_args(
            ["--mode", "backfill", *_source_refresh_cli(), *publication_args]
        )

        assert mod._validate_args(parser, args) == publication
        assert args.source_refresh_contract["target_count"] == 7
        assert args.source_refresh_contract["player_ids"] == [
            302783,
            798654,
            863822,
            1025603,
            1074750,
            1292100,
            1334842,
        ]

        rejected = (
            ["--source-refresh-profile", "$(touch /tmp/not-allowed)"],
            ["--scope", "47=2026/2027"],
            ["--entities", "players,teams"],
            ["--player-limit", "7"],
            ["--max-requests", "63"],
            ["--next-build-id", "operator-build"],
        )
        base = _source_refresh_cli()
        for replacement in rejected:
            option = replacement[0]
            mutated = list(base)
            if option in mutated:
                mutated[mutated.index(option) + 1] = replacement[1]
            else:
                mutated.extend(replacement)
            with pytest.raises(SystemExit):
                candidate = parser.parse_args(
                    ["--mode", "backfill", *mutated, *publication_args]
                )
                mod._validate_args(parser, candidate)

    @pytest.mark.unit
    def test_source_refresh_runs_only_fixed_players_and_forces_retry_observation(
        self, monkeypatch
    ):
        from scrapers.fotmob.planner import RunMode
        from scrapers.fotmob.service import OperationResult
        from tests.unit.scrapers.test_fotmob_service import _service

        mod = self._module()
        publication_args, _publication = _publication_cli(monkeypatch)
        parser = mod._argument_parser()
        args = parser.parse_args(
            ["--mode", "backfill", *_source_refresh_cli(), *publication_args]
        )
        mod._validate_args(parser, args)
        service, _transport, repository = _service({}, mode=RunMode.BACKFILL)
        repository.ensure_current_views = MagicMock(return_value=[])
        service.discover_catalog = MagicMock(
            side_effect=AssertionError("source refresh must not discover catalog")
        )
        outcomes = [
            {"player_id": player_id, "status": "success"}
            for player_id in args.source_refresh_contract["player_ids"]
        ]
        service.sync_player_snapshots = MagicMock(
            return_value=OperationResult(
                "player_snapshots",
                attempted=7,
                succeeded=7,
                metadata={"terminal_outcomes": outcomes},
            )
        )

        rc, report = _run_native_admitted(mod, args, service=service)

        assert rc == 0, report["errors"]
        assert report["selection"]["entities"] == ["players"]
        assert report["selection"]["explicit_scopes"] == []
        assert len(report["selection"]["target_outcomes"]) == 7
        service.sync_player_snapshots.assert_called_once_with(
            args.source_refresh_contract["player_ids"],
            force_refresh=True,
            capture_terminal_outcomes=True,
        )
        service.discover_catalog.assert_not_called()

    @pytest.mark.unit
    def test_player_collector_cli_is_exact_and_rejects_widening(self, monkeypatch):
        from scrapers.fotmob.player_collector import PLAYER_COLLECTOR_MODE

        mod = self._module()
        publication_args, publication = _publication_cli(monkeypatch)
        parser = mod._argument_parser()
        base = _player_collector_cli()
        args = parser.parse_args(
            ["--mode", PLAYER_COLLECTOR_MODE, *base, *publication_args]
        )

        assert mod._validate_args(parser, args) == publication

        orchestrated_args = parser.parse_args(
            [
                "--mode",
                PLAYER_COLLECTOR_MODE,
                *base,
                "--deadline",
                "2026-08-08T19:15:00+00:00",
                *publication_args,
            ]
        )
        assert mod._validate_args(parser, orchestrated_args) == publication
        assert orchestrated_args.deadline_at == datetime(2026, 8, 8, 19, 15)

        rejected = (
            ["--scope", "47=2026/2027"],
            ["--catalog-contract", "fotmob-catalog-v1"],
            ["--entities", "players,teams"],
            ["--competition-limit", "1"],
            ["--season-limit", "1"],
            ["--match-limit", "1"],
            ["--team-limit", "1"],
            ["--player-limit", str(args.player_limit - 1)],
            ["--max-requests", str(args.max_requests - 1)],
            ["--max-direct-mib", str(args.max_direct_mib + 1)],
            ["--requests-per-minute", str(args.requests_per_minute + 1)],
            ["--max-attempts", "3"],
            ["--workers", "5"],
            ["--next-build-id", "operator-build"],
            ["--deadline", "2026-08-22T00:00:00Z"],
            ["--daily-contract", "fotmob-daily-v1"],
        )
        for replacement in rejected:
            option = replacement[0]
            mutated = list(base)
            if option in mutated:
                mutated[mutated.index(option) + 1] = replacement[1]
            else:
                mutated.extend(replacement)
            with pytest.raises(SystemExit):
                candidate = parser.parse_args(
                    [
                        "--mode",
                        PLAYER_COLLECTOR_MODE,
                        *mutated,
                        *publication_args,
                    ]
                )
                mod._validate_args(parser, candidate)

    @pytest.mark.unit
    def test_player_collector_fetches_only_selected_missing_players(self, monkeypatch):
        from scrapers.fotmob.player_collector import (
            PLAYER_COLLECTOR_MODE,
            PLAYER_COLLECTOR_PROFILE,
            player_collector_ids_sha256,
            player_collector_plan_signature,
        )
        from scrapers.fotmob.planner import RunMode
        from scrapers.fotmob.service import OperationResult
        from tests.unit.scrapers.test_fotmob_service import _service

        mod = self._module()
        publication_args, _publication = _publication_cli(monkeypatch)
        parser = mod._argument_parser()
        args = parser.parse_args(
            [
                "--mode",
                PLAYER_COLLECTOR_MODE,
                *_player_collector_cli(),
                *publication_args,
            ]
        )
        mod._validate_args(parser, args)
        service, _transport, repository = _service({}, mode=RunMode.DAILY)
        repository.missing_current_squad_player_ids = MagicMock(return_value=[21, 40])
        repository.ensure_current_views = MagicMock(return_value=[])
        service.discover_catalog = MagicMock(
            side_effect=AssertionError("player collector must not discover catalog")
        )
        outcomes = [
            {"player_id": 21, "status": "success"},
            {"player_id": 40, "status": "not_available"},
        ]
        service.sync_player_snapshots = MagicMock(
            return_value=OperationResult(
                "player_snapshots",
                attempted=2,
                succeeded=1,
                not_available=1,
                metadata={
                    "terminal_outcomes": outcomes,
                    "intentional_not_available": 1,
                    "typed_snapshot_writes": 1,
                },
            )
        )

        rc, report = _run_native_admitted(mod, args, service=service)

        assert rc == 0, report["errors"]
        assert service.deadline_at is None
        assert report["mode"] == PLAYER_COLLECTOR_MODE
        assert report["selection"] == {
            "profile": PLAYER_COLLECTOR_PROFILE,
            "entities": ["players"],
            "explicit_scopes": [],
            "competition_limit": 0,
            "season_limit": 0,
            "planned_scopes": [],
            "completed_scopes": [],
            "completed_transfer_competition_ids": [],
            "requests_per_minute": args.requests_per_minute,
            "scope_plan_signature": player_collector_plan_signature([21, 40]),
            "player_collector": {
                "profile": PLAYER_COLLECTOR_PROFILE,
                "player_ids": [21, 40],
                "player_count": 2,
                "player_ids_sha256": player_collector_ids_sha256([21, 40]),
                "player_limit": args.player_limit,
            },
            "target_outcomes": outcomes,
        }
        repository.missing_current_squad_player_ids.assert_called_once_with(
            args.player_limit
        )
        service.sync_player_snapshots.assert_called_once_with(
            [21, 40],
            force_refresh=True,
            repair_missing_snapshot=True,
            capture_terminal_outcomes=True,
        )
        service.discover_catalog.assert_not_called()

    @pytest.mark.unit
    def test_player_collector_empty_backlog_is_green_without_network(self, monkeypatch):
        from scrapers.fotmob.player_collector import PLAYER_COLLECTOR_MODE
        from scrapers.fotmob.planner import RunMode
        from tests.unit.scrapers.test_fotmob_service import _service

        mod = self._module()
        publication_args, _publication = _publication_cli(monkeypatch)
        parser = mod._argument_parser()
        args = parser.parse_args(
            [
                "--mode",
                PLAYER_COLLECTOR_MODE,
                *_player_collector_cli(),
                "--deadline",
                "2026-08-08T19:15:00+00:00",
                *publication_args,
            ]
        )
        mod._validate_args(parser, args)
        service, transport, repository = _service({}, mode=RunMode.DAILY)
        repository.missing_current_squad_player_ids = MagicMock(return_value=[])
        repository.ensure_current_views = MagicMock(return_value=[])
        service.discover_catalog = MagicMock(
            side_effect=AssertionError("player collector must not discover catalog")
        )

        rc, report = _run_native_admitted(mod, args, service=service)

        assert rc == 0, report["errors"]
        assert service.deadline_at == datetime(2026, 8, 8, 19, 15)
        player_operation = next(
            operation
            for operation in report["operations"]
            if operation["entity"] == "player_snapshots"
        )
        assert player_operation["attempted"] == 0
        assert report["selection"]["player_collector"]["player_ids"] == []
        assert transport.calls == []
        service.discover_catalog.assert_not_called()

    @pytest.mark.unit
    def test_player_collector_emits_partial_success_when_deadline_defers_remaining_players(
        self, monkeypatch
    ):
        from scrapers.fotmob.player_collector import PLAYER_COLLECTOR_MODE
        from scrapers.fotmob.planner import RunMode
        from scrapers.fotmob.service import OperationResult
        from tests.unit.scrapers.test_fotmob_service import _service

        mod = self._module()
        publication_args, _publication = _publication_cli(monkeypatch)
        parser = mod._argument_parser()
        args = parser.parse_args(
            [
                "--mode",
                PLAYER_COLLECTOR_MODE,
                *_player_collector_cli(),
                "--deadline",
                "2026-08-08T19:15:00+00:00",
                *publication_args,
            ]
        )
        mod._validate_args(parser, args)
        service, _transport, repository = _service({}, mode=RunMode.DAILY)
        repository.missing_current_squad_player_ids = MagicMock(return_value=[21, 40])
        repository.ensure_current_views = MagicMock(return_value=[])
        outcomes = [
            {"player_id": 21, "status": "success"},
            {"player_id": 40, "status": "deferred"},
        ]
        service.sync_player_snapshots = MagicMock(
            return_value=OperationResult(
                "player_snapshots",
                attempted=2,
                succeeded=1,
                metadata={
                    "terminal_outcomes": outcomes,
                    "typed_snapshot_writes": 1,
                    "deferred_reason": "deadline",
                    "deferred_by_deadline": 1,
                },
            )
        )

        rc, report = _run_native_admitted(mod, args, service=service)

        assert rc == 0, report["errors"]
        assert report["status"] == "partial_success"
        assert report["complete"] is False
        assert report["selection"]["deferred_reason"] == "deadline"
        assert report["selection"]["deferred_count"] == 1
        assert report["selection"]["target_outcomes"] == outcomes

    @pytest.mark.unit
    @pytest.mark.parametrize("inject_service", [False, True])
    def test_native_service_cannot_run_outside_writer_guard(
        self, monkeypatch, inject_service
    ):
        mod = self._module()
        publication_args, publication = _publication_cli(monkeypatch)
        daily_args = _daily_cli(monkeypatch)
        args = mod._argument_parser().parse_args(
            ["--mode", "daily", *daily_args, *publication_args]
        )
        args.publication_generation_id = publication["generation_id"]
        build = MagicMock()
        service = MagicMock() if inject_service else None
        monkeypatch.setattr(mod, "_build_native_service", build)

        with pytest.raises(RuntimeError, match="exact active publication"):
            mod._run_native(args, service=service)

        build.assert_not_called()
        if service is not None:
            assert service.mock_calls == []

    @pytest.mark.unit
    def test_native_writer_guard_verifies_exact_active_control_state(self, monkeypatch):
        mod = self._module()
        publication_args, publication = _publication_cli(monkeypatch)
        daily_args = _daily_cli(monkeypatch)
        args = mod._argument_parser().parse_args(
            ["--mode", "daily", *daily_args, *publication_args]
        )
        assert mod._validate_args(mod._argument_parser(), args) == publication
        events = []

        @contextmanager
        def guard(run_id, *, source):
            events.append(("enter", run_id, source))
            yield {
                "generation_id": publication["generation_id"],
                "source": "fotmob",
                "binding": publication["binding"],
                "status": "running",
                "phase": "writing",
                "active": True,
            }
            events.append(("exit", run_id, source))

        from scrapers.fbref.control import ControlStore

        monkeypatch.setattr(
            ControlStore,
            "from_env",
            lambda: SimpleNamespace(guard_publication_writer=guard),
        )

        with mod._native_writer_fence(publication):
            assert mod._ACTIVE_PUBLICATION_GENERATION == publication["generation_id"]
            events.append(("write",))

        assert mod._ACTIVE_PUBLICATION_GENERATION is None
        assert events == [
            ("enter", publication["generation_id"], "fotmob"),
            ("write",),
            ("exit", publication["generation_id"], "fotmob"),
        ]

    @pytest.mark.unit
    @pytest.mark.parametrize(
        ("violation", "message"),
        [
            ("source", "source mismatch"),
            ("runtime", "binding mismatch"),
            ("inactive", "publication lock is inactive"),
        ],
    )
    def test_native_writer_guard_rejects_wrong_control_state(
        self, monkeypatch, violation, message
    ):
        mod = self._module()
        _publication_args, publication = _publication_cli(monkeypatch)
        state = {
            "generation_id": publication["generation_id"],
            "source": "fotmob",
            "binding": publication["binding"],
            "status": "running",
            "phase": "writing",
            "active": True,
        }
        if violation == "source":
            state["source"] = "fbref"
        elif violation == "runtime":
            state["binding"] = {
                **publication["binding"],
                "runtime_fingerprint": "b" * 40,
            }
        else:
            state["active"] = False

        @contextmanager
        def guard(_run_id, *, source):
            assert source == "fotmob"
            yield state

        from scrapers.fbref.control import ControlStore

        monkeypatch.setattr(
            ControlStore,
            "from_env",
            lambda: SimpleNamespace(guard_publication_writer=guard),
        )

        with pytest.raises(RuntimeError, match=message):
            with mod._native_writer_fence(publication):
                pytest.fail("mismatched publication reached native writer")

    @pytest.mark.unit
    def test_salvage_flush_stays_inside_writer_guard(self, monkeypatch):
        mod = self._module()
        _publication_args, publication = _publication_cli(monkeypatch)
        events = []

        @contextmanager
        def fence(_publication):
            events.append("guard_enter")
            yield {}
            events.append("guard_exit")

        def fail(_args):
            events.append("native_write")
            raise RuntimeError("write failed")

        monkeypatch.setattr(mod, "_native_writer_fence", fence)
        monkeypatch.setattr(
            mod,
            "_attest_native_runtime",
            lambda *_args: events.append("runtime_attestation"),
        )
        monkeypatch.setattr(mod, "_run_native", fail)
        monkeypatch.setattr(mod, "_salvage_flush", lambda: events.append("salvage"))

        rc, payload = mod._run_native_under_fence(
            SimpleNamespace(run_id=publication["generation_id"], mode="daily"),
            publication,
        )

        assert rc == 1
        assert payload["complete"] is False
        assert events == [
            "runtime_attestation",
            "guard_enter",
            "native_write",
            "salvage",
            "runtime_attestation",
            "guard_exit",
        ]

    @pytest.mark.unit
    def test_shared_owner_attests_runtime_before_writer_guard(self, monkeypatch):
        mod = self._module()
        from utils import fotmob_publication

        evidence = {"deployment_id": "e" * 32, "owner": "shared"}
        attest = MagicMock(return_value=evidence)
        monkeypatch.setattr(
            fotmob_publication,
            "attest_fotmob_shared_runtime",
            attest,
        )

        assert (
            mod._attest_native_runtime(
                SimpleNamespace(),
                {"binding": {"owner": "shared"}},
            )
            == evidence
        )
        attest.assert_called_once_with(require_scheduled_owner=False)

    @pytest.mark.unit
    def test_post_operation_runtime_drift_fails_before_guard_release(self, monkeypatch):
        mod = self._module()
        _publication_args, publication = _publication_cli(monkeypatch)
        events = []

        @contextmanager
        def fence(_publication):
            events.append("guard_enter")
            try:
                yield {}
            finally:
                events.append("guard_exit")

        def attest(*_args):
            events.append("runtime_attestation")
            if events.count("runtime_attestation") == 2:
                raise RuntimeError("post-operation runtime drift")
            return {}

        def run(_args):
            events.append("native_write")
            return 0, {"status": "success", "complete": True}

        monkeypatch.setattr(mod, "_native_writer_fence", fence)
        monkeypatch.setattr(mod, "_attest_native_runtime", attest)
        monkeypatch.setattr(mod, "_run_native", run)

        with pytest.raises(RuntimeError, match="post-operation runtime drift"):
            mod._run_native_under_fence(
                SimpleNamespace(run_id=publication["generation_id"], mode="daily"),
                publication,
            )

        assert events == [
            "runtime_attestation",
            "guard_enter",
            "native_write",
            "runtime_attestation",
            "guard_exit",
        ]

    @pytest.mark.unit
    def test_rejected_writer_guard_never_runs_or_salvages(self, monkeypatch):
        mod = self._module()
        _publication_args, publication = _publication_cli(monkeypatch)

        @contextmanager
        def rejected(_publication):
            raise RuntimeError("rejected before write")
            yield  # pragma: no cover

        run = MagicMock()
        salvage = MagicMock()
        monkeypatch.setattr(mod, "_native_writer_fence", rejected)
        monkeypatch.setattr(mod, "_attest_native_runtime", lambda *_args: {})
        monkeypatch.setattr(mod, "_run_native", run)
        monkeypatch.setattr(mod, "_salvage_flush", salvage)

        with pytest.raises(RuntimeError, match="rejected before write"):
            mod._run_native_under_fence(
                SimpleNamespace(run_id=publication["generation_id"], mode="daily"),
                publication,
            )

        run.assert_not_called()
        salvage.assert_not_called()

    @pytest.mark.unit
    def test_players_entity_automatically_includes_team_squad_discovery(self):
        mod = self._module()

        assert mod._parse_native_entities("players") == frozenset({"teams", "players"})

    @pytest.mark.unit
    def test_unexplained_not_available_remains_outstanding(self):
        from scrapers.fotmob.service import OperationResult

        mod = self._module()
        unexplained = OperationResult("match_payloads", attempted=1, not_available=1)
        intentional = OperationResult(
            "leaderboards",
            attempted=1,
            not_available=1,
            metadata={"intentional_not_available": 1},
        )

        assert mod._outstanding_targets(unexplained) == 1
        assert mod._outstanding_targets(intentional) == 0

    @pytest.mark.unit
    def test_native_startup_failure_writes_incomplete_report_and_exits_nonzero(
        self, monkeypatch, tmp_path
    ):
        mod = self._module()
        output = tmp_path / "native-report.json"
        publication_args, publication = _publication_cli(monkeypatch)
        daily_args = _daily_cli(monkeypatch)
        sys.argv = [
            "run_fotmob_scraper.py",
            "--mode",
            "daily",
            *daily_args,
            "--output",
            str(output),
            *publication_args,
        ]

        @contextmanager
        def admitted(_publication):
            mod._ACTIVE_PUBLICATION_GENERATION = publication["generation_id"]
            try:
                yield {}
            finally:
                mod._ACTIVE_PUBLICATION_GENERATION = None

        monkeypatch.setattr(mod, "_native_writer_fence", admitted)
        monkeypatch.setattr(mod, "_attest_native_runtime", lambda *_args: {})

        with patch.object(
            mod,
            "_build_native_service",
            side_effect=RuntimeError("raw store unavailable"),
        ):
            rc = mod.main()

        assert rc == 1
        payload = json.loads(output.read_text(encoding="utf-8"))
        assert payload["status"] == "incomplete"
        assert payload["complete"] is False
        assert payload["errors"] == ["RuntimeError: raw store unavailable"]
        assert not list(tmp_path.glob(".native-report.json.*.tmp"))

    @pytest.mark.unit
    def test_daily_native_discovers_and_syncs_exact_scope(self):
        from scrapers.fotmob.transport import canonicalize_target
        from tests.unit.scrapers.test_fotmob_service import (
            _league_payload,
            _service,
        )

        mod = self._module()
        all_leagues = {
            "countries": [
                {
                    "ccode": "ENG",
                    "name": "England",
                    "leagues": [{"id": 47, "name": "Premier League"}],
                }
            ]
        }
        leaderboard = {
            "TopLists": [
                {
                    "Title": "Goals",
                    "StatName": "goals",
                    "StatList": [],
                }
            ]
        }
        responses = {
            canonicalize_target("allLeagues").canonical_url: all_leagues,
            canonicalize_target("leagues", {"id": 47}).canonical_url: _league_payload(),
            canonicalize_target(
                "leagues", {"id": 47, "season": "2025/2026"}
            ).canonical_url: _league_payload(),
            "https://data.fotmob.com/stats/47/season/goals.json": leaderboard,
        }
        service, transport, repository = _service(responses)
        repository.ensure_current_views = MagicMock(return_value=[])
        args = mod._argument_parser().parse_args(
            [
                "--mode",
                "daily",
                "--scope",
                "47=2025/2026",
                "--entities",
                "season,leaderboards",
            ]
        )

        rc, report = _run_native_admitted(mod, args, service=service)

        assert rc == 0
        assert report["status"] == "success"
        assert report["complete"] is True
        assert mod._ACTIVE_NATIVE_SERVICE is None
        assert report["selection"]["explicit_scopes"] == ["47=2025/2026"]
        assert report["transport"]["proxy_bytes"] == 0
        # The no-season discovery response selected this exact scope, so the
        # season ingest reuses its committed raw payload instead of issuing a
        # duplicate leagues?id=47&season=... request.
        assert any(url.endswith("leagues?id=47") for url, _ in transport.calls)
        assert not any("season=" in url for url, _ in transport.calls)
        repository.ensure_current_views.assert_called_once_with()

    @pytest.mark.unit
    def test_backfill_skips_scope_completed_by_any_earlier_run(self):
        from scrapers.fotmob.transport import canonicalize_target
        from tests.unit.scrapers.test_fotmob_service import (
            _league_payload,
            _service,
        )

        mod = self._module()
        responses = {
            canonicalize_target("allLeagues").canonical_url: {
                "countries": [{"leagues": [{"id": 47, "name": "Premier League"}]}]
            },
            canonicalize_target("leagues", {"id": 47}).canonical_url: _league_payload(),
        }
        service, transport, repository = _service(responses)
        repository.completed_scope_keys = MagicMock(return_value={(47, "2025/2026")})
        args = mod._argument_parser().parse_args(
            ["--mode", "backfill", "--scope", "47=2025/2026"]
        )

        rc, report = _run_native_admitted(mod, args, service=service)

        assert rc == 0
        assert report["status"] == "success"
        # No run_id: the drain must resume where the previous DagRun stopped.
        repository.completed_scope_keys.assert_called_once_with(
            report["selection"]["scope_plan_signature"],
        )
        assert not any("season=2025%2F2026" in url for url, _ in transport.calls)

    @pytest.mark.unit
    def test_new_backfill_generation_resumes_after_prior_generation(self):
        from scrapers.fotmob.planner import (
            RunMode,
            deterministic_plan_signature,
        )
        from scrapers.fotmob.repository import ManifestStatus, TargetCommit
        from scrapers.fotmob.transport import canonicalize_target
        from tests.unit.scrapers.test_fotmob_service import (
            _league_payload,
            _service,
        )

        mod = self._module()
        responses = {
            canonicalize_target("allLeagues").canonical_url: {
                "countries": [{"leagues": [{"id": 47, "name": "Premier League"}]}]
            },
            canonicalize_target("leagues", {"id": 47}).canonical_url: (
                _league_payload()
            ),
            canonicalize_target(
                "leagues", {"id": 47, "season": "2025/2026"}
            ).canonical_url: _league_payload(),
        }
        service, transport, repository = _service(responses, mode=RunMode.BACKFILL)
        signature = deterministic_plan_signature(
            {"season"},
            policy={
                "match_policy": "finished_only",
                "leaderboard_policy": "all_advertised",
                "team_policy": "global_observed_snapshot",
                "player_policy": "global_observed_snapshot",
            },
        )
        repository.record(
            TargetCommit(
                run_id="prior-generation",
                target_type="scope_completion",
                target_key="a" * 64,
                status=ManifestStatus.SUCCESS,
                competition_id="47",
                source_season_key="2025/2026",
                entity_id=signature,
                content_hash="b" * 64,
            )
        )
        args = mod._argument_parser().parse_args(
            [
                "--mode",
                "backfill",
                "--scope",
                "47=2025/2026",
                "--entities",
                "season",
            ]
        )

        rc, report = _run_native_admitted(mod, args, service=service)

        # The publication generation_id is a fresh uuid on every DagRun, so
        # scoping the resume set to it made the @continuous drain replan the
        # same first chunk forever. A scope committed by an earlier generation
        # is done: this run plans nothing and spends no season request.
        assert rc == 0, report["errors"]
        assert report["selection"]["planned_scopes"] == []
        assert report["selection"]["completed_scopes"] == []
        assert repository.completed_scope_keys(signature) == {(47, "2025/2026")}
        assert not any("season=2025%2F2026" in url for url, _ in transport.calls)

    @pytest.mark.unit
    def test_transfer_competition_limit_applies_after_completion_filter(self):
        from scrapers.fotmob.transport import canonicalize_target
        from tests.unit.scrapers.test_fotmob_service import (
            _competition_payload,
            _league_payload,
            _service,
        )

        mod = self._module()
        responses = {
            canonicalize_target("allLeagues").canonical_url: {
                "countries": [
                    {
                        "leagues": [
                            {"id": 47, "name": "Premier League"},
                            {"id": 48, "name": "Competition 48"},
                        ]
                    }
                ]
            },
            canonicalize_target("leagues", {"id": 47}).canonical_url: _league_payload(),
            canonicalize_target("leagues", {"id": 48}).canonical_url: (
                _competition_payload(48, "Competition 48")
            ),
            canonicalize_target(
                "transfers", {"leagueIds": "48", "page": 1}
            ).canonical_url: {"hits": 0, "page": 1, "transfers": []},
        }
        service, transport, repository = _service(responses, mode="backfill")
        repository.completed_scope_keys = MagicMock(
            return_value={(47, "2025/2026"), (47, "2024/2025")}
        )
        repository.completed_competition_ids = MagicMock(return_value={47})
        repository.ensure_current_views = MagicMock(return_value=[])
        args = mod._argument_parser().parse_args(
            [
                "--mode",
                "backfill",
                "--entities",
                "transfers",
                "--competition-limit",
                "1",
            ]
        )

        rc, report = _run_native_admitted(mod, args, service=service)

        assert rc == 0, report["errors"]
        transfer_calls = [url for url, _ in transport.calls if "/transfers?" in url]
        assert transfer_calls == [
            canonicalize_target(
                "transfers", {"leagueIds": "48", "page": 1}
            ).canonical_url
        ]
        assert repository.completed_scope_keys.call_args.kwargs == {}
        assert repository.completed_competition_ids.call_args.kwargs == {}

    @pytest.mark.unit
    @pytest.mark.parametrize("mode", ["daily", "refresh", "backfill"])
    def test_network_waves_keep_teams_without_player_cards(self, mode):
        from scrapers.fotmob.service import OperationResult
        from scrapers.fotmob.transport import canonicalize_target
        from tests.unit.scrapers.test_fotmob_service import (
            _league_payload,
            _service,
        )

        mod = self._module()
        responses = {
            canonicalize_target("allLeagues").canonical_url: {
                "countries": [{"leagues": [{"id": 47, "name": "Premier League"}]}]
            },
            canonicalize_target("leagues", {"id": 47}).canonical_url: _league_payload(),
            canonicalize_target(
                "leagues", {"id": 47, "season": "2025/2026"}
            ).canonical_url: _league_payload(),
        }
        service, _, repository = _service(responses)
        service.sync_team_snapshots = MagicMock(
            return_value=(OperationResult("team_snapshots", succeeded=2), {10, 11})
        )
        service.sync_player_snapshots = MagicMock(
            return_value=OperationResult("player_snapshots", succeeded=2)
        )
        args = mod._argument_parser().parse_args(
            [
                "--mode",
                mode,
                "--scope",
                "47=2025/2026",
                "--entities",
                "teams",
                "--next-build-id",
                "build-1",
            ]
        )

        rc, report = _run_native_admitted(mod, args, service=service)

        assert rc == 0
        assert report["selection"]["entities"] == ["teams"]
        service.sync_team_snapshots.assert_called_once()
        service.sync_player_snapshots.assert_not_called()
        assert not repository.tables.get("fotmob_player_snapshots")

    @pytest.mark.unit
    @pytest.mark.parametrize("mode", ["daily", "refresh"])
    def test_network_waves_reject_players_before_http(self, mode):
        mod = self._module()
        args = mod._argument_parser().parse_args(
            ["--mode", mode, "--entities", "teams,players"]
        )
        service = MagicMock()
        with pytest.raises(ValueError, match="network waves cannot collect players"):
            _run_native_admitted(mod, args, service=service)
        service.sync_player_snapshots.assert_not_called()
        assert service.mock_calls == []

    @pytest.mark.unit
    def test_replay_player_batch_is_not_truncated_by_network_request_budget(self):
        from scrapers.fotmob.planner import BudgetLedger, RunMode, TransportBudget
        from scrapers.fotmob.service import OperationResult
        from scrapers.fotmob.transport import canonicalize_target
        from tests.unit.scrapers.test_fotmob_service import (
            _league_payload,
            _service,
        )

        mod = self._module()
        responses = {
            canonicalize_target("allLeagues").canonical_url: {
                "countries": [{"leagues": [{"id": 47, "name": "Premier League"}]}]
            },
            canonicalize_target("leagues", {"id": 47}).canonical_url: (
                _league_payload()
            ),
            canonicalize_target(
                "leagues", {"id": 47, "season": "2025/2026"}
            ).canonical_url: _league_payload(),
        }
        service, _, _ = _service(responses, mode=RunMode.REPLAY)
        service.ledger = BudgetLedger(
            TransportBudget(max_requests=1, max_direct_bytes=10_000_000)
        )
        player_ids = set(range(10_000, 10_250))
        service.sync_team_snapshots = MagicMock(
            return_value=(
                OperationResult("team_snapshots", attempted=1, succeeded=1),
                player_ids,
            )
        )
        service.sync_player_snapshots = MagicMock(
            return_value=OperationResult(
                "player_snapshots",
                attempted=len(player_ids),
                succeeded=len(player_ids),
            )
        )
        args = mod._argument_parser().parse_args(
            [
                "--mode",
                "replay",
                "--scope",
                "47=2025/2026",
                "--entities",
                "players",
                "--max-requests",
                "1",
            ]
        )
        raw_store = SimpleNamespace(has_target=MagicMock(return_value=True))

        rc, report = _run_native_admitted(
            mod, args, service=service, raw_store=raw_store
        )

        assert rc == 0, report["errors"]
        service.sync_player_snapshots.assert_called_once_with(
            player_ids,
            build_id=None,
            limit=len(player_ids),
        )

    @pytest.mark.unit
    def test_backfill_resumes_children_from_raw_before_marking_scope_complete(self):
        from scrapers.fotmob.planner import RunMode, TransportBudget
        from scrapers.fotmob.repository import MemoryFotMobRepository
        from scrapers.fotmob.service import FotMobIngestService
        from scrapers.fotmob.transport import canonicalize_target
        from tests.unit.scrapers.test_fotmob_service import (
            StubTransport,
            _league_payload,
        )

        mod = self._module()
        root = _league_payload()
        historical = _league_payload("2024/2025")
        responses = {
            canonicalize_target("allLeagues").canonical_url: {
                "countries": [{"leagues": [{"id": 47, "name": "Premier League"}]}]
            },
            canonicalize_target("leagues", {"id": 47}).canonical_url: root,
            canonicalize_target(
                "leagues", {"id": 47, "season": "2024/2025"}
            ).canonical_url: historical,
            canonicalize_target("matchDetails", {"matchId": "100"}).canonical_url: {"general": {"matchId": 100},
                "content": {"matchFacts": {"events": []}}
            },
        }
        repository = MemoryFotMobRepository()

        def make_service(max_requests, run_id):
            transport = StubTransport(responses)
            service = FotMobIngestService(
                transport=transport,
                repository=repository,
                mode=RunMode.BACKFILL,
                budget=TransportBudget(
                    max_requests=max_requests,
                    max_direct_bytes=10_000_000,
                ),
                run_id=run_id,
                max_workers=2,
            )
            return service, transport

        args = mod._argument_parser().parse_args(
            [
                "--mode",
                "backfill",
                "--scope",
                "47=2024/2025",
                "--entities",
                "season,matches",
            ]
        )
        first_service, _ = make_service(3, "backfill-1")

        first_rc, first_report = _run_native_admitted(mod, args, service=first_service)

        assert first_rc == 1
        assert first_report["complete"] is False
        signature = first_report["selection"]["scope_plan_signature"]
        assert signature == (
            "fmplan1-15baa7dff09f3aae879da775d8684bc4c4b4d6803e821f40c79f36a7cae7054b"
        )
        assert repository.completed_scope_keys(signature) == set()

        second_service, second_transport = make_service(3, "backfill-2")
        second_rc, second_report = _run_native_admitted(
            mod, args, service=second_service
        )

        assert second_rc == 0
        assert second_report["complete"] is True
        assert repository.completed_scope_keys(signature) == {(47, "2024/2025")}
        historical_calls = [
            replay
            for url, replay in second_transport.calls
            if "season=2024%2F2025" in url
        ]
        assert historical_calls == [True]

    @pytest.mark.unit
    def test_daily_orders_scopes_by_oldest_completion_for_fair_progress(self):
        from scrapers.fotmob.transport import canonicalize_target
        from tests.unit.scrapers.test_fotmob_service import (
            _league_payload,
            _service,
        )

        mod = self._module()
        payload_47 = _league_payload()
        payload_48 = json.loads(json.dumps(payload_47))
        payload_48["details"]["id"] = 48
        payload_48["details"]["name"] = "Competition 48"
        responses = {
            canonicalize_target("allLeagues").canonical_url: {
                "countries": [
                    {
                        "leagues": [
                            {"id": 47, "name": "Premier League"},
                            {"id": 48, "name": "Competition 48"},
                        ]
                    }
                ]
            },
            canonicalize_target("leagues", {"id": 47}).canonical_url: payload_47,
            canonicalize_target("leagues", {"id": 48}).canonical_url: payload_48,
        }
        service, _, repository = _service(responses)
        repository.scope_completion_times = MagicMock(
            return_value={
                (47, "2025/2026"): datetime(2026, 7, 11, 12),
                (48, "2025/2026"): datetime(2026, 7, 10, 12),
            }
        )
        original_sync = service.sync_season
        service.sync_season = MagicMock(side_effect=original_sync)
        args = mod._argument_parser().parse_args(
            [
                "--mode",
                "daily",
                "--scope",
                "47=2025/2026,48=2025/2026",
                "--entities",
                "season",
            ]
        )

        rc, report = _run_native_admitted(mod, args, service=service)

        assert rc == 0 and report["complete"] is True
        assert [call.args[0] for call in service.sync_season.call_args_list] == [
            48,
            47,
        ]

    @pytest.mark.unit
    def test_daily_contract_filters_to_dynamic_current_issue_930_cohort(self):
        from scrapers.fotmob.domain import (
            CompetitionRef,
            ScopeClassification,
            ScopeDecision,
            ScopeRef,
            SeasonBundle,
            SeasonRef,
        )
        from scrapers.fotmob.planner import (
            MANDATORY_COMPETITION_IDS,
            BudgetLedger,
            RunMode,
            TransportBudget,
            plan_seasons,
        )
        from scrapers.fotmob.service import (
            CatalogResult,
            CompetitionDiscoveryResult,
            OperationResult,
            RunReport,
        )
        from utils import fotmob_publication as publication

        mod = self._module()
        cohort = publication.FOTMOB_DAILY_COMPETITION_IDS
        competitions = [
            CompetitionRef(value, f"Competition {value}") for value in (*cohort, 999999)
        ]
        classifications = tuple(
            ScopeClassification(
                competition=item,
                decision=ScopeDecision.INCLUDED,
                reason="test",
                policy_rule="test",
            )
            for item in competitions
        )
        seasons = {
            item.competition_id: SeasonRef(
                item.competition_id,
                f"dynamic-{item.competition_id}",
                is_selected=True,
                is_latest=True,
            )
            for item in competitions
        }
        repository = SimpleNamespace(
            stored_match_rows=lambda: [],
            scope_completion_times=MagicMock(return_value={}),
            competition_completion_times=MagicMock(return_value={}),
            flush=MagicMock(return_value=[]),
            ensure_current_views=MagicMock(return_value=[]),
        )
        service = SimpleNamespace(
            transport=SimpleNamespace(max_attempts=1),
            repository=repository,
            ledger=BudgetLedger(
                TransportBudget(
                    max_requests=publication.FOTMOB_DAILY_MAX_REQUESTS,
                    max_direct_bytes=(
                        publication.FOTMOB_DAILY_MAX_DIRECT_MIB * 1024 * 1024
                    ),
                )
            ),
            discover_catalog=MagicMock(
                return_value=CatalogResult(
                    OperationResult(
                        "competition_catalog",
                        attempted=1,
                        succeeded=len(competitions),
                        counts={"competitions": len(competitions)},
                    ),
                    discovery=object(),
                    classifications=classifications,
                )
            ),
        )
        discovered_ids = []

        def discover_competitions(candidates, **_kwargs):
            discovered_ids.extend(
                item.competition.competition_id for item in candidates
            )
            return [
                CompetitionDiscoveryResult(
                    item.competition,
                    item,
                    OperationResult("competition_seasons", attempted=1, succeeded=1),
                    seasons=(seasons[item.competition.competition_id],),
                )
                for item in candidates
            ]

        def sync_season(competition_id, source_season_key, **_kwargs):
            return OperationResult("season_bundle", attempted=1, succeeded=1), (
                SeasonBundle(
                    scope=ScopeRef(competition_id, source_season_key),
                    details={},
                    capabilities={},
                )
            )

        service.discover_competitions = MagicMock(side_effect=discover_competitions)
        service.sync_season = MagicMock(side_effect=sync_season)
        service.sync_leaderboards = MagicMock(
            side_effect=lambda _bundle: OperationResult("leaderboards")
        )
        service.sync_match_payloads = MagicMock(
            side_effect=lambda _bundle, **_kwargs: OperationResult("match_payloads")
        )
        service.sync_team_snapshots = MagicMock(
            side_effect=lambda _bundle, **_kwargs: (
                OperationResult("team_snapshots"),
                set(),
            )
        )
        service.sync_player_snapshots = MagicMock(
            side_effect=lambda _ids, **_kwargs: OperationResult("player_snapshots")
        )
        service.record_scope_completion = MagicMock(return_value=[])
        service.sync_transfers = MagicMock(
            side_effect=lambda competition_id, **_kwargs: OperationResult(
                "transfer_events",
                attempted=1,
                succeeded=1,
                counts={"events": 0},
                metadata={"competition_id": competition_id, "source_hits": 0},
            )
        )
        service.record_competition_completion = MagicMock(return_value=[])
        service.report = MagicMock(
            side_effect=lambda operations, started_at: RunReport(
                run_id="daily-generation",
                mode="daily",
                started_at=started_at,
                completed_at=started_at,
                operations=list(operations),
                budget=service.ledger.as_dict(),
                transport={
                    "attempts": 0,
                    "direct_bytes": 0,
                    "proxy_bytes": 0,
                },
            )
        )
        args = mod._argument_parser().parse_args(
            [
                "--mode",
                "daily",
                "--entities",
                ",".join(publication.FOTMOB_DAILY_ENTITIES),
                "--max-requests",
                str(publication.FOTMOB_DAILY_MAX_REQUESTS),
                "--max-direct-mib",
                str(publication.FOTMOB_DAILY_MAX_DIRECT_MIB),
                "--requests-per-minute",
                str(publication.FOTMOB_DAILY_REQUESTS_PER_MINUTE),
            ]
        )
        args.daily_competition_ids = cohort
        args.daily_competition_contract = {
            "schema": publication.FOTMOB_DAILY_CONTRACT_SCHEMA,
            "competition_ids": list(cohort),
        }

        rc, report = _run_native_admitted(mod, args, service=service)

        assert rc == 0, report["errors"]
        expected_discovery_order = sorted(
            cohort,
            key=lambda value: (
                value not in MANDATORY_COMPETITION_IDS,
                value,
            ),
        )
        assert discovered_ids == expected_discovery_order
        expected_scope_order = [
            item.competition_id
            for item in plan_seasons(
                classifications,
                seasons.values(),
                mode=RunMode.DAILY,
            )
            if item.competition_id in cohort
        ]
        assert report["selection"]["planned_scopes"] == [
            f"{value}=dynamic-{value}" for value in expected_scope_order
        ]
        assert (
            report["selection"]["completed_scopes"]
            == report["selection"]["planned_scopes"]
        )
        assert report["selection"]["completed_transfer_competition_ids"] == list(cohort)
        assert 999999 not in discovered_ids

    @pytest.mark.unit
    def test_unadvertised_exact_scope_is_incomplete(self):
        from scrapers.fotmob.transport import canonicalize_target
        from tests.unit.scrapers.test_fotmob_service import (
            _league_payload,
            _service,
        )

        mod = self._module()
        responses = {
            canonicalize_target("allLeagues").canonical_url: {
                "countries": [{"leagues": [{"id": 47, "name": "Premier League"}]}]
            },
            canonicalize_target("leagues", {"id": 47}).canonical_url: _league_payload(),
        }
        service, _, _ = _service(responses)
        args = mod._argument_parser().parse_args(
            ["--mode", "backfill", "--scope", "47=1900/1901"]
        )

        rc, report = _run_native_admitted(mod, args, service=service)

        assert rc == 1
        assert report["status"] == "incomplete"
        assert any("not advertised" in error for error in report["errors"])

    @pytest.mark.unit
    def test_partially_unadvertised_scopes_are_skipped_not_failed(self):
        # A backfill chunk mixes seasons FotMob advertises with a pair it never
        # ran (competition 42 has no 2026/2027). The absent pair must not paint
        # the whole chunk red — exactly what killed the drain run on 03.08,
        # where five of six scopes had been collected.
        import copy

        from scrapers.fotmob.transport import canonicalize_target
        from tests.unit.scrapers.test_fotmob_service import (
            _league_payload,
            _service,
        )

        mod = self._module()
        other = copy.deepcopy(_league_payload())
        other["details"]["id"] = 42
        other["details"]["name"] = "Competition 42"
        responses = {
            canonicalize_target("allLeagues").canonical_url: {
                "countries": [
                    {
                        "leagues": [
                            {"id": 47, "name": "Premier League"},
                            {"id": 42, "name": "Competition 42"},
                        ]
                    }
                ]
            },
            canonicalize_target("leagues", {"id": 47}).canonical_url: _league_payload(),
            canonicalize_target("leagues", {"id": 42}).canonical_url: other,
        }
        service, _, _ = _service(responses)
        args = mod._argument_parser().parse_args(
            [
                "--mode",
                "backfill",
                "--scope",
                "47=2025/2026,42=2026/2027",
                "--entities",
                "season",
            ]
        )

        rc, report = _run_native_admitted(mod, args, service=service)

        assert rc == 0, report["errors"]
        assert report["status"] == "success"
        assert report["errors"] == []
        assert report["selection"]["completed_scopes"] == ["47=2025/2026"]
        validation = next(
            item
            for item in report["operations"]
            if item["entity"] == "scope_validation"
        )
        assert validation["status"] == "success"
        assert validation["skipped"] == 1
        assert validation["metadata"]["unadvertised_scopes"] == ["42=2026/2027"]

    @pytest.mark.unit
    def test_every_exit_path_flushes_buffered_commits(self):
        # Batched commits live in memory until flushed. finish() is the single
        # exit of _run_native, so a missing flush there silently drops the
        # last targets of every run — including budget-cut runs.
        from scrapers.fotmob.transport import canonicalize_target
        from tests.unit.scrapers.test_fotmob_service import (
            _league_payload,
            _service,
        )

        mod = self._module()
        responses = {
            canonicalize_target("allLeagues").canonical_url: {
                "countries": [{"leagues": [{"id": 47, "name": "Premier League"}]}]
            },
            canonicalize_target("leagues", {"id": 47}).canonical_url: _league_payload(),
            canonicalize_target(
                "leagues", {"id": 47, "season": "2025/2026"}
            ).canonical_url: _league_payload(),
        }
        service, _, repository = _service(responses)
        repository.ensure_current_views = MagicMock(return_value=[])
        repository.flush = MagicMock(return_value=["iceberg.bronze.fotmob_matches"])
        args = mod._argument_parser().parse_args(
            ["--mode", "daily", "--scope", "47=2025/2026", "--entities", "season"]
        )

        rc, report = _run_native_admitted(mod, args, service=service)

        assert rc == 0
        assert repository.flush.call_count == 2

    @pytest.mark.unit
    def test_failed_flush_turns_the_run_red_instead_of_losing_targets(self):
        from scrapers.fotmob.transport import canonicalize_target
        from tests.unit.scrapers.test_fotmob_service import (
            _league_payload,
            _service,
        )

        mod = self._module()
        responses = {
            canonicalize_target("allLeagues").canonical_url: {
                "countries": [{"leagues": [{"id": 47, "name": "Premier League"}]}]
            },
            canonicalize_target("leagues", {"id": 47}).canonical_url: _league_payload(),
            canonicalize_target(
                "leagues", {"id": 47, "season": "2025/2026"}
            ).canonical_url: _league_payload(),
        }
        service, _, repository = _service(responses)
        repository.ensure_current_views = MagicMock(return_value=[])
        repository.flush = MagicMock(side_effect=RuntimeError("catalog down"))
        args = mod._argument_parser().parse_args(
            ["--mode", "daily", "--scope", "47=2025/2026", "--entities", "season"]
        )

        rc, report = _run_native_admitted(mod, args, service=service)

        assert rc == 1
        assert any("commit flush" in error for error in report["errors"])

    @pytest.mark.unit
    def test_escaped_failure_salvages_buffered_commits(self, monkeypatch, tmp_path):
        # finish() covers control-flow exits, but an exception escaping
        # _run_native mid-scope (or SIGTERM converted by the handler) used to
        # drop up to batch_size-1 already-paid-for targets. main() must
        # salvage-flush through the module holder and still write the report.
        mod = self._module()
        service = MagicMock()
        service.repository.flush = MagicMock(
            return_value=["iceberg.bronze.fotmob_matches"]
        )

        def fake_run_native(args, **kwargs):
            mod._ACTIVE_NATIVE_SERVICE = service
            raise RuntimeError("mid-scope Trino failure")

        monkeypatch.setattr(mod, "_run_native", fake_run_native)
        publication_args, _publication = _publication_cli(monkeypatch)
        daily_args = _daily_cli(monkeypatch)
        monkeypatch.setattr(
            mod,
            "_native_writer_fence",
            lambda _publication: nullcontext({}),
        )
        monkeypatch.setattr(mod, "_attest_native_runtime", lambda *_args: {})
        out = tmp_path / "report.json"
        monkeypatch.setattr(
            sys,
            "argv",
            [
                "run_fotmob_scraper.py",
                "--mode",
                "daily",
                *daily_args,
                "--output",
                str(out),
                *publication_args,
            ],
        )

        rc = mod.main()

        assert rc == 1
        service.repository.flush.assert_called_once_with(respect_min_interval=False)
        assert mod._ACTIVE_NATIVE_SERVICE is None
        assert json.loads(out.read_text())["complete"] is False

    @pytest.mark.unit
    def test_sigterm_routes_through_failure_report(self, monkeypatch, tmp_path):
        # The driver's unit timeout sends TERM then KILL(+30s): the handler
        # must convert TERM into the ordinary failure path so the unit leaves
        # a report (no more NO_REPORT kills) and records interruption without flushing more payload.
        import signal as signal_module

        mod = self._module()
        service = MagicMock()
        service.repository.flush = MagicMock(return_value=[])

        def fake_run_native(args, **kwargs):
            mod._ACTIVE_NATIVE_SERVICE = service
            handler = signal_module.getsignal(signal_module.SIGTERM)
            handler(signal_module.SIGTERM, None)

        monkeypatch.setattr(mod, "_run_native", fake_run_native)
        publication_args, _publication = _publication_cli(monkeypatch)
        daily_args = _daily_cli(monkeypatch)
        monkeypatch.setattr(
            mod,
            "_native_writer_fence",
            lambda _publication: nullcontext({}),
        )
        monkeypatch.setattr(mod, "_attest_native_runtime", lambda *_args: {})
        out = tmp_path / "report.json"
        monkeypatch.setattr(
            sys,
            "argv",
            [
                "run_fotmob_scraper.py",
                "--mode",
                "daily",
                *daily_args,
                "--output",
                str(out),
                *publication_args,
            ],
        )

        try:
            rc = mod.main()
        finally:
            signal_module.signal(signal_module.SIGTERM, signal_module.SIG_DFL)

        assert rc == 1
        service.cancel.assert_called_once_with()
        service.repository.flush.assert_not_called()
        service.repository.abort.assert_called_once_with("terminated by signal 15")
        assert mod._ACTIVE_NATIVE_SERVICE is None
        payload = json.loads(out.read_text())
        assert any("terminated by signal" in e for e in payload["errors"])

    @pytest.mark.unit
    def test_ceremony_free_cli_accepts_absent_publication_and_rejects_partial(
        self, monkeypatch
    ):
        from utils import fotmob_publication as publication

        mod = self._module()
        parser = mod._argument_parser()
        monkeypatch.delenv(
            publication.FOTMOB_DEPLOYMENT_REPORT_PATH_ENV, raising=False
        )
        monkeypatch.delenv(
            publication.FOTMOB_SHARED_DEPLOYMENT_REPORT_PATH_ENV, raising=False
        )

        args = parser.parse_args(["--mode", "discover"])
        assert mod._validate_args(parser, args) is None
        assert args.run_id == ""

        with pytest.raises(SystemExit):
            mod._validate_args(
                parser,
                parser.parse_args(
                    [
                        "--mode",
                        "discover",
                        "--publication-generation-id",
                        "11111111-1111-4111-8111-111111111111",
                    ]
                ),
            )

    @pytest.mark.unit
    def test_ceremony_free_cli_accepts_owner_stub_and_deployed_env_rejects_it(
        self, monkeypatch
    ):
        from utils import fotmob_publication as publication

        mod = self._module()
        parser = mod._argument_parser()
        monkeypatch.delenv(
            publication.FOTMOB_DEPLOYMENT_REPORT_PATH_ENV, raising=False
        )
        monkeypatch.delenv(
            publication.FOTMOB_SHARED_DEPLOYMENT_REPORT_PATH_ENV, raising=False
        )
        stub_args = [
            "--mode",
            "discover",
            "--publication-generation-id",
            "11111111-1111-5111-8111-111111111111",
            "--publication-schema",
            publication.FOTMOB_PUBLICATION_DISABLED_SCHEMA,
            "--publication-source",
            "fotmob",
            "--publication-owner",
            "isolated",
            "--publication-data-interval-start",
            "2026-07-20T14:00:00+00:00",
            "--publication-data-interval-end",
            "2026-07-21T14:00:00+00:00",
            "--publication-runtime-fingerprint",
            "ceremony-disabled",
        ]
        assert mod._validate_args(parser, parser.parse_args(stub_args)) is None

        monkeypatch.setenv(
            publication.FOTMOB_DEPLOYMENT_REPORT_PATH_ENV, "/deployment-report.json"
        )
        with pytest.raises(SystemExit):
            mod._validate_args(parser, parser.parse_args(stub_args))
        with pytest.raises(SystemExit):
            mod._validate_args(parser, parser.parse_args(["--mode", "discover"]))

    @pytest.mark.unit
    def test_ceremony_free_main_runs_without_fence_or_attestation(
        self, monkeypatch, tmp_path
    ):
        from utils import fotmob_publication as publication

        mod = self._module()
        monkeypatch.delenv(
            publication.FOTMOB_DEPLOYMENT_REPORT_PATH_ENV, raising=False
        )
        monkeypatch.delenv(
            publication.FOTMOB_SHARED_DEPLOYMENT_REPORT_PATH_ENV, raising=False
        )
        fence = MagicMock()
        attest = MagicMock()
        monkeypatch.setattr(mod, "_native_writer_fence", fence)
        monkeypatch.setattr(mod, "_attest_native_runtime", attest)
        monkeypatch.setattr(
            mod,
            "_run_native",
            lambda _args: (0, {"status": "success", "complete": True}),
        )
        out = tmp_path / "report.json"
        monkeypatch.setattr(
            sys,
            "argv",
            ["run_fotmob_scraper.py", "--mode", "discover", "--output", str(out)],
        )

        assert mod.main() == 0

        fence.assert_not_called()
        attest.assert_not_called()
        assert json.loads(out.read_text(encoding="utf-8"))["status"] == "success"

    @pytest.mark.unit
    def test_ceremony_free_stub_never_demands_an_active_writer_guard(
        self, monkeypatch, tmp_path
    ):
        """The owner stub names the run; it is not a writer generation.

        The stub reaches the runner on argv, but no fence is acquired for it, so
        ``_ACTIVE_PUBLICATION_GENERATION`` stays ``None``. Leaving the stub id on
        ``args`` made ``_run_native`` refuse to build the service — the first
        real daily wave after the ceremony-free rotation died on
        "requires its exact active publication writer guard" with the whole
        catalog untouched. The existing ceremony-free coverage stubs out
        ``_run_native`` wholesale and cannot see that.
        """
        from utils import fotmob_publication as publication

        mod = self._module()
        monkeypatch.delenv(
            publication.FOTMOB_DEPLOYMENT_REPORT_PATH_ENV, raising=False
        )
        monkeypatch.delenv(
            publication.FOTMOB_SHARED_DEPLOYMENT_REPORT_PATH_ENV, raising=False
        )
        stub_id = "cf43bcd4-8ee0-5069-b615-48f7b347edbc"
        seen: dict[str, Any] = {}

        def run_native(args, **_kwargs):
            seen["publication_generation_id"] = args.publication_generation_id
            seen["run_id"] = args.run_id
            # The invariant `_run_native` itself enforces, verbatim.
            assert mod._ACTIVE_PUBLICATION_GENERATION == (
                getattr(args, "publication_generation_id", None) or None
            )
            return 0, {"status": "success", "complete": True}

        monkeypatch.setattr(mod, "_run_native", run_native)
        out = tmp_path / "report.json"
        monkeypatch.setattr(
            sys,
            "argv",
            [
                "run_fotmob_scraper.py",
                "--mode",
                "discover",
                "--output",
                str(out),
                "--publication-generation-id",
                stub_id,
                "--publication-schema",
                publication.FOTMOB_PUBLICATION_DISABLED_SCHEMA,
                "--publication-source",
                "fotmob",
                "--publication-owner",
                "isolated",
                "--publication-data-interval-start",
                "2026-07-27T14:00:00+00:00",
                "--publication-data-interval-end",
                "2026-07-28T14:00:00+00:00",
                "--publication-runtime-fingerprint",
                "ceremony-disabled",
            ],
        )

        assert mod.main() == 0
        assert seen["publication_generation_id"] is None
        # The stub still gives the run a retry-stable identity.
        assert seen["run_id"] == stub_id


class _FakeCursor:
    def __init__(self, answers, executed):
        self._answers = answers
        self._executed = executed

    def __enter__(self):
        return self

    def __exit__(self, *exc_info):
        return False

    def execute(self, sql, params=None):
        self._executed.append((sql, params))
        self._ownership = "pg_locks" in sql

    def fetchone(self):
        return (True if self._ownership else self._answers(),)

    def close(self):
        pass


class _FakeConnection:
    def __init__(self, answers, executed):
        self.autocommit = False
        self.closed = False
        self._answers = answers
        self._executed = executed

    def cursor(self):
        return _FakeCursor(self._answers, self._executed)

    def close(self):
        self.closed = True


def _fake_psycopg2(
    monkeypatch, mod, *, acquired, executed, connections, opened=None
):
    """Подменить psycopg2 замка писателя.

    ``acquired`` — либо один ответ на все опросы, либо их последовательность
    (последний ответ повторяется, если опросов больше): узкий замок опрашивает
    ``pg_try_advisory_lock`` до успеха или до исчерпания ожидания.
    ``opened`` собирает сами соединения — по ним видно, что между записями
    открытого соединения к метабазе нет.
    """

    if isinstance(acquired, (list, tuple)):
        pending = list(acquired)

        def answers():
            return pending.pop(0) if len(pending) > 1 else pending[0]

    else:

        def answers():
            return acquired

    from scrapers.fotmob import writer_lock as lease_module
    monkeypatch.setattr(lease_module, "_poll", lambda connection, timeout: None)

    def connect(dsn, **kwargs):
        assert kwargs == {
            "async_": True,
            "connect_timeout": 5,
            "keepalives": 1,
            "keepalives_idle": 15,
            "keepalives_interval": 5,
            "keepalives_count": 3,
        }
        connections.append(dsn)
        connection = _FakeConnection(answers, executed)
        if opened is not None:
            opened.append(connection)
        return connection

    monkeypatch.setitem(
        sys.modules, "psycopg2", SimpleNamespace(connect=connect)
    )
    monkeypatch.setattr(
        "scrapers.fbref.control.store.resolve_control_db_uri",
        lambda env=None: "postgresql://airflow@metadb:5432/airflow",
    )
    return mod


class _LockScopeTrino:
    def __init__(self):
        self.sql = []

    def table_exists(self, _schema, _table):
        return False

    def get_table_columns(self, _schema, _table):
        return []

    def _execute(self, sql):
        self.sql.append(sql)


class _LockScopeWriter:
    """Писатель, у которого есть Trino-менеджер, но нет никакой физики."""

    def __init__(self):
        self.calls = []
        self.trino = _LockScopeTrino()

    def _get_trino_manager(self):
        return self.trino

    def write_dataframe(self, df, **kwargs):
        self.calls.append((df.copy(), dict(kwargs)))
        return f"iceberg.{kwargs['database']}.{kwargs['table']}"


def _lock_scope_commit(key):
    from scrapers.fotmob.repository import ManifestStatus, TargetCommit

    return TargetCommit(
        run_id="run-lock",
        target_type="season",
        target_key=key,
        competition_id="289",
        source_season_key="2017/2019",
        status=ManifestStatus.SUCCESS,
        content_hash=key.ljust(64, "0"),
        raw_uri=f"file:///raw/{key}.json.gz",
        fetched_at=datetime(2026, 9, 3, 12, 0),
    )


class TestFotmobWriterLock:
    """B7: право записи в bronze захватывается атомарно и на время записи.

    max_active_runs=1 сериализует только DagRun'ы одного дага; ручной добор,
    осиротевший скрапер и юнит кампании истории пишут в те же таблицы мимо неё,
    а ретрая на конфликт коммита у FotMob нет. Замок держится ровно на время
    физической записи: замок на весь ран отдавал кампании только промежутки
    между волнами (волны занимают 66-88 % суток).
    """

    @staticmethod
    def _module():
        sys.modules.pop("dags.scripts.run_fotmob_scraper", None)
        return importlib.import_module("dags.scripts.run_fotmob_scraper")

    @pytest.mark.unit
    def test_free_lock_is_taken_by_one_probe_and_released_by_closing(
        self, monkeypatch
    ):
        mod = self._module()
        monkeypatch.setenv(mod.WRITER_LOCK_ENV, "1")
        executed: list[tuple[str, Any]] = []
        connections: list[str] = []
        opened: list[Any] = []
        _fake_psycopg2(
            monkeypatch,
            mod,
            acquired=True,
            executed=executed,
            connections=connections,
            opened=opened,
        )
        held = None

        with mod._writer_lock() as acquired:
            held = acquired
            statements = list(executed)
            assert opened[0].closed is False

        assert hasattr(held, "check")
        # Захват остаётся НЕблокирующим на уровне SQL: pg_advisory_lock ждал бы
        # в базе без предела и без следа в логе.
        assert statements == [
            ("SELECT pg_try_advisory_lock(%s)", (mod._WRITER_LOCK_KEY,))
        ]
        assert connections == ["postgresql://airflow@metadb:5432/airflow"]
        assert opened[0].closed is True

    @pytest.mark.unit
    def test_busy_lock_is_waited_out_by_polling(self, monkeypatch):
        """Чужая запись — секунды: второй писатель ждёт её, а не падает."""

        mod = self._module()
        monkeypatch.setenv(mod.WRITER_LOCK_ENV, "1")
        executed: list[tuple[str, Any]] = []
        opened: list[Any] = []
        _fake_psycopg2(
            monkeypatch,
            mod,
            acquired=[False, False, True],
            executed=executed,
            connections=[],
            opened=opened,
        )
        slept: list[float] = []
        monkeypatch.setattr(time, "sleep", slept.append)

        with mod._writer_lock() as acquired:
            assert hasattr(acquired, "check")

        assert len(executed) == 3
        assert {sql for sql, _params in executed} == {
            "SELECT pg_try_advisory_lock(%s)"
        }
        assert slept == [mod.WRITER_LOCK_POLL_SECONDS] * 2
        assert opened[0].closed is True

    @pytest.mark.unit
    def test_exhausted_wait_refuses_to_write_in_parallel(self, monkeypatch):
        """Ожидание не бесконечно: зависший держатель красит ран."""

        mod = self._module()
        monkeypatch.setenv(mod.WRITER_LOCK_ENV, "1")
        monkeypatch.setattr(mod, "WRITER_LOCK_WAIT_SECONDS", 4.0)
        monkeypatch.setattr(mod, "WRITER_LOCK_POLL_SECONDS", 2.0)
        executed: list[tuple[str, Any]] = []
        opened: list[Any] = []
        _fake_psycopg2(
            monkeypatch,
            mod,
            acquired=False,
            executed=executed,
            connections=[],
            opened=opened,
        )
        clock = iter([0.0, 0.0, 2.0, 4.0, 6.0, 8.0, 10.0])
        monkeypatch.setattr(time, "monotonic", lambda: next(clock))
        monkeypatch.setattr(time, "sleep", lambda _delay: None)

        with pytest.raises(mod.WriterLockBusy) as excinfo:
            with mod._writer_lock():
                raise AssertionError("тело не должно выполняться")

        assert "bronze writer lock" in str(excinfo.value)
        assert "after waiting" in str(excinfo.value)
        assert len(executed) >= 2
        assert opened[0].closed is True

    @pytest.mark.unit
    def test_lock_is_held_only_around_physical_writes(self, monkeypatch):
        """Между записями соединения к метабазе нет вовсе."""

        from scrapers.fotmob.repository import FotMobRepository

        mod = self._module()
        monkeypatch.setenv(mod.WRITER_LOCK_ENV, "1")
        executed: list[tuple[str, Any]] = []
        connections: list[str] = []
        opened: list[Any] = []
        _fake_psycopg2(
            monkeypatch,
            mod,
            acquired=True,
            executed=executed,
            connections=connections,
            opened=opened,
        )
        writer = _LockScopeWriter()
        repository = FotMobRepository(
            writer=writer, batch_size=2, write_guard=mod._writer_lock
        )

        repository.ensure_schema()
        assert len(opened) == 1, "DDL схемы пишет — значит берёт замок"
        assert all(connection.closed for connection in opened)

        repository.commit(_lock_scope_commit("one"))
        assert len(opened) == 1, "буферизованный commit не пишет и замка не берёт"

        repository.commit(_lock_scope_commit("two"))
        assert len(opened) == 2, "порог пачки пишет — ровно один захват"
        assert all(connection.closed for connection in opened)

        repository.ensure_current_views()
        assert len(opened) == 3
        assert all(connection.closed for connection in opened)
        assert sum("pg_try_advisory_lock" in sql for sql, _params in executed) == 3
        assert any("pg_locks" in sql for sql, _params in executed)
        assert connections == ["postgresql://airflow@metadb:5432/airflow"] * 3

    @pytest.mark.unit
    def test_run_body_holds_no_metadb_connection(self, monkeypatch, tmp_path):
        """Пока идут sync_*, замок писателя не держит никто."""

        mod = self._module()
        monkeypatch.setenv(mod.WRITER_LOCK_ENV, "1")
        opened: list[Any] = []
        _fake_psycopg2(
            monkeypatch,
            mod,
            acquired=True,
            executed=[],
            connections=[],
            opened=opened,
        )
        live: list[int] = []

        def run_native(_args):
            live.append(len([item for item in opened if not item.closed]))
            return 0, {"status": "success", "complete": True, "errors": []}

        monkeypatch.setattr(mod, "_run_native", run_native)
        out = tmp_path / "report.json"
        monkeypatch.setattr(
            sys,
            "argv",
            ["run_fotmob_scraper.py", "--mode", "discover", "--output", str(out)],
        )

        assert mod.main() == 0
        assert live == [0]
        assert opened == []

    @pytest.mark.unit
    def test_exhausted_guard_fails_the_run_without_salvage(
        self, monkeypatch, tmp_path
    ):
        """Отказ обязан быть виден отчётом, а не тихим пропуском работы.

        Драйвер кампании ищет ``WriterLockBusy`` в ВЕРХНЕУРОВНЕВОМ ``.errors``
        отчёта, поэтому класс отказа обязан доехать именно туда, а
        salvage-flush в этом случае только повторил бы ожидание замка.
        """

        from utils import fotmob_publication as publication

        mod = self._module()
        monkeypatch.setenv(mod.WRITER_LOCK_ENV, "1")
        monkeypatch.delenv(
            publication.FOTMOB_DEPLOYMENT_REPORT_PATH_ENV, raising=False
        )
        monkeypatch.delenv(
            publication.FOTMOB_SHARED_DEPLOYMENT_REPORT_PATH_ENV, raising=False
        )
        busy = mod.WriterLockBusy(
            "another FotMob writer holds the bronze writer lock (key 1) "
            "after waiting 600s; refusing to write in parallel"
        )

        def refuse(_args):
            raise busy

        salvage = MagicMock()
        monkeypatch.setattr(mod, "_run_native", refuse)
        monkeypatch.setattr(mod, "_salvage_flush", salvage)
        out = tmp_path / "report.json"
        monkeypatch.setattr(
            sys,
            "argv",
            ["run_fotmob_scraper.py", "--mode", "discover", "--output", str(out)],
        )

        assert mod.main() == 1

        salvage.assert_not_called()
        report = json.loads(out.read_text(encoding="utf-8"))
        assert report["status"] == "incomplete"
        assert report["complete"] is False
        assert any("WriterLockBusy" in str(error) for error in report["errors"])

    @pytest.mark.unit
    def test_lost_guard_raises_immediately_on_every_later_write(self, monkeypatch):
        """Второе ожидание не начинается: отказ поднимается из памяти процесса."""

        from scrapers.fotmob.repository import FotMobRepository

        mod = self._module()
        monkeypatch.setenv(mod.WRITER_LOCK_ENV, "1")
        monkeypatch.setattr(mod, "WRITER_LOCK_WAIT_SECONDS", 0.0)
        connections: list[str] = []
        _fake_psycopg2(
            monkeypatch,
            mod,
            acquired=False,
            executed=[],
            connections=connections,
            opened=[],
        )
        monkeypatch.setattr(time, "sleep", lambda _delay: None)
        writer = _LockScopeWriter()
        repository = FotMobRepository(
            writer=writer, batch_size=50, write_guard=mod._writer_lock
        )
        repository.commit(_lock_scope_commit("one"))

        with pytest.raises(mod.WriterLockBusy):
            repository.flush()
        assert len(connections) == 1

        with pytest.raises(mod.WriterLockBusy):
            repository.flush()
        with pytest.raises(mod.WriterLockBusy):
            repository.ensure_current_views()
        assert len(connections) == 1, "повторного ожидания замка быть не должно"
        assert writer.calls == []

    @pytest.mark.unit
    def test_narrow_scope_marker_is_published_for_the_campaign_driver(self):
        """Драйвер кампании отличает узкий замок от замка на ран по маркеру."""

        mod = self._module()

        assert mod.WRITER_LOCK_SCOPE == "flush"

    @pytest.mark.unit
    def test_lock_can_be_disabled_only_explicitly(self, monkeypatch):
        mod = self._module()
        monkeypatch.setenv(mod.WRITER_LOCK_ENV, "0")

        def refuse(_dsn):
            raise AssertionError("выключенный замок не должен ходить в базу")

        monkeypatch.setitem(sys.modules, "psycopg2", SimpleNamespace(connect=refuse))

        with mod._writer_lock() as acquired:
            assert acquired is False


def _debt_match(match_id, utc_time, **flags):
    match = {"match_id": match_id, "utc_time": utc_time}
    match.update(flags)
    return match


class _IndexedRepository:
    """Двойник с предзагруженным индексом манифеста."""

    manifest_index_loaded = True

    def __init__(self, collected=()):
        from scrapers.fotmob.transport import canonicalize_target

        self.collected = {
            canonicalize_target("matchDetails", {"matchId": str(value)}).target_key: str(
                value
            )
            for value in collected
        }
        self.stale = set()
        self.lookups = []

    def latest_success(self, target_key):
        self.lookups.append(target_key)
        match_id = self.collected.get(target_key)
        if match_id is None:
            return None
        return {"stale": match_id in self.stale, "fetched_at": datetime(2026, 9, 15, 22)}

    latest_match_source = latest_success


class _BareRepository:
    """Двойник без предзагрузки: гейт обязан его распознать."""

    def latest_success(self, target_key):  # pragma: no cover - не должен зваться
        raise AssertionError("latest_success must not be called without the index")


class _LegacyRepository(MemoryFotMobRepository):
    """Репозиторий без признака предзагрузки: его не было до этой правки."""

    @property
    def manifest_index_loaded(self):
        raise AttributeError("manifest_index_loaded")


def _discovered(identity, matches):
    return SimpleNamespace(
        selected_bundle=SimpleNamespace(
            scope=SimpleNamespace(identity=identity),
            matches=list(matches),
        )
    )


class TestFotmobDebtQueue:
    """#1285: очередь актуалки идёт по долгу, а не по давности касания."""

    @staticmethod
    def _module():
        sys.modules.pop("dags.scripts.run_fotmob_scraper", None)
        return importlib.import_module("dags.scripts.run_fotmob_scraper")

    @pytest.mark.unit
    def test_scope_debt_counts_only_what_the_runner_would_fetch(self):
        """Долг = ровно фильтр sync_match_payloads, ни больше.

        Матч, который начался, но не помечен finished, карточку не получает
        (include_unfinished=False) — засчитать его долгом значило бы завести
        вечного должника, который навсегда занял бы голову очереди.
        """

        mod = self._module()
        from scrapers.fotmob.transport import canonicalize_target

        now = datetime(2026, 9, 16, 1, 0)
        repository = _IndexedRepository(collected=("200", "201"))
        repository.stale.add("201")
        matches = [
            _debt_match("100", "2026-09-15T18:00:00.000Z", finished=True),
            _debt_match("201", "2026-09-15T18:00:00.000Z", finished=True),
            _debt_match("200", "2026-09-15T18:00:00.000Z", finished=True),
            _debt_match("101", "2026-09-16T00:30:00.000Z", finished=True),
            _debt_match("102", "2026-09-15T18:00:00.000Z", finished=False),
            _debt_match(
                "103", "2026-09-15T18:00:00.000Z", finished=True, cancelled=True
            ),
            _debt_match(
                "104", "2026-09-15T18:00:00.000Z", finished=True, postponed=True
            ),
            _debt_match("105", "not-a-time", finished=True),
        ]

        counts = mod._scope_debt_counts(
            [
                _discovered((47, "2025/2026", None), matches),
                SimpleNamespace(selected_bundle=None),
            ],
            repository,
            now,
        )

        assert counts == {(47, "2025/2026"): 2}
        assert canonicalize_target(
            "matchDetails", {"matchId": "100"}
        ).target_key in repository.lookups

    @pytest.mark.unit
    def test_scope_debt_is_skipped_without_a_preloaded_manifest_index(self, caplog):
        """Без индекса 135 тыс. lookup'ов стали бы 135 тыс. запросов к Trino."""

        mod = self._module()
        repository = _BareRepository()

        with caplog.at_level("WARNING"):
            counts = mod._scope_debt_counts(
                [
                    _discovered(
                        (47, "2025/2026", None),
                        [_debt_match("100", "2026-09-15T18:00:00.000Z", finished=True)],
                    )
                ],
                repository,
                datetime(2026, 9, 16, 1, 0),
            )

        assert counts == {}
        assert "manifest index is not preloaded" in caplog.text

    @pytest.mark.unit
    def test_history_lane_and_the_campaign_never_pay_for_the_debt_queue(
        self, monkeypatch
    ):
        """Гейт: долг считает только автоматическая полоса актуалки.

        Две ноги гейта: полоса истории (`mode != DAILY`, сюда же replay) и
        кампания истории, которая идёт без `--catalog-contract`
        (`automatic_catalog=False`, `lane=None`).
        """

        mod = self._module()
        from scrapers.fotmob.transport import canonicalize_target
        from tests.unit.scrapers.test_fotmob_service import _league_payload, _service

        responses = {
            canonicalize_target("allLeagues").canonical_url: {
                "countries": [{"leagues": [{"id": 47, "name": "Premier League"}]}]
            },
            canonicalize_target("leagues", {"id": 47}).canonical_url: _league_payload(),
            canonicalize_target(
                "leagues", {"id": 47, "season": "2024/2025"}
            ).canonical_url: _league_payload("2024/2025"),
        }
        debt_calls = []
        monkeypatch.setattr(
            mod,
            "_scope_debt_counts",
            lambda *args, **kwargs: debt_calls.append(args) or {},
        )

        for arguments in (
            ["--mode", "backfill", "--catalog-contract", "fotmob-catalog-v1"],
            ["--mode", "backfill", "--scope", "47=2024/2025"],
        ):
            service, _, _ = _service(responses)
            args = mod._argument_parser().parse_args(
                [*arguments, "--entities", "season"]
            )

            rc, report = _run_native_admitted(mod, args, service=service)

            assert rc == 0, report["errors"]
            assert debt_calls == []

    @pytest.mark.unit
    def test_refresh_counts_the_debt_and_logs_the_queue(self, caplog):
        """Единственная наблюдаемая точка сигнала — строка лога волны.

        N = 0 при ненулевом долге в утренней сводке означает, что признак
        сломан и правку надо откатывать пином; без строки это неотличимо.
        """

        mod = self._module()

        with caplog.at_level("INFO"):
            rc, report = self._refresh_run(mod)

        assert rc == 0, report["errors"]
        work_plan = next(
            operation
            for operation in report["operations"]
            if operation["entity"] == "season_work_plan"
        )
        assert work_plan["metadata"]["debt_scopes"] >= 1
        assert "FotMob debt queue: debt_scopes=" in caplog.text

    @pytest.mark.unit
    def test_repository_without_the_index_flag_keeps_the_wave_running(self, caplog):
        """Старый репозиторий (откат, чужой двойник) не роняет ран."""

        mod = self._module()

        with caplog.at_level("WARNING"):
            rc, report = self._refresh_run(mod, repository_factory=_LegacyRepository)

        assert rc == 0, report["errors"]
        assert "manifest index is not preloaded" in caplog.text

    @staticmethod
    def _refresh_run(mod, repository_factory=None):
        """Волна актуалки на одном included-турнире."""

        from scrapers.fotmob.planner import RunMode, TransportBudget
        from scrapers.fotmob.service import FotMobIngestService
        from scrapers.fotmob.transport import canonicalize_target
        from tests.unit.scrapers.test_fotmob_service import (
            StubTransport,
            _league_payload,
        )

        responses = {
            canonicalize_target("allLeagues").canonical_url: {
                "countries": [{"leagues": [{"id": 47, "name": "Premier League"}]}]
            },
            canonicalize_target("leagues", {"id": 47}).canonical_url: _league_payload(),
        }
        service = FotMobIngestService(
            transport=StubTransport(responses),
            repository=(repository_factory or MemoryFotMobRepository)(),
            mode=RunMode.DAILY,
            budget=TransportBudget(max_requests=100, max_direct_bytes=10_000_000),
            run_id="debt-queue-run",
            max_workers=2,
        )
        args = mod._argument_parser().parse_args(
            [
                "--mode",
                "refresh",
                "--catalog-contract",
                "fotmob-catalog-v1",
                "--entities",
                "season",
            ]
        )
        return _run_native_admitted(mod, args, service=service)

    @pytest.mark.unit
    def test_min_flush_interval_cli_validation_and_mode_wiring(self, monkeypatch, capsys):
        mod = self._module()
        parser = mod._argument_parser()

        default_args = parser.parse_args(["--mode", "discover"])
        assert default_args.min_flush_interval_s == 65.0
        assert mod._validate_args(parser, default_args) is None

        zero_args = parser.parse_args(["--mode", "discover", "--min-flush-interval-s", "0"])
        assert zero_args.min_flush_interval_s == 0.0
        assert mod._validate_args(parser, zero_args) is None

        for bad in ("-1", "nan", "inf"):
            bad_args = parser.parse_args(["--mode", "discover", "--min-flush-interval-s", bad])
            with pytest.raises(SystemExit):
                mod._validate_args(parser, bad_args)
            assert "--min-flush-interval-s" in capsys.readouterr().err

        captured = []

        class StubRepo:
            def __init__(self, **kwargs):
                captured.append(kwargs["min_flush_interval_s"])

            def ensure_schema(self):
                return None

        monkeypatch.setattr("scrapers.fotmob.repository.FotMobRepository", StubRepo)
        monkeypatch.setattr("scrapers.fotmob.raw_store.FotMobRawStore.from_env", lambda optional=False: object())
        monkeypatch.setattr(mod, "_with_shared_rpm_ceiling", lambda limiter, workers: limiter)
        monkeypatch.setattr("scrapers.fotmob.trino_instrumentation.FotMobIcebergWriter", lambda run_id: object())

        mod._build_native_service(parser.parse_args(["--mode", "daily"]), "run-daily")
        mod._build_native_service(parser.parse_args(["--mode", "replay"]), "run-replay")
        assert captured == [65.0, 0.0]


def test_safe_run_id_accepts_none_and_blank_strings():
    from dags.scripts import run_fotmob_scraper as mod

    assert mod._safe_run_id(None) == "run"
    assert mod._safe_run_id("") == "run"
    assert mod._safe_run_id("...") == "run"


def test_transfers_releases_unused_reservation_on_unhandled_error(transfer_runner):
    from scrapers.fotmob.transfers import TransferState, read_transfer_status

    mod, args, instant = transfer_runner
    service, _, _ = _transfer_service((47,))
    service.discover_catalog = MagicMock(side_effect=RuntimeError("unexpected crash"))

    with pytest.raises(RuntimeError, match="unexpected crash"):
        _run_native_admitted(mod, args, service=service)

    status = read_transfer_status(instant)
    assert status["daily_budget"]["reserved"] is False
    assert status["daily_budget"]["requests"] == 0
    assert TransferState().reserve(instant) is not None


def test_wave_teams_without_players_skips_skipped_team_squad_query(monkeypatch):
    from dags.scripts import run_fotmob_scraper as mod
    from scrapers.fotmob.domain import ScopeRef, SeasonBundle
    from scrapers.fotmob.service import OperationResult
    from scrapers.fotmob.transport import canonicalize_target
    from tests.unit.scrapers.test_fotmob_service import _league_payload, _service

    responses = {
        canonicalize_target("allLeagues").canonical_url: {
            "countries": [{"leagues": [{"id": 47, "name": "Premier League"}]}]
        },
        canonicalize_target("leagues", {"id": 47}).canonical_url: _league_payload(),
        canonicalize_target(
            "leagues", {"id": 47, "season": "2025/2026"}
        ).canonical_url: _league_payload(),
        canonicalize_target("teams", {"id": 1}).canonical_url: {
            "details": {"id": 1, "name": "Alpha"},
            "overview": {},
            "squad": {"squad": [{"title": "Players", "members": [{"id": 10, "name": "Player"}]}]},
        },
    }
    service, _, repository = _service(responses)
    calls = []
    squad_calls = []
    bundle = SeasonBundle(
        scope=ScopeRef(competition_id=47, source_season_key="2025/2026"),
        details={},
        capabilities={},
        teams=({"team_id": 1, "team_name": "Alpha"},),
    )
    first_res, _ = service.sync_team_snapshots(bundle)
    assert first_res.ok and first_res.succeeded == 1
    original_sync_team = service.sync_team_snapshots

    def wrapped_sync_team(b, **kwargs):
        calls.append(kwargs)
        return original_sync_team(b, **kwargs)

    monkeypatch.setattr(service, "sync_season", lambda cid, season, **kw: (
        OperationResult("season", attempted=1, succeeded=1),
        bundle,
    ))
    monkeypatch.setattr(service, "sync_team_snapshots", wrapped_sync_team)
    monkeypatch.setattr(
        repository,
        "current_squad_player_ids_for_teams",
        lambda team_ids: squad_calls.append(list(team_ids)) or {10},
    )
    monkeypatch.setattr(service, "record_scope_completion", lambda *a, **kw: [])

    args = mod._argument_parser().parse_args(
        ["--mode", "backfill", "--scope", "47=2025/2026", "--entities", "teams"]
    )
    rc, report = _run_native_admitted(mod, args, service=service)
    assert rc == 0, report["errors"]
    assert calls and calls[0]["include_skipped_player_ids"] is False
    assert squad_calls == []


def test_wave_chunks_scope_inventory_and_stops_on_deferral(monkeypatch):
    from contextlib import contextmanager
    from dags.scripts import run_fotmob_scraper as mod
    from scrapers.fotmob.domain import ScopeRef, SeasonBundle
    from scrapers.fotmob.planner import BudgetLedger, TransportBudget
    from scrapers.fotmob.service import OperationResult
    from scrapers.fotmob.transport import canonicalize_target
    from tests.unit.scrapers.test_fotmob_service import _league_payload, _service

    def _league_for(cid):
        payload = _league_payload()
        payload["details"]["id"] = cid
        payload["details"]["name"] = f"L{cid}"
        return payload

    responses = {
        canonicalize_target("allLeagues").canonical_url: {
            "countries": [{"leagues": [{"id": cid, "name": f"L{cid}"} for cid in range(1, 9)]}]
        },
        **{
            canonicalize_target("leagues", {"id": cid}).canonical_url: _league_for(cid)
            for cid in range(1, 9)
        },
        **{
            canonicalize_target("leagues", {"id": cid, "season": "2025/2026"}).canonical_url: _league_for(cid)
            for cid in range(1, 9)
        },
    }
    service, _, repository = _service(responses)
    service.ledger = BudgetLedger(TransportBudget(max_requests=100, max_direct_bytes=10_000_000))
    preload_chunks = []

    @contextmanager
    def record_scope_inventory(scopes, target_types):
        preload_chunks.append((list(scopes), tuple(target_types)))
        yield

    monkeypatch.setattr(repository, "scope_inventory", record_scope_inventory, raising=False)

    def fake_sync_season(cid, season, **kwargs):
        if cid == 2:
            service.ledger = BudgetLedger(TransportBudget(max_requests=0, max_direct_bytes=10_000_000))
            return OperationResult("season", attempted=1, errors=["budget"]), None
        return (
            OperationResult("season", attempted=1, succeeded=1),
            SeasonBundle(scope=ScopeRef(competition_id=cid, source_season_key=season), details={}, capabilities={}),
        )

    monkeypatch.setattr(service, "sync_season", fake_sync_season)
    monkeypatch.setattr(service, "sync_leaderboards", lambda b: OperationResult("leaderboards", attempted=1, succeeded=1))
    monkeypatch.setattr(service, "record_scope_completion", lambda *a, **kw: [])

    scopes = [f"{cid}=2025/2026" for cid in range(1, 9)]
    args = mod._argument_parser().parse_args(
        [
            "--mode", "backfill",
            *[arg for s in scopes for arg in ("--scope", s)],
            "--entities", "season,leaderboards",
        ]
    )
    _run_native_admitted(mod, args, service=service)
    assert preload_chunks == [
        ([(cid, "2025/2026") for cid in range(1, 7)], ("league_season", "leaderboard")),
    ]


@pytest.mark.unit
def test_automatic_backfill_reuses_committed_source_gap_matches_on_retry_and_confirmation(
    monkeypatch,
):
    from dags.scripts import run_fotmob_scraper as mod
    from scrapers.fotmob import planner
    from scrapers.fotmob.planner import RunMode, SOURCE_GAP_REVIEW_AFTER, TransportBudget
    from scrapers.fotmob.repository import MemoryFotMobRepository
    from scrapers.fotmob.service import FotMobIngestService
    from scrapers.fotmob.transport import canonicalize_target
    from scripts.fotmob_catalog_acceptance import validate_report
    from tests.unit.scrapers.test_fotmob_service import StubTransport, _league_payload

    current_payload = _league_payload("2025/2026")
    current_payload["allAvailableSeasons"] = ["2025/2026", "2013/2014"]
    history_payload = _league_payload("2013/2014")
    history_payload["details"]["selectedSeason"] = "2013/2014"
    history_payload["allAvailableSeasons"] = ["2025/2026", "2013/2014"]
    history_payload["fixtures"]["allMatches"] = [
        {
            "id": 1001,
            "pageUrl": "/matches/old-a-vs-old-b/x#1001",
            "home": {"id": 1, "name": "Alpha"},
            "away": {"id": 2, "name": "Beta"},
            "status": {
                "finished": True,
                "scoreStr": "1 - 0",
                "utcTime": "2014-03-01T12:00:00.000Z",
            },
        },
        {
            "id": 1002,
            "pageUrl": "/matches/young-a-vs-young-b/x#1002",
            "home": {"id": 1, "name": "Alpha"},
            "away": {"id": 2, "name": "Beta"},
            "status": {
                "finished": True,
                "scoreStr": "2 - 0",
                "utcTime": (datetime.now(timezone.utc) - timedelta(hours=12)).strftime(
                    "%Y-%m-%dT%H:%M:%S.000Z"
                ),
            },
        },
    ]

    match_1001_url = canonicalize_target("matchDetails", {"matchId": "1001"}).canonical_url
    match_1002_url = canonicalize_target("matchDetails", {"matchId": "1002"}).canonical_url
    responses = {
        canonicalize_target("allLeagues").canonical_url: {
            "countries": [{"leagues": [{"id": 47, "name": "Premier League"}]}]
        },
        canonicalize_target("leagues", {"id": 47}).canonical_url: current_payload,
        canonicalize_target("leagues", {"id": 47, "season": "2013/2014"}).canonical_url: history_payload,
        match_1001_url: {"error": True, "message": "Data not found", "matchId": "1001"},
        match_1002_url: {"error": True, "message": "Data not found", "matchId": "1002"},
    }
    repository = MemoryFotMobRepository()
    transports = []

    def make_service(run_id):
        transport = StubTransport(dict(responses))
        transports.append(transport)
        return FotMobIngestService(
            transport=transport,
            repository=repository,
            mode=RunMode.BACKFILL,
            budget=TransportBudget(max_requests=200, max_direct_bytes=10_000_000),
            run_id=run_id,
            max_workers=2,
        )

    args = mod._argument_parser().parse_args(
        [
            "--mode", "backfill",
            "--catalog-contract", "fotmob-catalog-v1",
            "--entities", "season,matches",
            "--run-id", "auto-hist-1",
        ]
    )
    rc1, report1 = _run_native_admitted(mod, args, service=make_service("auto-hist-1"))
    assert rc1 == 0, report1["errors"]
    assert report1["status"] == "partial_success"
    assert report1["selection"]["source_gap_candidate_scopes"] == ["47=2013/2014"]
    assert {url for url, _ in transports[0].calls} >= {match_1001_url, match_1002_url}

    real_datetime = datetime

    def shift_clocks(delta):
        class ShiftedDatetime(datetime):
            @classmethod
            def now(cls, tz=None):
                return real_datetime.now(tz) + delta

        monkeypatch.setattr(planner, "datetime", ShiftedDatetime)
        monkeypatch.setattr(mod, "datetime", ShiftedDatetime)

    shift_clocks(timedelta(hours=3))
    args.run_id = "auto-hist-2"
    rc2, report2 = _run_native_admitted(mod, args, service=make_service("auto-hist-2"))
    assert rc2 == 0, report2["errors"]
    assert report2["status"] == "success"
    attempt2 = next(
        a
        for a in report2["selection"]["scope_attempts"]
        if a["competition_id"] == 47 and a["source_season_key"] == "2013/2014"
    )
    assert attempt2["outcome"] == "source_gap"
    assert validate_report(report2, now=real_datetime.now(timezone.utc) + timedelta(hours=3), require_full_completion=False).ok
    # Old match (> 72h) was reused with 0 HTTP requests; young match (< 72h) was re-checked over HTTP.
    calls2 = [url for url, _ in transports[1].calls]
    assert match_1001_url not in calls2
    assert match_1002_url in calls2

    # After SOURCE_GAP_REVIEW_AFTER (30d), genuine re-check hits HTTP for match 1001 again.
    shift_clocks(SOURCE_GAP_REVIEW_AFTER + timedelta(hours=1))
    args.run_id = "auto-hist-3"
    rc3, report3 = _run_native_admitted(mod, args, service=make_service("auto-hist-3"))
    assert rc3 == 0, report3["errors"]
    calls3 = [url for url, _ in transports[2].calls]
    assert match_1001_url in calls3


@pytest.mark.unit
def test_automatic_backfill_and_refresh_pass_discovery_ttl_and_skip_cached_selected_fetches(
    monkeypatch, tmp_path
):
    from dags.scripts import run_fotmob_scraper as mod
    from scrapers.fotmob.planner import RunMode, TransportBudget
    from scrapers.fotmob.raw_store import FotMobRawStore
    from scrapers.fotmob.repository import MemoryFotMobRepository
    from scrapers.fotmob.service import FotMobIngestService
    from scrapers.fotmob.transport import FotMobTransport, canonicalize_target
    from tests.unit.scrapers.test_fotmob_service import _league_payload
    from tests.unit.scrapers.test_fotmob_transport import FakeResponse, FakeSession

    store = FotMobRawStore.from_uri(tmp_path.as_uri())
    all_leagues = {"countries": [{"leagues": [{"id": 47, "name": "Premier League"}]}]}
    league_payload = _league_payload("2025/2026")
    league_payload["allAvailableSeasons"] = ["2025/2026"]
    league_payload["fixtures"]["allMatches"] = []

    repo = MemoryFotMobRepository()
    seed_session = FakeSession(
        [
            FakeResponse(200, json.dumps(all_leagues).encode("utf-8")),
            FakeResponse(200, json.dumps(league_payload).encode("utf-8")),
        ]
    )
    seed_service = FotMobIngestService(
        transport=FotMobTransport(store, session=seed_session, max_attempts=1),
        repository=repo,
        mode=RunMode.DAILY,
        budget=TransportBudget(max_requests=50, max_direct_bytes=10_000_000),
        run_id="seed-ttl",
        max_workers=2,
    )
    cat = seed_service.discover_catalog()
    seed_service.discover_competitions(
        cat.classifications, profile_payloads=cat.profile_payloads
    )

    observed_ttls = []
    seen_sync_season_prefetched = []

    for mode_arg, run_mode, expected_ttl in (
        ("backfill", RunMode.BACKFILL, mod.BACKFILL_DISCOVERY_REUSE_TTL),
        ("refresh", RunMode.DAILY, mod.REFRESH_DISCOVERY_REUSE_TTL),
        ("daily", RunMode.DAILY, None),
    ):
        responses = [FakeResponse(200, json.dumps(all_leagues).encode("utf-8"))]
        if expected_ttl is None:
            responses.append(FakeResponse(200, json.dumps(league_payload).encode("utf-8")))
        else:
            # refresh runs sync_season for 47=2025/2026 and must NOT reuse selected_fetches
            # from the reused discovery fetch; backfill has no history seasons here.
            if mode_arg == "refresh":
                responses.append(FakeResponse(200, json.dumps(league_payload).encode("utf-8")))
        session = FakeSession(responses)
        service = FotMobIngestService(
            transport=FotMobTransport(store, session=session, max_attempts=1),
            repository=repo,
            mode=run_mode,
            budget=TransportBudget(max_requests=50, max_direct_bytes=10_000_000),
            run_id=f"ttl-{mode_arg}",
            max_workers=2,
        )
        orig_discover = service.discover_competitions
        orig_sync_season = service.sync_season

        def wrap_discover(*a, _orig=orig_discover, **kw):
            observed_ttls.append((mode_arg, kw.get("fresh_reuse_ttl")))
            return _orig(*a, **kw)

        def wrap_sync_season(*a, _orig=orig_sync_season, _mode=mode_arg, **kw):
            seen_sync_season_prefetched.append((_mode, kw.get("prefetched")))
            return _orig(*a, **kw)

        monkeypatch.setattr(service, "discover_competitions", wrap_discover)
        monkeypatch.setattr(service, "sync_season", wrap_sync_season)

        args = mod._argument_parser().parse_args(
            [
                "--mode", mode_arg,
                "--catalog-contract", "fotmob-catalog-v1",
                "--entities", "season",
                "--run-id", f"ttl-{mode_arg}",
            ]
        )
        rc, report = _run_native_admitted(mod, args, service=service)
        assert rc == 0, report["errors"]
        league_root_url = canonicalize_target("leagues", {"id": 47}).canonical_url
        league_root_calls = [u for u, _ in session.calls if u == league_root_url]
        assert len(league_root_calls) == (1 if expected_ttl is None else 0)

    assert observed_ttls == [
        ("backfill", mod.BACKFILL_DISCOVERY_REUSE_TTL),
        ("refresh", mod.REFRESH_DISCOVERY_REUSE_TTL),
        ("daily", None),
    ]
    refresh_prefetched = [p for m, p in seen_sync_season_prefetched if m == "refresh"]
    assert refresh_prefetched == [None]


def test_build_native_service_scopes_preload_only_for_transfer_mode(monkeypatch, tmp_path):
    from dags.scripts import run_fotmob_scraper as mod

    seen_calls = []

    class FakeService:
        def __init__(self, **kwargs):
            seen_calls.append(kwargs)

    class FakeTransport:
        def __init__(self, **kwargs):
            pass

        def enable_request_signature(self):
            pass

        def enable_turnstile_pass(self):
            pass

    class FakeRepo:
        def __init__(self, **kwargs):
            pass

    monkeypatch.setattr("scrapers.fotmob.service.FotMobIngestService", FakeService)
    monkeypatch.setattr("scrapers.fotmob.transport.FotMobTransport", FakeTransport)
    monkeypatch.setattr("scrapers.fotmob.repository.FotMobRepository", FakeRepo)
    monkeypatch.setattr("scrapers.fotmob.trino_instrumentation.FotMobIcebergWriter", lambda **kw: object())
    monkeypatch.setattr(mod, "_with_shared_rpm_ceiling", lambda limiter, workers: limiter)

    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()
    base_kwargs = dict(
        raw_store_uri=f"file://{raw_dir}",
        requests_per_minute=60,
        workers=1,
        max_attempts=2,
        commit_batch_size=50,
        max_buffered_rows=1000,
        max_requests=1000,
        max_direct_mib=100,
        max_proxy_mib=0,
    )
    mod._build_native_service(SimpleNamespace(mode="transfers", **base_kwargs), "run-t")
    mod._build_native_service(SimpleNamespace(mode="refresh", **base_kwargs), "run-r")

    assert seen_calls[0]["preload_target_types"] == (
        "all_leagues",
        "competition_profile",
        "transfers_page",
        "competition_completion",
    )
    assert "preload_target_types" not in seen_calls[1]
