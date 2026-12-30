"""Contracts for the canonical WhoScored service runner."""

from __future__ import annotations

import hashlib
import json
import logging
import os
from types import SimpleNamespace

import pytest

from dags.scripts import run_whoscored_scraper as runner
from scrapers.whoscored.repository import profile_candidate_payload_sha256


DISCOVERY_IDENTITY = {
    "catalog_batch_id": "wsc2-test-discovery",
    "catalog_payload_sha256": "1" * 64,
    "catalog_raw_provenance_sha256": "2" * 64,
    "technical_exclusion_audit_sha256": "3" * 64,
    "catalog_as_of_date": "2026-07-11",
    "parent_catalog_batch_id": None,
    "parent_catalog_payload_sha256": None,
    "parent_catalog_raw_provenance_sha256": None,
}


def _result(
    entity: str,
    *,
    scope="test",
    counts=None,
    tables=None,
    errors=None,
    retryable=None,
    metadata=None,
    committed_batches=None,
    attempted_snapshots=None,
):
    return SimpleNamespace(
        entity=entity,
        scope=scope,
        counts=dict(counts or {}),
        tables=list(tables or []),
        errors=list(errors or []),
        retryable=list(retryable or []),
        metadata=dict(metadata or {}),
        committed_batches={
            str(kind): list(batch_ids)
            for kind, batch_ids in (committed_batches or {}).items()
        },
        attempted_snapshots={
            str(kind): dict(snapshot)
            for kind, snapshot in (attempted_snapshots or {}).items()
        },
    )


DEFAULT_RESULTS = {
    "schedule": _result(
        "schedule",
        counts={"schedule": 1},
        tables=["iceberg.bronze.whoscored_schedule"],
        metadata={"source_stage_ids": [23752], "source_stage_count": 1},
        committed_batches={"scope": ["wss2-" + "1" * 64]},
    ),
    "previews": _result(
        "previews",
        counts={"missing_players": 0},
        tables=[
            "iceberg.bronze.whoscored_missing_players",
            "iceberg.bronze.whoscored_preview_ingest_manifest",
        ],
    ),
    "matches": _result(
        "matches",
        counts={"events": 2, "lineups": 1},
        tables=[
            "iceberg.bronze.whoscored_events",
            "iceberg.bronze.whoscored_lineups",
            "iceberg.bronze.whoscored_match_ingest_manifest",
        ],
    ),
    "stages": _result(
        "stages",
        counts={"team_stage_stats": 1},
        tables=["iceberg.bronze.whoscored_team_stage_stats"],
        metadata={"source_stage_ids": [23752], "source_stage_count": 1},
        committed_batches={"scope": ["wss2-" + "2" * 64]},
    ),
    "profiles": _result(
        "profiles",
        counts={"player_profile": 1},
        tables=[
            "iceberg.bronze.whoscored_player_profile_versions",
            "iceberg.bronze.whoscored_profile_ingest_manifest",
        ],
    ),
}


class _Catalog:
    def __init__(self):
        self._scopes = {
            ("ENG-Premier League", "2526"): SimpleNamespace(
                stage_ids=(23752,),
                is_active=False,
                scope=SimpleNamespace(
                    competition_id="ENG-Premier League",
                    season_id="2526",
                    spec="ENG-Premier League=2526",
                ),
            ),
            ("INT-World Cup", "2026"): SimpleNamespace(
                stage_ids=tuple(range(23752, 23765)),
                is_active=True,
                scope=SimpleNamespace(
                    competition_id="INT-World Cup",
                    season_id="2026",
                    spec="INT-World Cup=2026",
                ),
            ),
        }

    def resolve_scope(self, competition_id, season_id):
        try:
            return self._scopes[(competition_id, str(season_id))]
        except KeyError as exc:
            raise ValueError(f"unknown scope {competition_id}={season_id}") from exc

    _TOURNAMENT_IDS = {"ENG-Premier League": 2, "INT-World Cup": 36}

    def competition(self, competition_id):
        if not any(key[0] == competition_id for key in self._scopes):
            raise ValueError(f"unknown competition {competition_id}")
        return SimpleNamespace(
            whoscored_enabled=True,
            tournament_id=self._TOURNAMENT_IDS.get(competition_id),
        )

    def eligible_scopes(self, *, active_only):
        del active_only
        return list(self._scopes.values())

    def enabled_scopes(self):
        return list(self._scopes.values())

    def active_scopes(self, *, on=None):
        del on
        return list(self._scopes.values())


class _Repository:
    def __init__(
        self,
        catalog,
        candidate_ids=None,
        profile_candidate_ids=None,
        ingest_states=None,
    ):
        self.catalog = catalog
        self.candidate_ids = list(candidate_ids or [])
        self.profile_candidate_ids = sorted(set(profile_candidate_ids or []))
        self.ingest_states = dict(ingest_states or {})
        self.catalog_calls = []
        self.all_completed_calls = []
        self.ingest_state_calls = []
        self.ensure_schema_calls = 0

    def ensure_schema(self):
        self.ensure_schema_calls += 1

    def list_profile_candidates(self, *, scopes, limit=500, once=False):
        return list(self.profile_candidate_ids)[: int(limit)]

    def list_catalog_scopes(self, *, active_only, include_quarantined=False):
        self.catalog_calls.append((active_only, include_quarantined))
        return list(self.catalog._scopes.values())

    def list_match_candidates(
        self,
        _competition_id,
        _season_id,
        *,
        match_ids,
        limit,
        include_failed,
    ):
        ids = list(self.candidate_ids)
        if match_ids is not None:
            selected = {int(value) for value in match_ids}
            ids = [value for value in ids if value in selected]
        if limit is not None:
            ids = ids[:limit]
        return [
            SimpleNamespace(
                game_id=value,
                kickoff=__import__("datetime").datetime(2025, 8, 1),
                match_is_opta=True,
            )
            for value in ids
        ]

    def list_match_ingest_states(self, _competition_id, _season_id, *, match_ids):
        self.ingest_state_calls.append(tuple(match_ids))
        # Only games with a manifest row have a verdict, like the real view.
        return {
            int(value): self.ingest_states[int(value)]
            for value in match_ids
            if int(value) in self.ingest_states
        }

    def list_completed_match_candidates(
        self,
        competition_id,
        season_id,
        *,
        match_ids=None,
    ):
        self.all_completed_calls.append((competition_id, season_id, match_ids))
        return self.list_match_candidates(
            competition_id,
            season_id,
            match_ids=match_ids,
            limit=None,
            include_failed=True,
        )

    def list_roster_player_ids(self, *, scopes):
        assert len(scopes) == 1
        return [1001]

    def profile_candidate_snapshot(self, *, scopes, hard_cap):
        assert scopes
        assert hard_cap == 3_000
        return SimpleNamespace(
            player_ids=tuple(self.profile_candidate_ids),
            count=len(self.profile_candidate_ids),
            payload_sha256=profile_candidate_payload_sha256(self.profile_candidate_ids),
        )

    def list_preview_candidates(
        self,
        _competition_id,
        _season_id,
        *,
        match_ids,
        force_replay,
    ):
        assert force_replay is True
        return [{"game_id": int(value)} for value in (match_ids or [])]

    def latest_catalog_generation(self):
        return {
            "catalog_batch_id": "wsc2-test-generation",
            "catalog_payload_sha256": "a" * 64,
            "catalog_discovery_mode": "incremental",
        }

    def load_discovered_catalog(self, *, batch_id=None):
        if batch_id is None:
            raise AssertionError("mutable latest catalog must not be reloaded")
        assert batch_id == "wsc2-test-generation"
        return self.catalog

    def load_catalog_generation_snapshot(self, *, batch_id=None):
        if batch_id is not None:
            assert batch_id == "wsc2-test-generation"
        return self.latest_catalog_generation(), self.catalog


def _runtime(
    behaviors=None,
    *,
    candidate_ids=None,
    profile_candidate_ids=None,
    ingest_states=None,
):
    catalog = _Catalog()
    repository = _Repository(
        catalog,
        candidate_ids=candidate_ids,
        profile_candidate_ids=profile_candidate_ids,
        ingest_states=ingest_states,
    )
    configured = dict(behaviors or {})

    class Service:
        instances = []
        discovery_calls = []
        discovery_transport_environments = []

        def __init__(self, scope, *, catalog=None, repository):
            if catalog is None:
                catalog = repository.load_discovered_catalog()
            self.scope = scope
            self.catalog = catalog
            self.repository = repository
            self.calls = []
            self.match_force_replays = []
            self.match_historical_replays = []
            self.preview_force_replays = []
            self.probes = 0
            type(self).instances.append(self)

        def probe_egress(self):
            self.probes += 1
            probe = configured.get("probe")
            if isinstance(probe, BaseException):
                raise probe
            if callable(probe):
                probe()

        @classmethod
        def discover_catalog(cls, *, repository, full_history, as_of_date):
            cls.discovery_calls.append((repository, full_history, as_of_date))
            cls.discovery_transport_environments.append(
                {
                    name: os.environ.get(name)
                    for name in (
                        "WHOSCORED_PAID_GATEWAY_URL",
                        "WHOSCORED_PAID_GATEWAY_TOKEN",
                        "WHOSCORED_PAID_PROXY_URL",
                        "WHOSCORED_PROXY_CONTROL_URL",
                        "WHOSCORED_PROXY_CONTROL_TOKEN",
                        "WHOSCORED_PROXY_APPROVAL_HMAC_SECRET",
                        "WHOSCORED_PAID_ALERT_HMAC_SECRET",
                    )
                }
            )
            discover_error = configured.get("discover")
            if isinstance(discover_error, BaseException):
                raise discover_error
            return _result(
                "catalog",
                counts={"competitions": 433, "seasons": 1000},
                tables=[
                    "iceberg.bronze.whoscored_competitions",
                    "iceberg.bronze.whoscored_seasons",
                ],
                metadata=DISCOVERY_IDENTITY,
            )

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def _value(self, operation):
            value = configured.get(operation, DEFAULT_RESULTS[operation])
            if isinstance(value, BaseException):
                raise value
            return value() if callable(value) else value

        def _scope_spec(self):
            return (
                self.scope.scope.spec
                if hasattr(self.scope, "scope")
                else self.scope.spec
            )

        def sync_schedule(self):
            self.calls.append(("schedule", None))
            result = SimpleNamespace(**vars(self._value("schedule")))
            if "schedule" not in configured:
                digest = hashlib.sha256(
                    f"scope\0{self._scope_spec()}".encode("utf-8")
                ).hexdigest()
                result.committed_batches = {"scope": ["wss2-" + digest]}
            return result

        def sync_stage_feeds(self):
            self.calls.append(("stages", None))
            result = SimpleNamespace(**vars(self._value("stages")))
            if "stages" not in configured:
                digest = hashlib.sha256(
                    f"stages\0{self._scope_spec()}".encode("utf-8")
                ).hexdigest()
                result.committed_batches = {"scope": ["wss2-" + digest]}
            return result

        def sync_previews(self, *, match_ids, force_replay):
            self.preview_force_replays.append(bool(force_replay))
            call = ("previews", None)
            if match_ids is not None:
                call = (*call, tuple(match_ids))
            self.calls.append(call)
            result = SimpleNamespace(**vars(self._value("previews")))
            result.attempted = len(match_ids or [])
            result.succeeded = len(match_ids or []) if not result.retryable else 0
            result.terminal = list(getattr(result, "terminal", []))
            result.scope = self._scope_spec()
            result.attempted_snapshots = {
                "preview": {
                    "schema_version": 1,
                    "count": len(match_ids or []),
                    "payload_sha256": profile_candidate_payload_sha256(
                        [int(value) for value in (match_ids or [])]
                    ),
                }
            }
            if not result.committed_batches:
                result.committed_batches = {
                    "preview": [
                        "wsp2-v3-"
                        + hashlib.sha256(
                            f"{self._scope_spec()}\0{int(game_id)}".encode("utf-8")
                        ).hexdigest()
                        for game_id in (match_ids or [])
                    ]
                }
            return result

        def sync_matches(
            self,
            *,
            match_ids,
            limit,
            force_replay,
            historical_replay=False,
            lane=None,
        ):
            if lane is not None:
                assert lane == "current"
            self.match_force_replays.append(bool(force_replay))
            self.match_historical_replays.append(bool(historical_replay))
            if historical_replay:
                assert force_replay is True
            call = ("matches", limit)
            if match_ids is not None:
                call = (*call, tuple(match_ids))
            self.calls.append(call)
            result = SimpleNamespace(**vars(self._value("matches")))
            result.attempted = len(match_ids or [])
            result.succeeded = len(match_ids or []) if not result.retryable else 0
            result.terminal = list(getattr(result, "terminal", []))
            result.scope = self._scope_spec()
            result.attempted_snapshots = {
                "match": {
                    "schema_version": 1,
                    "count": len(match_ids or []),
                    "payload_sha256": profile_candidate_payload_sha256(
                        [int(value) for value in (match_ids or [])]
                    ),
                }
            }
            if not result.committed_batches:
                result.committed_batches = {
                    "match": [
                        "ws2-v3-"
                        + hashlib.sha256(
                            f"{self._scope_spec()}\0{int(game_id)}".encode("utf-8")
                        ).hexdigest()
                        for game_id in (match_ids or [])
                    ]
                }
            return result

        def sync_profiles(self, *, limit, candidate_scopes, player_ids=None):
            self.calls.append(
                ("profiles", limit, tuple(candidate_scopes), tuple(player_ids or ()))
            )
            result = SimpleNamespace(**vars(self._value("profiles")))
            result.attempted = len(player_ids or [])
            result.succeeded = len(player_ids or [])
            result.terminal = list(getattr(result, "terminal", []))
            result.scope = self._scope_spec()
            result.attempted_snapshots = {
                "profile": {
                    "schema_version": 1,
                    "count": len(player_ids or []),
                    "payload_sha256": profile_candidate_payload_sha256(
                        [int(value) for value in (player_ids or [])]
                    ),
                }
            }
            if not result.committed_batches:
                result.committed_batches = {
                    "profile": [
                        "wspr2-v3-" + f"{int(player_id):064x}"
                        for player_id in (player_ids or [])
                    ]
                }
            return result

        def traffic_stats(self):
            return {
                "paid_proxy_bytes": 0,
                "route_requests": {"direct_http": 1},
            }

    return Service, catalog, repository


def _run(
    monkeypatch,
    tmp_path,
    args,
    *,
    behaviors=None,
    candidate_ids=None,
    profile_candidate_ids=None,
    ingest_states=None,
):
    monkeypatch.delenv("WHOSCORED_SCHEMA_READY", raising=False)
    monkeypatch.setenv("WHOSCORED_OPS_STORE_URI", tmp_path.as_uri())
    runtime, catalog, repository = _runtime(
        behaviors,
        candidate_ids=candidate_ids,
        profile_candidate_ids=profile_candidate_ids,
        ingest_states=ingest_states,
    )
    monkeypatch.setattr(runner, "_load_runtime", lambda: runtime)
    monkeypatch.setattr(runner, "_new_repository", lambda: repository)
    output = tmp_path / "result.json"
    rc = runner.main([*args, "--output", str(output)])
    return rc, json.loads(output.read_text(encoding="utf-8")), runtime, catalog


@pytest.mark.unit
def test_report_is_group_readable_after_atomic_publish(tmp_path):
    output = tmp_path / "result.json"

    runner._write_report(str(output), {"status": "success"})

    assert output.stat().st_mode & 0o777 == 0o640
    assert json.loads(output.read_text(encoding="utf-8")) == {"status": "success"}


@pytest.mark.unit
def test_unscoped_discovery_merge_copies_the_strict_catalog_identity():
    report = runner._new_report("discover", ())
    result = _result(
        "catalog",
        counts={"competitions": 1},
        tables=["iceberg.bronze.whoscored_competitions"],
        metadata=DISCOVERY_IDENTITY,
    )

    runner._merge_unscoped_result(report, result)

    for key, value in DISCOVERY_IDENTITY.items():
        assert report[key] == value

    malformed = _result(
        "catalog",
        metadata={**DISCOVERY_IDENTITY, "catalog_raw_provenance_sha256": "bad"},
    )
    with pytest.raises(ValueError, match="catalog_raw_provenance_sha256"):
        runner._merge_unscoped_result(runner._new_report("discover", ()), malformed)


@pytest.mark.unit
def test_report_keeps_the_exact_service_commit_identities():
    scope = runner.RunnerScope.parse("ENG-Premier League=2526")
    report = runner._new_report("daily", (scope,))
    result = _result(
        "matches",
        committed_batches={"match": ["ws2-v3-" + "a" * 64]},
    )

    runner._merge_result(report, result, scope_record=report["scopes"][0])

    assert report["producer_commits"] == {
        "schema_version": 1,
        "scope": [],
        "match": ["ws2-v3-" + "a" * 64],
        "match_not_available": [],
        "preview": [],
        "preview_not_available": [],
        "profile": [],
        "profile_not_available": [],
    }


@pytest.mark.unit
def test_report_surfaces_the_match_backlog_from_service_metadata():
    scope = runner.RunnerScope.parse("ENG-Premier League=2526")
    report = runner._new_report("daily", (scope,))
    assert report["match_candidates"] is None
    result = _result(
        "matches",
        metadata={
            "match_candidates": {
                "schema_version": 1,
                "count": 12,
                "attempted": 5,
                "remaining": 7,
            }
        },
    )

    runner._merge_result(report, result, scope_record=report["scopes"][0])

    assert report["match_candidates"] == {
        "schema_version": 1,
        "count": 12,
        "attempted": 5,
        "remaining": 7,
    }


@pytest.mark.unit
def test_report_accumulates_match_backlog_across_scopes():
    scope = runner.RunnerScope.parse("ENG-Premier League=2526")
    report = runner._new_report("daily", (scope,))
    first = _result(
        "matches",
        metadata={
            "match_candidates": {
                "schema_version": 1,
                "count": 20,
                "attempted": 5,
                "remaining": 15,
            }
        },
    )
    second = _result(
        "matches",
        metadata={
            "match_candidates": {
                "schema_version": 1,
                "count": 8,
                "attempted": 8,
                "remaining": 0,
            }
        },
    )

    runner._merge_result(report, first, scope_record=report["scopes"][0])
    runner._merge_result(report, second, scope_record=report["scopes"][0])

    # Whole-run backlog, not just the last scope.
    assert report["match_candidates"] == {
        "schema_version": 1,
        "count": 28,
        "attempted": 13,
        "remaining": 15,
    }


@pytest.mark.unit
@pytest.mark.parametrize("outcome", ["checked", "deferred", "redirected", "failed"])
def test_report_preserves_scope_xg_evidence_through_serialization(tmp_path, outcome):
    scopes = (
        runner.RunnerScope.parse("ENG-Premier League=2526"),
        runner.RunnerScope.parse("ESP-La Liga=2526"),
    )
    report = runner._new_report("weekly", scopes)
    expected = []
    for index, scope in enumerate(scopes):
        stage = 23752 + index
        evidence = {
            "source_stage_ids": [stage, stage + 100],
            "source_stage_count": 2,
            "feed_policy": "xg-policy",
            "stage_xg_checked": [stage] if outcome == "checked" else [],
            "stage_xg_retained": [stage + 100],
            "stage_xg_deferred": [stage] if outcome == "deferred" else [],
            "stage_xg_redirected": [{"stage_id": stage, "status_code": 308,
                                      "url": "https://www.whoscored.com/source",
                                      "location": "https://www.whoscored.com/destination"}]
            if outcome == "redirected" else [],
        }
        expected.append(json.loads(json.dumps(evidence)))
        result = _result(
            "stages",
            scope=scope.spec,
            counts={"team_stage_stats": 0},
            metadata={**evidence, "private_context": "must not be exported"},
            errors=["stage fetch failed"] if outcome == "failed" else [],
        )
        runner._merge_result(report, result, scope_record=report["scopes"][index])
        # Reports own their evidence even if the service reuses its result lists.
        evidence["source_stage_ids"].append(99999)
        evidence["stage_xg_retained"].clear()
        # An unrelated operation must neither replace nor clear xG evidence.
        runner._merge_result(
            report, _result("matches"), scope_record=report["scopes"][index]
        )

    output = tmp_path / "weekly.json"
    runner._write_report(str(output), report)
    persisted = json.loads(output.read_text())
    assert [scope["stage_xg"] for scope in persisted["scopes"]] == expected
    assert persisted["rows"] == 0
    assert persisted["match_candidates"] is None
    assert persisted["producer_commits"] == report["producer_commits"]
    assert [scope["status"] for scope in persisted["scopes"]] == [
        scope["status"] for scope in report["scopes"]
    ]


@pytest.mark.unit
def test_report_does_not_invent_xg_evidence_for_legacy_or_non_stage_results():
    scope = runner.RunnerScope.parse("ENG-Premier League=2526")
    report = runner._new_report("daily", (scope,))
    record = report["scopes"][0]
    runner._merge_result(report, _result("stages"), scope_record=record)
    runner._merge_result(
        report,
        _result("schedule", metadata={"source_stage_ids": [23752]}),
        scope_record=record,
    )
    assert "stage_xg" not in record


@pytest.mark.unit
def test_report_publishes_content_bound_attempt_sidecar_in_new_directory(tmp_path):
    output = tmp_path / "nested" / "result.json"
    report = {
        "schema_version": 3,
        "status": "retryable",
        "paid_proxy_bytes": 17,
        "airflow": {
            "dag_id": "dag_ingest_whoscored",
            "dag_run_id": "manual__retry-history",
            "task_id": "ingest_active_scope",
            "map_index": "4",
            "try_number": "1",
        },
    }

    runner._write_report(str(output), report)

    sidecars = list(output.parent.glob("result.json.attempt-*.json"))
    assert len(sidecars) == 1
    sidecar = sidecars[0]
    payload = sidecar.read_bytes()
    assert sidecar.name.endswith(f"-{hashlib.sha256(payload).hexdigest()}.json")
    assert json.loads(payload) == report
    assert output.read_bytes() == payload
    assert sidecar.stat().st_mode & 0o777 == 0o640


@pytest.mark.unit
def test_report_rejects_conflicting_or_tampered_attempt_sidecar(tmp_path):
    output = tmp_path / "result.json"
    report = {
        "schema_version": 3,
        "status": "retryable",
        "paid_proxy_bytes": 17,
        "airflow": {
            "dag_id": "dag_ingest_whoscored",
            "dag_run_id": "manual__retry-history",
            "task_id": "ingest_active_scope",
            "map_index": "4",
            "try_number": "1",
        },
    }
    runner._write_report(str(output), report)

    with pytest.raises(RuntimeError, match="conflicting immutable"):
        runner._write_report(str(output), {**report, "paid_proxy_bytes": 18})

    sidecar = next(output.parent.glob("result.json.attempt-*.json"))
    sidecar.write_text("{}", encoding="utf-8")
    with pytest.raises(RuntimeError, match="conflicting immutable"):
        runner._write_report(str(output), report)


@pytest.mark.unit
def test_non_mapped_airflow_task_reports_map_index_minus_one(monkeypatch, tmp_path):
    # Airflow does not export AIRFLOW_CTX_MAP_INDEX for non-mapped tasks; the
    # report must still carry a valid attempt identity (#1471).
    monkeypatch.setenv("AIRFLOW_CTX_DAG_ID", "dag_ingest_whoscored")
    monkeypatch.setenv("AIRFLOW_CTX_DAG_RUN_ID", "manual__1471")
    monkeypatch.setenv("AIRFLOW_CTX_TASK_ID", "ingest_matches")
    monkeypatch.setenv("AIRFLOW_CTX_TRY_NUMBER", "1")
    monkeypatch.delenv("AIRFLOW_CTX_MAP_INDEX", raising=False)

    report = runner._new_report("daily", ())

    assert report["airflow"]["map_index"] == "-1"
    identity = runner._airflow_attempt_report_identity(
        tmp_path / "result.json", report
    )
    assert identity is not None


@pytest.mark.unit
def test_report_outside_airflow_has_no_attempt_identity(monkeypatch, tmp_path):
    for name in (
        "AIRFLOW_CTX_DAG_ID",
        "AIRFLOW_CTX_DAG_RUN_ID",
        "AIRFLOW_CTX_TASK_ID",
        "AIRFLOW_CTX_TRY_NUMBER",
        "AIRFLOW_CTX_MAP_INDEX",
    ):
        monkeypatch.delenv(name, raising=False)

    report = runner._new_report("daily", ())

    assert report["airflow"]["map_index"] is None
    assert (
        runner._airflow_attempt_report_identity(tmp_path / "result.json", report)
        is None
    )


@pytest.mark.unit
def test_replay_uses_direct_service_and_emits_stable_v2_report(monkeypatch, tmp_path):
    rc, report, service_cls, _ = _run(
        monkeypatch,
        tmp_path,
        [
            "replay",
            "--scope",
            "ENG-Premier League=2526",
            "--game-id",
            "123",
        ],
    )

    assert rc == 0
    assert len(service_cls.instances) == 1
    assert service_cls.instances[0].calls == [("matches", None, (123,))]
    assert report["schema_version"] == 3
    assert report["status"] == "success"
    assert report["command"] == "replay"
    assert report["rows"] == 3
    assert report["row_counts_complete"] is True
    assert report["entities"]["events"] == {
        "table": "iceberg.bronze.whoscored_events",
        "rows_written": 2,
        "counts_complete": True,
    }
    assert report["tables_by_entity"]["lineups"].endswith(".whoscored_lineups")
    assert "iceberg.bronze.whoscored_match_ingest_manifest" in report["tables"]
    assert report["traffic"]["paid_proxy_bytes"] == 0


@pytest.mark.unit
def test_network_run_drops_stale_stage_tables_after_schema(monkeypatch, tmp_path):
    calls = []

    def ensure_schema(self):
        calls.append("ensure_schema")

    def drop_stale_stage_tables(self, *, max_age_hours):
        calls.append(("drop_stale_stage_tables", max_age_hours))
        return ["whoscored_events__stg_old"]

    monkeypatch.setattr(_Repository, "ensure_schema", ensure_schema)
    monkeypatch.setattr(
        _Repository, "drop_stale_stage_tables", drop_stale_stage_tables, raising=False
    )

    rc, _report, _service_cls, _ = _run(
        monkeypatch,
        tmp_path,
        ["replay", "--scope", "ENG-Premier League=2526", "--game-id", "123"],
    )

    assert rc == 0
    assert calls == ["ensure_schema", ("drop_stale_stage_tables", 6)]


@pytest.mark.unit
def test_stage_table_cleanup_failure_only_warns(monkeypatch, tmp_path, caplog):
    def drop_stale_stage_tables(self, *, max_age_hours):
        raise RuntimeError("trino unavailable")

    monkeypatch.setattr(
        _Repository, "drop_stale_stage_tables", drop_stale_stage_tables, raising=False
    )

    with caplog.at_level(logging.WARNING, logger=runner.logger.name):
        rc, report, _service_cls, _ = _run(
            monkeypatch,
            tmp_path,
            ["replay", "--scope", "ENG-Premier League=2526", "--game-id", "123"],
        )

    assert rc == 0
    assert report["status"] == "success"
    assert "stage table cleanup failed: trino unavailable" in caplog.text


@pytest.mark.unit
def test_repeated_scopes_create_independent_services_not_a_cross_product(
    monkeypatch, tmp_path
):
    rc, report, service_cls, _ = _run(
        monkeypatch,
        tmp_path,
        [
            "replay",
            "--scope",
            "ENG-Premier League=2526",
            "--scope",
            "INT-World Cup=2026",
            "--game-id",
            "123",
        ],
    )

    assert rc == 0
    assert [item.scope.scope.spec for item in service_cls.instances] == [
        "ENG-Premier League=2526",
        "INT-World Cup=2026",
    ]
    assert [item.calls for item in service_cls.instances] == [
        [("matches", None, (123,))],
        [("matches", None, (123,))],
    ]
    assert [item["status"] for item in report["scopes"]] == [
        "success",
        "success",
    ]


@pytest.mark.unit
def test_daily_runs_each_v2_entity_once_in_order(monkeypatch, tmp_path):
    rc, report, service_cls, _ = _run(
        monkeypatch,
        tmp_path,
        [
            "daily",
            "--scope",
            "ENG-Premier League=2526",
            "--skip-profiles",
        ],
    )

    assert rc == 0
    assert service_cls.instances[0].calls == [
        ("schedule", None),
        ("matches", runner.DAILY_MATCH_LIMIT_PER_SCOPE),
        ("previews", None),
    ]
    assert report["rows"] == 4
    assert report["scopes"][0]["entities"]["missing_players"]["rows_written"] == 0


@pytest.mark.unit
def test_daily_scope_stops_after_schedule_failure(monkeypatch, tmp_path):
    rc, report, service_cls, _ = _run(
        monkeypatch,
        tmp_path,
        [
            "daily",
            "--scope",
            "ENG-Premier League=2526",
            "--skip-profiles",
        ],
        behaviors={"schedule": RuntimeError("schedule parse failed")},
    )

    assert rc == 1
    assert report["status"] == "failed"
    assert service_cls.instances[0].calls == [("schedule", None)]


@pytest.mark.unit
def test_daily_scope_is_retryable_after_schedule_transport_failure(
    monkeypatch, tmp_path
):
    # #2473: an unsolved challenge on the schedule page is not a parse failure.
    from scrapers.whoscored.transport import CloudflareChallenge, TransportRoute

    challenge = CloudflareChallenge(
        "Cloudflare challenge response",
        url="https://www.whoscored.com/tournaments/2/data/",
        route=TransportRoute.DIRECT_FLARESOLVERR,
    )
    rc, report, service_cls, _ = _run(
        monkeypatch,
        tmp_path,
        [
            "daily",
            "--scope",
            "ENG-Premier League=2526",
            "--skip-profiles",
        ],
        behaviors={"schedule": challenge},
    )

    assert rc == 2
    assert report["status"] == "retryable"
    scope = report["scopes"][0]
    assert scope["status"] == "retryable"
    assert [
        (error["entity"], error["type"], error["retryable"])
        for error in scope["errors"]
    ] == [("schedule", "CloudflareChallenge", True)]
    assert service_cls.instances[0].calls == [("schedule", None)]


@pytest.mark.unit
@pytest.mark.parametrize(
    ("preview", "expected_rc", "expected_status"),
    [
        (_result("previews", retryable=["1990116"]), 2, "retryable"),
        (_result("previews", errors=["preview manifest write failed"]), 1, "failed"),
    ],
)
def test_daily_keeps_match_data_when_preview_fails(
    monkeypatch, tmp_path, preview, expected_rc, expected_status
):
    rc, report, _, _ = _run(
        monkeypatch,
        tmp_path,
        ["daily", "--scope", "ENG-Premier League=2526", "--skip-profiles"],
        behaviors={"previews": preview},
    )

    scope = report["scopes"][0]
    assert scope["entities"]["events"]["rows_written"] == 2
    assert scope["entities"]["lineups"]["rows_written"] == 1
    assert [error["entity"] for error in scope["errors"]] == ["previews"]
    assert scope["status"] == expected_status
    assert rc == expected_rc


def _challenge_rotation_when(operation_result, seen):
    def operation():
        seen.append(os.environ.get("WHOSCORED_POOL_CHALLENGE_ROTATION"))
        return operation_result

    return operation


@pytest.mark.unit
def test_daily_runner_opts_the_transport_into_challenge_rotation(monkeypatch, tmp_path):
    # #2473: only the daily lane asks the transport to leave a pool member that
    # did not solve a Cloudflare challenge.
    monkeypatch.delenv("WHOSCORED_POOL_CHALLENGE_ROTATION", raising=False)
    seen = []
    schedule = _result(
        "schedule", counts={"schedule": 1}, tables=["iceberg.bronze.whoscored_schedule"]
    )

    rc, report, _, _ = _run(
        monkeypatch,
        tmp_path,
        ["daily", "--scope", "ENG-Premier League=2526", "--skip-profiles"],
        behaviors={"schedule": _challenge_rotation_when(schedule, seen)},
    )

    assert rc == 0
    assert seen == ["1"]
    assert "WHOSCORED_POOL_CHALLENGE_ROTATION" not in os.environ


@pytest.mark.unit
def test_daily_runner_restores_an_existing_challenge_rotation_setting(
    monkeypatch, tmp_path
):
    monkeypatch.setenv("WHOSCORED_POOL_CHALLENGE_ROTATION", "0")
    seen = []
    schedule = _result(
        "schedule", counts={"schedule": 1}, tables=["iceberg.bronze.whoscored_schedule"]
    )

    rc, report, _, _ = _run(
        monkeypatch,
        tmp_path,
        ["daily", "--scope", "ENG-Premier League=2526", "--skip-profiles"],
        behaviors={"schedule": _challenge_rotation_when(schedule, seen)},
    )

    assert rc == 0
    assert seen == ["1"]
    assert os.environ["WHOSCORED_POOL_CHALLENGE_ROTATION"] == "0"


@pytest.mark.unit
def test_replay_runner_keeps_the_transport_on_its_pool_member(monkeypatch, tmp_path):
    monkeypatch.delenv("WHOSCORED_POOL_CHALLENGE_ROTATION", raising=False)
    seen = []

    rc, report, _, _ = _run(
        monkeypatch,
        tmp_path,
        ["replay", "--scope", "ENG-Premier League=2526", "--game-id", "123"],
        behaviors={
            "matches": _challenge_rotation_when(DEFAULT_RESULTS["matches"], seen)
        },
    )

    assert rc == 0
    assert seen == [None]


@pytest.mark.unit
def test_retryable_service_result_has_distinct_exit_code(monkeypatch, tmp_path):
    retryable = _result("matches", retryable=["123"])
    rc, report, _, _ = _run(
        monkeypatch,
        tmp_path,
        [
            "replay",
            "--scope",
            "ENG-Premier League=2526",
            "--game-id",
            "123",
        ],
        behaviors={"matches": retryable},
    )

    assert rc == 2
    assert report["status"] == "retryable"
    assert report["scopes"][0]["status"] == "retryable"
    assert report["error_details"] == [
        {
            "scope": "ENG-Premier League=2526",
            "entity": "matches",
            "type": "RetryableWork",
            "message": "matches retryable ids: 123",
            "retryable": True,
        }
    ]


@pytest.mark.unit
def test_partial_service_error_is_fatal_but_keeps_committed_counts(
    monkeypatch, tmp_path
):
    partial = _result(
        "matches",
        counts={"events": 2},
        tables=["iceberg.bronze.whoscored_events"],
        errors=["lineup manifest failed"],
    )
    rc, report, _, _ = _run(
        monkeypatch,
        tmp_path,
        [
            "replay",
            "--scope",
            "ENG-Premier League=2526",
            "--game-id",
            "123",
        ],
        behaviors={"matches": partial},
    )

    assert rc == 1
    assert report["status"] == "failed"
    assert report["rows"] == 2
    assert report["entities"]["events"]["rows_written"] == 2
    assert report["error_details"][0]["retryable"] is False


@pytest.mark.unit
def test_timeout_exception_is_retryable(monkeypatch, tmp_path):
    rc, report, _, _ = _run(
        monkeypatch,
        tmp_path,
        [
            "replay",
            "--scope",
            "ENG-Premier League=2526",
            "--game-id",
            "123",
        ],
        behaviors={"matches": TimeoutError("upstream timeout")},
    )

    assert rc == 2
    assert report["error_details"][0]["type"] == "TimeoutError"
    assert report["error_details"][0]["entity"] == "matches"


@pytest.mark.unit
def test_unknown_catalog_scope_fails_closed_without_constructing_service(
    monkeypatch, tmp_path
):
    rc, report, service_cls, _ = _run(
        monkeypatch,
        tmp_path,
        [
            "replay",
            "--scope",
            "UNKNOWN-League=2526",
            "--game-id",
            "123",
        ],
    )

    assert rc == 1
    assert service_cls.instances == []
    assert report["scopes"][0]["status"] == "failed"
    assert report["error_details"][0]["entity"] == "scope"


@pytest.mark.unit
def test_runtime_import_failure_still_publishes_failure_report(monkeypatch, tmp_path):
    def fail_runtime():
        raise ImportError("pyarrow missing")

    monkeypatch.setattr(runner, "_load_runtime", fail_runtime)
    output = tmp_path / "result.json"
    rc = runner.main(
        [
            "replay",
            "--scope",
            "ENG-Premier League=2526",
            "--game-id",
            "123",
            "--output",
            str(output),
        ]
    )

    report = json.loads(output.read_text(encoding="utf-8"))
    assert rc == 1
    assert report["status"] == "failed"
    assert report["error_details"][0]["entity"] == "runtime"


@pytest.mark.unit
def test_removed_entity_cli_commands_are_rejected():
    parser = runner._build_parser()
    with pytest.raises(SystemExit):
        parser.parse_args(["matches", "--scope", "ENG-Premier League=2526"])
    with pytest.raises(SystemExit):
        parser.parse_args(["profiles", "--scope", "ENG-Premier League=2526"])


@pytest.mark.unit
def test_removed_paid_policy_is_rejected():
    parser = runner._build_parser()
    with pytest.raises(SystemExit):
        parser.parse_args(
            [
                "replay",
                "--scope",
                "ENG-Premier League=2526",
                "--game-id",
                "123",
                "--output",
                "/tmp/result.json",
                "--transport-policy",
                "direct_then_paid",
            ]
        )


@pytest.mark.unit
def test_duplicate_or_malformed_scopes_are_rejected():
    parser = runner._build_parser()
    with pytest.raises(SystemExit):
        runner._resolve_scopes(
            parser,
            ["ENG-Premier League=2526", "ENG-Premier League=2526"],
        )
    with pytest.raises(SystemExit):
        runner._resolve_scopes(parser, ["ENG-Premier League=2025-26"])
    with pytest.raises(SystemExit):
        runner._resolve_scopes(parser, ["WS-11-605=2021-single-ws0"])

    resolved = runner._resolve_scopes(parser, ["WS-11-605=2021-single-ws8534"])
    assert resolved[0].spec == "WS-11-605=2021-single-ws8534"


@pytest.mark.unit
def test_discover_uses_scope_free_service_boundary(monkeypatch, tmp_path):
    rc, report, service_cls, _ = _run(
        monkeypatch,
        tmp_path,
        ["discover", "--as-of-date", "2026-07-11"],
    )

    assert rc == 0
    assert report["status"] == "success"
    assert report["command"] == "discover"
    assert report["scopes"] == []
    assert report["entities"]["competitions"]["rows_written"] == 433
    assert len(service_cls.discovery_calls) == 1
    assert service_cls.discovery_calls[0][0].ensure_schema_calls == 1
    assert service_cls.discovery_calls[0][2].isoformat() == "2026-07-11"
    for key, value in DISCOVERY_IDENTITY.items():
        assert report[key] == value
    assert service_cls.instances == []


@pytest.mark.unit
def test_direct_run_scrubs_authority_secrets_before_transport_construction(
    monkeypatch, tmp_path
):
    monkeypatch.setenv("WHOSCORED_PAID_GATEWAY_TOKEN", "g" * 32)
    monkeypatch.setenv("WHOSCORED_PAID_PROXY_URL", "http://paid-secret")
    monkeypatch.setenv("WHOSCORED_PROXY_CONTROL_URL", "http://control-secret")
    monkeypatch.setenv("WHOSCORED_PROXY_CONTROL_TOKEN", "c" * 32)
    monkeypatch.setenv("WHOSCORED_PROXY_APPROVAL_HMAC_SECRET", "a" * 32)
    monkeypatch.setenv("WHOSCORED_PAID_ALERT_HMAC_SECRET", "h" * 32)

    rc, report, service_cls, _ = _run(
        monkeypatch,
        tmp_path,
        ["discover", "--as-of-date", "2026-07-11", "--direct-only"],
    )

    assert rc == 0
    assert report["direct_only"] is True
    assert service_cls.discovery_transport_environments == [
        {
            "WHOSCORED_PAID_GATEWAY_URL": None,
            "WHOSCORED_PAID_GATEWAY_TOKEN": None,
            "WHOSCORED_PAID_PROXY_URL": None,
            "WHOSCORED_PROXY_CONTROL_URL": None,
            "WHOSCORED_PROXY_CONTROL_TOKEN": None,
            "WHOSCORED_PROXY_APPROVAL_HMAC_SECRET": None,
            "WHOSCORED_PAID_ALERT_HMAC_SECRET": None,
        }
    ]


@pytest.mark.unit
def test_explicit_discovery_can_expand_the_historical_stage_catalog(
    monkeypatch, tmp_path
):
    rc, _, service_cls, _ = _run(
        monkeypatch,
        tmp_path,
        ["discover", "--full-history", "--as-of-date", "2026-07-11"],
    )

    assert rc == 0
    assert service_cls.discovery_calls[0][1] is True


@pytest.mark.unit
def test_daily_without_scope_reads_the_denominator_scopes(monkeypatch, tmp_path):
    rc, report, service_cls, catalog = _run(
        monkeypatch,
        tmp_path,
        ["daily", "--skip-profiles"],
    )

    assert rc == 0
    assert [item["scope"] for item in report["scopes"]] == [
        "ENG-Premier League=2526",
        "INT-World Cup=2026",
    ]
    # #1601: the catalog activity reaches the report for the freshness rule.
    assert [item["is_active"] for item in report["scopes"]] == [False, True]
    assert len(service_cls.instances) == 2
    assert all(service.catalog is catalog for service in service_cls.instances)
    assert all(
        service.calls
        == [
            ("schedule", None),
            ("matches", runner.DAILY_MATCH_LIMIT_PER_SCOPE),
            ("previews", None),
        ]
        for service in service_cls.instances
    )


@pytest.mark.unit
def test_daily_without_scope_skips_scopes_outside_the_denominator(
    monkeypatch, tmp_path
):
    monkeypatch.setattr(
        _Catalog,
        "_TOURNAMENT_IDS",
        {"ENG-Premier League": 2, "INT-World Cup": 999},
    )

    rc, report, service_cls, _catalog = _run(
        monkeypatch,
        tmp_path,
        ["daily", "--skip-profiles"],
    )

    assert rc == 0
    assert [item["scope"] for item in report["scopes"]] == ["ENG-Premier League=2526"]
    assert len(service_cls.instances) == 1


MONDAY_MORNING_SLOT = "2026-09-28T10:00:00+00:00"


@pytest.mark.unit
@pytest.mark.parametrize(
    ("slot", "is_open"),
    [
        (MONDAY_MORNING_SLOT, True),
        ("2026-09-28T13:00:00+03:00", True),
        ("2026-09-28T10:00:00", True),
        ("2026-09-28T22:00:00+00:00", False),
        ("2026-09-27T22:00:00+00:00", False),
        ("2026-09-29T10:00:00+00:00", False),
    ],
)
def test_weekly_gate_opens_only_for_the_monday_morning_slot(slot, is_open):
    assert runner._weekly_gate_open(runner._parse_run_slot(slot)) is is_open


@pytest.mark.unit
def test_weekly_gate_closed_short_circuits_discover(monkeypatch, tmp_path):
    rc, report, service_cls, _ = _run(
        monkeypatch,
        tmp_path,
        [
            "discover",
            "--as-of-date",
            "2026-09-28",
            "--weekly-gate",
            "2026-09-28T22:00:00+00:00",
        ],
    )

    assert rc == 0
    assert report["status"] == "success"
    assert report["scopes"] == []
    assert service_cls.discovery_calls == []


@pytest.mark.unit
def test_weekly_gate_open_runs_discover(monkeypatch, tmp_path):
    rc, report, service_cls, _ = _run(
        monkeypatch,
        tmp_path,
        [
            "discover",
            "--as-of-date",
            "2026-09-27",
            "--weekly-gate",
            MONDAY_MORNING_SLOT,
        ],
    )

    assert rc == 0
    assert report["status"] == "success"
    assert len(service_cls.discovery_calls) == 1


@pytest.mark.unit
def test_daily_stages_part_runs_only_the_stage_feeds(monkeypatch, tmp_path):
    rc, report, service_cls, _ = _run(
        monkeypatch,
        tmp_path,
        [
            "daily",
            "--daily-part",
            "stages",
            "--skip-profiles",
            "--weekly-gate",
            MONDAY_MORNING_SLOT,
        ],
    )

    assert rc == 0, report
    assert report["status"] == "success"
    assert [item["scope"] for item in report["scopes"]] == [
        "ENG-Premier League=2526",
        "INT-World Cup=2026",
    ]
    assert all(
        service.calls == [("stages", None)] for service in service_cls.instances
    )


@pytest.mark.unit
def test_daily_stages_part_runs_active_scopes_first(monkeypatch, tmp_path):
    # A large finished scope that fails must not cost the active seasons their
    # weekly xG: active scopes run first, finished ones after them.
    monkeypatch.setattr(
        _Catalog,
        "active_scopes",
        lambda self, *, on=None: [
            value for value in self._scopes.values() if value.is_active
        ],
    )
    rc, report, service_cls, _ = _run(
        monkeypatch,
        tmp_path,
        [
            "daily",
            "--daily-part",
            "stages",
            "--skip-profiles",
            "--weekly-gate",
            MONDAY_MORNING_SLOT,
            "--scope",
            "ENG-Premier League=2526",
            "--scope",
            "INT-World Cup=2026",
        ],
    )

    assert rc == 0, report
    assert [item["scope"] for item in report["scopes"]] == [
        "INT-World Cup=2026",
        "ENG-Premier League=2526",
    ]
    assert [service.scope.scope.spec for service in service_cls.instances] == [
        "INT-World Cup=2026",
        "ENG-Premier League=2526",
    ]


@pytest.mark.unit
def test_preview_retryable_does_not_block_matches_in_preview_first_daily_mode(
    monkeypatch, tmp_path
):
    # #WS-81: a retryable preview (only retryable items, no hard error) must
    # not stop the scope before finished matches run — the match lane would
    # otherwise wait 12 hours for its next turn. Hard preview errors and
    # schedule errors still stop the scope.
    monkeypatch.setenv("WHOSCORED_PREVIEW_FIRST_SCOPES", "ENG-Premier League=2526")
    rc, report, service_cls, _ = _run(
        monkeypatch,
        tmp_path,
        [
            "daily",
            "--scope",
            "ENG-Premier League=2526",
            "--skip-profiles",
            "--split-lanes",
            "true",
        ],
        behaviors={"previews": _result("previews", retryable=["456"])},
    )

    assert rc == 2
    assert report["status"] == "retryable"
    assert service_cls.instances[0].calls == [
        ("schedule", None),
        ("previews", None),
        ("matches", runner.DAILY_MATCH_LIMIT_PER_SCOPE),
    ]
    preview_errors = [
        item
        for item in report["error_details"]
        if item["entity"] == "previews" and item["retryable"]
    ]
    assert preview_errors


@pytest.mark.unit
def test_preview_hard_error_still_blocks_matches_in_preview_first_daily_mode(
    monkeypatch, tmp_path
):
    monkeypatch.setenv("WHOSCORED_PREVIEW_FIRST_SCOPES", "ENG-Premier League=2526")
    rc, report, service_cls, _ = _run(
        monkeypatch,
        tmp_path,
        [
            "daily",
            "--scope",
            "ENG-Premier League=2526",
            "--skip-profiles",
            "--split-lanes",
            "true",
        ],
        behaviors={"previews": _result("previews", errors=["previews exploded"])},
    )

    assert rc == 1
    assert report["status"] == "failed"
    assert service_cls.instances[0].calls == [
        ("schedule", None),
        ("previews", None),
    ]


@pytest.mark.unit
def test_preview_terminal_error_still_blocks_matches_in_preview_first_daily_mode(
    monkeypatch, tmp_path
):
    monkeypatch.setenv("WHOSCORED_PREVIEW_FIRST_SCOPES", "ENG-Premier League=2526")
    terminal_preview = _result("previews")
    terminal_preview.terminal = ["456"]
    rc, report, service_cls, _ = _run(
        monkeypatch,
        tmp_path,
        [
            "daily",
            "--scope",
            "ENG-Premier League=2526",
            "--skip-profiles",
            "--split-lanes",
            "true",
        ],
        behaviors={"previews": terminal_preview},
    )

    assert rc == 1
    assert report["status"] == "failed"
    assert service_cls.instances[0].calls == [
        ("schedule", None),
        ("previews", None),
    ]


@pytest.mark.unit
def test_daily_stages_part_is_skipped_outside_the_weekly_slot(monkeypatch, tmp_path):
    rc, report, service_cls, _ = _run(
        monkeypatch,
        tmp_path,
        [
            "daily",
            "--daily-part",
            "stages",
            "--skip-profiles",
            "--weekly-gate",
            "2026-09-29T10:00:00+00:00",
        ],
    )

    assert rc == 0
    assert report["status"] == "success"
    assert report["scopes"] == []
    assert service_cls.instances == []


@pytest.mark.unit
@pytest.mark.parametrize(
    "argv",
    [
        ["daily", "--daily-part", "stages"],
        ["daily", "--daily-part", "stages", "--profiles-only"],
        ["discover", "--daily-part", "stages"],
        ["daily", "--skip-profiles", "--weekly-gate", MONDAY_MORNING_SLOT],
        ["backfill", "--weekly-gate", MONDAY_MORNING_SLOT],
        ["discover", "--weekly-gate", "monday"],
    ],
)
def test_daily_part_and_weekly_gate_are_rejected_outside_their_commands(argv):
    parser = runner._build_parser()
    with pytest.raises(SystemExit):
        args = parser.parse_args(argv)
        runner._validate_args(parser, args)


@pytest.mark.unit
def test_daily_profiles_only_uses_one_global_active_scope_union(monkeypatch, tmp_path):
    candidate_ids = list(range(1, 18))
    candidate_sha256 = profile_candidate_payload_sha256(candidate_ids)
    rc, report, service_cls, catalog = _run(
        monkeypatch,
        tmp_path,
        [
            "daily",
            "--profiles-only",
            "--profiles-limit",
            "17",
            "--expected-profile-candidate-count",
            "17",
            "--expected-profile-candidate-sha256",
            candidate_sha256,
        ],
        profile_candidate_ids=candidate_ids,
    )

    assert rc == 0
    assert len(service_cls.instances) == 1
    assert service_cls.instances[0].catalog is catalog
    call = service_cls.instances[0].calls[0]
    assert call[:2] == ("profiles", 17)
    assert [scope.scope.spec for scope in call[2]] == [
        "ENG-Premier League=2526",
        "INT-World Cup=2026",
    ]
    assert call[3] == tuple(candidate_ids)
    assert report["profile_candidates"] == {
        "schema_version": 1,
        "count": 17,
        "payload_sha256": candidate_sha256,
        "attempted": 17,
    }
    assert report["scopes"][1]["delegated_to"] == "ENG-Premier League=2526"


@pytest.mark.unit
def test_daily_zero_profile_snapshot_stays_explicit_and_reports_zero(
    monkeypatch, tmp_path
):
    candidate_sha256 = profile_candidate_payload_sha256([])

    rc, report, service_cls, _ = _run(
        monkeypatch,
        tmp_path,
        [
            "daily",
            "--profiles-only",
            "--profiles-limit",
            "0",
            "--expected-profile-candidate-count",
            "0",
            "--expected-profile-candidate-sha256",
            candidate_sha256,
        ],
        profile_candidate_ids=[],
    )

    assert rc == 0
    assert service_cls.instances[0].calls[0][3] == ()
    assert report["profile_candidates"] == {
        "schema_version": 1,
        "count": 0,
        "payload_sha256": candidate_sha256,
        "attempted": 0,
    }


@pytest.mark.unit
def test_daily_profile_snapshot_drift_fails_before_source_transport(
    monkeypatch, tmp_path
):
    expected_sha256 = profile_candidate_payload_sha256([1])

    rc, report, service_cls, _ = _run(
        monkeypatch,
        tmp_path,
        [
            "daily",
            "--profiles-only",
            "--profiles-limit",
            "1",
            "--expected-profile-candidate-count",
            "1",
            "--expected-profile-candidate-sha256",
            expected_sha256,
        ],
        profile_candidate_ids=[2],
    )

    assert rc == 1
    assert service_cls.instances == []
    assert "changed before source work" in report["errors"][0]


@pytest.mark.unit
def test_daily_worker_loads_the_exact_catalog_generation(monkeypatch, tmp_path):
    rc, report, service_cls, catalog = _run(
        monkeypatch,
        tmp_path,
        [
            "daily",
            "--scope",
            "ENG-Premier League=2526",
            "--skip-profiles",
            "--catalog-batch-id",
            "wsc2-test-generation",
        ],
    )

    assert rc == 0
    assert report["catalog_batch_id"] == "wsc2-test-generation"
    assert len(service_cls.instances) == 1
    assert service_cls.instances[0].catalog is catalog
    assert report["scopes"][0]["scope"] == "ENG-Premier League=2526"


@pytest.mark.unit
def test_replay_passes_a_frozen_explicit_game_set(monkeypatch, tmp_path):
    rc, report, service_cls, _ = _run(
        monkeypatch,
        tmp_path,
        [
            "replay",
            "--scope",
            "ENG-Premier League=2526",
            "--game-id",
            "20",
            "--game-id",
            "10",
        ],
    )

    assert rc == 0
    assert report["status"] == "success"
    assert service_cls.instances[0].calls == [("matches", None, (10, 20))]


@pytest.mark.unit
def test_backfill_freezes_s3_plan_and_receipts_for_25_match_chunks(
    monkeypatch, tmp_path
):
    game_ids = list(range(1, 53))
    rc, report, service_cls, catalog = _run(
        monkeypatch,
        tmp_path,
        [
            "backfill",
            "--scope",
            "ENG-Premier League=2526",
            "--queue-id",
            "unit-queue",
        ],
        candidate_ids=game_ids,
    )

    assert rc == 0
    assert report["queue"]["queue_id"] == "unit-queue"
    assert report["queue"]["status"] == "complete"
    assert report["queue"]["completed_schedules"] == 1
    assert report["queue"]["completed_match_chunks"] == 3
    assert report["queue"]["completed_roster_freezes"] == 1
    assert report["queue"]["completed_profile_chunks"] == 1
    assert report["queue"]["successful_receipts"] == 6
    assert report["queue"]["processed_work_items"] == 6
    assert len(report["producer_commits"]["scope"]) == 1
    assert len(report["producer_commits"]["match"]) == 52
    assert len(report["producer_commits"]["preview"]) == 52
    assert len(report["producer_commits"]["profile"]) == 1
    assert service_cls.instances
    assert all(service.catalog is catalog for service in service_cls.instances)
    match_calls = [
        call
        for service in service_cls.instances
        for call in service.calls
        if call[0] == "matches"
    ]
    assert [len(call[2]) for call in match_calls] == [25, 25, 2]
    assert all(
        service.match_force_replays == [True]
        for service in service_cls.instances
        if any(call[0] == "matches" for call in service.calls)
    )
    assert all(
        service.preview_force_replays == [True]
        for service in service_cls.instances
        if any(call[0] == "matches" for call in service.calls)
    )
    planning_repository = next(
        service.repository
        for service in service_cls.instances
        if any(call[0] == "schedule" for call in service.calls)
    )
    assert len(planning_repository.all_completed_calls) == 1
    assert planning_repository.ensure_schema_calls == 1
    root = tmp_path / "backfill" / "unit-queue"
    plan_paths = list((root / "plans").rglob("*.json"))
    assert len(plan_paths) == 1
    frozen_plan = json.loads(plan_paths[0].read_text(encoding="utf-8"))
    assert frozen_plan["schedule_stage_ids"] == {"ENG-Premier League=2526": [23752]}
    assert len(list((root / "receipts").rglob("*.json"))) == 6
    assert len(list((root / "checkpoints").rglob("*.json"))) == 5
    assert len(list((root / "batches").rglob("*.json"))) == 4


@pytest.mark.unit
def test_backfill_retry_keeps_the_same_pending_chunk(monkeypatch, tmp_path):
    retryable = _result("matches", retryable=["1"])
    rc, report, _, _ = _run(
        monkeypatch,
        tmp_path,
        [
            "backfill",
            "--scope",
            "ENG-Premier League=2526",
            "--queue-id",
            "retry-queue",
        ],
        behaviors={"matches": retryable},
        candidate_ids=[1, 2, 3],
    )

    assert rc == 2
    assert report["status"] == "retryable"
    assert report["queue"]["status"] == "running"
    assert report["queue"]["completed_schedules"] == 1
    assert report["queue"]["completed_match_chunks"] == 0
    assert report["queue"]["next_work_items"] == 1
    assert report["queue"]["successful_receipts"] == 1

    resumed_rc, resumed, _, _ = _run(
        monkeypatch,
        tmp_path,
        [
            "backfill",
            "--queue-id",
            "retry-queue",
            "--plan-id",
            report["queue"]["plan_id"],
        ],
        candidate_ids=[1, 2, 3],
    )
    assert resumed_rc == 0
    assert resumed["queue"]["plan_id"] == report["queue"]["plan_id"]
    assert resumed["queue"]["status"] == "complete"


@pytest.mark.unit
def test_workflow_command_selector_contracts_are_fail_closed():
    parser = runner._build_parser()
    with pytest.raises(SystemExit):
        args = parser.parse_args(["backfill"])
        runner._validate_args(parser, args)
    with pytest.raises(SystemExit):
        args = parser.parse_args(
            [
                "backfill",
                "--queue-id",
                "q",
                "--plan-id",
                "a" * 64,
                "--all-catalog",
            ]
        )
        runner._validate_args(parser, args)
    empty_sha256 = profile_candidate_payload_sha256([])
    args = parser.parse_args(
        [
            "daily",
            "--profiles-only",
            "--profiles-limit",
            "0",
            "--expected-profile-candidate-count",
            "0",
            "--expected-profile-candidate-sha256",
            empty_sha256,
        ]
    )
    assert runner._validate_args(parser, args) == []
    args = parser.parse_args(
        ["backfill", "--all-catalog", "--as-of-date", "2026-07-11"]
    )
    assert runner._validate_args(parser, args) == []
    with pytest.raises(SystemExit):
        args = parser.parse_args(
            ["backfill", "--all-catalog", "--state-dir", "/tmp/legacy"]
        )
        runner._validate_args(parser, args)
    with pytest.raises(SystemExit):
        args = parser.parse_args(
            [
                "backfill",
                "--all-catalog",
                "--scope",
                "ENG-Premier League=2526",
            ]
        )
        runner._validate_args(parser, args)
    with pytest.raises(SystemExit):
        args = parser.parse_args(["replay", "--scope", "ENG-Premier League=2526"])
        runner._validate_args(parser, args)
    with pytest.raises(SystemExit):
        args = parser.parse_args(["discover", "--game-id", "1"])
        runner._validate_args(parser, args)
    with pytest.raises(SystemExit):
        args = parser.parse_args(["discover"])
        runner._validate_args(parser, args)
    with pytest.raises(SystemExit):
        args = parser.parse_args(["discover", "--as-of-date", "20260711"])
        runner._validate_args(parser, args)
    with pytest.raises(SystemExit):
        args = parser.parse_args(["daily", "--profiles-only"])
        runner._validate_args(parser, args)
    with pytest.raises(SystemExit):
        args = parser.parse_args(
            [
                "daily",
                "--profiles-only",
                "--profiles-limit",
                "1",
                "--expected-profile-candidate-count",
                "2",
                "--expected-profile-candidate-sha256",
                "a" * 64,
            ]
        )
        runner._validate_args(parser, args)


@pytest.mark.unit
def test_daily_profile_cli_enforces_the_deployed_lower_hard_cap(monkeypatch):
    monkeypatch.setenv("WHOSCORED_DAILY_PROFILE_MAX_LIMIT", "500")
    parser = runner._build_parser()
    args = parser.parse_args(
        [
            "daily",
            "--profiles-only",
            "--profiles-limit",
            "501",
            "--expected-profile-candidate-count",
            "501",
            "--expected-profile-candidate-sha256",
            "a" * 64,
        ]
    )

    with pytest.raises(SystemExit):
        runner._validate_args(parser, args)


@pytest.mark.unit
def test_egress_probe_runs_before_every_work_item(monkeypatch, tmp_path):
    rc, _report, service_cls, _ = _run(
        monkeypatch,
        tmp_path,
        [
            "daily",
            "--scope",
            "ENG-Premier League=2526",
            "--scope",
            "INT-World Cup=2026",
            "--skip-profiles",
        ],
    )

    assert rc == 0
    assert [service.probes for service in service_cls.instances] == [1, 1]


@pytest.mark.unit
@pytest.mark.parametrize("where", ["probe", "matches"])
def test_proxy_unavailable_stops_run_with_source_unavailable(
    monkeypatch, tmp_path, where
):
    from scrapers.whoscored.transport import ProxyUnavailable

    rc, report, service_cls, _ = _run(
        monkeypatch,
        tmp_path,
        [
            "daily",
            "--scope",
            "ENG-Premier League=2526",
            "--scope",
            "INT-World Cup=2026",
            "--skip-profiles",
        ],
        behaviors={where: ProxyUnavailable("pool failed twice: curl (56)")},
    )

    assert rc == runner.SOURCE_UNAVAILABLE_EXIT_CODE == 3
    assert report["status"] == "source_unavailable"
    assert report["source_unavailable"]["scope"] == "ENG-Premier League=2526"
    # Not a retryable scope failure: no error rows that bump retry state.
    assert report["error_details"] == []
    assert [item["status"] for item in report["scopes"]] == [
        "source_unavailable",
        "pending",
    ]
    # The remaining scope is not touched at all.
    assert len(service_cls.instances) == 1


@pytest.mark.unit
def test_proxy_unavailable_in_discover_is_source_unavailable(monkeypatch, tmp_path):
    from scrapers.whoscored.transport import ProxyUnavailable

    rc, report, _service_cls, _ = _run(
        monkeypatch,
        tmp_path,
        ["discover", "--as-of-date", "2026-07-11"],
        behaviors={"discover": ProxyUnavailable("egress probe failed twice")},
    )

    assert rc == 3
    assert report["status"] == "source_unavailable"
    assert report["source_unavailable"]["scope"] is None


@pytest.mark.unit
@pytest.mark.parametrize("initial_failure", ["tls", "certificate", "http502"])
@pytest.mark.parametrize("replay_failure", ["tls", "certificate", "http502", "timeout", "http500", "http503"])
def test_source_replay_failure_continues_next_scope(
    monkeypatch, tmp_path, initial_failure, replay_failure
):
    from curl_cffi.requests.exceptions import CertificateVerifyError, SSLError
    from scrapers.whoscored.transport import (
        EGRESS_PROBE_URL, TransportContext, WhoScoredTransport,
    )

    pool = tmp_path / "pool.txt"
    pool.write_text("".join(f"pool.invalid:{10000 + i}:test:secret\n" for i in range(3)))
    monkeypatch.setenv("WHOSCORED_PROXY_FILE", str(pool))
    calls = []
    proxies = []
    failures = [
        SSLError("curl: (35) TLS connect error", code=35)
        if initial_failure == "tls" else CertificateVerifyError("curl: (60) certificate verify failed", code=60)
        if initial_failure == "certificate" else 502,
        SSLError("curl: (35) TLS connect error", code=35)
        if replay_failure == "tls" else CertificateVerifyError("curl: (60) certificate verify failed", code=60)
        if replay_failure == "certificate" else RuntimeError("curl: (28) timed out")
        if replay_failure == "timeout" else int(replay_failure[4:]),
        200,
    ]
    # #1839: fail on three distinct members before failing only this scope.
    failures.insert(2, failures[1])

    class Session:
        def __init__(self, proxy):
            self.proxy = proxy
            proxies.append(proxy)

        def get(self, url, **kwargs):
            calls.append((self.proxy, url))
            outcome = 200 if url == EGRESS_PROBE_URL else failures.pop(0)
            if isinstance(outcome, BaseException):
                raise outcome
            return SimpleNamespace(status_code=outcome, content=b"{}", headers={})

        def close(self):
            pass

    transport = WhoScoredTransport(
        http_session_factory=Session,
        direct_http_attempts=3,
        direct_http_retry_backoff_seconds=0,
        context=TransportContext(transport_policy="direct_only"),
    )
    source = "https://www.whoscored.com/tournaments/25590/data/?d=202610"

    def schedule():
        transport.fetch(source)
        return DEFAULT_RESULTS["schedule"]

    rc, report, service_cls, _ = _run(
        monkeypatch, tmp_path,
        ["daily", "--scope", "ENG-Premier League=2526", "--scope", "INT-World Cup=2026", "--skip-profiles"],
        behaviors={"probe": transport.probe_egress, "schedule": schedule},
    )

    assert rc == 1
    assert report["status"] == "failed"
    assert [item["status"] for item in report["scopes"]] == ["failed", "success"]
    assert len(service_cls.instances) == 2
    assert len(report["error_details"]) == 1
    assert len(proxies) == len(set(proxies)) == 3
    assert calls == [
        (proxies[0], EGRESS_PROBE_URL), (proxies[0], source),
        (proxies[1], EGRESS_PROBE_URL), (proxies[1], source),
        (proxies[2], EGRESS_PROBE_URL), (proxies[2], source),
        (proxies[2], EGRESS_PROBE_URL), (proxies[2], source),
    ]


@pytest.mark.unit
@pytest.mark.parametrize("failure", ["tls", "http502"])
def test_mid_run_three_dead_ports_recover_on_live_fourth(monkeypatch, tmp_path, failure):
    from scrapers.utils.proxy_manager import ProxyManager
    from scrapers.whoscored.transport import (
        EGRESS_PROBE_URL, TransportContext, WhoScoredTransport,
    )

    urls = [f"http://test:secret@pool.invalid:{10000 + i}" for i in range(4)]
    monkeypatch.setattr(
        ProxyManager,
        "get_http_proxy_url",
        lambda self, *, excluded_http_urls=None: next(
            (url for url in urls if url not in (excluded_http_urls or set())), None
        ),
    )
    pool = tmp_path / "pool.txt"
    pool.write_text("".join(f"pool.invalid:{10000 + i}:test:secret\n" for i in range(4)))
    monkeypatch.setenv("WHOSCORED_PROXY_FILE", str(pool))
    calls = []
    source_calls = []
    source = "https://www.whoscored.com/tournaments/25590/data/?d=202610"

    class Session:
        def __init__(self, proxy):
            self.proxy = proxy

        def get(self, url, **kwargs):
            calls.append((self.proxy, url))
            status = 200
            if url == EGRESS_PROBE_URL:
                if self.proxy == urls[1]:
                    raise RuntimeError("curl: (56) CONNECT tunnel failed, response 522")
                if self.proxy == urls[2]:
                    status = 500
            else:
                source_calls.append(self.proxy)
                if len(source_calls) == 2:
                    if failure == "tls":
                        raise RuntimeError("curl: (35) TLS connect error")
                    status = 502
            return SimpleNamespace(status_code=status, content=b"{}", headers={})

        def close(self):
            pass

    transport = WhoScoredTransport(
        http_session_factory=Session,
        direct_http_attempts=3,
        direct_http_retry_backoff_seconds=0,
        context=TransportContext(transport_policy="direct_only"),
    )

    def schedule():
        transport.fetch(source)
        # A custom behavior bypasses the fake service's per-scope digest, and
        # both scopes succeed here, so each call needs its own batch id.
        result = SimpleNamespace(**vars(DEFAULT_RESULTS["schedule"]))
        digest = hashlib.sha256(
            f"scope\0#1839-mid-run\0{len(source_calls)}".encode("utf-8")
        ).hexdigest()
        result.committed_batches = {"scope": ["wss2-" + digest]}
        return result

    rc, report, service_cls, _ = _run(
        monkeypatch, tmp_path,
        ["daily", "--scope", "ENG-Premier League=2526", "--scope", "INT-World Cup=2026", "--skip-profiles"],
        behaviors={"probe": transport.probe_egress, "schedule": schedule},
    )

    assert rc == 0
    assert report["status"] == "success"
    assert report["error_details"] == []
    assert [item["status"] for item in report["scopes"]] == ["success", "success"]
    assert len(service_cls.instances) == 2
    assert [service.probes for service in service_cls.instances] == [1, 1]
    assert source_calls == [urls[0], urls[0], urls[3]]
    assert calls == [
        (urls[0], EGRESS_PROBE_URL), (urls[0], source),
        (urls[0], EGRESS_PROBE_URL), (urls[0], source),
        (urls[1], EGRESS_PROBE_URL), (urls[2], EGRESS_PROBE_URL),
        (urls[3], EGRESS_PROBE_URL), (urls[3], source),
    ]


@pytest.mark.unit
@pytest.mark.parametrize("healthy_fourth", [False, True])
def test_real_egress_recovery_controls_remaining_scopes(monkeypatch, tmp_path, healthy_fourth):
    from scrapers.utils.proxy_manager import ProxyManager
    from scrapers.whoscored.transport import TransportContext, WhoScoredTransport

    urls = [f"http://test:secret@pool.invalid:{10000 + i}" for i in range(4)]
    monkeypatch.setattr(
        ProxyManager,
        "get_http_proxy_url",
        lambda self, *, excluded_http_urls=None: next(
            (url for url in urls if url not in (excluded_http_urls or set())), None
        ),
    )
    pool = tmp_path / "pool.txt"
    pool.write_text("".join(f"pool.invalid:{10000 + i}:test:secret\n" for i in range(4)))
    monkeypatch.setenv("WHOSCORED_PROXY_FILE", str(pool))
    calls = []

    class Session:
        def __init__(self, proxy):
            self.proxy = proxy

        def get(self, url, **kwargs):
            calls.append((self.proxy, url))
            if self.proxy != urls[3] or not healthy_fourth:
                raise RuntimeError("curl: (56) CONNECT tunnel failed, response 502")
            return SimpleNamespace(status_code=200)

        def close(self):
            pass

    transport = WhoScoredTransport(
        http_session_factory=Session,
        context=TransportContext(transport_policy="direct_only"),
    )
    rc, report, service_cls, _ = _run(
        monkeypatch, tmp_path,
        ["daily", "--scope", "ENG-Premier League=2526", "--scope", "INT-World Cup=2026", "--skip-profiles"],
        behaviors={"probe": transport.probe_egress},
    )
    assert report["error_details"] == []
    assert all(url == "https://api.ipify.org" for _, url in calls)
    if healthy_fourth:
        assert rc == 0
        assert len(service_cls.instances) == 2
        assert [service.probes for service in service_cls.instances] == [1, 1]
        assert [proxy for proxy, _ in calls] == urls + [urls[3]]
    else:
        assert rc == runner.SOURCE_UNAVAILABLE_EXIT_CODE == 3
        assert report["status"] == "source_unavailable"
        assert [item["status"] for item in report["scopes"]] == ["source_unavailable", "pending"]
        assert len(service_cls.instances) == 1
        assert [proxy for proxy, _ in calls] == urls
        assert service_cls.instances[0].calls == []


def test_history_disabled_keeps_runtime_preflight_but_no_repository(monkeypatch, tmp_path):
    rc, report, service, catalog = _run(monkeypatch, tmp_path, ["history", "--transport-policy", "direct_only"])
    assert rc == 0
    assert report["status"] == "success"
    assert report["history"] == {"reason": "disabled", "attempted": 0}



def test_history_result_error_is_red_and_keeps_runtime_path(monkeypatch, tmp_path):
    from scrapers.whoscored import history, history_state
    monkeypatch.setattr(history_state, "HistoryState", lambda path: object())

    def chunk(**kwargs):
        kwargs["consume"](_result("matches", scope="ENG-Premier League=2526", errors=["bad chunk"]))

    monkeypatch.setattr(history, "run_chunk", chunk)
    rc, report, _, _ = _run(monkeypatch, tmp_path,
                           ["history", "--split-lanes", "true", "--transport-policy", "direct_only"])
    assert rc == 1
    assert report["status"] == "failed"
    assert any("bad chunk" in error for error in report["errors"])


def test_current_lane_is_opt_in_in_service_invocation():
    from unittest.mock import MagicMock
    args = runner._build_parser().parse_args(["daily", "--skip-profiles"])
    service = MagicMock()
    runner._invoke(service, "matches", args)
    assert "lane" not in service.sync_matches.call_args.kwargs
    args.split_lanes = "true"
    runner._invoke(service, "matches", args)
    assert service.sync_matches.call_args.kwargs["lane"] == "current"


@pytest.mark.unit
@pytest.mark.parametrize("first_outcome", ["guard", "deferred"])
def test_weekly_stages_continues_after_guard_or_deferred_scope(
    monkeypatch, tmp_path, first_outcome
):
    from tests.unit.scrapers.test_whoscored_repository import (
        _StageFeedStorage, _xg_row, _xg_scope_commit,
    )
    from scrapers.whoscored.repository import WhoScoredRepository
    from tests.unit.scrapers.test_whoscored_service import _xg_service
    from scrapers.whoscored.transport import FailureKind, StageBootstrapRedirect

    storage = _StageFeedStorage()
    storage.seed(rows=[_xg_row("old-a", 1), _xg_row("old-b", 1)])
    original_manifest = dict(storage.manifests[0])
    original_rows = [dict(row) for row in storage.tables["whoscored_player_stage_stats"]]
    repository = WhoScoredRepository(writer=storage, trino=storage)
    results = []

    def stages():
        service, service_repo, _, _, _, _, _ = _xg_service(tmp_path / str(len(results)))
        if not results and first_outcome == "deferred":
            def redirect(**kwargs):
                raise StageBootstrapRedirect(
                    "HTTP 301", kind=FailureKind.HTTP_STATUS,
                    url=kwargs["url"], status_code=301,
                )
            service._prepare_stage_statistics = redirect
        else:
            def commit(**kwargs):
                if not results:
                    return _xg_scope_commit(repository, [_xg_row("new-a", 1)])
                return repository.commit_scope_bundle(
                    league="OTHER", season="S", entity_group="stages",
                    datasets={"whoscored_player_stage_stats": [
                        {**_xg_row("next", 2), "league": "OTHER"},
                    ]},
                    distinct_keys={"whoscored_player_stage_stats": "entity_key"},
                    payload_sha256="c" * 64, raw_uris=["s3://next"],
                    feed_policy="xg-only-v1",
                )
            service_repo.commit_scope_bundle = commit
        result = service.sync_stage_feeds()
        results.append(result)
        return result

    rc, report, services, _ = _run(
        monkeypatch, tmp_path,
        ["daily", "--split-lanes", "true", "--skip-profiles", "--daily-part", "stages",
         "--weekly-gate", MONDAY_MORNING_SLOT, "--scope", "ENG-Premier League=2526",
         "--scope", "INT-World Cup=2026"],
        behaviors={"stages": stages},
    )

    assert len(results) == 2
    assert [instance.calls for instance in services.instances] == [
        [("stages", None)], [("stages", None)],
    ]
    assert rc == (1 if first_outcome == "guard" else 0)
    assert report["status"] == ("failed" if first_outcome == "guard" else "success")
    if first_outcome == "guard":
        assert "published snapshot cannot shrink" in results[0].errors[0]
    assert results[1].succeeded == 1
    assert storage.manifests[0] == original_manifest
    assert len(storage.manifests) == 2
    assert [row for row in storage.tables["whoscored_player_stage_stats"]
            if row["league"] == "L"] == original_rows


def test_weekly_redirect_count_visible_in_run_summary(tmp_path, caplog):
    import logging

    scopes = [runner.RunnerScope.parse("ENG-Premier League=2526"),
              runner.RunnerScope.parse("ESP-La Liga=2526")]
    report = runner._new_report("weekly", scopes)
    for index, scope in enumerate(scopes):
        result = _result("stages", scope=scope.spec, metadata={
            "stage_xg_redirected": [{"stage_id": 700 + index, "status_code": 301}]
        })
        runner._merge_result(report, result, scope_record=report["scopes"][index])
    with caplog.at_level(logging.INFO):
        rc = runner._finish(report, str(tmp_path / "summary.json"))
    assert rc == 0 and report["status"] == "success"
    assert "stage_xg_redirected=2" in caplog.text


@pytest.mark.unit
def test_weekly_shrink_retained_count_visible_in_run_summary(tmp_path, caplog):
    import logging

    scope = runner.RunnerScope.parse("ENG-Premier League=2526")
    report = runner._new_report("weekly", [scope])
    result = _result("stages", scope=scope.spec, metadata={
        "stage_xg_shrink_retained": [{
            "stage_id": 700,
            "counts": {
                "xg-teamstats": {"old": 2, "new": 1},
                "xg-stats": {"old": 1, "new": 1},
            },
        }],
    })
    runner._merge_result(report, result, scope_record=report["scopes"][0])

    with caplog.at_level(logging.INFO):
        rc = runner._finish(report, str(tmp_path / "shrink-summary.json"))

    assert rc == 0 and report["status"] == "success"
    assert "stage_xg_shrink_retained=1" in caplog.text


@pytest.mark.unit
def test_weekly_deferred_count_visible_in_run_summary(tmp_path, caplog):
    import logging

    scopes = [
        runner.RunnerScope.parse("ENG-Premier League=2627"),
        runner.RunnerScope.parse("WS-252-9=2627"),
    ]
    report = runner._new_report("daily", scopes)
    runner._merge_result(
        report,
        _result("stages", scope=scopes[0].spec, metadata={"stage_xg_checked": [700]}),
        scope_record=report["scopes"][0],
    )
    runner._merge_result(
        report,
        _result("stages", scope=scopes[1].spec, metadata={"stage_xg_deferred": [701, 702]}),
        scope_record=report["scopes"][1],
    )

    with caplog.at_level(logging.INFO):
        rc = runner._finish(report, str(tmp_path / "deferred-summary.json"))

    assert rc == 0 and report["status"] == "success"
    assert "stage_xg_deferred=2" in caplog.text


@pytest.mark.unit
def test_daily_retries_retryable_match_at_end_of_run_and_clears_error(
    monkeypatch, tmp_path
):
    attempts = {"n": 0}

    def match_outcome():
        attempts["n"] += 1
        if attempts["n"] == 1:
            return _result(
                "matches",
                counts={"events": 2},
                tables=["iceberg.bronze.whoscored_events"],
                retryable=["1983703"],
                metadata={
                    "match_candidates": {"schema_version": 1, "count": 3, "attempted": 3, "remaining": 1}
                },
            )
        return _result(
            "matches",
            counts={"events": 5},
            tables=["iceberg.bronze.whoscored_events"],
            metadata={
                "match_candidates": {"schema_version": 1, "count": 1, "attempted": 1, "remaining": 0}
            },
        )

    state_dir = tmp_path / "logs"
    state_dir.mkdir()
    monkeypatch.setattr(runner, "HISTORY_STATE_PATH", str(state_dir / "ws.sqlite3"))
    monkeypatch.delenv("WHOSCORED_HISTORY_STATE_PATH", raising=False)

    rc, report, service_cls, _ = _run(
        monkeypatch,
        tmp_path,
        [
            "daily",
            "--scope",
            "ENG-Premier League=2526",
            "--skip-profiles",
            "--split-lanes",
            "true",
        ],
        behaviors={"matches": match_outcome},
    )

    assert rc == 0
    assert report["status"] == "success"
    assert report["errors"] == []
    assert report["error_details"] == []
    scope = report["scopes"][0]
    assert scope["status"] == "success"
    assert scope["errors"] == []
    assert scope["entities"]["events"]["rows_written"] == 7
    assert report["match_candidates"] == {
        "schema_version": 1,
        "count": 3,
        "attempted": 3,
        "remaining": 1,
    }
    assert len(report["producer_attempts"]["match"]) == 1
    assert len(service_cls.instances) == 2
    assert service_cls.instances[0].calls == [
        ("schedule", None),
        ("matches", runner.DAILY_MATCH_LIMIT_PER_SCOPE),
    ]
    assert service_cls.instances[1].calls == [
        ("matches", None, (1983703,)),
        ("previews", None),
    ]
    assert "WHOSCORED_HISTORY_STATE_PATH" not in os.environ


@pytest.mark.unit
def test_daily_retryable_match_keeps_retryable_status_when_retry_also_fails(
    monkeypatch, tmp_path
):
    rc, report, service_cls, _ = _run(
        monkeypatch,
        tmp_path,
        ["daily", "--scope", "ENG-Premier League=2526", "--skip-profiles"],
        behaviors={"matches": _result("matches", retryable=["1983703"])},
    )

    assert rc == 2
    assert report["status"] == "retryable"
    assert len(service_cls.instances) == 2
    assert service_cls.instances[1].calls == [("matches", None, (1983703,))]
    assert len(report["error_details"]) == 1
    assert report["error_details"][0]["type"] == "RetryableWork"
    assert report["scopes"][0]["status"] == "retryable"


@pytest.mark.unit
def test_daily_skips_end_of_run_retry_when_too_many_scopes_fail(
    monkeypatch, tmp_path
):
    monkeypatch.setattr(runner, "DAILY_MATCH_RETRY_MAX_SCOPES", 0)
    rc, report, service_cls, _ = _run(
        monkeypatch,
        tmp_path,
        ["daily", "--scope", "ENG-Premier League=2526", "--skip-profiles"],
        behaviors={"matches": _result("matches", retryable=["1983703"])},
    )

    assert rc == 2
    assert report["status"] == "retryable"
    assert len(service_cls.instances) == 1


@pytest.mark.unit
@pytest.mark.parametrize("preview_first", [False, True])
def test_daily_retries_retryable_preview_at_end_of_run_and_clears_error(
    monkeypatch, tmp_path, preview_first
):
    attempts = {"n": 0}

    def preview_outcome():
        attempts["n"] += 1
        if attempts["n"] == 1:
            return _result(
                "previews",
                counts={"missing_players": 1},
                tables=["iceberg.bronze.whoscored_missing_players"],
                retryable=["1983703"],
            )
        return _result(
            "previews",
            counts={"missing_players": 4},
            tables=["iceberg.bronze.whoscored_missing_players"],
        )

    if preview_first:
        monkeypatch.setenv("WHOSCORED_PREVIEW_FIRST_SCOPES", "ENG-Premier League=2526")
    else:
        monkeypatch.delenv("WHOSCORED_PREVIEW_FIRST_SCOPES", raising=False)

    rc, report, service_cls, _ = _run(
        monkeypatch,
        tmp_path,
        [
            "daily",
            "--scope",
            "ENG-Premier League=2526",
            "--skip-profiles",
            "--split-lanes",
            "true",
        ],
        behaviors={"previews": preview_outcome},
    )

    assert rc == 0
    assert report["status"] == "success"
    assert report["errors"] == []
    assert report["error_details"] == []
    scope = report["scopes"][0]
    assert scope["status"] == "success"
    assert scope["errors"] == []
    assert scope["entities"]["missing_players"]["rows_written"] == 5
    assert scope["entities"]["events"]["rows_written"] == 2
    assert len(report["producer_attempts"]["preview"]) == 1
    assert len(service_cls.instances) == 2
    expected_pass1 = (
        [("schedule", None), ("previews", None), ("matches", runner.DAILY_MATCH_LIMIT_PER_SCOPE)]
        if preview_first
        else [("schedule", None), ("matches", runner.DAILY_MATCH_LIMIT_PER_SCOPE), ("previews", None)]
    )
    assert service_cls.instances[0].calls == expected_pass1
    assert service_cls.instances[1].calls == [("previews", None, (1983703,))]


@pytest.mark.unit
def test_daily_retryable_preview_keeps_retryable_status_when_retry_also_fails(
    monkeypatch, tmp_path
):
    rc, report, service_cls, _ = _run(
        monkeypatch,
        tmp_path,
        ["daily", "--scope", "ENG-Premier League=2526", "--skip-profiles"],
        behaviors={"previews": _result("previews", retryable=["1983703"])},
    )

    assert rc == 2
    assert report["status"] == "retryable"
    assert len(service_cls.instances) == 2
    assert service_cls.instances[1].calls == [("previews", None, (1983703,))]
    assert len(report["error_details"]) == 1
    assert report["error_details"][0]["type"] == "RetryableWork"
    assert report["error_details"][0]["entity"] == "previews"
    assert report["scopes"][0]["status"] == "retryable"


@pytest.mark.unit
def test_daily_reuses_shared_transport_with_traffic_deltas_and_skips_frozen_scopes(
    monkeypatch, tmp_path
):
    closed_calls = []

    class SharedTransport:
        def __init__(self):
            self.closed = 0
            self.probes = 0
            self._pool_proxy_url = "http://proxy-1"
            self.stats = {"route_successes": {"direct_http": 0}, "requests": 0}
            self.context = SimpleNamespace(scope=None)

        def get_traffic_stats(self):
            return {
                "route_successes": dict(self.stats["route_successes"]),
                "requests": self.stats["requests"],
            }

        def close(self):
            self.closed += 1

    created_transports = []

    class ShareableService:
        instances = []

        def __init__(self, scope, *, catalog=None, repository, transport=None, raw_store=None):
            self.scope = scope
            self.catalog = catalog
            self.repository = repository
            self._owns_transport = transport is None
            if transport is None:
                transport = SharedTransport()
                created_transports.append(transport)
            self.transport = transport
            self.raw_store = raw_store if raw_store is not None else object()
            self.calls = []
            type(self).instances.append(self)

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            if self._owns_transport:
                self.transport.close()
            return False

        def probe_egress(self):
            self.transport.probes += 1

        def traffic_stats(self):
            return self.transport.get_traffic_stats()

        def _bump(self, op):
            self.calls.append(op)
            self.transport.stats["requests"] += 1
            self.transport.stats["route_successes"]["direct_http"] += 1
            return _result(op, counts={op: 1})

        def sync_schedule(self):
            return self._bump("schedule")

        def sync_matches(self, **_kwargs):
            return self._bump("matches")

        def sync_previews(self, **_kwargs):
            return self._bump("previews")

    import argparse
    s1 = runner.RunnerScope.parse("ENG-Premier League=2526")
    s2 = runner.RunnerScope.parse("INT-World Cup=2026")
    s3 = runner.RunnerScope.parse("FRA-Ligue 1=2627")
    report = runner._new_report("daily", (s1, s2, s3))
    args = argparse.Namespace(
        command="daily",
        daily_part="matches",
        split_lanes="true",
        max_matches=None,
    )
    runner._run_service_operations(
        service_cls=ShareableService,
        selected=[(s1, s1), (s2, s2), (s3, s3)],
        catalog=None,
        repository=None,
        report=report,
        args=args,
        operations=("schedule", "previews", "matches"),
        frozen_scopes={"ENG-Premier League=2526"},
    )
    assert len(created_transports) == 1
    assert created_transports[0].probes == 1
    assert created_transports[0].closed == 1
    assert [inst.scope.spec for inst in ShareableService.instances] == [
        "INT-World Cup=2026",
        "FRA-Ligue 1=2627",
    ]
    assert report["scopes"][0]["status"] == "success"
    assert report["traffic_by_scope"]["INT-World Cup=2026"]["requests"] == 3
    assert report["traffic_by_scope"]["FRA-Ligue 1=2627"]["requests"] == 3
    assert report["traffic"]["requests"] == 6
    assert closed_calls == []


@pytest.mark.unit
def test_daily_include_frozen_bypasses_frozen_daily_scopes_ready(monkeypatch, tmp_path):
    rc, report, service_cls, _ = _run(
        monkeypatch,
        tmp_path,
        ["daily", "--skip-profiles", "--include-frozen"],
    )
    assert rc == 0
    assert len(service_cls.instances) == 2
    assert report["scopes"][0]["status"] == "success"


@pytest.mark.unit
def test_daily_clears_frozen_set_when_all_selected_scopes_are_frozen():
    import argparse

    s1 = runner.RunnerScope.parse("ENG-Premier League=2526")
    calls = []

    class DummyService:
        def __init__(self, scope, **_kwargs):
            self.scope = scope

        def __enter__(self):
            return self

        def __exit__(self, *_exc):
            return None

        def probe_egress(self):
            calls.append(("probe", self.scope.spec))

        def traffic_stats(self):
            return {"requests": 1, "route_successes": {"direct_http": 1}}

        def sync_schedule(self, **_kwargs):
            calls.append(("schedule", self.scope.spec))
            return _result("schedule", counts={"schedule": 1})

        def sync_matches(self, **_kwargs):
            calls.append(("matches", self.scope.spec))
            return _result("matches", counts={"matches": 0})

        def sync_previews(self, **_kwargs):
            calls.append(("previews", self.scope.spec))
            return _result("previews", counts={"previews": 0})

    report = runner._new_report("daily", (s1,))
    args = argparse.Namespace(
        command="daily",
        daily_part="matches",
        split_lanes="true",
        max_matches=None,
    )
    runner._run_service_operations(
        service_cls=DummyService,
        selected=[(s1, s1)],
        catalog=None,
        repository=None,
        report=report,
        args=args,
        operations=("schedule",),
        frozen_scopes={"ENG-Premier League=2526"},
    )
    assert calls == [
        ("probe", "ENG-Premier League=2526"),
        ("schedule", "ENG-Premier League=2526"),
        ("matches", "ENG-Premier League=2526"),
        ("previews", "ENG-Premier League=2526"),
    ]
    assert report["scopes"][0]["status"] == "success"


@pytest.mark.unit
def test_weekly_profiles_daily_part_and_history_include_profiles_flag(
    monkeypatch, tmp_path
):
    from scrapers.whoscored import history, history_state

    # 1. CLI history defaults to include_profiles=False; --include-profiles enables it.
    seen_flags = []

    def fake_chunk(**kwargs):
        seen_flags.append(kwargs.get("include_profiles", True))
        return {"reason": "idle", "attempted": 0}

    monkeypatch.setattr(history, "run_chunk", fake_chunk)
    monkeypatch.setattr(history_state, "HistoryState", lambda _path: object())
    rc, _, _, _ = _run(
        monkeypatch,
        tmp_path,
        ["history", "--split-lanes", "true", "--transport-policy", "direct_only"],
    )
    assert rc == 0
    rc, _, _, _ = _run(
        monkeypatch,
        tmp_path,
        [
            "history",
            "--split-lanes",
            "true",
            "--include-profiles",
            "--transport-policy",
            "direct_only",
        ],
    )
    assert rc == 0
    assert seen_flags == [False, True]

    # 2. Weekly gate closed short-circuits daily --daily-part profiles with 0 work.
    rc, report, service_cls, _ = _run(
        monkeypatch,
        tmp_path,
        [
            "daily",
            "--daily-part",
            "profiles",
            "--profiles-limit",
            "500",
            "--weekly-gate",
            "2026-12-29T10:00:00+00:00",
        ],
    )
    assert rc == 0
    assert service_cls.instances == []
    assert report["rows"] == 0

    # 3. Weekly gate open sorts/dedupes priority-ordered IDs and probes egress.
    monkeypatch.setattr(
        _Repository,
        "list_profile_candidates",
        lambda self, *, scopes, limit=500, once=False: [200, 50, 120, 50][: int(limit)],
    )
    rc, report, service_cls, _ = _run(
        monkeypatch,
        tmp_path,
        [
            "daily",
            "--daily-part",
            "profiles",
            "--profiles-limit",
            "500",
            "--weekly-gate",
            "2026-12-28T10:00:00+00:00",
        ],
    )
    assert rc == 0
    assert report["profile_candidates"]["limit"] == 500
    assert report["profile_candidates"]["count"] == 3
    assert len(service_cls.instances) == 1
    assert service_cls.instances[0].probes == 1
    assert service_cls.instances[0].calls[0][0] == "profiles"
    assert service_cls.instances[0].calls[0][1] == 500
    assert service_cls.instances[0].calls[0][3] == (50, 120, 200)

    # 4. --daily-part profiles rejected on non-daily command.
    with pytest.raises(SystemExit):
        runner._validate_args(
            runner._build_parser(),
            runner._build_parser().parse_args(
                ["history", "--daily-part", "profiles", "--transport-policy", "direct_only"]
            ),
        )


@pytest.mark.unit
def test_offline_replay_cli_validation():
    parser = runner._build_parser()
    for bad in (
        ["replay", "--offline"],
        ["replay", "--offline", "--scope", "ENG-Premier League=2526", "--all-scopes"],
        ["replay", "--offline", "--all-scopes", "--game-id", "123"],
        ["replay", "--all-scopes", "--scope", "ENG-Premier League=2526", "--game-id", "123"],
        ["replay", "--offline", "--all-scopes", "--replay-batch-size", "0"],
        ["replay", "--offline", "--all-scopes", "--replay-io-workers", "33"],
        ["replay", "--offline", "--all-scopes", "--replay-parse-workers", "17"],
        ["replay", "--scope", "ENG-Premier League=2526", "--game-id", "123", "--replay-batch-size", "100"],
        ["replay", "--scope", "ENG-Premier League=2526", "--game-id", "123", "--replay-io-workers", "4"],
        ["replay", "--scope", "ENG-Premier League=2526", "--game-id", "123", "--replay-parse-workers", "2"],
        ["daily", "--skip-profiles", "--offline"],
    ):
        with pytest.raises(SystemExit):
            runner._validate_args(parser, parser.parse_args(bad))

    ok = parser.parse_args(
        ["replay", "--offline", "--all-scopes", "--only-outdated-parser"]
    )
    assert runner._validate_args(parser, ok) == []
    legacy = parser.parse_args(
        ["replay", "--scope", "ENG-Premier League=2526", "--game-id", "123"]
    )
    assert [s.spec for s in runner._validate_args(parser, legacy)] == [
        "ENG-Premier League=2526"
    ]
