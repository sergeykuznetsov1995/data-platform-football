"""DAG validation and publication-fence tests for FotMob heatmaps collector."""

from __future__ import annotations

import json

import pytest

from dags import dag_ingest_fotmob as ingest_dag
from dags.utils import fotmob_publication as publication
from scrapers.fotmob.heatmap_collector import (
    HEATMAP_COLLECTOR_ENTITIES,
    HEATMAP_COLLECTOR_MATCH_LIMIT,
    HEATMAP_COLLECTOR_MAX_DIRECT_MIB,
    HEATMAP_COLLECTOR_MAX_REQUESTS,
    HEATMAP_COLLECTOR_MODE,
    HEATMAP_COLLECTOR_PROFILE,
    HEATMAP_COLLECTOR_REQUESTS_PER_MINUTE,
    heatmap_collector_matches_sha256,
    heatmap_collector_plan_signature,
)


def _sample_report(*, status: str = "partial_success", complete: bool = False, deferred: int = 1):
    matches = [
        {"match_id": 102, "competition_id": 47, "source_season_key": "2025/2026"},
        {"match_id": 101, "competition_id": 47, "source_season_key": "2025/2026"},
    ]
    digest = heatmap_collector_matches_sha256(matches)
    outcomes = [
        {"match_id": 102, "status": "success"},
        {"match_id": 101, "status": "deferred" if deferred else "not_available"},
    ]
    selection = {
        "profile": HEATMAP_COLLECTOR_PROFILE,
        "entities": list(HEATMAP_COLLECTOR_ENTITIES),
        "explicit_scopes": [],
        "competition_limit": 0,
        "season_limit": 0,
        "planned_scopes": [],
        "completed_scopes": [],
        "completed_transfer_competition_ids": [],
        "requests_per_minute": HEATMAP_COLLECTOR_REQUESTS_PER_MINUTE,
        "scope_plan_signature": heatmap_collector_plan_signature(matches),
        "heatmap_collector": {
            "profile": HEATMAP_COLLECTOR_PROFILE,
            "matches": matches,
            "match_count": 2,
            "matches_sha256": digest,
            "match_limit": HEATMAP_COLLECTOR_MATCH_LIMIT,
        },
        "target_outcomes": outcomes,
    }
    if deferred:
        selection["deferred_reason"] = "deadline"
        selection["deferred_count"] = deferred
    return {
        "mode": HEATMAP_COLLECTOR_MODE,
        "status": status,
        "complete": complete,
        "run_id": "run-hm-1",
        "errors": [],
        "tables": ["iceberg.bronze.fotmob_heatmap_assets"],
        "transport": {"attempts": 1, "direct_bytes": 1024, "proxy_bytes": 0},
        "budget": {
            "requests": 1,
            "max_requests": HEATMAP_COLLECTOR_MAX_REQUESTS,
            "direct_bytes": 1024,
            "max_direct_bytes": HEATMAP_COLLECTOR_MAX_DIRECT_MIB * 1024 * 1024,
            "proxy_bytes": 0,
            "max_proxy_bytes": 0,
        },
        "operations": [
            {
                "entity": "heatmaps",
                "status": "success",
                "attempted": 2,
                "succeeded": 1,
                "skipped": 0,
                "not_available": 0 if deferred else 1,
                "errors": [],
                "retryable": [],
                "terminal": [],
                "metadata": {
                    "deferred_reason": "deadline" if deferred else None,
                    "deferred_by_deadline": deferred,
                    "typed_asset_writes": 1,
                    "backfill_summary": {"identity_repaired": 0},
                },
            },
            {
                "entity": "heatmap_collector_contract",
                "status": "success",
                "attempted": 2,
                "succeeded": 2,
                "skipped": 0,
                "not_available": 0,
                "errors": [],
                "retryable": [],
                "terminal": [],
                "counts": {"terminal_targets": 2},
                "metadata": {
                    "profile": HEATMAP_COLLECTOR_PROFILE,
                    "matches_sha256": digest,
                    "target_outcomes": outcomes,
                },
            },
            {"entity": "commit_flush", "status": "success", "attempted": 1, "succeeded": 1},
            {"entity": "current_views", "status": "success", "attempted": 1, "succeeded": 1},
        ],
        "selection": selection,
    }


def test_ingest_dag_validates_heatmap_collector_success_and_partial(tmp_path):
    partial_path = tmp_path / "hm_partial.json"
    partial_path.write_text(json.dumps(_sample_report()), encoding="utf-8")
    summary = ingest_dag.validate_data(str(partial_path))
    assert summary["mode"] == HEATMAP_COLLECTOR_MODE
    assert summary["status"] == "partial_success"
    assert summary["selection"]["heatmap_collector"]["match_count"] == 2

    full_path = tmp_path / "hm_full.json"
    full_path.write_text(
        json.dumps(_sample_report(status="success", complete=True, deferred=0)),
        encoding="utf-8",
    )
    summary_full = ingest_dag.validate_data(str(full_path))
    assert summary_full["status"] == "success"

    bad = _sample_report()
    bad["selection"]["heatmap_collector"]["match_limit"] = 10
    bad_path = tmp_path / "hm_bad.json"
    bad_path.write_text(json.dumps(bad), encoding="utf-8")
    with pytest.raises(Exception, match="heatmap match limit mismatch"):
        ingest_dag.validate_data(str(bad_path))


def test_publication_fence_authorizes_heatmaps_lane(monkeypatch):
    binding = publication.make_publication_binding(
        owner="isolated",
        data_interval_start="2026-12-30T15:00:00+00:00",
        data_interval_end="2026-12-30T15:05:00+00:00",
        fingerprint="a" * 40,
    )
    gen_id = publication.make_generation_id(binding)
    pub = {"generation_id": gen_id, "binding": binding}
    conf = {
        "mode": HEATMAP_COLLECTOR_MODE,
        "scope": "",
        "catalog_contract": "",
        "entities": "heatmaps",
        "max_requests": HEATMAP_COLLECTOR_MAX_REQUESTS,
        "max_direct_mib": HEATMAP_COLLECTOR_MAX_DIRECT_MIB,
        "max_proxy_mib": 0,
        "competition_limit": 0,
        "season_limit": 0,
        "match_limit": HEATMAP_COLLECTOR_MATCH_LIMIT,
        "player_limit": 0,
        "requests_per_minute": HEATMAP_COLLECTOR_REQUESTS_PER_MINUTE,
        "deadline": "2026-12-30T19:15:00+00:00",
    }
    monkeypatch.setattr(
        publication,
        "_active_owner_writer_authorization",
        lambda *_args, **_kwargs: {
            "owner_dag_id": publication.FOTMOB_AUTOMATIC_OWNER_DAG_ID,
            "owner_run_id": "scheduled__2026-12-30T15:00:00+00:00",
            "ingest_run_id": f"fotmob_orchestrated__{gen_id}",
            "lane": HEATMAP_COLLECTOR_MODE,
            "conf": conf,
        },
    )
    runner_identity = {
        **conf,
        "component": "bronze_runner",
        "dag_id": "dag_ingest_fotmob",
        "run_id": f"fotmob_orchestrated__{gen_id}",
        "team_limit": 0,
        "max_attempts": 4,
        "publication": pub,
    }
    auth = publication._validate_active_automatic_writer(runner_identity)
    assert auth["lane"] == HEATMAP_COLLECTOR_MODE

    with pytest.raises(Exception, match="heatmap collector profile differs"):
        publication._validate_active_automatic_writer({**runner_identity, "match_limit": 10})

    with pytest.raises(Exception, match="heatmap collector profile differs"):
        publication._validate_active_automatic_writer(
            {**runner_identity, "scopes": "", "scope": "47=2025/2026"}
        )


def test_ingest_dag_accepts_identity_repair_and_skipped_terminal_success(tmp_path):
    report = _sample_report(status="success", complete=True, deferred=0)
    hm_op = report["operations"][0]
    hm_op["attempted"] = 2
    hm_op["succeeded"] = 1
    hm_op["not_available"] = 0
    hm_op["metadata"]["typed_asset_writes"] = 0
    hm_op["metadata"]["backfill_summary"] = {
        "identity_repaired": 1,
        "skipped_terminal_success": 1,
    }
    report["tables"] = ["iceberg.bronze.fotmob_heatmap_player_identities"]
    outcomes = [
        {"match_id": 102, "status": "success"},
        {"match_id": 101, "status": "success"},
    ]
    report["selection"]["target_outcomes"] = outcomes
    report["operations"][1]["metadata"]["target_outcomes"] = outcomes
    report_path = tmp_path / "hm_repair.json"
    report_path.write_text(json.dumps(report), encoding="utf-8")
    summary = ingest_dag.validate_data(str(report_path))
    assert summary["status"] == "success"
    assert summary["selection"]["heatmap_collector"]["match_count"] == 2
