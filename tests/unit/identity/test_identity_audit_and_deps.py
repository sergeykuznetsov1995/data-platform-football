"""Tests for Clopper-Pearson audit math, small-stratum rules, CSV workflow, and CI deps."""

from __future__ import annotations

from pathlib import Path

from identity.audit import (
    clopper_pearson_lower_bound,
    compute_recall_and_cluster_precision,
    evaluate_stratum_gate,
    export_audit_csv,
    load_audit_csv,
    required_zero_error_sample,
    summarize_audit_rows,
)


def test_ci_dependencies_importable():
    import duckdb
    import pyarrow
    import pyiceberg
    import scipy.optimize
    import scipy.stats
    import splink
    import ulid

    assert scipy.optimize.linear_sum_assignment is not None
    assert scipy.stats.beta is not None
    assert ulid.ULID is not None
    assert splink is not None
    assert duckdb is not None
    assert pyiceberg is not None
    assert pyarrow is not None


def test_clopper_pearson_and_small_stratum_gate():
    n = required_zero_error_sample(target_precision=0.995, confidence=0.95)
    assert 595 <= n <= 600
    lcb_600 = clopper_pearson_lower_bound(600, 600, 0.95)
    assert lcb_600 >= 0.995
    lcb_1err = clopper_pearson_lower_bound(599, 600, 0.95)
    assert lcb_1err < 0.995

    g_pass = evaluate_stratum_gate("top_leagues", total_auto_links=1000, checked=600, errors=0)
    assert g_pass.status == "GATE_PASS"

    g_fail = evaluate_stratum_gate("top_leagues", total_auto_links=1000, checked=600, errors=1)
    assert g_fail.status == "GATE_FAIL"

    g_small = evaluate_stratum_gate("women", total_auto_links=120, checked=120, errors=0)
    assert g_small.status == "REPORT_ONLY_SMALL_STRATUM"


def test_recall_cluster_precision_and_csv_roundtrip(tmp_path: Path):
    gold = [{"a", "b", "c"}, {"d", "e"}]
    pred = [{"a", "b"}, {"c"}, {"d", "e"}]
    metrics = compute_recall_and_cluster_precision(gold, pred)
    assert metrics["pair_precision"] == 1.0
    assert metrics["cluster_precision"] == 1.0
    assert 0.4 < metrics["pair_recall"] < 0.6

    csv_path = tmp_path / "audit.csv"
    rows = [
        {"audit_id": "1", "stratum": "top_leagues", "entity_type": "player", "human_verdict": "match"},
        {"audit_id": "2", "stratum": "women", "entity_type": "player", "human_verdict": "match"},
    ]
    assert export_audit_csv(rows, csv_path) == 2
    loaded = load_audit_csv(csv_path)
    assert len(loaded) == 2
    summary = summarize_audit_rows(loaded, auto_link_counts={"top_leagues": 1000, "women": 50})
    assert summary["top_leagues"].status == "GATE_FAIL"  # only 1 checked < 600 required LCB
    assert summary["women"].status == "REPORT_ONLY_SMALL_STRATUM"
