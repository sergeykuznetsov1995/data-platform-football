"""Stratified gold audit statistics, small-stratum gating, and CSV workflow (R1)."""

from __future__ import annotations

import csv
import io
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Iterable, Sequence

from scipy.stats import beta

from scrapers.base.atomic_state import atomic_write_text


@dataclass(frozen=True)
class StratumGateResult:
    stratum: str
    total_auto_links: int
    checked: int
    errors: int
    observed_precision: float | None
    lower_bound_95: float | None
    status: str  # GATE_PASS | GATE_FAIL | REPORT_ONLY_SMALL_STRATUM | INSUFFICIENT_CHECKS

    def to_dict(self) -> dict:
        return asdict(self)


def clopper_pearson_lower_bound(
    successes: int,
    trials: int,
    confidence: float = 0.95,
) -> float:
    """One-sided exact Clopper-Pearson lower confidence bound."""
    if trials <= 0:
        raise ValueError("trials must be positive")
    if successes < 0 or successes > trials:
        raise ValueError(f"successes ({successes}) must be in [0, {trials}]")
    if successes == 0:
        return 0.0
    alpha = 1.0 - confidence
    return float(beta.ppf(alpha, successes, trials - successes + 1))


def required_zero_error_sample(
    target_precision: float = 0.995,
    confidence: float = 0.95,
) -> int:
    """Minimum n with 0 errors such that one-sided Clopper-Pearson LCB >= target_precision."""
    n = 1
    while n <= 10000:
        if clopper_pearson_lower_bound(n, n, confidence=confidence) >= target_precision:
            return n
        n += 1
    raise RuntimeError("Exceeded search limit for required sample size")


def evaluate_stratum_gate(
    stratum: str,
    *,
    total_auto_links: int,
    checked: int,
    errors: int,
    min_auto_links: int = 600,
    target_precision: float = 0.995,
    confidence: float = 0.95,
) -> StratumGateResult:
    """Evaluate precision gate for one stratum using the small-stratum rule."""
    if total_auto_links < min_auto_links:
        obs = ((checked - errors) / checked) if checked > 0 else None
        lcb = clopper_pearson_lower_bound(checked - errors, checked, confidence) if checked > 0 else None
        return StratumGateResult(
            stratum=stratum,
            total_auto_links=total_auto_links,
            checked=checked,
            errors=errors,
            observed_precision=obs,
            lower_bound_95=lcb,
            status="REPORT_ONLY_SMALL_STRATUM",
        )
    if checked <= 0:
        return StratumGateResult(
            stratum=stratum,
            total_auto_links=total_auto_links,
            checked=0,
            errors=0,
            observed_precision=None,
            lower_bound_95=None,
            status="INSUFFICIENT_CHECKS",
        )
    successes = checked - errors
    obs = successes / checked
    lcb = clopper_pearson_lower_bound(successes, checked, confidence)
    status = "GATE_PASS" if lcb >= target_precision else "GATE_FAIL"
    return StratumGateResult(
        stratum=stratum,
        total_auto_links=total_auto_links,
        checked=checked,
        errors=errors,
        observed_precision=obs,
        lower_bound_95=lcb,
        status=status,
    )


def compute_recall_and_cluster_precision(
    gold_clusters: Sequence[set[str]],
    predicted_clusters: Sequence[set[str]],
) -> dict[str, float]:
    """Compute pairwise recall, pairwise precision, and exact cluster precision."""
    def pairs_of(clusters: Sequence[set[str]]) -> set[tuple[str, str]]:
        out: set[tuple[str, str]] = set()
        for cl in clusters:
            items = sorted(cl)
            for i in range(len(items)):
                for j in range(i + 1, len(items)):
                    out.add((items[i], items[j]))
        return out

    gold_pairs = pairs_of(gold_clusters)
    pred_pairs = pairs_of(predicted_clusters)
    tp = len(gold_pairs & pred_pairs)
    pair_recall = (tp / len(gold_pairs)) if gold_pairs else 1.0
    pair_precision = (tp / len(pred_pairs)) if pred_pairs else 1.0

    # Cluster precision: fraction of predicted multi-element clusters that are exact subsets of one gold cluster
    gold_owner: dict[str, int] = {}
    for idx, cl in enumerate(gold_clusters):
        for ref in cl:
            gold_owner[ref] = idx

    multi_pred = [cl for cl in predicted_clusters if len(cl) >= 2]
    clean_clusters = 0
    for cl in multi_pred:
        owners = {gold_owner.get(ref) for ref in cl if ref in gold_owner}
        if len(owners) <= 1 and all(ref in gold_owner for ref in cl):
            clean_clusters += 1
    cluster_precision = (clean_clusters / len(multi_pred)) if multi_pred else 1.0

    return {
        "gold_pairs": float(len(gold_pairs)),
        "predicted_pairs": float(len(pred_pairs)),
        "true_positive_pairs": float(tp),
        "pair_recall": pair_recall,
        "pair_precision": pair_precision,
        "cluster_precision": cluster_precision,
    }


AUDIT_CSV_COLUMNS: tuple[str, ...] = (
    "audit_id",
    "stratum",
    "entity_type",
    "left_ref",
    "right_ref",
    "left_label",
    "right_label",
    "evidence_summary",
    "reep_disabled",
    "model_a_verdict",
    "model_b_verdict",
    "human_verdict",
    "reviewer",
    "notes",
)


def export_audit_csv(rows: Iterable[dict], out_path: Path) -> int:
    """Write stratified audit rows to CSV atomically for dual-pass/human review."""
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=AUDIT_CSV_COLUMNS, extrasaction="ignore")
    writer.writeheader()
    count = 0
    for row in rows:
        writer.writerow({col: row.get(col, "") for col in AUDIT_CSV_COLUMNS})
        count += 1
    out_path.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_text(out_path, buf.getvalue())
    return count


def load_audit_csv(csv_path: Path) -> list[dict[str, str]]:
    """Load reviewed audit CSV rows for adjudication and gate computation."""
    with csv_path.open("r", encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        return [dict(row) for row in reader]


def summarize_audit_rows(
    rows: Sequence[dict[str, str]],
    *,
    auto_link_counts: dict[str, int] | None = None,
    min_auto_links: int = 600,
) -> dict[str, StratumGateResult]:
    """Summarize reviewed CSV rows per stratum using human_verdict (match/mismatch)."""
    grouped: dict[str, list[dict[str, str]]] = {}
    for row in rows:
        st = row.get("stratum") or "unknown"
        grouped.setdefault(st, []).append(row)

    results: dict[str, StratumGateResult] = {}
    for st, items in sorted(grouped.items()):
        verdicts = [
            (r.get("human_verdict") or r.get("model_a_verdict") or "").strip().lower()
            for r in items
        ]
        checked = sum(1 for v in verdicts if v in ("match", "mismatch"))
        errors = sum(1 for v in verdicts if v == "mismatch")
        total = (auto_link_counts or {}).get(st, checked)
        results[st] = evaluate_stratum_gate(
            st,
            total_auto_links=total,
            checked=checked,
            errors=errors,
            min_auto_links=min_auto_links,
        )
    return results
