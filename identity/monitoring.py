"""Daily monitoring metrics & Reep drift reporting for iceberg.identity.* (P4b #2888)."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from identity.backbone_stability import measure_id_stability
from identity.contracts import load_policy
from identity.store import IdentityStore, verify_backbone_invariants
from scrapers.base.atomic_state import atomic_write_json


def _compute_reep_discrepancy(
    store: IdentityStore,
    *,
    reep_release_id: str | None = None,
) -> dict[str, Any]:
    reep_rows = int(store.con.execute("SELECT COUNT(*) FROM ref_reep_bridge").fetchone()[0])
    if reep_rows == 0:
        return {
            "release_id": None,
            "reep_rows_loaded": 0,
            "reep_comparable_pairs": 0,
            "agreed_same_entity": 0,
            "discrepant_different_entity": 0,
            "discrepancy_rate": 0.0,
        }

    target_release = reep_release_id or str(
        store.con.execute("SELECT MAX(release_id) FROM ref_reep_bridge").fetchone()[0]
    )
    release_rows = int(
        store.con.execute(
            "SELECT COUNT(*) FROM ref_reep_bridge WHERE release_id = ?",
            [target_release],
        ).fetchone()[0]
    )

    # Map latest Reep bridge release onto active global source_ref_current keys.
    pair_row = store.con.execute(
        """
        WITH mapped AS (
            SELECT
                b.reep_id,
                b.entity_type AS reep_type,
                s.source_system,
                s.source_id_type,
                s.source_scope,
                s.source_id,
                s.entity_id,
                s.entity_type
            FROM ref_reep_bridge AS b
            INNER JOIN source_ref_current AS s
                ON LOWER(s.source_system) = LOWER(b.provider)
               AND s.source_scope = 'global'
               AND s.source_id = b.external_id
               AND s.entity_type = (
                   CASE LOWER(b.entity_type)
                       WHEN 'coach' THEN 'manager'
                       WHEN 'manager' THEN 'manager'
                       WHEN 'stadium' THEN 'venue'
                       ELSE LOWER(b.entity_type)
                   END
               )
            WHERE b.release_id = ?
        ),
        pairs AS (
            SELECT
                a.reep_id,
                a.entity_id AS entity_a,
                b.entity_id AS entity_b
            FROM mapped AS a
            INNER JOIN mapped AS b
                ON a.reep_id = b.reep_id
               AND a.entity_type = b.entity_type
               AND (
                   a.source_system, a.source_id_type, a.source_scope, a.source_id
               ) < (
                   b.source_system, b.source_id_type, b.source_scope, b.source_id
               )
        )
        SELECT
            COUNT(*) AS total_pairs,
            SUM(CASE WHEN entity_a = entity_b THEN 1 ELSE 0 END) AS agreed,
            SUM(CASE WHEN entity_a <> entity_b THEN 1 ELSE 0 END) AS discrepant
        FROM pairs
        """,
        [target_release],
    ).fetchone()
    total_pairs = int(pair_row[0] or 0)
    agreed = int(pair_row[1] or 0)
    discrepant = int(pair_row[2] or 0)
    return {
        "release_id": target_release,
        "reep_rows_loaded": release_rows,
        "reep_comparable_pairs": total_pairs,
        "agreed_same_entity": agreed,
        "discrepant_different_entity": discrepant,
        "discrepancy_rate": round((discrepant / total_pairs), 6) if total_pairs > 0 else 0.0,
    }


def compute_monitoring_report(
    store: IdentityStore,
    *,
    run_id: str,
    policy: dict[str, Any] | None = None,
    pre_existing_active_entities: int | None = None,
    prev_stability_snapshot: Path | None = None,
) -> dict[str, Any]:
    """Compute lifecycle, review-queue growth, source health, Reep drift, and stability metrics."""
    cfg = policy if policy is not None else load_policy()
    thresholds = cfg.get("thresholds", {})
    cb_limit = float(thresholds.get("circuit_breaker_max_existing_merge_share", 0.005))
    review_alert_limit = int(thresholds.get("review_queue_daily_alert_limit", 250))
    stability_target = float(thresholds.get("weekly_id_stability_target", 0.9999))

    active_entities = int(
        store.con.execute(
            "SELECT COUNT(*) FROM entity WHERE status IN ('active', 'provisional')"
        ).fetchone()[0]
    )
    denom = pre_existing_active_entities if pre_existing_active_entities is not None else active_entities

    sys_merges = int(
        store.con.execute(
            "SELECT COUNT(*) FROM decision_log WHERE run_id = ? AND action = 'merge' AND actor = 'system'",
            [run_id],
        ).fetchone()[0]
    )
    human_merges = int(
        store.con.execute(
            "SELECT COUNT(*) FROM decision_log WHERE run_id = ? AND action = 'merge' AND actor <> 'system'",
            [run_id],
        ).fetchone()[0]
    )
    splits_in_run = int(
        store.con.execute(
            "SELECT COUNT(*) FROM decision_log WHERE run_id = ? AND action = 'split'",
            [run_id],
        ).fetchone()[0]
    )
    overrides_in_run = int(
        store.con.execute(
            "SELECT COUNT(*) FROM decision_log WHERE run_id = ? AND action = 'override'",
            [run_id],
        ).fetchone()[0]
    )
    merge_share = (sys_merges / denom) if denom > 0 else 0.0

    # Review queue metrics
    open_total = int(
        store.con.execute("SELECT COUNT(*) FROM review_item WHERE status = 'open'").fetchone()[0]
    )
    new_in_run = int(
        store.con.execute("SELECT COUNT(*) FROM review_item WHERE run_id = ?", [run_id]).fetchone()[0]
    )
    resolved_in_run = int(
        store.con.execute(
            """
            SELECT COUNT(*) FROM decision_log
            WHERE run_id = ? AND action = 'override' AND reason_code LIKE 'review_%'
            """,
            [run_id],
        ).fetchone()[0]
    )
    by_queue_rows = store.con.execute(
        """
        SELECT queue, status, COUNT(*)
        FROM review_item
        GROUP BY 1, 2
        ORDER BY 1, 2
        """
    ).fetchall()
    by_queue: dict[str, dict[str, int]] = {}
    for q, st, cnt in by_queue_rows:
        by_queue.setdefault(str(q), {})[str(st)] = int(cnt)

    # Source health: stale & unresolved shares per source_system
    src_rows = store.con.execute(
        """
        WITH latest AS (
            SELECT
                a.source_system,
                a.source_id_type,
                a.source_scope,
                a.source_id,
                a.entity_type,
                a.status,
                a.confidence_tier,
                COALESCE(rd.current_entity_id, a.entity_id) AS live_entity_id,
                ROW_NUMBER() OVER (
                    PARTITION BY a.source_system, a.source_id_type, a.source_scope, a.source_id
                    ORDER BY a.asserted_at DESC, a.assertion_id DESC
                ) AS rn
            FROM source_ref_assertion AS a
            LEFT JOIN redirect AS rd
                ON rd.old_entity_id = a.entity_id
        ),
        cur AS (
            SELECT * FROM latest WHERE rn = 1
        ),
        ent_src_cnt AS (
            SELECT live_entity_id, COUNT(DISTINCT source_system) AS src_cnt
            FROM cur
            WHERE status = 'active'
            GROUP BY 1
        )
        SELECT
            c.source_system,
            COUNT(*) AS total_latest,
            SUM(CASE WHEN c.status = 'active' THEN 1 ELSE 0 END) AS active_refs,
            SUM(CASE WHEN c.status = 'stale' THEN 1 ELSE 0 END) AS stale_refs,
            SUM(CASE WHEN c.status = 'active' AND e.src_cnt >= 2 THEN 1 ELSE 0 END) AS multi_source_refs,
            SUM(CASE WHEN c.status = 'active' AND COALESCE(e.src_cnt, 1) = 1 THEN 1 ELSE 0 END) AS standalone_refs,
            SUM(CASE WHEN c.status = 'active' AND c.confidence_tier = 'D' THEN 1 ELSE 0 END) AS tier_d_refs
        FROM cur AS c
        LEFT JOIN ent_src_cnt AS e
            ON e.live_entity_id = c.live_entity_id
        GROUP BY 1
        ORDER BY 1
        """
    ).fetchall()

    source_health: dict[str, dict[str, Any]] = {}
    for src, total, active, stale, multi, standalone, tier_d in src_rows:
        total_i = int(total or 0)
        active_i = int(active or 0)
        stale_i = int(stale or 0)
        standalone_i = int(standalone or 0)
        source_health[str(src)] = {
            "total_latest_refs": total_i,
            "active_refs": active_i,
            "stale_refs": stale_i,
            "stale_share": round(stale_i / total_i, 6) if total_i > 0 else 0.0,
            "multi_source_linked_refs": int(multi or 0),
            "standalone_unresolved_refs": standalone_i,
            "unresolved_share": round(standalone_i / active_i, 6) if active_i > 0 else 0.0,
            "tier_d_refs": int(tier_d or 0),
        }

    stability: dict[str, Any] | None = None
    if prev_stability_snapshot is not None and prev_stability_snapshot.is_file():
        stability = measure_id_stability(
            prev_stability_snapshot,
            store,
            target_stability=stability_target,
            label=f"run_{run_id}",
        )

    return {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "run_id": run_id,
        "lifecycle": {
            "system_merges_in_run": sys_merges,
            "human_merges_in_run": human_merges,
            "splits_in_run": splits_in_run,
            "overrides_in_run": overrides_in_run,
            "active_entities_total": active_entities,
            "pre_existing_active_entities": denom,
            "existing_merge_share": round(merge_share, 8),
            "circuit_breaker_limit": cb_limit,
            "circuit_breaker_ok": (denom == 0 or merge_share <= cb_limit),
        },
        "review_queue": {
            "open_total": open_total,
            "new_in_run": new_in_run,
            "resolved_in_run": resolved_in_run,
            "daily_alert_limit": review_alert_limit,
            "growth_alert_triggered": new_in_run > review_alert_limit,
            "by_queue": by_queue,
        },
        "source_health": source_health,
        "reep_discrepancy": _compute_reep_discrepancy(store),
        "id_stability": stability,
        "invariants": verify_backbone_invariants(store),
    }


def save_monitoring_report(report: dict[str, Any], path: Path) -> None:
    atomic_write_json(path, report)
