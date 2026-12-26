"""Local FPL-ID-Map benchmark & stratified double-blind audit exporter for P2 (#2887).

FPL-ID-Map has no verified license file (REVIEW-epic-2883.md I5):
- Read ONLY locally as a read-only benchmark CSV.
- NEVER committed to Git and NEVER published into Iceberg / DuckDB identity tables.
- Discrepancies are returned for manual triage, never treated as automatic errors.
"""

from __future__ import annotations

import csv
import json
import random
from collections import defaultdict
from pathlib import Path
from typing import Any

from identity.audit import export_audit_csv
from identity.ids import SourceRefKey
from identity.player_models import PlayerProfileSummary
from identity.store import IdentityStore


def load_local_fpl_id_map(csv_path: Path) -> list[dict[str, str]]:
    """Read local FPL-ID-Map Master.csv read-only (handles UTF-8 BOM)."""
    with csv_path.open("r", encoding="utf-8-sig", newline="") as fh:
        return list(csv.DictReader(fh))


def evaluate_fpl_id_map_benchmark(
    store: IdentityStore,
    fpl_csv_path: Path,
    *,
    profiles: dict[SourceRefKey, PlayerProfileSummary] | None = None,
) -> dict[str, Any]:
    """Cross-check resolved plr_ clusters against local FPL-ID-Map (WhoScored <-> FBref).

    Also checks that 0 fotmob.opta_id values were conflated with whoscored.player_id.
    """
    fpl_rows = load_local_fpl_id_map(fpl_csv_path)
    ws_to_fb_fpl: dict[str, set[str]] = defaultdict(set)
    fb_to_ws_fpl: dict[str, set[str]] = defaultdict(set)
    fpl_name_by_ws: dict[str, str] = {}
    for r in fpl_rows:
        ws = (r.get("whoscored") or "").strip()
        fb = (r.get("fbref") or "").strip()
        if ws:
            fpl_name_by_ws[ws] = f"{r.get('first_name', '')} {r.get('second_name', '')}".strip()
        if ws and fb:
            ws_to_fb_fpl[ws].add(fb)
            fb_to_ws_fpl[fb].add(ws)

    # Pull all active player cluster members from IdentityStore
    rows = store.con.execute(
        """
        SELECT entity_id, source_system, source_id_type, source_id
        FROM source_ref_current
        WHERE entity_type = 'player'
        """
    ).fetchall()
    by_entity: dict[str, dict[str, set[str]]] = defaultdict(lambda: defaultdict(set))
    for eid, ss, sit, sid in rows:
        if str(sit) in ("player_id", "athlete_id"):
            by_entity[str(eid)][str(ss).lower()].add(str(sid))

    # Check WhoScored <-> FBref pairs inside resolved clusters
    checked_pairs = 0
    exact_agreements = 0
    disagreements: list[dict[str, Any]] = []
    # Also check recall: WS players present in both store & FPL whose FBref counterpart is also in store
    ws_in_store: dict[str, str] = {}
    fb_in_store: dict[str, str] = {}
    for eid, src_map in by_entity.items():
        for ws in src_map.get("whoscored", ()):
            ws_in_store[ws] = eid
        for fb in src_map.get("fbref", ()):
            fb_in_store[fb] = eid

    for eid, src_map in sorted(by_entity.items()):
        ws_ids = sorted(src_map.get("whoscored", ()))
        fb_ids = sorted(src_map.get("fbref", ()))
        if not ws_ids or not fb_ids:
            continue
        for ws in ws_ids:
            expected_fbs = ws_to_fb_fpl.get(ws)
            if not expected_fbs:
                continue
            for fb in fb_ids:
                checked_pairs += 1
                if fb in expected_fbs:
                    exact_agreements += 1
                else:
                    disagreements.append(
                        {
                            "entity_id": eid,
                            "whoscored_id": ws,
                            "resolved_fbref_id": fb,
                            "fpl_map_fbref_ids": sorted(expected_fbs),
                            "fpl_map_name": fpl_name_by_ws.get(ws, ""),
                        }
                    )

    # Check shared-presence recall on FPL-ID-Map WS<->FB pairs where both IDs exist in our slice
    recall_eligible = 0
    recall_linked = 0
    recall_missed: list[dict[str, Any]] = []
    for ws, fbs in sorted(ws_to_fb_fpl.items()):
        if ws not in ws_in_store:
            continue
        for fb in sorted(fbs):
            if fb not in fb_in_store:
                continue
            recall_eligible += 1
            if ws_in_store[ws] == fb_in_store[fb]:
                recall_linked += 1
            else:
                recall_missed.append(
                    {
                        "whoscored_id": ws,
                        "fbref_id": fb,
                        "ws_entity_id": ws_in_store[ws],
                        "fb_entity_id": fb_in_store[fb],
                        "fpl_map_name": fpl_name_by_ws.get(ws, ""),
                    }
                )

    # Verify 0 fotmob.opta_id keys were inserted as canonical player IDs
    opta_as_player_refs = int(
        store.con.execute(
            """
            SELECT COUNT(*)
            FROM source_ref_current
            WHERE entity_type = 'player'
              AND source_system = 'fotmob'
              AND source_id_type = 'opta_id'
            """
        ).fetchone()[0]
    )

    return {
        "license_status": "local_benchmark_only_missing_license_file",
        "published_to_lake": False,
        "opta_as_canonical_player_refs": opta_as_player_refs,
        "fpl_rows": len(fpl_rows),
        "fpl_ws_fb_pairs": sum(len(v) for v in ws_to_fb_fpl.values()),
        "checked_ws_fb_pairs": checked_pairs,
        "exact_agreements": exact_agreements,
        "agreement_rate": round(exact_agreements / checked_pairs, 4) if checked_pairs else None,
        "disagreements_count": len(disagreements),
        "disagreements": disagreements,
        "recall_eligible_ws_fb_pairs": recall_eligible,
        "recall_linked_ws_fb_pairs": recall_linked,
        "recall_rate": round(recall_linked / recall_eligible, 4) if recall_eligible else None,
        "recall_missed_sample": recall_missed[:30],
        "note": "FPL-ID-Map covers EPL (FPL/Opta/FBref/TM/Understat/WhoScored); NOT an exam for SofaScore/ESPN. Every disagreement must be manually triaged.",
    }


def export_player_audit_samples(
    store: IdentityStore,
    profiles: dict[SourceRefKey, PlayerProfileSummary],
    out_dir: Path,
    *,
    sample_per_gated_stratum: int = 600,
    owner_spot_check_per_stratum: int = 60,
    seed: int = 20261226,
) -> dict[str, Any]:
    """Export stratified pairwise AND cluster-precision audit CSVs with ZERO Reep hints."""
    out_dir.mkdir(parents=True, exist_ok=True)
    rng = random.Random(seed)

    def _profile_label(ss: str, sit: str, scp: str, sid: str) -> str:
        pr = profiles.get(SourceRefKey(ss, sit, scp, sid))
        if pr is None:
            return f"{sid}"
        dob_part = f"dob={pr.dob}" if pr.dob else (f"by={pr.birth_year}" if pr.birth_year else "dob=-")
        nat_part = f"nat={pr.nationality_code or '-'}"
        pos_part = f"pos={pr.position_group or '-'}"
        return f"{pr.canonical_name} | {dob_part} | {nat_part} | {pos_part}"

    # 1. Pairwise accepted player links (strictly NO Reep fields!)
    rows = store.con.execute(
        """
        SELECT candidate_pair_id, COALESCE(stratum, 'unknown') AS stratum,
               left_source_system, left_source_id_type, left_source_scope, left_source_id,
               right_source_system, right_source_id_type, right_source_scope, right_source_id,
               confidence_tier, raw_score, margin_vs_second, features_json
        FROM candidate_pair
        WHERE entity_type = 'player'
          AND decision_status = 'accepted'
        ORDER BY stratum, left_source_system, left_source_id, right_source_system, right_source_id
        """
    ).fetchall()

    grouped: dict[str, list[dict[str, str]]] = defaultdict(list)
    for r in rows:
        cp_id, stratum, ls, lt, lsc, lid, rs, rt, rsc, rid, tier, score, margin, feat_json = r
        feat = json.loads(feat_json) if feat_json else {}
        l_ref = f"{ls}:{lt}:{lsc}:{lid}"
        r_ref = f"{rs}:{rt}:{rsc}:{rid}"
        # Explicitly exclude reep_match from audit CSV to prevent leakage (I4)!
        evidence_str = (
            f"matches={feat.get('co_match_count')} name_sim={feat.get('avg_name_sim')} "
            f"shirt_hits={feat.get('shirt_exact_matches')} sub_hits={feat.get('sub_exact_matches')} "
            f"ev_hits={feat.get('event_exact_matches')} dob={feat.get('dob_relation')} "
            f"nat={feat.get('nat_rel', feat.get('nationality_relation'))} "
            f"sample_mch={feat.get('sample_match_id')}"
        )
        grouped[str(stratum)].append(
            {
                "candidate_pair_id": str(cp_id),
                "entity_type": "player",
                "stratum": str(stratum),
                "left_ref": l_ref,
                "right_ref": r_ref,
                "left_label": _profile_label(ls, lt, lsc, lid),
                "right_label": _profile_label(rs, rt, rsc, rid),
                "evidence_summary": evidence_str,
                "reep_disabled": "true",
                "model_a_verdict": "",
                "model_b_verdict": "",
                "human_verdict": "",
                "reviewer": "",
                "notes": "",
            }
        )

    exports: dict[str, Any] = {}
    owner_spot_rows: list[dict[str, str]] = []
    for stratum in sorted(grouped):
        items = grouped[stratum]
        total = len(items)
        gated = total >= sample_per_gated_stratum
        if gated:
            sample = rng.sample(items, sample_per_gated_stratum)
        else:
            sample = list(items)
        fname = f"audit_player_{stratum}.csv"
        export_audit_csv(sample, out_dir / fname)
        exports[f"player:{stratum}"] = {
            "total_auto_links": total,
            "sampled": len(sample),
            "file": fname,
            "gated": gated,
        }
        spot_n = min(owner_spot_check_per_stratum, len(sample))
        owner_spot_rows.extend(rng.sample(sample, spot_n))

    if owner_spot_rows:
        export_audit_csv(owner_spot_rows, out_dir / "owner_spot_check.csv")

    # 2. Multi-source cluster precision sample (check entire cluster at once — stricter than pairwise)
    c_rows = store.con.execute(
        """
        SELECT entity_id, source_system, source_id_type, source_scope, source_id
        FROM source_ref_current
        WHERE entity_type = 'player'
        ORDER BY entity_id, source_system, source_id
        """
    ).fetchall()
    by_eid: dict[str, list[tuple[str, str, str, str]]] = defaultdict(list)
    for eid, ss, sit, scp, sid in c_rows:
        by_eid[str(eid)].append((str(ss), str(sit), str(scp), str(sid)))

    multi_clusters: list[dict[str, str]] = []
    for eid, members in sorted(by_eid.items()):
        if len({m[0] for m in members}) < 2:
            continue
        desc = " || ".join(
            f"{ss}:{sid}=[{_profile_label(ss, sit, scp, sid)}]"
            for ss, sit, scp, sid in members
        )
        multi_clusters.append(
            {
                "entity_id": eid,
                "n_sources": str(len({m[0] for m in members})),
                "n_refs": str(len(members)),
                "members_no_reep": desc,
                "model_a_verdict": "",
                "model_b_verdict": "",
                "human_verdict": "",
                "notes": "",
            }
        )
    c_sample = (
        rng.sample(multi_clusters, min(sample_per_gated_stratum, len(multi_clusters)))
        if multi_clusters
        else []
    )
    if c_sample:
        c_path = out_dir / "audit_player_clusters.csv"
        with c_path.open("w", encoding="utf-8", newline="") as fh:
            writer = csv.DictWriter(fh, fieldnames=list(c_sample[0].keys()))
            writer.writeheader()
            writer.writerows(c_sample)
        exports["player_clusters"] = {
            "total_multi_source_clusters": len(multi_clusters),
            "sampled": len(c_sample),
            "file": "audit_player_clusters.csv",
            "gated": len(multi_clusters) >= sample_per_gated_stratum,
        }

    return exports
