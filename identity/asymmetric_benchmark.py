"""Local FPL-ID-Map benchmark & zero-Reep stratified double-blind audit exporter for P3 (#2886).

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
from typing import Any, Mapping

from identity.audit import export_audit_csv
from identity.ids import SourceRefKey
from identity.player_benchmark import load_local_fpl_id_map
from identity.store import IdentityStore
from identity.tm_players import CanonicalPlayerClusterInput, TMPlayerInput


def evaluate_tm_fpl_id_map_benchmark(
    store: IdentityStore,
    fpl_csv_path: Path,
) -> dict[str, Any]:
    """Cross-check resolved Transfermarkt <-> WhoScored and Transfermarkt <-> FBref links
    against local read-only FPL-ID-Map/Master.csv.
    """
    fpl_rows = load_local_fpl_id_map(fpl_csv_path)
    tm_to_ws_fpl: dict[str, set[str]] = defaultdict(set)
    tm_to_fb_fpl: dict[str, set[str]] = defaultdict(set)
    fpl_name_by_tm: dict[str, str] = {}
    for r in fpl_rows:
        tm = (r.get("transfermarkt") or "").strip()
        ws = (r.get("whoscored") or "").strip()
        fb = (r.get("fbref") or "").strip()
        if tm:
            fpl_name_by_tm[tm] = f"{r.get('first_name', '')} {r.get('second_name', '')}".strip()
        if tm and ws:
            tm_to_ws_fpl[tm].add(ws)
        if tm and fb:
            tm_to_fb_fpl[tm].add(fb)

    rows = store.con.execute(
        """
        SELECT entity_id, source_system, source_id_type, source_id
        FROM source_ref_current
        WHERE entity_type = 'player'
        """
    ).fetchall()
    by_entity: dict[str, dict[str, set[str]]] = defaultdict(lambda: defaultdict(set))
    tm_in_store: dict[str, str] = {}
    ws_in_store: dict[str, str] = {}
    fb_in_store: dict[str, str] = {}
    for eid, ss, sit, sid in rows:
        ss_l = str(ss).lower()
        sid_s = str(sid)
        if str(sit) in ("player_id", "athlete_id"):
            by_entity[str(eid)][ss_l].add(sid_s)
            if ss_l == "transfermarkt":
                tm_in_store[sid_s] = str(eid)
            elif ss_l == "whoscored":
                ws_in_store[sid_s] = str(eid)
            elif ss_l == "fbref":
                fb_in_store[sid_s] = str(eid)

    def _check_pair_type(
        partner_src: str,
        expected_map: dict[str, set[str]],
        partner_in_store: dict[str, str],
    ) -> dict[str, Any]:
        checked = 0
        agreed = 0
        disagreements: list[dict[str, Any]] = []
        for eid, src_map in sorted(by_entity.items()):
            tm_ids = sorted(src_map.get("transfermarkt", ()))
            p_ids = sorted(src_map.get(partner_src, ()))
            if not tm_ids or not p_ids:
                continue
            for tm in tm_ids:
                expected = expected_map.get(tm)
                if not expected:
                    continue
                for pid in p_ids:
                    checked += 1
                    if pid in expected:
                        agreed += 1
                    else:
                        disagreements.append(
                            {
                                "entity_id": eid,
                                "transfermarkt_id": tm,
                                f"resolved_{partner_src}_id": pid,
                                f"fpl_map_{partner_src}_ids": sorted(expected),
                                "fpl_map_name": fpl_name_by_tm.get(tm, ""),
                            }
                        )
        recall_eligible = 0
        recall_linked = 0
        recall_missed: list[dict[str, Any]] = []
        for tm, expected in sorted(expected_map.items()):
            if tm not in tm_in_store:
                continue
            for pid in sorted(expected):
                if pid not in partner_in_store:
                    continue
                recall_eligible += 1
                if tm_in_store[tm] == partner_in_store[pid]:
                    recall_linked += 1
                else:
                    recall_missed.append(
                        {
                            "transfermarkt_id": tm,
                            f"{partner_src}_id": pid,
                            "fpl_map_name": fpl_name_by_tm.get(tm, ""),
                        }
                    )
        return {
            "checked_pairs": checked,
            "exact_agreements": agreed,
            "agreement_rate": round(agreed / checked, 4) if checked else None,
            "disagreements_count": len(disagreements),
            "disagreements": disagreements,
            "recall_eligible": recall_eligible,
            "recall_linked": recall_linked,
            "recall_rate": round(recall_linked / recall_eligible, 4) if recall_eligible else None,
            "recall_missed_sample": recall_missed[:30],
        }

    opta_as_player_refs = int(
        store.con.execute(
            """
            SELECT COUNT(*) FROM source_ref_current
            WHERE entity_type = 'player' AND source_system = 'fotmob' AND source_id_type = 'opta_id'
            """
        ).fetchone()[0]
    )

    return {
        "license_status": "local_benchmark_only_missing_license_file",
        "published_to_lake": False,
        "opta_as_canonical_player_refs": opta_as_player_refs,
        "fpl_rows": len(fpl_rows),
        "tm_ws": _check_pair_type("whoscored", tm_to_ws_fpl, ws_in_store),
        "tm_fb": _check_pair_type("fbref", tm_to_fb_fpl, fb_in_store),
        "note": "FPL-ID-Map covers EPL (FPL/Opta/FBref/TM/Understat/WhoScored); NOT an exam for SofaScore/ESPN/ClubElo. Discrepancies require manual triage.",
    }


def _write_blind_copy(src_csv: Path, dst_csv: Path) -> None:
    """Strip model_a_verdict, human_verdict, reviewer, notes for independent Pass 2 review."""
    dst_csv.parent.mkdir(parents=True, exist_ok=True)
    with src_csv.open("r", encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        keep_cols = [c for c in (reader.fieldnames or []) if c not in ("model_a_verdict", "human_verdict", "reviewer", "notes")]
        rows = list(reader)
    with dst_csv.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=keep_cols, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def export_p3_audit_samples(
    *,
    clubelo_store: IdentityStore,
    tm_store_reep_off: IdentityStore,
    tm_players_by_ref: Mapping[SourceRefKey, TMPlayerInput],
    canon_clusters_by_eid: Mapping[str, CanonicalPlayerClusterInput],
    out_dir: Path,
    sample_per_gated_stratum: int = 600,
    owner_spot_check_per_stratum: int = 25,
    seed: int = 20261226,
) -> dict[str, Any]:
    """Export stratified zero-Reep audit CSVs (+ stripped blind copies for Pass 2)."""
    out_dir.mkdir(parents=True, exist_ok=True)
    blind_dir = out_dir / "blind_for_pass2"
    blind_dir.mkdir(parents=True, exist_ok=True)
    rng = random.Random(seed)
    exports: dict[str, Any] = {}
    owner_spot_rows: list[dict[str, str]] = []

    # 1. ClubElo accepted club links
    ce_club_rows = clubelo_store.con.execute(
        """
        SELECT cp.candidate_pair_id, COALESCE(cp.stratum, 'lower_leagues'),
               cp.left_source_system, cp.left_source_id_type, cp.left_source_scope, cp.left_source_id,
               cp.right_source_system, cp.right_source_id_type, cp.right_source_scope, cp.right_source_id,
               cp.raw_score, cp.margin_vs_second, cp.features_json,
               r.entity_id, e.canonical_name
        FROM candidate_pair cp
        JOIN source_ref_current r
          ON r.source_system = cp.left_source_system
         AND r.source_id_type = cp.left_source_id_type
         AND r.source_scope = cp.left_source_scope
         AND r.source_id = cp.left_source_id
        JOIN entity e ON e.entity_id = r.entity_id
        WHERE cp.left_source_system = 'clubelo'
          AND cp.entity_type = 'team'
          AND cp.decision_status = 'accepted'
        ORDER BY cp.left_source_id
        """
    ).fetchall()
    ce_club_items = []
    for r in ce_club_rows:
        feat = json.loads(r[12]) if r[12] else {}
        ce_club_items.append(
            {
                "audit_id": str(r[0]),
                "stratum": "clubelo_clubs",
                "entity_type": "team",
                "left_ref": f"{r[2]}:{r[3]}:{r[4]}:{r[5]}",
                "right_ref": f"{r[6]}:{r[7]}:{r[8]}:{r[9]}",
                "left_label": f"club_key={feat.get('club_key')} | tilde={feat.get('is_tilde_quarantined')}",
                "right_label": f"{r[14]} ({r[13]})",
                "evidence_summary": f"sigs={feat.get('match_signatures')} direct={feat.get('direct_count')} neutral_swapped={feat.get('neutral_swapped_count')} margin={r[11]}",
                "reep_disabled": "true",
                "model_a_verdict": "",
                "model_b_verdict": "",
                "human_verdict": "",
                "reviewer": "",
                "notes": "",
            }
        )
    if ce_club_items:
        gated = len(ce_club_items) >= sample_per_gated_stratum
        sample = rng.sample(ce_club_items, sample_per_gated_stratum) if gated else list(ce_club_items)
        p = out_dir / "audit_clubelo_clubs.csv"
        export_audit_csv(sample, p)
        _write_blind_copy(p, blind_dir / p.name)
        exports["clubelo:clubs"] = {"total_auto_links": len(ce_club_items), "sampled": len(sample), "file": p.name, "gated": gated}
        owner_spot_rows.extend(rng.sample(sample, min(owner_spot_check_per_stratum, len(sample))))

    # 2. ClubElo accepted match links
    ce_match_rows = clubelo_store.con.execute(
        """
        SELECT cp.candidate_pair_id, COALESCE(cp.stratum, 'lower_leagues'),
               cp.left_source_system, cp.left_source_id_type, cp.left_source_scope, cp.left_source_id,
               cp.right_source_system, cp.right_source_id_type, cp.right_source_scope, cp.right_source_id,
               cp.features_json
        FROM candidate_pair cp
        WHERE cp.left_source_system = 'clubelo'
          AND cp.entity_type = 'match'
          AND cp.decision_status = 'accepted'
        ORDER BY cp.left_source_id
        """
    ).fetchall()
    ce_match_items = []
    for r in ce_match_rows:
        feat = json.loads(r[10]) if r[10] else {}
        ce_match_items.append(
            {
                "audit_id": str(r[0]),
                "stratum": "clubelo_matches",
                "entity_type": "match",
                "left_ref": f"{r[2]}:{r[3]}:{r[4]}:{r[5]}",
                "right_ref": f"{r[6]}:{r[7]}:{r[8]}:{r[9]}",
                "left_label": f"origin={feat.get('origin_table')} | score={feat.get('score')}",
                "right_label": f"h={feat.get('home_team_entity_id')} a={feat.get('away_team_entity_id')}",
                "evidence_summary": f"date_diff={feat.get('date_diff_days')} score={feat.get('score')} neutral_swapped={feat.get('neutral_swapped')}",
                "reep_disabled": "true",
                "model_a_verdict": "",
                "model_b_verdict": "",
                "human_verdict": "",
                "reviewer": "",
                "notes": "",
            }
        )
    if ce_match_items:
        gated = len(ce_match_items) >= sample_per_gated_stratum
        sample = rng.sample(ce_match_items, sample_per_gated_stratum) if gated else list(ce_match_items)
        p = out_dir / "audit_clubelo_matches.csv"
        export_audit_csv(sample, p)
        _write_blind_copy(p, blind_dir / p.name)
        exports["clubelo:matches"] = {"total_auto_links": len(ce_match_items), "sampled": len(sample), "file": p.name, "gated": gated}
        owner_spot_rows.extend(rng.sample(sample, min(owner_spot_check_per_stratum, len(sample))))

    # 3. Transfermarkt accepted player links (strictly from Reep OFF store, ZERO Reep hints!)
    tm_rows = tm_store_reep_off.con.execute(
        """
        SELECT cp.candidate_pair_id, COALESCE(cp.stratum, 'lower_leagues'),
               cp.left_source_system, cp.left_source_id_type, cp.left_source_scope, cp.left_source_id,
               cp.right_source_system, cp.right_source_id_type, cp.right_source_scope, cp.right_source_id,
               cp.confidence_tier, cp.raw_score, cp.calibrated_probability, cp.margin_vs_second,
               cp.features_json, r.entity_id
        FROM candidate_pair cp
        JOIN source_ref_current r
          ON r.source_system = cp.left_source_system
         AND r.source_id_type = cp.left_source_id_type
         AND r.source_scope = cp.left_source_scope
         AND r.source_id = cp.left_source_id
        WHERE cp.left_source_system = 'transfermarkt'
          AND cp.entity_type = 'player'
          AND cp.decision_status = 'accepted'
        ORDER BY cp.stratum, cp.left_source_id
        """
    ).fetchall()

    grouped_tm: dict[str, list[dict[str, str]]] = defaultdict(list)
    splink_tail_items: list[dict[str, str]] = []
    loan_items: list[dict[str, str]] = []
    for r in tm_rows:
        feat = json.loads(r[14]) if r[14] else {}
        tm_rk = SourceRefKey(str(r[2]), str(r[3]), str(r[4]), str(r[5]))
        tm = tm_players_by_ref.get(tm_rk)
        cl = canon_clusters_by_eid.get(str(r[15]))
        left_lbl = (
            f"{tm.player_name} | dob={tm.dob_iso or '-'} | nat={tm.nat_code or '-'} | pos={tm.pos_group or '-'} | h={tm.height_cm or '-'}"
            if tm
            else str(r[5])
        )
        right_lbl = (
            f"{cl.canonical_name} | dob={cl.primary_dob or '-'} | nat={cl.primary_nat or '-'} | pos={cl.primary_pos or '-'} | h={cl.median_height_cm or '-'}"
            if cl
            else str(r[9])
        )
        # Explicitly exclude any reep_* field to prevent audit leakage (I4)!
        ev_str = (
            f"stage={feat.get('stage')} tier={r[10]} name_sim={feat.get('name_sim')} "
            f"dob={feat.get('dob_relation')} nat={feat.get('nat_rel')} pos={feat.get('pos_rel')} "
            f"h_diff={feat.get('height_diff_cm')} club_ov={feat.get('has_direct_team_overlap')} "
            f"parent_ov={feat.get('has_parent_club_overlap')} loan_ov={feat.get('has_loan_overlap')} "
            f"shirt={feat.get('shirt_hit')} prob={r[12]} margin={r[13]}"
        )
        row_dict = {
            "audit_id": str(r[0]),
            "stratum": str(r[1]),
            "entity_type": "player",
            "left_ref": f"{r[2]}:{r[3]}:{r[4]}:{r[5]}",
            "right_ref": f"{r[6]}:{r[7]}:{r[8]}:{r[9]}",
            "left_label": left_lbl,
            "right_label": right_lbl,
            "evidence_summary": ev_str,
            "reep_disabled": "true",
            "model_a_verdict": "",
            "model_b_verdict": "",
            "human_verdict": "",
            "reviewer": "",
            "notes": "",
        }
        grouped_tm[str(r[1])].append(row_dict)
        if feat.get("stage") == "splink_tail":
            tail_copy = dict(row_dict)
            tail_copy["stratum"] = "tm_splink_tail"
            splink_tail_items.append(tail_copy)
        if feat.get("has_loan_overlap"):
            loan_copy = dict(row_dict)
            loan_copy["stratum"] = "tm_loans"
            loan_items.append(loan_copy)

    for stratum in sorted(grouped_tm):
        items = grouped_tm[stratum]
        gated = len(items) >= sample_per_gated_stratum
        sample = rng.sample(items, sample_per_gated_stratum) if gated else list(items)
        p = out_dir / f"audit_tm_player_{stratum}.csv"
        export_audit_csv(sample, p)
        _write_blind_copy(p, blind_dir / p.name)
        exports[f"tm_player:{stratum}"] = {"total_auto_links": len(items), "sampled": len(sample), "file": p.name, "gated": gated}
        owner_spot_rows.extend(rng.sample(sample, min(owner_spot_check_per_stratum, len(sample))))

    if splink_tail_items:
        gated = len(splink_tail_items) >= sample_per_gated_stratum
        sample = rng.sample(splink_tail_items, sample_per_gated_stratum) if gated else list(splink_tail_items)
        p = out_dir / "audit_tm_player_splink_tail.csv"
        export_audit_csv(sample, p)
        _write_blind_copy(p, blind_dir / p.name)
        exports["tm_player:splink_tail"] = {"total_auto_links": len(splink_tail_items), "sampled": len(sample), "file": p.name, "gated": gated}

    if loan_items:
        gated = len(loan_items) >= sample_per_gated_stratum
        sample = rng.sample(loan_items, min(200, len(loan_items)))
        p = out_dir / "audit_tm_player_loans_transfers.csv"
        export_audit_csv(sample, p)
        _write_blind_copy(p, blind_dir / p.name)
        exports["tm_player:loans"] = {"total_auto_links": len(loan_items), "sampled": len(sample), "file": p.name, "gated": False}

    if owner_spot_rows:
        export_audit_csv(owner_spot_rows[:100], out_dir / "owner_spot_check.csv")

    return exports
