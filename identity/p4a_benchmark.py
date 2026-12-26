"""Zero-Reep blind stratified audit exporter for P4a referees, managers, and venues (#2890).

Strict rules:
- Exports strictly from the `Reep OFF` DuckDB state.
- Strips ALL Reep fields/strings and verifies zero occurrences of `reep_match`, `reep_id`,
  or `reep_relation` in every emitted CSV.
- Writes blind Pass 2 copies under `blind_for_pass2/` without `model_a_verdict`,
  `human_verdict`, `reviewer`, or `notes`.
"""

from __future__ import annotations

import csv
import json
import random
from collections import defaultdict
from pathlib import Path
from typing import Any

from identity.audit import export_audit_csv
from identity.store import IdentityStore


def _write_blind_copy(src_csv: Path, dst_csv: Path) -> None:
    dst_csv.parent.mkdir(parents=True, exist_ok=True)
    with src_csv.open("r", encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        keep_cols = [
            c
            for c in (reader.fieldnames or [])
            if c not in ("model_a_verdict", "human_verdict", "reviewer", "notes")
        ]
        rows = list(reader)
    with dst_csv.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=keep_cols, extrasaction="ignore")
        writer.writeheader()
        for r in rows:
            writer.writerow({c: r.get(c, "") for c in keep_cols})


def _assert_zero_reep_leak(csv_path: Path) -> None:
    text = csv_path.read_text(encoding="utf-8").lower()
    for forbidden in ("reep_match", "reep_id", "reep_relation", "reep_release_id"):
        if forbidden in text:
            raise AssertionError(f"Reep leak detected ({forbidden!r}) in blind audit file {csv_path}")


def export_p4a_audit_samples(
    *,
    store_reep_off: IdentityStore,
    out_dir: Path,
    sample_per_gated_stratum: int = 600,
    owner_spot_check_per_stratum: int = 20,
    seed: int = 2890,
) -> dict[str, Any]:
    """Export blind stratified audit CSVs for referee, manager, venue, TM coach stints, and player-manager links."""
    out_dir.mkdir(parents=True, exist_ok=True)
    blind_dir = out_dir / "blind_for_pass2"
    blind_dir.mkdir(parents=True, exist_ok=True)
    rng = random.Random(seed)

    # Fetch accepted candidate_pairs for P4a entity types
    rows = store_reep_off.con.execute(
        """
        SELECT candidate_pair_id, entity_type, stratum,
               left_source_system, left_source_id_type, left_source_scope, left_source_id,
               right_source_system, right_source_id_type, right_source_scope, right_source_id,
               raw_score, calibrated_probability, margin_vs_second, confidence_tier, features_json
        FROM candidate_pair
        WHERE entity_type IN ('referee', 'manager', 'venue')
          AND decision_status = 'accepted'
        ORDER BY entity_type, stratum, candidate_pair_id
        """
    ).fetchall()

    # Group deduplicated audit rows by bucket name
    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    seen_dedup: set[tuple[str, str, str, str]] = set()

    for r in rows:
        cp_id = str(r[0])
        etype = str(r[1])
        stratum = str(r[2] or "lower_leagues")
        l_sys, l_type, l_scope, l_id = str(r[3]), str(r[4]), str(r[5]), str(r[6])
        r_sys, r_type, r_scope, r_id = str(r[7]), str(r[8]), str(r[9]), str(r[10])
        raw_score = r[11]
        conf_tier = str(r[14])
        features_raw = r[15]
        features: dict[str, Any] = {}
        if features_raw:
            try:
                features = json.loads(str(features_raw))
            except json.JSONDecodeError:
                features = {}

        # Remove any Reep keys defensively (Reep OFF run won't have them, guard anyway)
        for rk in ("reep_match", "reep_id", "reep_relation", "reep_release_id"):
            features.pop(rk, None)

        left_ref = f"{l_sys}:{l_type}:{l_scope}:{l_id}"
        right_ref = f"{r_sys}:{r_type}:{r_scope}:{r_id}"

        if features.get("link_kind") == "player_manager_person_role":
            bucket = "player_manager_links"
            left_label = str(features.get("manager_name") or l_id)
            right_label = str(features.get("player_name") or r_id)
            ev_summary = (
                f"dob={features.get('confirmed_dob')} "
                f"mgr_src={features.get('manager_dob_source')} "
                f"plr_src={features.get('player_dob_source')} "
                f"name_sim={features.get('name_sim')} "
                f"explicit={features.get('explicit_source_bridge')} "
                f"tier={conf_tier}"
            )
            dedup_key = (bucket, str(features.get("manager_entity_id")), str(features.get("player_entity_id")), "")
        elif l_sys == "transfermarkt" and etype == "manager":
            bucket = "tm_coach_stints"
            left_label = str(features.get("coach_name") or l_id)
            right_label = str(features.get("canon_manager_name") or r_id)
            ev_summary = (
                f"overlap_matches={features.get('overlap_matches')} "
                f"name_sim={features.get('name_sim')} "
                f"is_interim={features.get('is_interim')} "
                f"score={raw_score} tier={conf_tier}"
            )
            dedup_key = (bucket, l_id, r_id, left_label.lower())
        else:
            bucket = f"{etype}:{stratum}"
            left_label = str(features.get("left_name") or l_id)
            right_label = str(features.get("right_name") or r_id)
            # Deduplicate match-scoped pairs by (bucket, source pair, lower names)
            l_dedup = l_id if l_scope == "global" else f"{l_sys}:{left_label.lower()}"
            r_dedup = r_id if r_scope == "global" else f"{r_sys}:{right_label.lower()}"
            dedup_key = (bucket, l_dedup, r_dedup, "")
            parts = [f"name_sim={features.get('name_sim', raw_score)}", f"tier={conf_tier}"]
            if features.get("shared_matches") is not None:
                parts.append(f"shared_matches={features['shared_matches']}")
            if features.get("canonical_match_id"):
                parts.append(f"match={features['canonical_match_id']}")
            if features.get("dist_km") is not None:
                parts.append(f"dist_km={features['dist_km']}")
            if features.get("min_dist_km") is not None:
                parts.append(f"min_dist_km={features['min_dist_km']}")
            if features.get("country_match") is not None:
                parts.append(f"country_match={features['country_match']}")
            if features.get("is_neutral_venue"):
                parts.append("neutral=true")
            if features.get("link_mode"):
                parts.append(f"mode={features['link_mode']}")
            ev_summary = " ".join(parts)

        if dedup_key in seen_dedup:
            continue
        seen_dedup.add(dedup_key)

        grouped[bucket].append(
            {
                "audit_id": cp_id,
                "stratum": bucket,
                "entity_type": etype,
                "left_ref": left_ref,
                "right_ref": right_ref,
                "left_label": left_label,
                "right_label": right_label,
                "evidence_summary": ev_summary,
                "reep_disabled": "true",
                "model_a_verdict": "",
                "model_b_verdict": "",
                "human_verdict": "",
                "reviewer": "",
                "notes": "",
            }
        )

    manifest: dict[str, Any] = {
        "reep_disabled": True,
        "seed": seed,
        "files": {},
        "total_population_by_bucket": {},
        "sampled_by_bucket": {},
    }
    spot_rows: list[dict[str, Any]] = []

    for bucket in sorted(grouped):
        items = grouped[bucket]
        total_n = len(items)
        manifest["total_population_by_bucket"][bucket] = total_n
        if total_n > sample_per_gated_stratum:
            sampled = rng.sample(items, sample_per_gated_stratum)
        else:
            sampled = list(items)
        sampled.sort(key=lambda x: x["audit_id"])
        manifest["sampled_by_bucket"][bucket] = len(sampled)

        safe_name = bucket.replace(":", "__") + ".csv"
        out_csv = out_dir / safe_name
        export_audit_csv(sampled, out_csv)
        _assert_zero_reep_leak(out_csv)

        blind_csv = blind_dir / safe_name
        _write_blind_copy(out_csv, blind_csv)
        _assert_zero_reep_leak(blind_csv)

        manifest["files"][bucket] = str(out_csv)
        spot_n = min(owner_spot_check_per_stratum, len(sampled))
        if spot_n > 0:
            spot_rows.extend(rng.sample(sampled, spot_n))

    spot_csv = out_dir / "owner_spot_check.csv"
    export_audit_csv(spot_rows, spot_csv)
    _assert_zero_reep_leak(spot_csv)
    manifest["owner_spot_check_csv"] = str(spot_csv)
    manifest["owner_spot_check_rows"] = len(spot_rows)

    (out_dir / "export_manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return manifest
