"""Bounded DuckDB P0 prototype for hierarchical entity resolution (#2884).

Supports:
- Reading a local Parquet input slice directory (both CI golden fixtures and real Silver exports)
- Resource-bounded DuckDB execution (memory_limit, threads, spill directory)
- Deterministic tiebreak sorting by (source_system, source_id_type, source_scope, source_id)
- Match linking (date +-1 day + normalized team pair + regular-time score)
- Within-match 1-to-1 lineup matching via scipy.optimize.linear_sum_assignment + cannot-link
- Reep v1 evidence toggle (ON/OFF) for anti-leakage ablation
- Optional local FPL-ID-Map CSV cross-check (never published to Iceberg)
- Idempotent 2nd-run replay verification against persisted IdentityStore (diff == 0)
"""

from __future__ import annotations

import csv
import json
from collections import defaultdict
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import duckdb
import numpy as np
from rapidfuzz import fuzz
from scipy.optimize import linear_sum_assignment

from identity.contracts import classify_stratum, normalize_name
from identity.ids import EntityType, SourceRefKey
from identity.store import IdentityStore, SourceRefRecord, compute_store_fingerprint
from scrapers.base.atomic_state import atomic_write_text


def _parse_date(val: Any) -> date | None:
    if val is None:
        return None
    if isinstance(val, date):
        return val
    s = str(val).strip()
    if len(s) >= 10:
        try:
            return date.fromisoformat(s[:10])
        except ValueError:
            return None
    return None


def _score_match_pair(left: dict[str, Any], right: dict[str, Any]) -> tuple[float, str | None]:
    """Return (score, veto_code) comparing two match records across different sources."""
    lg = (left.get("gender") or "male").lower()
    rg = (right.get("gender") or "male").lower()
    if lg in ("male", "female") and rg in ("male", "female") and lg != rg:
        return 0.0, "gender_age_group_isolation"
    la = (left.get("age_group") or "senior").lower()
    ra = (right.get("age_group") or "senior").lower()
    if la != ra and "unknown" not in (la, ra):
        return 0.0, "gender_age_group_isolation"

    ld = _parse_date(left.get("match_date"))
    rd = _parse_date(right.get("match_date"))
    if ld is None or rd is None:
        return 0.0, None
    day_diff = abs((ld - rd).days)
    if day_diff > 1:
        return 0.0, None

    lh = normalize_name(left.get("home_team_name"), kind="club")
    la_t = normalize_name(left.get("away_team_name"), kind="club")
    rh = normalize_name(right.get("home_team_name"), kind="club")
    ra_t = normalize_name(right.get("away_team_name"), kind="club")

    direct = (fuzz.token_set_ratio(lh, rh) + fuzz.token_set_ratio(la_t, ra_t)) / 200.0
    swapped = (fuzz.token_set_ratio(lh, ra_t) + fuzz.token_set_ratio(la_t, rh)) / 200.0
    # Allow swapped only if explicitly neutral venue
    neutral = bool(left.get("is_neutral_venue") or right.get("is_neutral_venue"))
    team_sim = max(direct, swapped) if neutral else direct

    score_match = 0.0
    l_hs, l_as = left.get("home_score"), left.get("away_score")
    r_hs, r_as = right.get("home_score"), right.get("away_score")
    if l_hs is not None and l_as is not None and r_hs is not None and r_as is not None:
        if (l_hs, l_as) == (r_hs, r_as) or (neutral and (l_hs, l_as) == (r_as, r_hs)):
            score_match = 0.15
        else:
            return 0.0, "score_mismatch"

    date_bonus = 0.10 if day_diff == 0 else 0.03
    total = min(1.0, 0.75 * team_sim + score_match + date_bonus)
    return total, None


def _match_lineups_hungarian(
    anchor_slots: list[dict[str, Any]],
    other_slots: list[dict[str, Any]],
    *,
    min_score: float = 0.68,
) -> list[dict[str, Any]]:
    """1-to-1 rectangular Hungarian assignment within a single canonical match."""
    if not anchor_slots or not other_slots:
        return []
    # Run Hungarian assignment per side (home/away) when both sources supply side.
    a_sides = {str(r.get("side") or "").strip().lower() for r in anchor_slots} - {""}
    o_sides = {str(r.get("side") or "").strip().lower() for r in other_slots} - {""}
    if a_sides and o_sides and (a_sides & o_sides):
        results: list[dict[str, Any]] = []
        for side in sorted(a_sides & o_sides):
            a_sub = [r for r in anchor_slots if str(r.get("side") or "").strip().lower() == side]
            o_sub = [r for r in other_slots if str(r.get("side") or "").strip().lower() == side]
            results.extend(_match_lineups_hungarian_flat(a_sub, o_sub, min_score=min_score))
        # Also attempt matching leftover slots with missing side metadata rather than dropping them silently.
        a_no_side = [r for r in anchor_slots if not str(r.get("side") or "").strip()]
        o_no_side = [r for r in other_slots if not str(r.get("side") or "").strip()]
        if a_no_side or o_no_side:
            matched_l = {(r["left"]["source_system"], str(r["left"]["player_id"])) for r in results}
            matched_r = {(r["right"]["source_system"], str(r["right"]["player_id"])) for r in results}
            a_rem = [r for r in anchor_slots if (r["source_system"], str(r["player_id"])) not in matched_l]
            o_rem = [r for r in other_slots if (r["source_system"], str(r["player_id"])) not in matched_r]
            if a_rem and o_rem:
                results.extend(_match_lineups_hungarian_flat(a_rem, o_rem, min_score=min_score))
        return results
    return _match_lineups_hungarian_flat(anchor_slots, other_slots, min_score=min_score)


def _match_lineups_hungarian_flat(
    anchor_slots: list[dict[str, Any]],
    other_slots: list[dict[str, Any]],
    *,
    min_score: float = 0.68,
) -> list[dict[str, Any]]:
    """Flat 1-to-1 rectangular Hungarian assignment within a single team or match."""
    if not anchor_slots or not other_slots:
        return []
    a_sorted = sorted(
        anchor_slots,
        key=lambda r: (r["source_system"], r["player_id"]),
    )
    o_sorted = sorted(
        other_slots,
        key=lambda r: (r["source_system"], r["player_id"]),
    )

    n, m = len(a_sorted), len(o_sorted)
    cost = np.full((n, m), 1.0, dtype=float)
    meta_scores: dict[tuple[int, int], tuple[float, str | None]] = {}

    for i, a in enumerate(a_sorted):
        an = normalize_name(a.get("player_name"), kind="person")
        a_shirt = a.get("shirt_number")
        a_dob = str(a.get("dob") or "")[:10] if a.get("dob") else ""
        a_by = str(a.get("birth_year") or "")
        for j, o in enumerate(o_sorted):
            on = normalize_name(o.get("player_name"), kind="person")
            o_dob = str(o.get("dob") or "")[:10] if o.get("dob") else ""
            o_by = str(o.get("birth_year") or "")
            # Hard veto only on confirmed full DOB (exempt fbref birth_year)
            if (
                a_dob
                and o_dob
                and a.get("dob_source_field") != "fbref.birth_year"
                and o.get("dob_source_field") != "fbref.birth_year"
                and a_dob != o_dob
                and not a_dob.endswith("-01-01")
                and not o_dob.endswith("-01-01")
            ):
                meta_scores[(i, j)] = (0.0, "confirmed_dob_conflict")
                continue

            name_sim = fuzz.token_set_ratio(an, on) / 100.0 if (an and on) else 0.0
            shirt_bonus = 0.0
            o_shirt = o.get("shirt_number")
            if a_shirt is not None and o_shirt is not None:
                shirt_bonus = 0.15 if int(a_shirt) == int(o_shirt) else -0.05

            dob_bonus = 0.0
            if a_dob and o_dob and a_dob == o_dob:
                dob_bonus = 0.15
            elif a_by and o_by and a_by == o_by:
                dob_bonus = 0.05  # Soft signal only

            score = max(0.0, min(1.0, 0.78 * name_sim + shirt_bonus + dob_bonus))
            cost[i, j] = 1.0 - score
            meta_scores[(i, j)] = (score, None)

    row_ind, col_ind = linear_sum_assignment(cost)
    matches: list[dict[str, Any]] = []
    for i, j in zip(row_ind, col_ind):
        score, veto = meta_scores[(int(i), int(j))]
        if veto is not None or score < min_score:
            continue
        # Margin vs 2nd best in row
        row_scores = sorted(
            [meta_scores[(int(i), k)][0] for k in range(m) if k != int(j)],
            reverse=True,
        )
        second = row_scores[0] if row_scores else 0.0
        margin = score - second
        tier = "B" if (score >= 0.85 and margin >= 0.15) else ("C" if score >= 0.78 else "D")
        matches.append(
            {
                "left": a_sorted[int(i)],
                "right": o_sorted[int(j)],
                "score": round(score, 4),
                "margin": round(margin, 4),
                "tier": tier,
            }
        )
    return matches


def _load_parquet_rows(con: duckdb.DuckDBPyConnection, path: Path) -> list[dict[str, Any]]:
    if not path.is_file():
        return []
    cur = con.execute("SELECT * FROM read_parquet(?)", [str(path)])
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, row)) for row in cur.fetchall()]


def load_local_fpl_id_map(csv_path: Path) -> list[dict[str, str]]:
    """Load local FPL-ID-Map Master.csv strictly for offline benchmark comparison."""
    with csv_path.open("r", encoding="utf-8-sig", newline="") as fh:
        return [dict(r) for r in csv.DictReader(fh)]


def run_prototype(
    slice_dir: Path,
    *,
    db_path: str | Path = ":memory:",
    use_reep_evidence: bool = True,
    reep_bridges: dict[tuple[str, str], str] | None = None,
    fpl_id_map_path: Path | None = None,
    memory_limit: str = "4GB",
    threads: int = 4,
    spill_dir: Path | None = None,
    run_id: str = "p0_proto_run_1",
) -> dict[str, Any]:
    """Run bounded DuckDB P0 prototype and verify 0-diff idempotent replay."""
    con = duckdb.connect(":memory:")
    con.execute(f"SET memory_limit = '{memory_limit}'")
    con.execute(f"SET threads = {int(threads)}")
    con.execute("SET preserve_insertion_order = false")
    if spill_dir is not None:
        spill_dir.mkdir(parents=True, exist_ok=True)
        safe_dir = str(spill_dir).replace("'", "''")
        con.execute(f"SET temp_directory = '{safe_dir}'")

    matches = _load_parquet_rows(con, slice_dir / "matches.parquet")
    lineups = _load_parquet_rows(con, slice_dir / "lineups.parquet")
    clubelo = _load_parquet_rows(con, slice_dir / "clubelo_clubs.parquet")
    con.close()

    # Deterministic ordering across all inputs
    matches.sort(key=lambda r: (str(r["source_system"]), str(r["match_id"])))
    lineups.sort(key=lambda r: (str(r["source_system"]), str(r["match_id"]), str(r["player_id"])))
    clubelo.sort(key=lambda r: str(r["club_key"]))

    # Group matches by date window bucket (exact date; +-1 checked across adjacent dates)
    by_date: dict[date, list[dict[str, Any]]] = defaultdict(list)
    for m in matches:
        d = _parse_date(m.get("match_date"))
        if d is not None:
            by_date[d].append(m)

    # Match linking (SofaScore/FotMob/WhoScored/ESPN/FBref)
    match_links: list[dict[str, Any]] = []
    match_review: list[dict[str, Any]] = []
    seen_pairs: set[tuple[str, str]] = set()
    all_dates = sorted(by_date)
    # Build anchor list: deterministic order
    for d in all_dates:
        candidates_right = []
        for delta in (-1, 0, 1):
            from datetime import timedelta
            candidates_right.extend(by_date.get(d + timedelta(days=delta), []))
        for left in by_date[d]:
            l_tok = f"{left['source_system']}:{left['match_id']}"
            for right in candidates_right:
                if left["source_system"] >= right["source_system"]:
                    continue
                r_tok = f"{right['source_system']}:{right['match_id']}"
                pair_key = (l_tok, r_tok)
                if pair_key in seen_pairs:
                    continue
                seen_pairs.add(pair_key)

                score, veto = _score_match_pair(left, right)
                # Hard vetoes MUST fire before any external Reep boost.
                if veto is not None:
                    continue
                reep_boost = False
                if use_reep_evidence and reep_bridges:
                    l_reep = reep_bridges.get((left["source_system"], str(left["match_id"])))
                    r_reep = reep_bridges.get((right["source_system"], str(right["match_id"])))
                    if l_reep and r_reep and l_reep == r_reep:
                        reep_boost = True
                        score = min(1.0, max(score, 0.996))
                if score < 0.72:
                    continue

                stratum, edge_tags = classify_stratum(
                    tier=left.get("tier"),
                    gender=left.get("gender"),
                    age_group=left.get("age_group"),
                    competition_type=left.get("competition_type"),
                    competition_name=left.get("competition_name"),
                    is_neutral_venue=bool(left.get("is_neutral_venue")),
                    match_status=left.get("match_status"),
                )
                tier = "A" if reep_boost else ("B" if score >= 0.88 else ("C" if score >= 0.80 else "D"))
                rec = {
                    "stratum": stratum,
                    "edge_tags": edge_tags,
                    "left": left,
                    "right": right,
                    "score": round(score, 4),
                    "tier": tier,
                    "reep_boost": reep_boost,
                }
                if tier == "D":
                    match_review.append(rec)
                else:
                    match_links.append(rec)

    # Lineup Hungarian matching for linked matches
    lineups_by_match: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for row in lineups:
        lineups_by_match[(str(row["source_system"]), str(row["match_id"]))].append(row)

    player_links: list[dict[str, Any]] = []
    player_review: list[dict[str, Any]] = []
    cannot_link_violations = 0

    for ml in match_links:
        l_key = (str(ml["left"]["source_system"]), str(ml["left"]["match_id"]))
        r_key = (str(ml["right"]["source_system"]), str(ml["right"]["match_id"]))
        l_slots = lineups_by_match.get(l_key, [])
        r_slots = lineups_by_match.get(r_key, [])
        if not l_slots or not r_slots:
            continue
        assigned = _match_lineups_hungarian(l_slots, r_slots)
        for a in assigned:
            a["stratum"] = ml["stratum"]
            if a["tier"] == "D":
                player_review.append(a)
            else:
                player_links.append(a)

    # Check cannot-link invariant in BOTH directions (no two distinct players in same match paired)
    for ml in match_links:
        l_key = (str(ml["left"]["source_system"]), str(ml["left"]["match_id"]))
        r_key = (str(ml["right"]["source_system"]), str(ml["right"]["match_id"]))
        seen_r_to_l: dict[str, set[str]] = defaultdict(set)
        seen_l_to_r: dict[str, set[str]] = defaultdict(set)
        for pl in player_links:
            pl_l_key = (pl["left"]["source_system"], str(pl["left"]["match_id"]))
            pl_r_key = (pl["right"]["source_system"], str(pl["right"]["match_id"]))
            if pl_l_key == l_key and pl_r_key == r_key:
                l_pid = str(pl["left"]["player_id"])
                r_pid = str(pl["right"]["player_id"])
                seen_r_to_l[f"{pl['right']['source_system']}:{r_pid}"].add(l_pid)
                seen_l_to_r[f"{pl['left']['source_system']}:{l_pid}"].add(r_pid)
        for ids in seen_r_to_l.values():
            if len(ids) > 1:
                cannot_link_violations += 1
        for ids in seen_l_to_r.values():
            if len(ids) > 1:
                cannot_link_violations += 1

    # ClubElo provisional quarantine count
    clubelo_provisional = [c for c in clubelo if str(c["club_key"]).startswith("~")]

    # Populate IdentityStore and verify 2nd run = 0 changes
    refs: list[SourceRefRecord] = []
    for m in matches:
        refs.append(
            SourceRefRecord(
                key=SourceRefKey(str(m["source_system"]), "match_id", "global", str(m["match_id"])),
                entity_type=EntityType.MATCH,
                canonical_name=f"{m.get('home_team_name')} vs {m.get('away_team_name')}",
                gender=m.get("gender"),
                age_group=m.get("age_group"),
            )
        )
    for c in clubelo:
        is_prov = str(c["club_key"]).startswith("~")
        refs.append(
            SourceRefRecord(
                key=SourceRefKey("clubelo", "club_key", "global", str(c["club_key"])),
                entity_type=EntityType.CLUB,
                canonical_name=c.get("name"),
                country_code=c.get("country"),
                is_provisional=is_prov,
                confidence_tier="D" if is_prov else "A",
            )
        )

    with IdentityStore(
        db_path=db_path,
        memory_limit=memory_limit,
        threads=threads,
        spill_dir=spill_dir,
    ) as store:
        r1 = store.reconcile_source_refs(run_id, refs)
        fp1 = compute_store_fingerprint(store)
        r2 = store.reconcile_source_refs(f"{run_id}_replay", refs)
        fp2 = compute_store_fingerprint(store)

    # Local FPL-ID-Map benchmark comparison (optional, never published)
    fpl_benchmark = None
    if fpl_id_map_path is not None and fpl_id_map_path.is_file():
        fpl_rows = load_local_fpl_id_map(fpl_id_map_path)
        fpl_ws_tm = {
            (r["whoscored"].strip(), r["transfermarkt"].strip())
            for r in fpl_rows
            if (r.get("whoscored") or "").strip() and (r.get("transfermarkt") or "").strip()
        }
        fpl_ws_fb = {
            (r["whoscored"].strip(), r["fbref"].strip())
            for r in fpl_rows
            if (r.get("whoscored") or "").strip() and (r.get("fbref") or "").strip()
        }
        checked_ws_fb = 0
        agreed_ws_fb = 0
        disagreements: list[dict[str, str]] = []
        fpl_ws_to_fb = {ws: fb for ws, fb in fpl_ws_fb}
        for pl in player_links:
            ls, rs = pl["left"]["source_system"], pl["right"]["source_system"]
            if {ls, rs} == {"whoscored", "fbref"}:
                ws_id = str(pl["left"]["player_id"] if ls == "whoscored" else pl["right"]["player_id"])
                fb_id = str(pl["right"]["player_id"] if ls == "whoscored" else pl["left"]["player_id"])
                if ws_id in fpl_ws_to_fb:
                    checked_ws_fb += 1
                    if fpl_ws_to_fb[ws_id] == fb_id:
                        agreed_ws_fb += 1
                    else:
                        disagreements.append(
                            {
                                "whoscored_id": ws_id,
                                "proto_fbref_id": fb_id,
                                "fpl_map_fbref_id": fpl_ws_to_fb[ws_id],
                            }
                        )
        fpl_benchmark = {
            "fpl_rows": len(fpl_rows),
            "fpl_ws_tm_pairs": len(fpl_ws_tm),
            "fpl_ws_fb_pairs": len(fpl_ws_fb),
            "checked_ws_fb": checked_ws_fb,
            "agreed_ws_fb": agreed_ws_fb,
            "disagreements": disagreements[:50],
        }

    # Summarize per-stratum counts
    strata_matches: dict[str, int] = defaultdict(int)
    for ml in match_links:
        strata_matches[ml["stratum"]] += 1
    strata_players: dict[str, int] = defaultdict(int)
    for pl in player_links:
        strata_players[pl["stratum"]] += 1
    match_tiers: dict[str, int] = defaultdict(int)
    for ml in match_links + match_review:
        match_tiers[ml["tier"]] += 1
    player_tiers: dict[str, int] = defaultdict(int)
    for pl in player_links + player_review:
        player_tiers[pl["tier"]] += 1

    return {
        "run_id": run_id,
        "executed_at_utc": datetime.now(timezone.utc).isoformat(),
        "use_reep_evidence": use_reep_evidence,
        "inputs": {
            "matches": len(matches),
            "lineup_slots": len(lineups),
            "clubelo_clubs": len(clubelo),
            "clubelo_provisional_quarantined": len(clubelo_provisional),
        },
        "match_links_count": len(match_links),
        "match_review_count": len(match_review),
        "player_links_count": len(player_links),
        "player_review_count": len(player_review),
        "cannot_link_violations": cannot_link_violations,
        "match_links_by_stratum": dict(sorted(strata_matches.items())),
        "player_links_by_stratum": dict(sorted(strata_players.items())),
        "match_tiers": dict(sorted(match_tiers.items())),
        "player_tiers": dict(sorted(player_tiers.items())),
        "replay_check": {
            "first_run_changes": r1.total_changes,
            "second_run_changes": r2.total_changes,
            "fingerprint_run1": fp1,
            "fingerprint_run2": fp2,
            "zero_diff": r2.total_changes == 0 and fp1 == fp2,
        },
        "fpl_benchmark": fpl_benchmark,
        "match_links": match_links,
        "player_links": player_links,
        "match_review": match_review,
        "player_review": player_review,
    }


def write_prototype_summary(result: dict[str, Any], out_path: Path) -> None:
    """Save compact JSON summary (excluding raw link lists)."""
    summary = {
        k: v
        for k, v in result.items()
        if k not in ("match_links", "player_links", "match_review", "player_review")
    }
    out_path.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_text(out_path, json.dumps(summary, indent=2, default=str))
