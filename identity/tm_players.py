"""P3 Transfermarkt player resolution: temporal intervals + bipartite squad matching + Splink tail (#2886).

Strict architecture:
1. Build overlapping temporal intervals (loans never erase parent club; winter transfers keep both clubs).
2. Stage 1: Scoped `(canonical_team_entity_id, season_key)` bipartite 1-to-1 matching via Hungarian
   with explicit dummy unmatched nodes.
3. Stage 2: Splink 5.0.0 Fellegi-Sunter + TF + EM tail scorer strictly as a probability engine.
4. Unified conservative decision policy OUTSIDE Splink:
   - Tier A/B auto-merge requires exact confirmed non-Jan1 DOB, strong name agreement,
     no first-name/brother conflict, no DOB/gender contradiction, and corroborating club/nat/height/Reep.
   - Missing DOB, Jan-1 placeholder, FBref birth_year-only, conflicts, low margin -> review_item
     or standalone provisional entity (never blocks pipeline).
   - Within-source TM duplicates never auto-merge (`same_source_duplicate_id` -> review_item).
   - Disappeared TM source_ids mark assertions `status='stale'` without deleting entities.
   - Reep CC0 is verified against DOB/intervals and NEVER bypasses any hard veto.
   - Canonical `plr_` IDs come exclusively from IdentityStore (P0 allocator).
   - Replay against persisted state yields 0 changes across all 14 tables.
"""

from __future__ import annotations

import gc
import json
import time
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

import numpy as np
from scipy.optimize import linear_sum_assignment
from ulid import ULID

from identity.backbone_models import normalize_country_code, parse_iso_date
from identity.contracts import load_policy
from identity.ids import SourceRefKey
from identity.player_models import (
    ReepPlayerBridgeIndex,
    compare_dobs,
    compare_nationalities,
    compare_positions,
    normalize_position_group,
    parse_person_name,
    score_person_names,
)
from identity.store import (
    BulkWriteBuffer,
    IdentityStore,
    SourceRefRecord,
    add_review_item_deduped,
    reconcile_cluster,
    record_candidate_pair,
    record_evidence,
)
from identity.tm_intervals import (
    TMEditionWindow,
    TMMembershipInterval,
    TMSquadMembershipInput,
    TMTransferEventInput,
    build_tm_membership_intervals,
    interval_overlaps_appearances,
)
from identity.tm_splink import (
    SPLINK_MODEL_VERSION,
    SplinkCandidatePair,
    SplinkPlayerRecord,
    make_splink_record,
    score_tm_tail_with_splink,
)

TM_PLAYER_ALGO_VERSION = "identity-p3-tm-players-0.1.0"
_DUMMY_BLOCK_SCORE = 0.62


@dataclass(frozen=True, slots=True)
class TMPlayerInput:
    """Normalized Transfermarkt player row from iceberg.silver.transfermarkt_players."""

    player_id: int
    player_name: str
    dob: date | str | None = None
    nationality: str | None = None
    nationality_secondary: str | None = None
    position: str | None = None
    height_cm: int | None = None
    gender: str = "male"
    latest_club_id: int | None = None
    latest_season_slug: str | None = None
    latest_competition_id: str | None = None
    player_slug: str | None = None

    @property
    def ref_key(self) -> SourceRefKey:
        return SourceRefKey("transfermarkt", "player_id", "global", str(self.player_id))

    @property
    def dob_iso(self) -> str | None:
        d = parse_iso_date(self.dob)
        return d.isoformat() if d else None

    @property
    def nat_code(self) -> str | None:
        return normalize_country_code(self.nationality)

    @property
    def nat_secondary_code(self) -> str | None:
        return normalize_country_code(self.nationality_secondary)

    @property
    def pos_group(self) -> str | None:
        g = normalize_position_group("transfermarkt", self.position)
        return None if g in ("UNKNOWN", "SUB") else g


@dataclass(frozen=True, slots=True)
class CanonicalPlayerClusterInput:
    """Aggregated P2 canonical `plr_` cluster features used for TM matching."""

    entity_id: str
    anchor_ref: SourceRefKey
    member_refs: tuple[SourceRefKey, ...]
    names: tuple[str, ...]
    canonical_name: str
    confirmed_dobs: tuple[str, ...]  # strictly non-Jan1 confirmed DOBs (NOT fbref.birth_year)
    birth_years: tuple[int, ...]
    nationality_codes: tuple[str, ...]
    position_groups: tuple[str, ...]
    heights_cm: tuple[int, ...]
    gender: str = "unknown"
    age_group: str = "unknown"
    stratum: str = "lower_leagues"
    team_seasons: tuple[tuple[str, str], ...] = ()  # (canonical_team_entity_id, season_key)
    club_seasons: tuple[tuple[str, str], ...] = ()  # (canonical_club_entity_id, season_key)
    shirt_by_team_season: Mapping[tuple[str, str], frozenset[int]] = field(default_factory=dict)
    appearances: tuple[tuple[str | None, str | None, date], ...] = ()  # (team_eid, club_eid, match_date)
    dob_source_fields: tuple[str, ...] = ()

    @property
    def primary_dob(self) -> str | None:
        return self.confirmed_dobs[0] if self.confirmed_dobs else None

    @property
    def primary_birth_year(self) -> int | None:
        if self.birth_years:
            return self.birth_years[0]
        if self.confirmed_dobs:
            return int(self.confirmed_dobs[0][:4])
        return None

    @property
    def primary_nat(self) -> str | None:
        return self.nationality_codes[0] if self.nationality_codes else None

    @property
    def primary_pos(self) -> str | None:
        return self.position_groups[0] if self.position_groups else None

    @property
    def median_height_cm(self) -> int | None:
        if not self.heights_cm:
            return None
        s = sorted(self.heights_cm)
        return s[len(s) // 2]


@dataclass
class TMPlayerResolutionResult:
    """Summary metrics for one offline Transfermarkt player resolution run."""

    tm_players_seen: int = 0
    canon_players_seen: int = 0
    intervals_built: int = 0
    loan_intervals: int = 0
    parent_club_loan_intervals: int = 0
    squad_blocks_solved: int = 0
    stage1_candidates: int = 0
    stage2_splink_candidates: int = 0
    splink_em_sessions: int = 0
    splink_model_version: str = SPLINK_MODEL_VERSION
    splink_version: str = ""
    accepted_total: int = 0
    accepted_stage1: int = 0
    accepted_stage2_splink: int = 0
    accepted_tier_a: int = 0
    accepted_tier_b: int = 0
    rejected_hard_veto: int = 0
    review_routed: int = 0
    standalone_provisional: int = 0
    within_source_dup_groups: int = 0
    marked_stale: int = 0
    review_items_created: int = 0
    wall_seconds: float = 0.0
    store_stats: dict[str, int] = field(default_factory=dict)
    invariants: dict[str, Any] = field(default_factory=dict)


def _compare_tm_dob_to_cluster(
    tm: TMPlayerInput,
    cl: CanonicalPlayerClusterInput,
) -> tuple[str, float]:
    """Compare TM confirmed DOB against ALL confirmed DOBs on canonical cluster.

    Returns worst conflict if any confirmed DOB conflicts; otherwise exact_match if any matches.
    Placeholder Jan-1 DOBs and fbref.birth_year never trigger confirmed_conflict.
    """
    tm_dob = tm.dob_iso
    tm_by = int(tm_dob[:4]) if tm_dob else None
    if not cl.confirmed_dobs:
        return compare_dobs(
            tm_dob,
            "transfermarkt_players.dob",
            None,
            "fbref.birth_year" if cl.birth_years else None,
            left_birth_year=tm_by,
            right_birth_year=cl.primary_birth_year,
        )

    saw_exact = False
    saw_sofascore_shift = False
    saw_transposition = False
    saw_placeholder = False
    has_sofascore_member = any(r.source_system.lower() == "sofascore" for r in cl.member_refs)
    for c_dob in cl.confirmed_dobs:
        rel, delta = compare_dobs(
            tm_dob,
            "transfermarkt_players.dob",
            c_dob,
            "canonical.confirmed_dob",
            left_birth_year=tm_by,
            right_birth_year=int(c_dob[:4]),
        )
        if rel == "confirmed_conflict":
            # Tolerate +-1d shift when a SofaScore member is present in the cluster.
            ld = parse_iso_date(tm_dob)
            rd = parse_iso_date(c_dob)
            if has_sofascore_member and ld is not None and rd is not None and abs((ld - rd).days) == 1:
                saw_sofascore_shift = True
                continue
            return "confirmed_conflict", delta
        if rel == "day_month_transposition":
            saw_transposition = True
        elif rel == "exact_match":
            saw_exact = True
        elif rel == "placeholder_jan1":
            saw_placeholder = True

    # If TM matches one confirmed non-Jan1 DOB exactly and all other cluster DOBs
    # are within +-1d (SofaScore UTC shift) or day/month transposition, treat as exact_match.
    if saw_exact:
        return "exact_match", 0.15
    if saw_transposition:
        return "day_month_transposition", 0.0
    if saw_sofascore_shift:
        return "sofascore_1day_shift", 0.08
    if saw_placeholder:
        return "placeholder_jan1", 0.01
    return "missing", 0.0


def _best_name_score(
    tm_name: str,
    canon_names: Sequence[str],
) -> tuple[float, bool, bool]:
    best = (0.0, False, False)
    saw_conflict = False
    for cname in canon_names:
        sim, fn_conflict, is_mono = score_person_names(tm_name, cname)
        if fn_conflict:
            saw_conflict = True
        if sim > best[0]:
            best = (sim, fn_conflict, is_mono)
    # If every candidate name hit brother/first-name conflict, keep it flagged
    if best[0] <= 0.30 and saw_conflict:
        return best[0], True, best[2]
    return best


def _best_nat_relation(tm: TMPlayerInput, cl: CanonicalPlayerClusterInput) -> tuple[str, float]:
    tm_nats = [n for n in (tm.nat_code, tm.nat_secondary_code) if n]
    if not tm_nats or not cl.nationality_codes:
        return "missing", 0.0
    for tn in tm_nats:
        for cn in cl.nationality_codes:
            rel, delta = compare_nationalities(tn, cn)
            if rel == "match":
                return "match", delta
    return "mismatch", -0.05


def _best_pos_relation(tm: TMPlayerInput, cl: CanonicalPlayerClusterInput) -> tuple[str, float]:
    if not tm.pos_group or not cl.position_groups:
        return "missing", 0.0
    best_rel = "missing"
    best_delta = -1.0
    for cp in cl.position_groups:
        rel, delta = compare_positions(tm.pos_group, cp)
        if delta > best_delta:
            best_rel, best_delta = rel, delta
    return best_rel, best_delta


def _height_diff_cm(tm: TMPlayerInput, cl: CanonicalPlayerClusterInput) -> int | None:
    if tm.height_cm is None or not cl.heights_cm:
        return None
    if not (140 <= int(tm.height_cm) <= 220):
        return None
    valid = [int(h) for h in cl.heights_cm if 140 <= int(h) <= 220]
    if not valid:
        return None
    return min(abs(int(tm.height_cm) - h) for h in valid)


def _check_reep_tm_match(
    tm_player_id: int,
    canon_refs: Sequence[SourceRefKey],
    reep: ReepPlayerBridgeIndex | None,
) -> tuple[bool, bool]:
    """Return (reep_agrees, reep_conflicts) between TM player and canonical cluster refs."""
    if reep is None:
        return False, False
    tm_rids = reep.reep_ids_by_ref.get(("transfermarkt", str(tm_player_id)))
    if not tm_rids:
        return False, False
    other_rids: set[str] = set()
    for rk in canon_refs:
        if rk.source_system == "transfermarkt":
            continue
        rids = reep.reep_ids_by_ref.get((rk.source_system.lower(), str(rk.source_id)))
        if rids:
            other_rids.update(rids)
    if not other_rids:
        return False, False
    if tm_rids & other_rids:
        return True, False
    return False, True


def _detect_within_source_tm_duplicates(
    tm_players: Sequence[TMPlayerInput],
) -> list[tuple[TMPlayerInput, TMPlayerInput, str]]:
    """Detect candidate within-source TM duplicate pairs (same norm name + exact non-Jan1 DOB)."""
    by_key: dict[tuple[str, str], list[TMPlayerInput]] = defaultdict(list)
    for p in tm_players:
        dob = p.dob_iso
        if not dob or dob.endswith("-01-01"):
            continue
        norm = parse_person_name(p.player_name).normalized
        if not norm:
            continue
        by_key[(norm, dob)].append(p)
    pairs: list[tuple[TMPlayerInput, TMPlayerInput, str]] = []
    for (norm, dob), items in sorted(by_key.items()):
        if len(items) < 2:
            continue
        items_s = sorted(items, key=lambda x: x.player_id)
        for i in range(len(items_s)):
            for j in range(i + 1, len(items_s)):
                pairs.append((items_s[i], items_s[j], f"{norm}|{dob}"))
    return pairs


def _score_squad_block_pair(
    tm: TMPlayerInput,
    cl: CanonicalPlayerClusterInput,
    tm_intervals: Sequence[TMMembershipInterval],
    *,
    block_shirt_tm: int | None,
    block_shirts_canon: frozenset[int],
    reep: ReepPlayerBridgeIndex | None,
    use_reep_evidence: bool,
) -> dict[str, Any]:
    """Compute interpretable similarity features and Stage 1 raw score."""
    name_sim, fn_conflict, is_mono = _best_name_score(tm.player_name, cl.names)
    dob_rel, dob_delta = _compare_tm_dob_to_cluster(tm, cl)
    nat_rel, nat_delta = _best_nat_relation(tm, cl)
    pos_rel, pos_delta = _best_pos_relation(tm, cl)
    h_diff = _height_diff_cm(tm, cl)
    ov = interval_overlaps_appearances(tm_intervals, cl.appearances, grace_days=14)
    shirt_hit = bool(block_shirt_tm is not None and block_shirt_tm in block_shirts_canon)
    reep_hit, reep_conflict = (
        _check_reep_tm_match(tm.player_id, cl.member_refs, reep)
        if use_reep_evidence
        else (False, False)
    )

    score = 0.55 * name_sim + dob_delta + nat_delta + pos_delta
    if shirt_hit:
        score += 0.08
    if ov.has_direct_team_overlap:
        score += 0.08
    elif ov.has_parent_club_overlap:
        score += 0.05
    if h_diff is not None:
        if h_diff <= 2:
            score += 0.04
        elif h_diff <= 5:
            score += 0.01
        elif h_diff >= 8:
            score -= 0.12
    if use_reep_evidence:
        if reep_hit:
            score += 0.10
        elif reep_conflict:
            score -= 0.06
    if fn_conflict:
        score = min(score, 0.35)

    # Hard veto override on matrix score
    veto_code: str | None = None
    if dob_rel == "confirmed_conflict":
        veto_code = "confirmed_dob_conflict"
        score = -1.0
    elif tm.gender in ("male", "female") and cl.gender in ("male", "female") and tm.gender != cl.gender:
        veto_code = "gender_age_group_isolation"
        score = -1.0
    elif fn_conflict:
        veto_code = "brother_first_name_conflict"

    return {
        "raw_score": round(float(score), 4),
        "name_sim": round(float(name_sim), 4),
        "first_name_conflict": fn_conflict,
        "is_mononym": is_mono,
        "dob_relation": dob_rel,
        "nat_rel": nat_rel,
        "pos_rel": pos_rel,
        "height_diff_cm": h_diff,
        "shirt_hit": shirt_hit,
        "has_direct_team_overlap": ov.has_direct_team_overlap,
        "has_parent_club_overlap": ov.has_parent_club_overlap,
        "has_loan_overlap": ov.has_loan_overlap,
        "overlap_days": ov.overlap_days,
        "overlap_score": ov.overlap_score,
        "reep_match": reep_hit if use_reep_evidence else None,
        "reep_conflict": reep_conflict if use_reep_evidence else None,
        "veto_code": veto_code,
    }


def _evaluate_pair_policy(
    *,
    stage: str,
    tm: TMPlayerInput,
    cl: CanonicalPlayerClusterInput,
    feat: dict[str, Any],
    margin_vs_second: float,
    calibrated_prob: float | None,
    min_margin: float,
    tier_b_min_prob: float,
    tier_c_min_prob: float,
) -> tuple[str, str, str | None, str | None]:
    """Unified conservative decision policy OUTSIDE Splink.

    Returns (decision_status, confidence_tier, veto_code, review_reason_code).
    decision_status in ('accepted', 'queued', 'rejected').
    """
    # 1. Hard vetoes first (Reep can NEVER bypass any of these!)
    if feat["dob_relation"] == "confirmed_conflict":
        return "rejected", "D", "confirmed_dob_conflict", (
            "confirmed_dob_conflict"
            if (feat["name_sim"] >= 0.72 or feat["has_direct_team_overlap"])
            else None
        )
    if tm.gender in ("male", "female") and cl.gender in ("male", "female") and tm.gender != cl.gender:
        return "rejected", "D", "gender_age_group_isolation", None
    if feat["first_name_conflict"]:
        return "queued", "D", "brother_first_name_conflict", "brother_first_name_conflict"
    if feat["dob_relation"] == "sofascore_1day_shift":
        if feat["name_sim"] >= 0.75:
            return "queued", "D", None, "dob_sofascore_1day_shift"
        return "rejected", "D", None, None
    if feat["dob_relation"] == "day_month_transposition":
        if feat["name_sim"] >= 0.75:
            return "queued", "D", None, "dob_day_month_transposition"
        return "rejected", "D", None, None

    # 2. Severe physical or double attribute contradictions block auto-merge
    h_diff = feat["height_diff_cm"]
    if h_diff is not None and h_diff >= 8:
        if feat["dob_relation"] == "exact_match" and feat["name_sim"] >= 0.80:
            return "queued", "D", None, "height_conflict"
        return "rejected", "D", None, None
    if feat["nat_rel"] == "mismatch" and feat["pos_rel"] == "conflict":
        if feat["dob_relation"] == "exact_match" and feat["name_sim"] >= 0.80:
            return "queued", "D", None, "nationality_position_conflict"
        return "rejected", "D", None, None

    # 3. Strict exact confirmed non-Jan1 DOB gate for Tier A/B auto-merge!
    dob_rel = feat["dob_relation"]
    if dob_rel != "exact_match":
        if feat["name_sim"] >= 0.82 and (
            feat["has_direct_team_overlap"]
            or feat["has_parent_club_overlap"]
            or (calibrated_prob is not None and calibrated_prob >= tier_c_min_prob)
        ):
            reason = (
                "dob_placeholder_jan1"
                if dob_rel == "placeholder_jan1"
                else "missing_confirmed_dob"
            )
            return "queued", "D", None, reason
        return "rejected", "D", None, None

    # 4. Name agreement requirement
    name_sim = float(feat["name_sim"])
    min_name = 0.80 if stage == "squad_bipartite" else 0.85
    if feat["is_mononym"]:
        min_name = max(min_name, 0.85)
    if name_sim < min_name:
        if name_sim >= 0.65 and (feat["has_direct_team_overlap"] or feat["reep_match"]):
            return "queued", "D", None, "borderline_tm_name_similarity"
        return "rejected", "D", None, None

    # 5. Corroborating club / nationality / height / shirt / Reep support
    has_club = bool(feat["has_direct_team_overlap"] or feat["has_parent_club_overlap"])
    has_nat = feat["nat_rel"] == "match"
    has_height = h_diff is not None and h_diff <= 2
    has_shirt = bool(feat["shirt_hit"])
    has_reep = bool(feat["reep_match"])
    support_ok = (
        has_club
        or has_nat
        or has_height
        or has_reep
        if stage == "squad_bipartite"
        else (has_club or has_nat or has_height or (has_reep and feat["pos_rel"] != "conflict"))
    )
    if not support_ok:
        return "queued", "D", None, "insufficient_corroboration"

    # For mononyms, require stronger corroboration (club overlap OR nat + pos/height)
    if feat["is_mononym"] and not has_club:
        if not (has_nat and (feat["pos_rel"] == "match" or has_height or has_reep)):
            return "queued", "D", None, "mononym_insufficient_corroboration"

    # 6. Margin check
    if margin_vs_second < min_margin:
        return "queued", "D", None, "low_candidate_margin"

    # 7. Stage-specific threshold check
    if stage == "squad_bipartite":
        if float(feat["raw_score"]) < 0.72:
            return "queued", "D", None, "borderline_squad_score"
        tier = (
            "A"
            if (
                name_sim >= 0.90
                and has_club
                and (has_nat or has_shirt or has_height or has_reep)
                and feat["nat_rel"] != "mismatch"
            )
            else "B"
        )
        return "accepted", tier, None, None

    # Stage 2: Splink calibrated probability tail
    prob = float(calibrated_prob or 0.0)
    if prob >= tier_b_min_prob:
        # In the global tail without club overlap, require nationality NOT to mismatch
        if not has_club and feat["nat_rel"] == "mismatch":
            return "queued", "D", None, "tail_nationality_mismatch"
        return "accepted", "B", None, None
    if prob >= tier_c_min_prob:
        # Conservative per #2886: keep grey tail in review_item without auto-merging
        return "queued", "C", None, "splink_tail_review"
    return "queued", "D", None, "splink_low_probability"


def _load_p2_canonical_player_clusters(
    store: IdentityStore,
    *,
    p2_profiles: Mapping[SourceRefKey, Any] | None = None,
    p2_heights_by_ref: Mapping[tuple[str, str], int] | None = None,
) -> tuple[
    list[CanonicalPlayerClusterInput],
    dict[int, str],
    dict[int, str],
]:
    """Load P2 canonical `plr_` clusters and P1 TM club->(team_eid, club_eid) mappings."""
    # Map P1 TM club_id -> canonical team_entity_id and club_entity_id
    tm_team_rows = store.con.execute(
        """
        SELECT r.source_id, r.entity_id, ct.club_entity_id
        FROM source_ref_current r
        LEFT JOIN club_team ct ON ct.team_entity_id = r.entity_id
        WHERE r.source_system = 'transfermarkt' AND r.entity_type = 'team'
        """
    ).fetchall()
    tm_club_to_team_eid: dict[int, str] = {}
    tm_club_to_club_eid: dict[int, str] = {}
    for sid, tid, cid in tm_team_rows:
        if str(sid).isdigit():
            tm_club_to_team_eid[int(sid)] = str(tid)
            if cid:
                tm_club_to_club_eid[int(sid)] = str(cid)

    # Also harvest direct TM club_entity_id links
    tm_club_rows = store.con.execute(
        """
        SELECT source_id, entity_id
        FROM source_ref_current
        WHERE source_system = 'transfermarkt' AND entity_type = 'club'
        """
    ).fetchall()
    for sid, cid in tm_club_rows:
        if str(sid).isdigit():
            tm_club_to_club_eid.setdefault(int(sid), str(cid))

    # Load all non-TM active player assertions (so reruns against persisted state match cleanly)
    p_rows = store.con.execute(
        """
        SELECT r.entity_id, r.source_system, r.source_id_type, r.source_scope, r.source_id,
               e.canonical_name, COALESCE(e.gender, 'unknown'), COALESCE(e.age_group, 'unknown')
        FROM source_ref_current r
        JOIN entity e ON e.entity_id = r.entity_id
        WHERE r.entity_type = 'player'
          AND r.source_system <> 'transfermarkt'
        ORDER BY r.entity_id, r.source_system, r.source_id
        """
    ).fetchall()

    # Load team-season & appearance context from candidate_pair features written by P2
    heights_map = p2_heights_by_ref or {}
    members_by_eid: dict[str, list[SourceRefKey]] = defaultdict(list)
    meta_by_eid: dict[str, tuple[str, str, str]] = {}
    for eid, ss, sit, scp, sid, cname, gender, age_group in p_rows:
        eid_s = str(eid)
        rk = SourceRefKey(str(ss), str(sit), str(scp), str(sid))
        members_by_eid[eid_s].append(rk)
        if eid_s not in meta_by_eid:
            meta_by_eid[eid_s] = (str(cname or ""), str(gender), str(age_group))

    clusters: list[CanonicalPlayerClusterInput] = []
    for eid in sorted(members_by_eid):
        refs = sorted(members_by_eid[eid])
        cname_e, gender_e, age_e = meta_by_eid[eid]
        names: set[str] = set()
        if cname_e:
            names.add(cname_e)
        dobs: set[str] = set()
        birth_years: set[int] = set()
        nats: set[str] = set()
        pos_groups: set[str] = set()
        heights: list[int] = []
        dob_fields: set[str] = set()
        genders: set[str] = set()
        if gender_e in ("male", "female"):
            genders.add(gender_e)

        for rk in refs:
            h = heights_map.get((rk.source_system.lower(), str(rk.source_id)))
            if h is not None and 140 <= int(h) <= 220:
                heights.append(int(h))
            pr = p2_profiles.get(rk) if p2_profiles else None
            if pr is None:
                continue
            pname = getattr(pr, "player_name", None) or getattr(pr, "canonical_name", None)
            if pname:
                names.add(str(pname))
            p_dob = getattr(pr, "dob", None)
            p_dob_field = str(getattr(pr, "dob_source_field", "") or "")
            if p_dob_field:
                dob_fields.add(p_dob_field)
            if p_dob and p_dob_field.lower() != "fbref.birth_year":
                ds = str(p_dob).strip()[:10]
                if len(ds) == 10 and not ds.endswith("-01-01"):
                    dobs.add(ds)
                    birth_years.add(int(ds[:4]))
            p_by = getattr(pr, "birth_year", None)
            if p_by is not None:
                birth_years.add(int(p_by))
            p_nat = getattr(pr, "nationality_code", None)
            if p_nat:
                nc = normalize_country_code(str(p_nat))
                if nc:
                    nats.add(nc)
            p_pos = getattr(pr, "position_group", None)
            if p_pos and str(p_pos).upper() not in ("UNKNOWN", "SUB"):
                pos_groups.add(str(p_pos).upper())
            p_gender = str(getattr(pr, "gender", "") or "").lower()
            if p_gender in ("male", "female"):
                genders.add(p_gender)

        resolved_gender = next(iter(genders)) if len(genders) == 1 else (gender_e or "unknown")
        canonical_name = cname_e or (sorted(names)[0] if names else refs[0].source_id)
        clusters.append(
            CanonicalPlayerClusterInput(
                entity_id=eid,
                anchor_ref=refs[0],
                member_refs=tuple(refs),
                names=tuple(sorted(names)),
                canonical_name=canonical_name,
                confirmed_dobs=tuple(sorted(dobs)),
                birth_years=tuple(sorted(birth_years)),
                nationality_codes=tuple(sorted(nats)),
                position_groups=tuple(sorted(pos_groups)),
                heights_cm=tuple(sorted(heights)),
                gender=resolved_gender,
                age_group=age_e or "unknown",
                stratum="lower_leagues",
                dob_source_fields=tuple(sorted(dob_fields)),
            )
        )

    return clusters, tm_club_to_team_eid, tm_club_to_club_eid


def _load_existing_tm_pair_keys(
    store: IdentityStore,
) -> set[tuple[str, str, str, str, str, str, str, str]]:
    rows = store.con.execute(
        """
        SELECT left_source_system, left_source_id_type, left_source_scope, left_source_id,
               right_source_system, right_source_id_type, right_source_scope, right_source_id
        FROM candidate_pair
        WHERE entity_type = 'player'
          AND (left_source_system = 'transfermarkt' OR right_source_system = 'transfermarkt')
        """
    ).fetchall()
    return {tuple(str(x) for x in r) for r in rows}


def _load_manual_tm_overrides(
    store: IdentityStore,
) -> dict[SourceRefKey, str]:
    rows = store.con.execute(
        """
        SELECT source_system, source_id_type, source_scope, source_id, target_entity_id
        FROM manual_override
        WHERE source_system = 'transfermarkt'
          AND entity_type = 'player'
          AND action = 'link'
          AND target_entity_id IS NOT NULL
        ORDER BY created_at ASC, override_id ASC
        """
    ).fetchall()
    return {
        SourceRefKey(str(r[0]), str(r[1]), str(r[2]), str(r[3])): store.resolve_redirect(str(r[4]))
        for r in rows
    }


def verify_tm_player_invariants(
    store: IdentityStore,
    *,
    tm_players_by_ref: Mapping[SourceRefKey, TMPlayerInput],
    canon_clusters_by_eid: Mapping[str, CanonicalPlayerClusterInput],
    preexisting_tm_eid_by_ref: Mapping[SourceRefKey, str] | None = None,
    drift_pairs_out: list[tuple[SourceRefKey, CanonicalPlayerClusterInput, TMPlayerInput]] | None = None,
) -> dict[str, Any]:
    """Verify P3 Transfermarkt player hard invariants over persisted store."""
    rows = store.con.execute(
        """
        SELECT r.entity_id, r.source_system, r.source_id_type, r.source_scope, r.source_id, r.decision_id
        FROM source_ref_current r
        WHERE r.entity_type = 'player' AND r.source_system = 'transfermarkt'
        ORDER BY r.entity_id, r.source_id
        """
    ).fetchall()

    confirmed_dob_violations = 0
    preexisting_dob_drift = 0
    gender_violations = 0
    by_eid: dict[str, list[str]] = defaultdict(list)
    for eid, ss, sit, scp, sid, _dec_id in rows:
        eid_s = str(eid)
        by_eid[eid_s].append(str(sid))
        rk = SourceRefKey(str(ss), str(sit), str(scp), str(sid))
        tm = tm_players_by_ref.get(rk)
        cl = canon_clusters_by_eid.get(eid_s)
        if tm is None or cl is None:
            continue
        dob_rel, _ = _compare_tm_dob_to_cluster(tm, cl)
        if dob_rel == "confirmed_conflict":
            if preexisting_tm_eid_by_ref is not None and preexisting_tm_eid_by_ref.get(rk) == eid_s:
                preexisting_dob_drift += 1
                if drift_pairs_out is not None:
                    drift_pairs_out.append((rk, cl, tm))
            else:
                confirmed_dob_violations += 1
        if tm.gender in ("male", "female") and cl.gender in ("male", "female") and tm.gender != cl.gender:
            gender_violations += 1

    # Same-source duplicate TM player IDs attached to the same canonical entity
    same_source_dups = sum(1 for sids in by_eid.values() if len(set(sids)) > 1)

    missing_decisions = int(
        store.con.execute(
            """
            SELECT COUNT(*) FROM source_ref_current r
            WHERE r.entity_type = 'player' AND r.source_system = 'transfermarkt'
              AND NOT EXISTS (SELECT 1 FROM decision_log d WHERE d.decision_id = r.decision_id)
            """
        ).fetchone()[0]
    )
    missing_evidence = int(
        store.con.execute(
            """
            SELECT COUNT(*) FROM source_ref_current r
            WHERE r.entity_type = 'player' AND r.source_system = 'transfermarkt'
              AND NOT EXISTS (SELECT 1 FROM evidence e WHERE e.candidate_pair_id = r.decision_id)
              AND NOT EXISTS (
                  SELECT 1 FROM decision_log d
                  JOIN evidence e ON e.candidate_pair_id = json_extract_string(d.details_json, '$.evidence_candidate_pair_id')
                  WHERE d.decision_id = r.decision_id
              )
            """
        ).fetchone()[0]
    )
    broken_redirects = int(
        store.con.execute(
            """
            SELECT COUNT(*) FROM redirect r
            WHERE r.entity_type = 'player'
              AND NOT EXISTS (SELECT 1 FROM entity e WHERE e.entity_id = r.current_entity_id)
            """
        ).fetchone()[0]
    )
    reused_ids = int(
        store.con.execute(
            """
            SELECT COUNT(*) FROM source_ref_current r
            JOIN entity e ON e.entity_id = r.entity_id
            WHERE r.entity_type = 'player' AND e.status = 'merged'
            """
        ).fetchone()[0]
    )

    all_ok = (
        confirmed_dob_violations == 0
        and gender_violations == 0
        and same_source_dups == 0
        and missing_decisions == 0
        and missing_evidence == 0
        and broken_redirects == 0
        and reused_ids == 0
    )
    return {
        "active_tm_player_assertions": len(rows),
        "linked_to_canon_clusters": sum(1 for eid in by_eid if eid in canon_clusters_by_eid),
        "confirmed_dob_violations": confirmed_dob_violations,
        "preexisting_dob_drift": preexisting_dob_drift,
        "gender_violations": gender_violations,
        "same_source_duplicate_violations": same_source_dups,
        "missing_decision_ids": missing_decisions,
        "missing_evidence_rows": missing_evidence,
        "broken_redirect_chains": broken_redirects,
        "reused_entity_ids": reused_ids,
        "all_ok": all_ok,
    }


def run_tm_player_resolution(
    store: IdentityStore,
    tm_players: Sequence[TMPlayerInput],
    squad_memberships: Sequence[TMSquadMembershipInput],
    transfer_events: Sequence[TMTransferEventInput],
    *,
    editions: Mapping[tuple[str, str], TMEditionWindow] | None = None,
    canon_players: Sequence[CanonicalPlayerClusterInput] | None = None,
    p2_profiles: Mapping[SourceRefKey, Any] | None = None,
    p2_heights_by_ref: Mapping[tuple[str, str], int] | None = None,
    reep: ReepPlayerBridgeIndex | None = None,
    use_reep_evidence: bool = False,
    run_id: str = "p3_tm_players",
    enable_splink_tail: bool = True,
    splink_memory_limit: str = "1536MB",
    splink_threads: int = 4,
    spill_dir: Path | None = None,
    as_of_date: date | None = None,
    mark_stale_missing: bool = False,
    verify_invariants: bool = True,
    create_standalone_for_unmatched: bool = True,
) -> TMPlayerResolutionResult:
    """Resolve Transfermarkt players onto P2 canonical `plr_` entities idempotently."""
    from identity.players import _should_cap_duckdb_for_python_stage

    capped_db = _should_cap_duckdb_for_python_stage(store)
    if capped_db:
        store.con.execute("SET memory_limit = '1536MB'")
    try:
        return _run_tm_player_resolution_impl(
            store,
            tm_players,
            squad_memberships,
            transfer_events,
            editions=editions,
            canon_players=canon_players,
            p2_profiles=p2_profiles,
            p2_heights_by_ref=p2_heights_by_ref,
            reep=reep,
            use_reep_evidence=use_reep_evidence,
            run_id=run_id,
            enable_splink_tail=enable_splink_tail,
            splink_memory_limit=splink_memory_limit,
            splink_threads=splink_threads,
            spill_dir=spill_dir,
            as_of_date=as_of_date,
            mark_stale_missing=mark_stale_missing,
            verify_invariants=verify_invariants,
            create_standalone_for_unmatched=create_standalone_for_unmatched,
        )
    finally:
        parse_person_name.cache_clear()
        score_person_names.cache_clear()
        if capped_db:
            store.con.execute(f"SET memory_limit = '{store.memory_limit}'")
        store.trim_memory()


def _run_tm_player_resolution_impl(
    store: IdentityStore,
    tm_players: Sequence[TMPlayerInput],
    squad_memberships: Sequence[TMSquadMembershipInput],
    transfer_events: Sequence[TMTransferEventInput],
    *,
    editions: Mapping[tuple[str, str], TMEditionWindow] | None = None,
    canon_players: Sequence[CanonicalPlayerClusterInput] | None = None,
    p2_profiles: Mapping[SourceRefKey, Any] | None = None,
    p2_heights_by_ref: Mapping[tuple[str, str], int] | None = None,
    reep: ReepPlayerBridgeIndex | None = None,
    use_reep_evidence: bool = False,
    run_id: str = "p3_tm_players",
    enable_splink_tail: bool = True,
    splink_memory_limit: str = "1536MB",
    splink_threads: int = 4,
    spill_dir: Path | None = None,
    as_of_date: date | None = None,
    mark_stale_missing: bool = False,
    verify_invariants: bool = True,
    create_standalone_for_unmatched: bool = True,
) -> TMPlayerResolutionResult:
    t0 = time.monotonic()
    policy = load_policy()
    policy_ver = str(policy["policy_version"])
    min_margin = float(policy["thresholds"]["min_candidate_margin"])
    tier_b_min_prob = float(policy["thresholds"]["tier_b_min_probability"])
    tier_c_min_prob = float(policy["thresholds"]["tier_c_min_probability"])
    tier_d_min_prob = float(policy["thresholds"]["tier_d_min_probability"])

    result = TMPlayerResolutionResult()

    # Deterministic dedup of incoming TM players
    tm_by_id: dict[int, TMPlayerInput] = {}
    for p in sorted(tm_players, key=lambda x: x.player_id):
        tm_by_id[p.player_id] = p
    ordered_tm = [tm_by_id[pid] for pid in sorted(tm_by_id)]
    result.tm_players_seen = len(ordered_tm)
    tm_by_ref = {p.ref_key: p for p in ordered_tm}

    # Load P2 canonical player clusters & P1 TM club->team/club mappings
    loaded_clusters, tm_club_to_team_eid, tm_club_to_club_eid = _load_p2_canonical_player_clusters(
        store,
        p2_profiles=p2_profiles,
        p2_heights_by_ref=p2_heights_by_ref,
    )
    if canon_players is not None:
        clusters = sorted(canon_players, key=lambda c: c.entity_id)
    else:
        clusters = loaded_clusters
    canon_by_eid = {c.entity_id: c for c in clusters}
    result.canon_players_seen = len(clusters)

    # 1. Build temporal membership intervals (loans preserve parent club; winter transfers keep both clubs!)
    intervals_by_pid = build_tm_membership_intervals(
        squad_memberships,
        transfer_events,
        editions=editions,
        tm_club_to_team_eid=tm_club_to_team_eid,
        tm_club_to_club_eid=tm_club_to_club_eid,
        as_of_date=as_of_date,
    )
    all_ivs = [iv for ivs in intervals_by_pid.values() for iv in ivs]
    result.intervals_built = len(all_ivs)
    result.loan_intervals = sum(1 for iv in all_ivs if iv.membership_kind == "loan")
    result.parent_club_loan_intervals = sum(
        1 for iv in all_ivs if iv.membership_kind == "parent_club_during_loan"
    )

    # 2. Within-source TM duplicate detection (never auto-merge!)
    dup_pairs = _detect_within_source_tm_duplicates(ordered_tm)
    result.within_source_dup_groups = len(dup_pairs)

    # Load manual overrides & existing persisted state
    manual_overrides = _load_manual_tm_overrides(store)
    existing_assertions = store._latest_assertions()
    existing_redirects = {
        str(r[0]): str(r[1])
        for r in store.con.execute("SELECT old_entity_id, current_entity_id FROM redirect").fetchall()
    }
    existing_cp_keys = _load_existing_tm_pair_keys(store)

    def _follow_redir(eid: str) -> str:
        seen: set[str] = set()
        cur = eid
        while cur in existing_redirects and cur not in seen:
            seen.add(cur)
            cur = existing_redirects[cur]
        return cur

    preexisting_tm_eid_by_ref = {
        rk: _follow_redir(prev["entity_id"])
        for rk, prev in existing_assertions.items()
        if rk.source_system == "transfermarkt" and prev["status"] == "active"
    }

    # 3. Stage 1 — Scoped `(canonical_team_entity_id, season_key)` bipartite matching with dummy nodes
    tm_by_block: dict[tuple[str, str], dict[int, int | None]] = defaultdict(dict)
    tm_by_club_block: dict[tuple[str, str], set[int]] = defaultdict(set)
    for pid, ivs in sorted(intervals_by_pid.items()):
        if pid not in tm_by_id:
            continue
        for iv in ivs:
            if iv.canonical_team_entity_id:
                for sk in iv.season_keys:
                    blk = (iv.canonical_team_entity_id, sk)
                    prev_sh = tm_by_block[blk].get(pid)
                    if prev_sh is None and iv.shirt_number is not None:
                        tm_by_block[blk][pid] = iv.shirt_number
                    else:
                        tm_by_block[blk].setdefault(pid, iv.shirt_number)
            if iv.canonical_club_entity_id:
                for sk in iv.season_keys:
                    tm_by_club_block[(iv.canonical_club_entity_id, sk)].add(pid)

    canon_by_block: dict[tuple[str, str], list[CanonicalPlayerClusterInput]] = defaultdict(list)
    canon_by_club_block: dict[tuple[str, str], list[CanonicalPlayerClusterInput]] = defaultdict(list)
    for cl in clusters:
        for ts in cl.team_seasons:
            canon_by_block[ts].append(cl)
        for cs in cl.club_seasons:
            canon_by_club_block[cs].append(cl)

    # Also build parent-club fallback blocks for first<->reserve movement
    all_blocks: list[tuple[str, tuple[str, str], list[int], list[CanonicalPlayerClusterInput]]] = []
    seen_block_pairs: set[tuple[str, str, str]] = set()
    for blk in sorted(set(tm_by_block) & set(canon_by_block)):
        pids = sorted(tm_by_block[blk])
        ccls = sorted(canon_by_block[blk], key=lambda c: c.entity_id)
        if pids and ccls:
            all_blocks.append(("team_season", blk, pids, ccls))
            seen_block_pairs.add(("team_season", blk[0], blk[1]))
    for cblk in sorted(set(tm_by_club_block) & set(canon_by_club_block)):
        pids = sorted(tm_by_club_block[cblk])
        ccls = sorted(canon_by_club_block[cblk], key=lambda c: c.entity_id)
        if pids and ccls:
            all_blocks.append(("club_season", cblk, pids, ccls))

    # Aggregate best Stage 1 pair features across shared blocks
    stage1_pairs: dict[tuple[int, str], dict[str, Any]] = {}
    stage1_margins: dict[tuple[int, str], list[float]] = defaultdict(list)
    for kind, blk, pids, ccls in all_blocks:
        # Guard against unexpectedly huge blocks
        if len(pids) * len(ccls) > 25_000:
            continue
        result.squad_blocks_solved += 1
        n_l = len(pids)
        n_r = len(ccls)
        # Rectangular Hungarian with explicit dummy unmatched columns for every TM row
        cost = np.full((n_l, n_r + n_l), 1.0 - _DUMMY_BLOCK_SCORE, dtype=np.float64)
        feats_mat: list[list[dict[str, Any]]] = []
        raw_mat = np.full((n_l, n_r), -1.0, dtype=np.float64)

        for i, pid in enumerate(pids):
            tm = tm_by_id[pid]
            ivs = intervals_by_pid.get(pid, ())
            b_shirt = tm_by_block[blk].get(pid) if kind == "team_season" else None
            row_feats: list[dict[str, Any]] = []
            for j, cl in enumerate(ccls):
                b_shirts_c = cl.shirt_by_team_season.get(blk, frozenset()) if kind == "team_season" else frozenset()
                feat = _score_squad_block_pair(
                    tm,
                    cl,
                    ivs,
                    block_shirt_tm=b_shirt,
                    block_shirts_canon=b_shirts_c,
                    reep=reep,
                    use_reep_evidence=use_reep_evidence,
                )
                row_feats.append(feat)
                sc = feat["raw_score"]
                raw_mat[i, j] = sc
                if sc >= _DUMMY_BLOCK_SCORE and feat["veto_code"] is None:
                    cost[i, j] = 1.0 - sc
                else:
                    cost[i, j] = 10.0  # force dummy over weak/vetoed pair
            feats_mat.append(row_feats)

        row_ind, col_ind = linear_sum_assignment(cost)
        for i, j in zip(row_ind, col_ind):
            if j >= n_r:
                # Matched to dummy node (unassigned)
                continue
            pid = pids[i]
            cl = ccls[j]
            feat = feats_mat[i][j]
            if feat["raw_score"] < 0.55 and feat["veto_code"] is None:
                continue
            # Compute deterministic margin_vs_second against best non-assigned rival in row & column
            sc = raw_mat[i, j]
            row_rivals = [raw_mat[i, jj] for jj in range(n_r) if jj != j and raw_mat[i, jj] > -0.5]
            col_rivals = [raw_mat[ii, j] for ii in range(n_l) if ii != i and raw_mat[ii, j] > -0.5]
            best_rival = max(
                max(row_rivals) if row_rivals else 0.0,
                max(col_rivals) if col_rivals else 0.0,
            )
            margin = round(max(0.0, float(sc) - float(max(0.0, best_rival))), 4)
            key = (pid, cl.entity_id)
            prev = stage1_pairs.get(key)
            if prev is None or feat["raw_score"] > prev["raw_score"]:
                feat_copy = dict(feat)
                feat_copy["stage"] = "squad_bipartite"
                feat_copy["block_kind"] = kind
                feat_copy["block_key"] = f"{blk[0]}|{blk[1]}"
                feat_copy["calibrated_probability"] = None
                feat_copy["splink_model_version"] = None
                feat_copy["splink_version"] = None
                stage1_pairs[key] = feat_copy
            stage1_margins[key].append(margin)

        # Also record hard-vetoed high-name pairs so DOB/brother conflicts appear in review_item!
        for i, pid in enumerate(pids):
            for j, cl in enumerate(ccls):
                feat = feats_mat[i][j]
                if feat["veto_code"] in ("confirmed_dob_conflict", "brother_first_name_conflict"):
                    if feat["name_sim"] >= 0.75 or (feat["veto_code"] == "brother_first_name_conflict" and feat["dob_relation"] == "exact_match"):
                        key = (pid, cl.entity_id)
                        if key not in stage1_pairs:
                            feat_copy = dict(feat)
                            feat_copy["stage"] = "squad_bipartite"
                            feat_copy["block_kind"] = kind
                            feat_copy["block_key"] = f"{blk[0]}|{blk[1]}"
                            feat_copy["calibrated_probability"] = None
                            feat_copy["splink_model_version"] = None
                            feat_copy["splink_version"] = None
                            stage1_pairs[key] = feat_copy
                            stage1_margins[key].append(0.0)

    result.stage1_candidates = len(stage1_pairs)

    # First-pass evaluation on Stage 1 to know which TM/canonical players are still unmatched
    # for the Splink tail scorer.
    stage1_tentative_tm: set[int] = set()
    stage1_tentative_canon: set[str] = set()
    candidate_decisions: list[dict[str, Any]] = []

    for (pid, eid) in sorted(stage1_pairs):
        tm = tm_by_id[pid]
        cl = canon_by_eid[eid]
        feat = stage1_pairs[(pid, eid)]
        margin = max(stage1_margins[(pid, eid)]) if stage1_margins[(pid, eid)] else 0.0
        status, tier, veto_code, rev_reason = _evaluate_pair_policy(
            stage="squad_bipartite",
            tm=tm,
            cl=cl,
            feat=feat,
            margin_vs_second=margin,
            calibrated_prob=None,
            min_margin=min_margin,
            tier_b_min_prob=tier_b_min_prob,
            tier_c_min_prob=tier_c_min_prob,
        )
        candidate_decisions.append(
            {
                "stage": "squad_bipartite",
                "pid": pid,
                "eid": eid,
                "feat": feat,
                "margin": margin,
                "prob": None,
                "status": status,
                "tier": tier,
                "veto_code": veto_code,
                "rev_reason": rev_reason,
            }
        )
        if status == "accepted":
            stage1_tentative_tm.add(pid)
            stage1_tentative_canon.add(eid)

    # 4. Stage 2 — Splink 5.0.0 Fellegi-Sunter + TF + EM tail scorer on unmatched players
    seen_stage1_keys = set(stage1_pairs.keys())
    del stage1_pairs, stage1_margins, all_blocks, tm_by_block, canon_by_block, tm_by_club_block, canon_by_club_block
    gc.collect()
    if enable_splink_tail:
        unmatched_tm = [p for p in ordered_tm if p.player_id not in stage1_tentative_tm]
        unmatched_canon = [c for c in clusters if c.entity_id not in stage1_tentative_canon]
        tm_splink_recs: list[SplinkPlayerRecord] = [
            make_splink_record(
                unique_id=f"tm:{p.player_id}",
                player_name=p.player_name,
                dob=p.dob_iso,
                dob_source_field="transfermarkt_players.dob",
                nationality_code=p.nat_code,
                position_group=p.pos_group,
                height_cm=p.height_cm,
            )
            for p in unmatched_tm
        ]
        canon_splink_recs: list[SplinkPlayerRecord] = [
            make_splink_record(
                unique_id=c.entity_id,
                player_name=c.canonical_name,
                dob=c.primary_dob,
                dob_source_field="canonical.confirmed_dob" if c.primary_dob else ("fbref.birth_year" if c.primary_birth_year else None),
                birth_year=c.primary_birth_year,
                nationality_code=c.primary_nat,
                position_group=c.primary_pos,
                height_cm=c.median_height_cm,
            )
            for c in unmatched_canon
        ]
        splink_res = score_tm_tail_with_splink(
            tm_splink_recs,
            canon_splink_recs,
            min_probability=tier_d_min_prob,
            memory_limit=splink_memory_limit,
            threads=splink_threads,
            spill_dir=spill_dir,
        )
        result.splink_em_sessions = splink_res.em_sessions_run
        result.splink_model_version = splink_res.model_version
        result.splink_version = splink_res.splink_version
        result.stage2_splink_candidates = len(splink_res.candidates)

        for sc in splink_res.candidates:
            pid = int(sc.tm_unique_id.removeprefix("tm:"))
            eid = sc.canon_unique_id
            if (pid, eid) in seen_stage1_keys:
                continue
            tm = tm_by_id[pid]
            cl = canon_by_eid[eid]
            ivs = intervals_by_pid.get(pid, ())
            feat = _score_squad_block_pair(
                tm,
                cl,
                ivs,
                block_shirt_tm=None,
                block_shirts_canon=frozenset(),
                reep=reep,
                use_reep_evidence=use_reep_evidence,
            )
            feat["stage"] = "splink_tail"
            feat["calibrated_probability"] = sc.match_probability
            feat["splink_match_weight"] = sc.match_weight
            feat["splink_model_version"] = sc.model_version
            feat["splink_version"] = sc.splink_version
            feat["splink_levels"] = sc.comparison_levels
            # Override raw_score with Splink match_weight / probability metadata
            feat["raw_score"] = round(sc.match_weight, 4)

            status, tier, veto_code, rev_reason = _evaluate_pair_policy(
                stage="splink_tail",
                tm=tm,
                cl=cl,
                feat=feat,
                margin_vs_second=sc.margin_vs_second,
                calibrated_prob=sc.match_probability,
                min_margin=min_margin,
                tier_b_min_prob=tier_b_min_prob,
                tier_c_min_prob=tier_c_min_prob,
            )
            candidate_decisions.append(
                {
                    "stage": "splink_tail",
                    "pid": pid,
                    "eid": eid,
                    "feat": feat,
                    "margin": sc.margin_vs_second,
                    "prob": sc.match_probability,
                    "status": status,
                    "tier": tier,
                    "veto_code": veto_code,
                    "rev_reason": rev_reason,
                }
            )
        del splink_res, tm_splink_recs, canon_splink_recs
        gc.collect()

    # 5. Global 1-to-1 exclusivity & same-source duplicate guard across accepted candidates
    accepted_raw = [c for c in candidate_decisions if c["status"] == "accepted"]
    review_items_pending: list[dict[str, Any]] = []

    # Manual overrides take unconditional precedence (still validated against DOB conflict in caller audit)
    accepted_by_tm: dict[int, str] = {}
    accepted_meta_by_tm: dict[int, dict[str, Any]] = {}
    used_canon_eids: set[str] = set()
    persisted_tm_by_canon_eid: dict[str, set[SourceRefKey]] = defaultdict(set)
    for ek, ep in existing_assertions.items():
        if (
            (ek.source_system, ek.source_id_type, ek.source_scope) == ("transfermarkt", "player_id", "global")
            and ep.get("status") == "active"
        ):
            persisted_tm_by_canon_eid[_follow_redir(str(ep["entity_id"]))].add(ek)

    for rk, target_eid in sorted(manual_overrides.items()):
        if rk in tm_by_ref and target_eid in canon_by_eid:
            pid = tm_by_ref[rk].player_id
            accepted_by_tm[pid] = target_eid
            used_canon_eids.add(target_eid)
            accepted_meta_by_tm[pid] = {
                "stage": "manual_override",
                "tier": "A",
                "prob": 1.0,
                "margin": 1.0,
                "feat": {"method": "manual_override", "dob_relation": "manual"},
            }

    # Resolve remaining accepted pairs deterministically (Stage 1 before Stage 2, highest score/prob first)
    def _rank_cand(c: dict[str, Any]) -> tuple:
        return (
            0 if c["stage"] == "squad_bipartite" else 1,
            0 if c["tier"] == "A" else 1,
            -(float(c["prob"]) if c["prob"] is not None else float(c["feat"]["raw_score"])),
            -float(c["margin"]),
            c["pid"],
            c["eid"],
        )

    # Group conflicts where two TM IDs compete for the same canonical entity
    claims_by_eid: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for c in sorted(accepted_raw, key=_rank_cand):
        if c["pid"] in accepted_by_tm:
            continue
        if (
            c["eid"] in used_canon_eids
            or bool(persisted_tm_by_canon_eid.get(c["eid"], set()) - {tm_by_id[c["pid"]].ref_key})
        ):
            review_items_pending.append(
                {
                    "reason_code": "same_source_duplicate_id",
                    "left_ref": tm_by_id[c["pid"]].ref_key.as_token(),
                    "right_ref": c["eid"],
                    "stratum": canon_by_eid[c["eid"]].stratum,
                    "details": {"stage": c["stage"], "note": "canonical entity already linked to another TM player"},
                }
            )
            c["status"] = "queued"
            c["tier"] = "D"
            c["rev_reason"] = "same_source_duplicate_id"
            continue
        claims_by_eid[c["eid"]].append(c)

    for eid in sorted(claims_by_eid):
        claimants = sorted(claims_by_eid[eid], key=_rank_cand)
        if len(claimants) > 1:
            # Two distinct TM IDs competing for the SAME canonical player -> NEVER auto-merge both!
            # Hold all competing claimants in review_item (`same_source_duplicate_id`).
            for clm in claimants:
                clm["status"] = "queued"
                clm["tier"] = "D"
                clm["rev_reason"] = "same_source_duplicate_id"
                review_items_pending.append(
                    {
                        "reason_code": "same_source_duplicate_id",
                        "left_ref": tm_by_id[clm["pid"]].ref_key.as_token(),
                        "right_ref": eid,
                        "stratum": canon_by_eid[eid].stratum,
                        "details": {
                            "rival_tm_ids": sorted(x["pid"] for x in claimants),
                            "stage": clm["stage"],
                        },
                    }
                )
            continue
        chosen = claimants[0]
        if chosen["pid"] in accepted_by_tm:
            continue
        accepted_by_tm[chosen["pid"]] = eid
        used_canon_eids.add(eid)
        accepted_meta_by_tm[chosen["pid"]] = chosen

    # Also emit review items for within-source TM duplicates (same name + exact non-Jan1 DOB)
    for p1, p2, dkey in dup_pairs:
        review_items_pending.append(
            {
                "reason_code": "same_source_duplicate_id",
                "left_ref": p1.ref_key.as_token(),
                "right_ref": p2.ref_key.as_token(),
                "stratum": "lower_leagues",
                "details": {"dup_key": dkey, "tm_name_1": p1.player_name, "tm_name_2": p2.player_name},
            }
        )

    # 6. Persist candidate_pair, evidence, source_ref_assertion, review_item idempotently
    agg_stats = {
        "created_entities": 0,
        "added_xrefs": 0,
        "reactivated_xrefs": 0,
        "merges": 0,
        "evidence_rows": 0,
        "unchanged": 0,
    }

    def _merge_stats(s: dict[str, int]) -> None:
        for k, v in s.items():
            agg_stats[k] = agg_stats.get(k, 0) + v

    buf = BulkWriteBuffer(store)
    buf.preload()
    store._buffer = buf
    try:
        # Persist candidate pairs & evidence for accepted, queued, and hard-vetoed pairs
        cp_id_by_pair: dict[tuple[int, str], str] = {}
        for c in candidate_decisions:
            pid, eid = c["pid"], c["eid"]
            tm = tm_by_id[pid]
            cl = canon_by_eid[eid]
            if c["status"] == "rejected":
                result.rejected_hard_veto += 1
            elif c["status"] == "queued":
                result.review_routed += 1
                if c["rev_reason"]:
                    review_items_pending.append(
                        {
                            "reason_code": c["rev_reason"],
                            "left_ref": tm.ref_key.as_token(),
                            "right_ref": cl.anchor_ref.as_token(),
                            "stratum": cl.stratum,
                            "details": {
                                "canon_entity_id": eid,
                                "stage": c["stage"],
                                "dob_relation": c["feat"]["dob_relation"],
                                "name_sim": c["feat"]["name_sim"],
                                "calibrated_probability": c["prob"],
                                "margin_vs_second": c["margin"],
                                "splink_model_version": c["feat"].get("splink_model_version"),
                            },
                        }
                    )

            cp_tuple = (
                tm.ref_key.source_system, tm.ref_key.source_id_type, tm.ref_key.source_scope, tm.ref_key.source_id,
                cl.anchor_ref.source_system, cl.anchor_ref.source_id_type, cl.anchor_ref.source_scope, cl.anchor_ref.source_id,
            )
            if cp_tuple in existing_cp_keys:
                continue

            # Persist accepted, queued, and vetoed pairs (skip noise rejections with no veto)
            if c["status"] == "rejected" and not c["veto_code"] and not c["rev_reason"]:
                continue

            cp_id = f"cnd_{str(ULID()).lower()}"
            cp_id_by_pair[(pid, eid)] = cp_id
            record_candidate_pair(
                store,
                run_id=run_id,
                entity_type="player",
                left_key=tm.ref_key,
                right_key=cl.anchor_ref,
                stratum=cl.stratum,
                raw_score=float(c["feat"]["raw_score"]),
                calibrated_probability=float(c["prob"]) if c["prob"] is not None else None,
                margin_vs_second=float(c["margin"]),
                confidence_tier=c["tier"],
                veto_code=c["veto_code"],
                decision_status=c["status"],
                features=c["feat"],
                candidate_pair_id=cp_id,
            )
            existing_cp_keys.add(cp_tuple)
            if c["status"] == "accepted":
                ev_src = "splink_tail" if c["stage"] == "splink_tail" else "tm_squad_interval"
                record_evidence(
                    store,
                    candidate_pair_id=cp_id,
                    evidence_source=ev_src,
                    evidence_type=c["stage"],
                    weight=float(c["prob"]) if c["prob"] is not None else float(c["feat"]["raw_score"]),
                    supports_link=True,
                    payload={
                        "dob_relation": c["feat"]["dob_relation"],
                        "name_sim": c["feat"]["name_sim"],
                        "has_direct_team_overlap": c["feat"]["has_direct_team_overlap"],
                        "has_loan_overlap": c["feat"]["has_loan_overlap"],
                        "nat_rel": c["feat"]["nat_rel"],
                        "splink_model_version": c["feat"].get("splink_model_version"),
                        "reep_match": c["feat"].get("reep_match"),
                    },
                )
                agg_stats["evidence_rows"] += 1

        # Persist accepted TM -> canonical `plr_` links
        for pid in sorted(accepted_by_tm):
            eid = accepted_by_tm[pid]
            meta = accepted_meta_by_tm[pid]
            tm = tm_by_id[pid]
            result.accepted_total += 1
            if meta["stage"] == "squad_bipartite":
                result.accepted_stage1 += 1
            elif meta["stage"] == "splink_tail":
                result.accepted_stage2_splink += 1
            if meta["tier"] == "A":
                result.accepted_tier_a += 1
            else:
                result.accepted_tier_b += 1

            prev = existing_assertions.get(tm.ref_key)
            if prev is not None and prev["status"] == "active" and _follow_redir(prev["entity_id"]) == eid:
                agg_stats["unchanged"] += 1
                continue

            cp_id = cp_id_by_pair.get((pid, eid))
            if cp_id is None:
                # Look up or create fallback evidence anchor for manual override / pre-existing candidate_pair
                cp_id = f"cnd_{str(ULID()).lower()}"
                record_evidence(
                    store,
                    candidate_pair_id=cp_id,
                    evidence_source="manual_override" if meta["stage"] == "manual_override" else meta["stage"],
                    evidence_type=meta["stage"],
                    weight=float(meta["prob"]) if meta["prob"] is not None else 1.0,
                    supports_link=True,
                    payload={"tm_player_id": pid, "canon_entity_id": eid},
                )
                agg_stats["evidence_rows"] += 1

            now = datetime.utcnow()
            dec_id = f"dec_{str(ULID()).lower()}"
            asrt_id = f"asr_{str(ULID()).lower()}"
            method = (
                "manual_override"
                if meta["stage"] == "manual_override"
                else ("tm_splink_tail" if meta["stage"] == "splink_tail" else "tm_squad_interval")
            )
            buf.rows["decision_log"].append(
                (
                    dec_id,
                    "add_xref",
                    "player",
                    None,
                    eid,
                    tm.ref_key.source_system,
                    tm.ref_key.source_id_type,
                    tm.ref_key.source_scope,
                    tm.ref_key.source_id,
                    meta["tier"],
                    method,
                    json.dumps(
                        {
                            "evidence_candidate_pair_id": cp_id,
                            "stage": meta["stage"],
                            "splink_model_version": meta["feat"].get("splink_model_version"),
                        },
                        sort_keys=True,
                    ),
                    policy_ver,
                    TM_PLAYER_ALGO_VERSION,
                    run_id,
                    "system",
                    now,
                )
            )
            buf.rows["source_ref_assertion"].append(
                (
                    asrt_id,
                    tm.ref_key.source_system,
                    tm.ref_key.source_id_type,
                    tm.ref_key.source_scope,
                    tm.ref_key.source_id,
                    eid,
                    "player",
                    "active",
                    meta["tier"],
                    method,
                    float(meta["prob"]) if meta["prob"] is not None else None,
                    dec_id,
                    prev["assertion_id"] if prev else None,
                    now,
                    run_id,
                )
            )
            agg_stats["added_xrefs"] += 1

        # Persist unmatched TM players as standalone provisional entities (never blocking!)
        if create_standalone_for_unmatched:
            for tm in ordered_tm:
                if tm.player_id in accepted_by_tm:
                    continue
                result.standalone_provisional += 1
                prev = existing_assertions.get(tm.ref_key)
                if prev is not None and prev["status"] == "active":
                    agg_stats["unchanged"] += 1
                    continue
                rec = SourceRefRecord(
                    key=tm.ref_key,
                    entity_type="player",
                    canonical_name=tm.player_name,
                    gender=tm.gender,
                    age_group="unknown",
                    country_code=tm.nat_code,
                    is_provisional=True,
                    confidence_tier="D",
                    link_method="tm_unmatched_provisional",
                    calibrated_probability=None,
                )
                _, st = reconcile_cluster(
                    store,
                    run_id,
                    "player",
                    [rec],
                    canonical_name=tm.player_name,
                    gender=tm.gender,
                    age_group="unknown",
                    country_code=tm.nat_code,
                    is_provisional=True,
                    reason_code="tm_unmatched_provisional",
                    policy_version=policy_ver,
                    algorithm_version=TM_PLAYER_ALGO_VERSION,
                    existing_assertions_map=existing_assertions,
                    redirect_map=existing_redirects,
                )
                _merge_stats(st)

        # Mark disappeared TM player_ids as stale without deleting entities (P0 I7!)
        if mark_stale_missing:
            for rk, prev in sorted(existing_assertions.items()):
                if (
                    rk.source_system == "transfermarkt"
                    and rk.source_id_type == "player_id"
                    and prev["entity_type"] == "player"
                    and prev["status"] == "active"
                    and rk not in tm_by_ref
                ):
                    now = datetime.utcnow()
                    dec_id = f"dec_{str(ULID()).lower()}"
                    asrt_id = f"asr_{str(ULID()).lower()}"
                    buf.rows["decision_log"].append(
                        (
                            dec_id,
                            "mark_stale",
                            "player",
                            prev["entity_id"],
                            None,
                            rk.source_system,
                            rk.source_id_type,
                            rk.source_scope,
                            rk.source_id,
                            None,
                            "missing_source_id",
                            json.dumps({"note": "TM player ID disappeared from slice; entity preserved"}, sort_keys=True),
                            policy_ver,
                            TM_PLAYER_ALGO_VERSION,
                            run_id,
                            "system",
                            now,
                        )
                    )
                    buf.rows["source_ref_assertion"].append(
                        (
                            asrt_id,
                            rk.source_system,
                            rk.source_id_type,
                            rk.source_scope,
                            rk.source_id,
                            prev["entity_id"],
                            "player",
                            "stale",
                            prev.get("confidence_tier", "D"),
                            "source_removed_stale",
                            None,
                            dec_id,
                            prev["assertion_id"],
                            now,
                            run_id,
                        )
                    )
                    result.marked_stale += 1

        # Deduplicated review queue items
        for rev in review_items_pending:
            _, created = add_review_item_deduped(
                store,
                queue="player",
                entity_type="player",
                reason_code=rev["reason_code"],
                run_id=run_id,
                stratum=rev.get("stratum"),
                left_ref=rev["left_ref"],
                right_ref=rev["right_ref"],
                details=rev.get("details"),
            )
            if created:
                result.review_items_created += 1

        buf.flush()
    finally:
        store._buffer = None

    del buf, candidate_decisions, claims_by_eid
    store.trim_memory()

    result.store_stats = agg_stats
    if verify_invariants:
        tm_dob_drift_pairs: list[tuple[SourceRefKey, CanonicalPlayerClusterInput, TMPlayerInput]] = []
        result.invariants = verify_tm_player_invariants(
            store,
            tm_players_by_ref=tm_by_ref,
            canon_clusters_by_eid=canon_by_eid,
            preexisting_tm_eid_by_ref=preexisting_tm_eid_by_ref,
            drift_pairs_out=tm_dob_drift_pairs,
        )
        for rk, cl, tm in tm_dob_drift_pairs:
            l_tok = rk.as_token()
            r_tok = cl.anchor_ref.as_token()
            _, created = add_review_item_deduped(
                store,
                queue="player",
                entity_type="player",
                reason_code="persisted_dob_drift",
                run_id=run_id,
                stratum=cl.stratum,
                priority=25,
                left_ref=min(l_tok, r_tok),
                right_ref=max(l_tok, r_tok),
                details={
                    "tm_name": tm.player_name,
                    "tm_dob": str(tm.dob) if tm.dob else None,
                    "cluster_name": cl.canonical_name,
                    "cluster_dobs": list(cl.confirmed_dobs),
                    "entity_id": cl.entity_id,
                },
            )
            if created:
                result.review_items_created += 1
    result.wall_seconds = round(time.monotonic() - t0, 3)
    return result
