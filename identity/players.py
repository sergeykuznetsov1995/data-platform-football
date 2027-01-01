"""P2 player resolution via 1-to-1 match lineup Hungarian matching & commit-late clustering (#2887).

Implements:
- Per-(match, team) anchor selection by completeness (tiebreak: WS -> FM -> SS -> ESPN -> FBref)
- Rectangular 1-to-1 Hungarian assignment (scipy.optimize.linear_sum_assignment) with rejection
  threshold and deterministic tie-breaking
- Secondary matching of unmatched slots across non-anchor sources
- Season-batched execution keeping raw slot buffers bounded
- Hard cannot-link constraints (same-team AND opposing-team slots in the same match)
- Commit-late whole-cluster validation & weakest-edge breaking to identity.review_item
- Full hard vetoes (cannot-link, gender/age isolation, confirmed DOB conflict exempting
  fbref.birth_year & Jan-1 placeholder, within-source duplicate IDs per P0 policy)
- Reep v1 evidence toggle (ON/OFF ablation) — never bypasses hard vetoes
- Idempotent persistence against IdentityStore (0-diff replay across all 14 tables)
"""

from __future__ import annotations

import gc
import json
import sys
import time
from collections import defaultdict
from dataclasses import dataclass
from typing import Any, Iterable, Mapping, Sequence

import numpy as np
from scipy.optimize import linear_sum_assignment

from identity.backbone import _load_existing_state_maps, _record_conflict_and_review
from identity.ids import EntityType, SourceRefKey, build_persisted_entity_ref_index
from identity.player_models import (
    ANCHOR_TIEBREAK_RANK,
    AggregatedPlayerEdge,
    LineupSlotInput,
    PlayerProfileSummary,
    PlayerResolutionResult,
    ReepPlayerBridgeIndex,
    SlotAssignment,
    check_namespace_compatibility,
    compare_dobs,
    compare_nationalities,
    compare_positions,
    is_global_player_ref,
    normalize_position_group,
    parse_person_name,
    same_namespace,
    score_person_names,
)
from identity.store import (
    BulkWriteBuffer,
    IdentityStore,
    MergeCandidateMeta,
    SourceRefRecord,
    reconcile_cluster,
)

POLICY_VERSION = "2026-12-26.1"
ALGORITHM_VERSION = "identity-p2-players-0.1.0"

_INVALID_COST = 1e6
_TIE_EPS_SCALE = 1e-9
_EMPTY_FEATURES: dict[str, Any] = {}

# Thresholds aligned with configs/identity/policy.yaml
DEFAULT_REJECT_THRESHOLD = 0.60
DEFAULT_MIN_MARGIN = 0.15
DEFAULT_SINGLE_MATCH_ACCEPT = 0.80
DEFAULT_MULTI_MATCH_ACCEPT = 0.72
DEFAULT_TIER_A_SCORE = 0.90


def _team_bucket_key(slot: LineupSlotInput) -> str:
    """Group slots belonging to the same team inside a match (neutral-venue safe)."""
    if slot.canonical_team_id:
        return f"team:{slot.canonical_team_id}"
    side = (slot.team_side or "").strip().lower()
    if side in ("home", "away"):
        return f"side:{side}"
    return f"raw:{slot.source_system}:{slot.source_team_id}"


def _is_opposing_team_buckets(
    buckets_a: Iterable[str] | str,
    buckets_b: Iterable[str] | str,
) -> bool:
    """Return True only when both sides have resolved teams/sides that do not overlap.

    Unresolved ``raw:...`` fallback buckets (e.g. FBref rows missing both
    ``canonical_team_id`` and ``team_side``) are never treated as opposing teams.
    """
    iter_a = (buckets_a,) if isinstance(buckets_a, str) else buckets_a
    iter_b = (buckets_b,) if isinstance(buckets_b, str) else buckets_b
    res_a = {b for b in iter_a if b and not b.startswith("raw:")}
    res_b = {b for b in iter_b if b and not b.startswith("raw:")}
    if not res_a or not res_b:
        return False
    teams_a = {b for b in res_a if b.startswith("team:")}
    teams_b = {b for b in res_b if b.startswith("team:")}
    if teams_a and teams_b:
        return teams_a.isdisjoint(teams_b)
    sides_a = {b for b in res_a if b.startswith("side:")}
    sides_b = {b for b in res_b if b.startswith("side:")}
    if sides_a and sides_b:
        return sides_a.isdisjoint(sides_b)
    if (teams_a and sides_b) or (sides_a and teams_b):
        return False
    return res_a.isdisjoint(res_b)


def _dedup_source_slots(slots: Sequence[LineupSlotInput]) -> list[LineupSlotInput]:
    """Deduplicate repeated rows of the same player slot within a (source, match, team)."""
    by_key: dict[SourceRefKey, LineupSlotInput] = {}
    for s in sorted(slots, key=lambda r: r.sort_key()):
        rk = s.ref_key()
        prev = by_key.get(rk)
        if prev is None:
            by_key[rk] = s
            continue
        # Keep the richer observation deterministically
        prev_rich = (
            int(prev.shirt_number is not None),
            int(bool(prev.position_raw)),
            int(prev.minutes_played is not None or prev.sub_in_minute is not None or prev.sub_out_minute is not None),
            int(bool(prev.dob)),
        )
        cur_rich = (
            int(s.shirt_number is not None),
            int(bool(s.position_raw)),
            int(s.minutes_played is not None or s.sub_in_minute is not None or s.sub_out_minute is not None),
            int(bool(s.dob)),
        )
        if cur_rich > prev_rich:
            by_key[rk] = s
    return [by_key[k] for k in sorted(by_key)]


def _completeness_tuple(source_system: str, slots: Sequence[LineupSlotInput]) -> tuple[int, int, int, int]:
    """Rank lineup sources by completeness in a specific match; tiebreak WS->FM->SS->ESPN->FBref."""
    n_slots = len(slots)
    n_shirts = sum(1 for s in slots if s.shirt_number is not None and 1 <= s.shirt_number <= 99)
    n_mins = sum(
        1
        for s in slots
        if s.minutes_played is not None or s.sub_in_minute is not None or s.sub_out_minute is not None
    )
    rank = ANCHOR_TIEBREAK_RANK.get(source_system.lower(), 99)
    return (n_slots, n_shirts, n_mins, -rank)


def select_lineup_anchor(
    slots_by_source: dict[str, list[LineupSlotInput]],
) -> str:
    """Pick the most complete source for this (match, team); tiebreak WS->FM->SS->ESPN->FBref."""
    if not slots_by_source:
        raise ValueError("Cannot select anchor from empty slots_by_source")
    return max(
        sorted(slots_by_source),
        key=lambda src: _completeness_tuple(src, slots_by_source[src]),
    )


def _minute_match(a: int | None, b: int | None, *, tol: int = 2) -> bool | None:
    if a is None or b is None:
        return None
    return abs(int(a) - int(b)) <= tol


def _minutes_sequence_overlap(
    seq_a: tuple[int, ...],
    seq_b: tuple[int, ...],
    *,
    tol: int = 2,
) -> bool:
    for ma in seq_a:
        for mb in seq_b:
            if abs(int(ma) - int(mb)) <= tol:
                return True
    return False


def _canonical_pair(
    a: SourceRefKey,
    b: SourceRefKey,
) -> tuple[SourceRefKey, SourceRefKey]:
    return (a, b) if a <= b else (b, a)


def _canonical_pair_with_names(
    lk: SourceRefKey,
    ln: str,
    rk: SourceRefKey,
    rn: str,
) -> tuple[SourceRefKey, str, SourceRefKey, str]:
    if lk <= rk:
        return lk, ln, rk, rn
    return rk, rn, lk, ln


@dataclass(frozen=True, slots=True)
class PairScore:
    score: float
    name_sim: float
    shirt_exact: bool
    sub_exact: bool
    event_exact: bool
    dob_relation: str
    nationality_relation: str
    position_relation: str
    first_name_conflict: bool
    is_mononym_match: bool
    reep_match: bool | None
    veto_code: str | None
    review_reason: str | None
    features: dict[str, Any]


def score_slot_pair(
    left: LineupSlotInput,
    right: LineupSlotInput,
    *,
    reep: ReepPlayerBridgeIndex | None = None,
    use_reep_evidence: bool = False,
    include_features: bool = True,
) -> PairScore:
    """Score two lineup slots from different sources inside the same (match, team)."""
    # 1. Hard veto: gender / age-group isolation
    lg = (left.gender or "").strip().lower()
    rg = (right.gender or "").strip().lower()
    if lg in ("male", "female") and rg in ("male", "female") and lg != rg:
        return PairScore(
            score=0.0, name_sim=0.0, shirt_exact=False, sub_exact=False, event_exact=False,
            dob_relation="missing", nationality_relation="missing", position_relation="unknown",
            first_name_conflict=False, is_mononym_match=False, reep_match=None,
            veto_code="gender_age_group_isolation", review_reason="gender_age_group_isolation",
            features=({"lg": lg, "rg": rg} if include_features else _EMPTY_FEATURES),
        )
    la = (left.age_group or "").strip().lower()
    ra = (right.age_group or "").strip().lower()
    if la and ra and la != "unknown" and ra != "unknown" and la != ra:
        return PairScore(
            score=0.0, name_sim=0.0, shirt_exact=False, sub_exact=False, event_exact=False,
            dob_relation="missing", nationality_relation="missing", position_relation="unknown",
            first_name_conflict=False, is_mononym_match=False, reep_match=None,
            veto_code="gender_age_group_isolation", review_reason="gender_age_group_isolation",
            features=({"la": la, "ra": ra} if include_features else _EMPTY_FEATURES),
        )

    # 2. Name similarity (NFKD, transliteration, nicknames, mononyms, brother/namesake guard)
    name_sim, first_name_conflict, is_mononym = score_person_names(left.player_name, right.player_name)

    # 3. DOB comparison (exempts fbref.birth_year & Jan-1 placeholder; distinguishes transposition)
    dob_rel, dob_delta = compare_dobs(
        left.dob,
        left.dob_source_field,
        right.dob,
        right.dob_source_field,
        left_birth_year=left.birth_year,
        right_birth_year=right.birth_year,
    )
    if dob_rel == "confirmed_conflict":
        return PairScore(
            score=0.0, name_sim=name_sim, shirt_exact=False, sub_exact=False, event_exact=False,
            dob_relation=dob_rel, nationality_relation="missing", position_relation="unknown",
            first_name_conflict=first_name_conflict, is_mononym_match=is_mononym, reep_match=None,
            veto_code="confirmed_dob_conflict", review_reason="confirmed_dob_conflict",
            features=({"left_dob": left.dob, "right_dob": right.dob} if include_features else _EMPTY_FEATURES),
        )

    # 4. Shirt number
    shirt_exact = False
    shirt_delta = 0.0
    ls = left.shirt_number if (left.shirt_number is not None and 1 <= left.shirt_number <= 99) else None
    rs = right.shirt_number if (right.shirt_number is not None and 1 <= right.shirt_number <= 99) else None
    if ls is not None and rs is not None:
        if ls == rs:
            shirt_exact = True
            shirt_delta = 0.24
        else:
            shirt_delta = -0.18

    # 5. Starter / substitution / minutes
    role_delta = 0.0
    sub_exact = False
    if left.is_starter is not None and right.is_starter is not None:
        if left.is_starter == right.is_starter:
            role_delta += 0.07
        else:
            role_delta -= 0.14

    sub_in_match = _minute_match(left.sub_in_minute, right.sub_in_minute, tol=2)
    sub_out_match = _minute_match(left.sub_out_minute, right.sub_out_minute, tol=2)
    if sub_in_match is True or sub_out_match is True:
        sub_exact = True
        role_delta += 0.16
    else:
        if left.sub_in_minute is not None and right.sub_in_minute is not None and abs(left.sub_in_minute - right.sub_in_minute) > 10:
            role_delta -= 0.12
        if left.sub_out_minute is not None and right.sub_out_minute is not None and abs(left.sub_out_minute - right.sub_out_minute) > 10:
            role_delta -= 0.12

    if left.minutes_played is not None and right.minutes_played is not None:
        mdiff = abs(left.minutes_played - right.minutes_played)
        if mdiff <= 5:
            role_delta += 0.05
        elif mdiff >= 30:
            role_delta -= 0.08

    # 6. Position group
    l_pos = left.position_group or normalize_position_group(left.source_system, left.position_raw)
    r_pos = right.position_group or normalize_position_group(right.source_system, right.position_raw)
    pos_rel, pos_delta = compare_positions(l_pos, r_pos)

    # 7. Match events (goals, assists, cards, own goals)
    event_exact = False
    event_delta = 0.0
    if _minutes_sequence_overlap(left.goal_minutes, right.goal_minutes, tol=2):
        event_exact = True
        event_delta += 0.08
    elif left.goals > 0 and right.goals > 0 and left.goals == right.goals:
        event_exact = True
        event_delta += 0.05
    if _minutes_sequence_overlap(left.card_minutes, right.card_minutes, tol=2):
        event_exact = True
        event_delta += 0.05
    if _minutes_sequence_overlap(left.assist_minutes, right.assist_minutes, tol=2):
        event_exact = True
        event_delta += 0.05
    event_delta = min(0.12, event_delta)

    # 8. Nationality
    nat_rel, nat_delta = compare_nationalities(left.nationality_raw, right.nationality_raw)

    # 9. Reep v1 evidence (ONLY when enabled AND global IDs AND no hard veto AND no brother conflict)
    reep_match: bool | None = None
    reep_delta = 0.0
    if (
        use_reep_evidence
        and reep is not None
        and left.is_global_player_id
        and right.is_global_player_id
        and not first_name_conflict
    ):
        rel = reep.pair_relation(
            left.source_system,
            str(left.source_player_id),
            right.source_system,
            str(right.source_player_id),
        )
        if rel == "match":
            reep_match = True
            reep_delta = 0.14
        elif rel == "conflict":
            reep_match = False
            reep_delta = -0.06

    # Brother / namesake guard penalty
    brother_penalty = -0.35 if first_name_conflict else 0.0

    # Composite raw score in [0, 1]
    base_name = 0.56 * name_sim
    raw = (
        base_name
        + shirt_delta
        + role_delta
        + pos_delta
        + event_delta
        + dob_delta
        + nat_delta
        + reep_delta
        + brother_penalty
    )
    score = max(0.0, min(1.0, round(raw, 4)))

    # Sanity guard: very low name similarity requires strong independent corroboration
    if name_sim < 0.35 and not first_name_conflict:
        corroborated = (dob_rel == "exact_match") or (shirt_exact and (sub_exact or event_exact or reep_match is True))
        if not corroborated:
            score = min(score, 0.45)

    # Review reason tags
    review_reason: str | None = None
    if dob_rel == "sofascore_1day_shift":
        review_reason = "dob_sofascore_1day_shift"
    elif dob_rel == "day_month_transposition":
        review_reason = "dob_day_month_transposition"
    elif nat_rel == "mismatch" and dob_rel != "exact_match" and reep_match is not True:
        review_reason = "nationality_conflict"

    features = (
        {
            "name_sim": round(name_sim, 4),
            "shirt_left": ls,
            "shirt_right": rs,
            "shirt_exact": shirt_exact,
            "starter_left": left.is_starter,
            "starter_right": right.is_starter,
            "sub_exact": sub_exact,
            "pos_left": l_pos,
            "pos_right": r_pos,
            "pos_rel": pos_rel,
            "event_exact": event_exact,
            "dob_rel": dob_rel,
            "nat_rel": nat_rel,
            "is_mononym": is_mononym,
            "first_name_conflict": first_name_conflict,
            "reep_match": reep_match,
        }
        if include_features
        else _EMPTY_FEATURES
    )
    return PairScore(
        score=score,
        name_sim=name_sim,
        shirt_exact=shirt_exact,
        sub_exact=sub_exact,
        event_exact=event_exact,
        dob_relation=dob_rel,
        nationality_relation=nat_rel,
        position_relation=pos_rel,
        first_name_conflict=first_name_conflict,
        is_mononym_match=is_mononym,
        reep_match=reep_match,
        veto_code=None,
        review_reason=review_reason,
        features=features,
    )


def match_team_lineups_hungarian(
    anchor_slots: Sequence[LineupSlotInput],
    other_slots: Sequence[LineupSlotInput],
    *,
    reep: ReepPlayerBridgeIndex | None = None,
    use_reep_evidence: bool = False,
    reject_threshold: float = DEFAULT_REJECT_THRESHOLD,
    is_secondary_match: bool = False,
) -> tuple[list[SlotAssignment], list[SlotAssignment]]:
    """1-to-1 rectangular Hungarian assignment with rejection threshold & deterministic tiebreak.

    Returns (accepted_assignments, vetoed_high_sim_pairs).
    """
    a_sorted = _dedup_source_slots(anchor_slots)
    o_sorted = _dedup_source_slots(other_slots)
    if not a_sorted or not o_sorted:
        return [], []

    m = len(a_sorted)
    n = len(o_sorted)
    # Rectangular matrix m x (n + m): columns [n .. n+m-1] are unmatched dummy slots
    cost = np.full((m, n + m), _INVALID_COST, dtype=np.float64)
    dummy_cost = 1.0 - reject_threshold
    scores_mat = np.zeros((m, n), dtype=np.float64)
    meta_mat: list[list[PairScore]] = []
    vetoed: list[SlotAssignment] = []

    for i, a_slot in enumerate(a_sorted):
        row_meta: list[PairScore] = []
        # Deterministic unmatched dummy diagonal for row i
        cost[i, n + i] = dummy_cost + (i * _TIE_EPS_SCALE)
        for j, o_slot in enumerate(o_sorted):
            ps = score_slot_pair(
                a_slot,
                o_slot,
                reep=reep,
                use_reep_evidence=use_reep_evidence,
                include_features=False,
            )
            row_meta.append(ps)
            scores_mat[i, j] = ps.score
            if ps.veto_code is not None:
                # Report plausible high-similarity vetoed pairs for review queue visibility
                if ps.name_sim >= 0.75 or (
                    a_slot.shirt_number is not None and a_slot.shirt_number == o_slot.shirt_number and ps.name_sim >= 0.55
                ):
                    lk, ln, rk, rn = _canonical_pair_with_names(
                        a_slot.ref_key(), a_slot.player_name, o_slot.ref_key(), o_slot.player_name
                    )
                    vetoed.append(
                        SlotAssignment(
                            canonical_match_id=a_slot.canonical_match_id,
                            team_bucket=_team_bucket_key(a_slot),
                            season_key=a_slot.season_key,
                            stratum=a_slot.stratum,
                            edge_case_tags=tuple(sorted(set(a_slot.edge_case_tags) | set(o_slot.edge_case_tags))),
                            left_key=lk,
                            right_key=rk,
                            left_global=is_global_player_ref(lk),
                            right_global=is_global_player_ref(rk),
                            left_name=ln,
                            right_name=rn,
                            score=ps.score,
                            margin_vs_second=0.0,
                            name_sim=ps.name_sim,
                            shirt_exact=ps.shirt_exact,
                            sub_exact=ps.sub_exact,
                            event_exact=ps.event_exact,
                            dob_relation=ps.dob_relation,
                            nationality_relation=ps.nationality_relation,
                            position_relation=ps.position_relation,
                            first_name_conflict=ps.first_name_conflict,
                            reep_match=ps.reep_match,
                            veto_code=ps.veto_code,
                            review_reason=ps.veto_code,
                            is_secondary_match=is_secondary_match,
                            features=_EMPTY_FEATURES,
                        )
                    )
                continue
            if ps.score >= reject_threshold and not ps.first_name_conflict:
                eps = ((i * (n + 1)) + j) * _TIE_EPS_SCALE
                cost[i, j] = (1.0 - ps.score) + eps
        meta_mat.append(row_meta)

    row_ind, col_ind = linear_sum_assignment(cost)
    assignments: list[SlotAssignment] = []
    for i, j in zip(row_ind, col_ind):
        if j >= n:
            continue  # matched to dummy unmatched slot
        ps = meta_mat[i][j]
        if ps.veto_code is not None or ps.score < reject_threshold:
            continue
        # Margin against best alternative real column for row i and best alternative real row for col j
        alt_row_scores = [scores_mat[i, jj] for jj in range(n) if jj != j and meta_mat[i][jj].veto_code is None]
        alt_col_scores = [scores_mat[ii, j] for ii in range(m) if ii != i and meta_mat[ii][j].veto_code is None]
        second_best = max(alt_row_scores + alt_col_scores, default=0.0)
        margin = round(max(0.0, ps.score - second_best), 4)

        a_slot = a_sorted[i]
        o_slot = o_sorted[j]
        lk, ln, rk, rn = _canonical_pair_with_names(
            a_slot.ref_key(), a_slot.player_name, o_slot.ref_key(), o_slot.player_name
        )
        assignments.append(
            SlotAssignment(
                canonical_match_id=a_slot.canonical_match_id,
                team_bucket=_team_bucket_key(a_slot),
                season_key=a_slot.season_key,
                stratum=a_slot.stratum if a_slot.stratum != "unknown" else o_slot.stratum,
                edge_case_tags=tuple(sorted(set(a_slot.edge_case_tags) | set(o_slot.edge_case_tags))),
                left_key=lk,
                right_key=rk,
                left_global=is_global_player_ref(lk),
                right_global=is_global_player_ref(rk),
                left_name=ln,
                right_name=rn,
                score=ps.score,
                margin_vs_second=margin,
                name_sim=ps.name_sim,
                shirt_exact=ps.shirt_exact,
                sub_exact=ps.sub_exact,
                event_exact=ps.event_exact,
                dob_relation=ps.dob_relation,
                nationality_relation=ps.nationality_relation,
                position_relation=ps.position_relation,
                first_name_conflict=ps.first_name_conflict,
                reep_match=ps.reep_match,
                veto_code=None,
                review_reason=ps.review_reason,
                is_secondary_match=is_secondary_match,
                features=_EMPTY_FEATURES,
            )
        )

    assignments.sort(key=lambda a: (a.left_key, a.right_key))
    vetoed.sort(key=lambda a: (a.left_key, a.right_key))
    return assignments, vetoed


def match_team_lineups_all_sources(
    slots_by_source: dict[str, list[LineupSlotInput]],
    *,
    reep: ReepPlayerBridgeIndex | None = None,
    use_reep_evidence: bool = False,
    reject_threshold: float = DEFAULT_REJECT_THRESHOLD,
) -> tuple[str, list[SlotAssignment], list[SlotAssignment], set[SourceRefKey]]:
    """Star match from best anchor + secondary matching of unmatched slots across non-anchors.

    Returns (anchor_source, assignments, vetoed_pairs, matched_slot_refs).
    """
    cleaned = {src: _dedup_source_slots(sl) for src, sl in slots_by_source.items() if sl}
    if not cleaned:
        return "", [], [], set()
    anchor_src = select_lineup_anchor(cleaned)
    if len(cleaned) < 2:
        return anchor_src, [], [], set()

    anchor_slots = cleaned[anchor_src]
    all_assignments: list[SlotAssignment] = []
    all_vetoed: list[SlotAssignment] = []
    matched_refs: set[SourceRefKey] = set()
    unmatched_by_src: dict[str, list[LineupSlotInput]] = {}

    # 1. Primary star matching: anchor <-> each non-anchor source
    for other_src in sorted(cleaned):
        if other_src == anchor_src:
            continue
        other_slots = cleaned[other_src]
        asg, vet = match_team_lineups_hungarian(
            anchor_slots,
            other_slots,
            reep=reep,
            use_reep_evidence=use_reep_evidence,
            reject_threshold=reject_threshold,
            is_secondary_match=False,
        )
        all_assignments.extend(asg)
        all_vetoed.extend(vet)
        matched_other_refs: set[SourceRefKey] = set()
        for a in asg:
            matched_refs.add(a.left_key)
            matched_refs.add(a.right_key)
            matched_other_refs.add(a.left_key if a.left_key.source_system == other_src else a.right_key)
        leftover = [s for s in other_slots if s.ref_key() not in matched_other_refs]
        if leftover:
            unmatched_by_src[other_src] = leftover

    # 2. Secondary matching: pair leftover slots across non-anchor sources
    remaining_sources = dict(unmatched_by_src)
    while len(remaining_sources) >= 2:
        sec_anchor = select_lineup_anchor(remaining_sources)
        sec_anchor_slots = remaining_sources.pop(sec_anchor)
        for other_src in sorted(list(remaining_sources)):
            other_slots = remaining_sources[other_src]
            asg, vet = match_team_lineups_hungarian(
                sec_anchor_slots,
                other_slots,
                reep=reep,
                use_reep_evidence=use_reep_evidence,
                reject_threshold=reject_threshold,
                is_secondary_match=True,
            )
            all_assignments.extend(asg)
            all_vetoed.extend(vet)
            matched_other: set[SourceRefKey] = set()
            for a in asg:
                matched_refs.add(a.left_key)
                matched_refs.add(a.right_key)
                matched_other.add(a.left_key if a.left_key.source_system == other_src else a.right_key)
            still_left = [s for s in other_slots if s.ref_key() not in matched_other]
            if still_left:
                remaining_sources[other_src] = still_left
            else:
                remaining_sources.pop(other_src, None)

    return anchor_src, all_assignments, all_vetoed, matched_refs


# ---------------------------------------------------------------------------
# Cross-match edge aggregation & Commit-Late whole-cluster validation
# ---------------------------------------------------------------------------

def _aggregate_edges(
    pair_obs: dict[tuple[SourceRefKey, SourceRefKey], list[SlotAssignment]],
    pair_vetoed: dict[tuple[SourceRefKey, SourceRefKey], list[SlotAssignment]],
    *,
    min_margin: float = DEFAULT_MIN_MARGIN,
    single_match_accept: float = DEFAULT_SINGLE_MATCH_ACCEPT,
    multi_match_accept: float = DEFAULT_MULTI_MATCH_ACCEPT,
) -> tuple[list[AggregatedPlayerEdge], list[AggregatedPlayerEdge], list[AggregatedPlayerEdge]]:
    """Aggregate per-match slot assignments into global player edges (accepted, review, rejected)."""
    accepted: list[AggregatedPlayerEdge] = []
    review: list[AggregatedPlayerEdge] = []
    rejected: list[AggregatedPlayerEdge] = []

    all_keys = sorted(set(pair_obs) | set(pair_vetoed))
    for lk, rk in all_keys:
        # Guard: only global IDs enter cross-match aggregation
        if not is_global_player_ref(lk) or not is_global_player_ref(rk):
            continue
        check_namespace_compatibility(lk, rk, allow_local_within_match=False)

        vlist = pair_vetoed.get((lk, rk), [])
        olist = pair_obs.get((lk, rk), [])

        if vlist and not olist:
            top_v = sorted(vlist, key=lambda a: (-a.name_sim, a.canonical_match_id))[0]
            rejected.append(
                AggregatedPlayerEdge(
                    left_key=lk,
                    right_key=rk,
                    stratum=top_v.stratum,
                    edge_case_tags=top_v.edge_case_tags,
                    co_match_count=0,
                    avg_score=top_v.score,
                    max_score=top_v.score,
                    min_margin=0.0,
                    max_margin=0.0,
                    avg_name_sim=top_v.name_sim,
                    shirt_exact_matches=0,
                    sub_exact_matches=0,
                    event_exact_matches=0,
                    dob_relation=top_v.dob_relation,
                    nationality_relation=top_v.nationality_relation,
                    position_compat=top_v.position_relation != "gk_mismatch",
                    first_name_conflict=top_v.first_name_conflict,
                    reep_match=top_v.reep_match,
                    confidence_tier="D",
                    status="rejected",
                    reason_code=top_v.veto_code or "hard_veto",
                    veto_code=top_v.veto_code,
                    sample_match_id=top_v.canonical_match_id,
                    left_name=top_v.left_name,
                    right_name=top_v.right_name,
                )
            )
            continue

        # Dedup by canonical_match_id so secondary/star don't double-count the same match
        by_match: dict[str, SlotAssignment] = {}
        for obs in sorted(olist, key=lambda a: (a.canonical_match_id, -a.score)):
            if obs.canonical_match_id not in by_match:
                by_match[obs.canonical_match_id] = obs
        unique_obs = list(by_match.values())
        n_matches = len(unique_obs)
        avg_score = round(sum(o.score for o in unique_obs) / n_matches, 4)
        max_score = round(max(o.score for o in unique_obs), 4)
        min_marg = round(min(o.margin_vs_second for o in unique_obs), 4)
        max_marg = round(max(o.margin_vs_second for o in unique_obs), 4)
        avg_name = round(sum(o.name_sim for o in unique_obs) / n_matches, 4)
        shirt_hits = sum(1 for o in unique_obs if o.shirt_exact)
        sub_hits = sum(1 for o in unique_obs if o.sub_exact)
        ev_hits = sum(1 for o in unique_obs if o.event_exact)
        pos_compat = all(o.position_relation != "gk_mismatch" for o in unique_obs)
        any_fn_conflict = any(o.first_name_conflict for o in unique_obs)

        dob_rels = {o.dob_relation for o in unique_obs}
        if "confirmed_conflict" in dob_rels:
            dob_rel = "confirmed_conflict"
        elif "day_month_transposition" in dob_rels:
            dob_rel = "day_month_transposition"
        elif "sofascore_1day_shift" in dob_rels:
            dob_rel = "sofascore_1day_shift"
        elif "exact_match" in dob_rels:
            dob_rel = "exact_match"
        elif "soft_birth_year_mismatch" in dob_rels:
            dob_rel = "soft_birth_year_mismatch"
        elif "soft_birth_year_match" in dob_rels:
            dob_rel = "soft_birth_year_match"
        elif "placeholder_jan1" in dob_rels:
            dob_rel = "placeholder_jan1"
        else:
            dob_rel = "missing"

        nat_rels = {o.nationality_relation for o in unique_obs}
        if "mismatch" in nat_rels:
            nat_rel = "mismatch"
        elif "match" in nat_rels:
            nat_rel = "match"
        else:
            nat_rel = "missing"

        reep_vals = {o.reep_match for o in unique_obs if o.reep_match is not None}
        reep_match: bool | None = None
        if False in reep_vals:
            reep_match = False
        elif True in reep_vals:
            reep_match = True

        # Most frequent stratum (deterministic tiebreak)
        stratum_counts: dict[str, int] = defaultdict(int)
        all_tags: set[str] = set()
        for o in unique_obs:
            stratum_counts[o.stratum or "unknown"] += 1
            all_tags.update(o.edge_case_tags)
        stratum = sorted(stratum_counts.items(), key=lambda kv: (-kv[1], kv[0]))[0][0]
        sample = sorted(unique_obs, key=lambda o: (-o.score, o.canonical_match_id))[0]

        # Decide status & tier conservatively
        corroborated_dob_variant = (
            (
                dob_rel == "sofascore_1day_shift"
                and n_matches >= 5
                and avg_name >= 0.88
                and not any_fn_conflict
                and nat_rel != "mismatch"
                and shirt_hits >= 2
            )
            or (
                dob_rel == "day_month_transposition"
                and n_matches >= 5
                and avg_name >= 0.90
                and not any_fn_conflict
                and nat_rel != "mismatch"
                and shirt_hits >= 2
            )
        )
        veto_code: str | None = None
        review_reason: str | None = None
        if dob_rel == "confirmed_conflict":
            veto_code = "confirmed_dob_conflict"
            review_reason = "confirmed_dob_conflict"
        elif any_fn_conflict:
            review_reason = "first_name_conflict"
        elif dob_rel == "sofascore_1day_shift" and not corroborated_dob_variant:
            review_reason = "dob_sofascore_1day_shift"
        elif dob_rel == "day_month_transposition" and not corroborated_dob_variant:
            review_reason = "dob_day_month_transposition"
        elif not pos_compat and n_matches == 1 and dob_rel != "exact_match":
            review_reason = "gk_position_mismatch"
        elif nat_rel == "mismatch" and dob_rel != "exact_match" and reep_match is not True:
            review_reason = "nationality_conflict"
        elif reep_match is False and dob_rel != "exact_match" and avg_name < 0.90:
            review_reason = "reep_bridge_conflict"
        elif n_matches == 1 and avg_score < single_match_accept:
            review_reason = "borderline_lineup_score"
        elif n_matches >= 2 and avg_score < multi_match_accept:
            review_reason = "borderline_lineup_score"
        elif max_marg < min_margin and dob_rel != "exact_match" and not (n_matches >= 2 and avg_name >= 0.90):
            review_reason = "low_candidate_margin"

        if veto_code is not None:
            rejected.append(
                AggregatedPlayerEdge(
                    left_key=lk, right_key=rk, stratum=stratum, edge_case_tags=tuple(sorted(all_tags)),
                    co_match_count=n_matches, avg_score=avg_score, max_score=max_score,
                    min_margin=min_marg, max_margin=max_marg, avg_name_sim=avg_name,
                    shirt_exact_matches=shirt_hits, sub_exact_matches=sub_hits, event_exact_matches=ev_hits,
                    dob_relation=dob_rel, nationality_relation=nat_rel, position_compat=pos_compat,
                    first_name_conflict=any_fn_conflict, reep_match=reep_match,
                    confidence_tier="D", status="rejected", reason_code=veto_code, veto_code=veto_code,
                    sample_match_id=sample.canonical_match_id, left_name=sample.left_name, right_name=sample.right_name,
                )
            )
        elif review_reason is not None:
            review.append(
                AggregatedPlayerEdge(
                    left_key=lk, right_key=rk, stratum=stratum, edge_case_tags=tuple(sorted(all_tags)),
                    co_match_count=n_matches, avg_score=avg_score, max_score=max_score,
                    min_margin=min_marg, max_margin=max_marg, avg_name_sim=avg_name,
                    shirt_exact_matches=shirt_hits, sub_exact_matches=sub_hits, event_exact_matches=ev_hits,
                    dob_relation=dob_rel, nationality_relation=nat_rel, position_compat=pos_compat,
                    first_name_conflict=any_fn_conflict, reep_match=reep_match,
                    confidence_tier="D", status="review", reason_code=review_reason, veto_code=None,
                    sample_match_id=sample.canonical_match_id, left_name=sample.left_name, right_name=sample.right_name,
                )
            )
        else:
            is_tier_a = (
                (dob_rel == "exact_match" and avg_name >= 0.85)
                or (reep_match is True and avg_score >= 0.85 and dob_rel != "soft_birth_year_mismatch")
                or (n_matches >= 3 and avg_score >= DEFAULT_TIER_A_SCORE and max_marg >= min_margin)
            )
            tier = "A" if is_tier_a else "B"
            accepted.append(
                AggregatedPlayerEdge(
                    left_key=lk, right_key=rk, stratum=stratum, edge_case_tags=tuple(sorted(all_tags)),
                    co_match_count=n_matches, avg_score=avg_score, max_score=max_score,
                    min_margin=min_marg, max_margin=max_marg, avg_name_sim=avg_name,
                    shirt_exact_matches=shirt_hits, sub_exact_matches=sub_hits, event_exact_matches=ev_hits,
                    dob_relation=dob_rel, nationality_relation=nat_rel, position_compat=pos_compat,
                    first_name_conflict=any_fn_conflict, reep_match=reep_match,
                    confidence_tier=tier, status="accepted",
                    reason_code=("multi_match_lineup_verified" if n_matches >= 2 else "single_match_lineup_1to1"),
                    veto_code=None,
                    sample_match_id=sample.canonical_match_id, left_name=sample.left_name, right_name=sample.right_name,
                )
            )

    return accepted, review, rejected


def _edge_strength_key(edge: AggregatedPlayerEdge) -> tuple:
    """Deterministic descending-strength sort key (smaller tuple = stronger edge)."""
    tier_rank = 0 if edge.confidence_tier == "A" else (1 if edge.confidence_tier == "B" else 2)
    dob_bonus = 0 if edge.dob_relation == "exact_match" else 1
    return (
        tier_rank,
        dob_bonus,
        -edge.co_match_count,
        -edge.avg_score,
        -edge.max_margin,
        -edge.avg_name_sim,
        edge.left_key,
        edge.right_key,
    )


def _check_cluster_merge_contradiction(
    cluster_a: set[SourceRefKey],
    cluster_b: set[SourceRefKey],
    *,
    profiles: dict[SourceRefKey, PlayerProfileSummary],
    match_appearances: Mapping[SourceRefKey, Mapping[str, Iterable[str] | str]],
    cannot_link_pairs: set[tuple[SourceRefKey, SourceRefKey]],
    manual_force_links: set[tuple[SourceRefKey, SourceRefKey]],
    manual_force_splits: set[tuple[SourceRefKey, SourceRefKey]],
    corroborated_dob_pairs: set[tuple[SourceRefKey, SourceRefKey]] | None = None,
    persisted_eid_by_ref: Mapping[SourceRefKey, str] | None = None,
    persisted_refs_by_eid: Mapping[str, set[SourceRefKey]] | None = None,
    persisted_entity_attrs: Mapping[str, tuple[str | None, str | None]] | None = None,
) -> str | None:
    """Check ALL whole-cluster invariants before committing merge(cluster_a, cluster_b).

    Expands both sides with already-persisted active assertions on touched live entities
    so cross-run upstream ID reuse never crashes ``store.merge_entities``.

    Returns veto/review reason_code if merge is forbidden, else None.
    """
    eid_map = persisted_eid_by_ref or {}
    refs_map = persisted_refs_by_eid or {}
    ent_attrs = persisted_entity_attrs or {}

    def _expand(cluster: set[SourceRefKey]) -> tuple[set[SourceRefKey], set[str]]:
        exp = set(cluster)
        eids: set[str] = set()
        for k in cluster:
            eid = eid_map.get(k)
            if eid is not None:
                eids.add(eid)
                exp.update(refs_map.get(eid, ()))
        return exp, eids

    exp_a, eids_a = _expand(cluster_a)
    exp_b, eids_b = _expand(cluster_b)

    # 0. Explicit manual force_split veto
    for ka in exp_a:
        for kb in exp_b:
            if ka == kb:
                continue
            pair = _canonical_pair(ka, kb)
            if pair in manual_force_splits:
                return "manual_force_split"

    # 1. Explicit cannot-link pairs & same-match cannot-link
    for ka in exp_a:
        app_a = match_appearances.get(ka)
        for kb in exp_b:
            if ka == kb:
                continue
            if _canonical_pair(ka, kb) in cannot_link_pairs:
                return "cannot_link_same_match"
            if app_a:
                app_b = match_appearances.get(kb)
                if app_b:
                    shared_matches = set(app_a) & set(app_b)
                    for mid in shared_matches:
                        # Two distinct IDs from the same source in the same match -> cannot-link!
                        if same_namespace(ka, kb):
                            return "cannot_link_same_match"
                        # Opposing teams in the same match -> cannot-link!
                        sides_a = app_a[mid]
                        sides_b = app_b[mid]
                        if _is_opposing_team_buckets(sides_a, sides_b):
                            return "cannot_link_same_match"

    # 2. Within-source duplicate ID veto (allowed only via explicit manual_override force_link)
    for ka in exp_a:
        for kb in exp_b:
            if ka == kb:
                continue
            if same_namespace(ka, kb) and ka.source_id != kb.source_id:
                if _canonical_pair(ka, kb) not in manual_force_links:
                    return "same_source_duplicate_id"

    # 3. Gender / age-group isolation across whole clusters (including persisted entity attrs)
    def _collect_attrs(keys: set[SourceRefKey], eids: set[str]) -> tuple[set[str], set[str]]:
        genders: set[str] = set()
        ages: set[str] = set()
        for k in keys:
            p = profiles.get(k)
            if p:
                g = (p.gender or "").strip().lower()
                if g in ("male", "female"):
                    genders.add(g)
                a = (p.age_group or "").strip().lower()
                if a and a != "unknown":
                    ages.add(a)
        for eid in eids:
            eg_raw, ea_raw = ent_attrs.get(eid, (None, None))
            eg = (eg_raw or "").strip().lower()
            if eg in ("male", "female"):
                genders.add(eg)
            ea = (ea_raw or "").strip().lower()
            if ea and ea != "unknown":
                ages.add(ea)
        return genders, ages

    genders_a, ages_a = _collect_attrs(exp_a, eids_a)
    genders_b, ages_b = _collect_attrs(exp_b, eids_b)
    if genders_a and genders_b and genders_a != genders_b:
        return "gender_age_group_isolation"
    if ages_a and ages_b and ages_a != ages_b:
        return "gender_age_group_isolation"

    # 4. Confirmed DOB conflict, SofaScore +-1d shift & day/month transposition across whole clusters
    corroborated = corroborated_dob_pairs or set()
    union_refs = exp_a | exp_b

    def _is_dob_variant_authorized(
        ka: SourceRefKey,
        kb: SourceRefKey,
        pa: PlayerProfileSummary,
        pb: PlayerProfileSummary,
    ) -> bool:
        pair_canon = _canonical_pair(ka, kb)
        if pair_canon in corroborated or pair_canon in manual_force_links:
            return True
        for anchor, target_dob in ((ka, pb.dob), (kb, pa.dob)):
            if not target_dob:
                continue
            for k_sib in union_refs:
                if k_sib == ka or k_sib == kb:
                    continue
                p_sib = profiles.get(k_sib)
                if not p_sib or p_sib.dob != target_dob:
                    continue
                sib_pair = _canonical_pair(anchor, k_sib)
                if sib_pair in manual_force_splits:
                    continue
                if sib_pair in corroborated or sib_pair in manual_force_links:
                    return True
                a_eid = eid_map.get(anchor)
                if a_eid is not None and a_eid == eid_map.get(k_sib):
                    return True
        return False

    for ka in exp_a:
        pa = profiles.get(ka)
        if not pa:
            continue
        for kb in exp_b:
            if ka == kb:
                continue
            pb = profiles.get(kb)
            if not pb:
                continue
            dob_rel, _ = compare_dobs(
                pa.dob, pa.dob_source_field,
                pb.dob, pb.dob_source_field,
                left_birth_year=pa.birth_year,
                right_birth_year=pb.birth_year,
            )
            if dob_rel == "confirmed_conflict":
                return "confirmed_dob_conflict"
            if dob_rel == "sofascore_1day_shift":
                if not _is_dob_variant_authorized(ka, kb, pa, pb):
                    return "dob_sofascore_1day_shift"
            if dob_rel == "day_month_transposition":
                if not _is_dob_variant_authorized(ka, kb, pa, pb):
                    return "dob_day_month_transposition"

    return None


def cluster_players_commit_late(
    all_nodes: Iterable[SourceRefKey],
    accepted_edges: Sequence[AggregatedPlayerEdge],
    *,
    profiles: dict[SourceRefKey, PlayerProfileSummary],
    match_appearances: Mapping[SourceRefKey, Mapping[str, Iterable[str] | str]],
    cannot_link_pairs: set[tuple[SourceRefKey, SourceRefKey]] | None = None,
    manual_force_links: set[tuple[SourceRefKey, SourceRefKey]] | None = None,
    manual_force_splits: set[tuple[SourceRefKey, SourceRefKey]] | None = None,
    persisted_eid_by_ref: Mapping[SourceRefKey, str] | None = None,
    persisted_refs_by_eid: Mapping[str, set[SourceRefKey]] | None = None,
    persisted_entity_attrs: Mapping[str, tuple[str | None, str | None]] | None = None,
) -> tuple[list[set[SourceRefKey]], list[AggregatedPlayerEdge], list[tuple[AggregatedPlayerEdge, str]]]:
    """Commit-late clustering: never does naive transitive closure over weak edges.

    Merges clusters in deterministic descending edge strength order ONLY if the
    entire combined cluster passes every hard constraint (including already-persisted
    assertions on touched live entities). Otherwise breaks the weakest conflicting
    bridge edge and routes it to review_item.

    Returns (clusters, committed_edges, broken_edges_with_reason).
    """
    cl_pairs = cannot_link_pairs or set()
    force_links = manual_force_links or set()
    force_splits = manual_force_splits or set()
    corroborated_dob_pairs: set[tuple[SourceRefKey, SourceRefKey]] = {
        _canonical_pair(e.left_key, e.right_key)
        for e in accepted_edges
        if e.dob_relation in ("sofascore_1day_shift", "day_month_transposition")
    }

    nodes = sorted({k for k in all_nodes if is_global_player_ref(k)})
    owner: dict[SourceRefKey, SourceRefKey] = {k: k for k in nodes}
    members: dict[SourceRefKey, set[SourceRefKey]] = {k: {k} for k in nodes}

    def _find(x: SourceRefKey) -> SourceRefKey:
        while owner[x] != x:
            owner[x] = owner[owner[x]]
            x = owner[x]
        return x

    # Seed DSU with batch nodes that already belong to the same live persisted entity
    # so two separate output clusters can never mutate the same persisted plr_ entity.
    if persisted_eid_by_ref:
        by_eid: dict[str, list[SourceRefKey]] = defaultdict(list)
        for k in nodes:
            eid = persisted_eid_by_ref.get(k)
            if eid is not None:
                by_eid[eid].append(k)
        for eid in sorted(by_eid):
            group = sorted(by_eid[eid])
            anchor = group[0]
            for other in group[1:]:
                if _canonical_pair(anchor, other) in force_splits:
                    continue
                ra, ro = _find(anchor), _find(other)
                if ra != ro:
                    keep, drop = (ra, ro) if ra < ro else (ro, ra)
                    members[keep] |= members[drop]
                    for m in members[drop]:
                        owner[m] = keep
                    del members[drop]

    def _try_merge(u: SourceRefKey, v: SourceRefKey) -> str | None:
        ru, rv = _find(u), _find(v)
        if ru == rv:
            return None
        reason = _check_cluster_merge_contradiction(
            members[ru],
            members[rv],
            profiles=profiles,
            match_appearances=match_appearances,
            cannot_link_pairs=cl_pairs,
            manual_force_links=force_links,
            manual_force_splits=force_splits,
            corroborated_dob_pairs=corroborated_dob_pairs,
            persisted_eid_by_ref=persisted_eid_by_ref,
            persisted_refs_by_eid=persisted_refs_by_eid,
            persisted_entity_attrs=persisted_entity_attrs,
        )
        if reason is not None:
            return reason
        keep, drop = (ru, rv) if ru < rv else (rv, ru)
        members[keep] |= members[drop]
        for m in members[drop]:
            owner[m] = keep
        del members[drop]
        return None

    # Apply explicit human manual_override force_link pairs first (subject to cannot-link!)
    for lk, rk in sorted(force_links):
        if lk in owner and rk in owner:
            _try_merge(lk, rk)

    committed: list[AggregatedPlayerEdge] = []
    broken: list[tuple[AggregatedPlayerEdge, str]] = []

    for edge in sorted(accepted_edges, key=_edge_strength_key):
        lk, rk = edge.left_key, edge.right_key
        if lk not in owner:
            owner[lk] = lk
            members[lk] = {lk}
        if rk not in owner:
            owner[rk] = rk
            members[rk] = {rk}
        if _find(lk) == _find(rk):
            committed.append(edge)
            continue
        reason = _try_merge(lk, rk)
        if reason is not None:
            broken.append((edge, reason))
        else:
            committed.append(edge)

    clusters = [members[root] for root in sorted(members)]
    return clusters, committed, broken


def _load_manual_player_overrides(
    store: IdentityStore,
) -> tuple[set[tuple[SourceRefKey, SourceRefKey]], set[tuple[SourceRefKey, SourceRefKey]]]:
    """Load explicit manual_override force_link / force_split rules for players."""
    force_links: set[tuple[SourceRefKey, SourceRefKey]] = set()
    force_splits: set[tuple[SourceRefKey, SourceRefKey]] = set()
    rows = store.con.execute(
        """
        SELECT action, source_system, source_id_type, source_scope, source_id, reason, evidence_ref
        FROM manual_override
        WHERE entity_type = 'player'
          AND action IN ('force_link', 'force_split')
        ORDER BY created_at ASC, override_id ASC
        """
    ).fetchall()
    for action, ss, sit, scp, sid, reason, ev_ref in rows:
        if not (ss and sit and scp and sid):
            continue
        left_k = SourceRefKey(str(ss), str(sit), str(scp), str(sid))
        # Secondary ref is encoded in evidence_ref as "system:id_type:scope:id" when pair override
        if ev_ref and str(ev_ref).count(":") >= 3:
            parts = str(ev_ref).split(":", 3)
            try:
                right_k = SourceRefKey(parts[0], parts[1], parts[2], parts[3])
            except ValueError:
                continue
            pair = _canonical_pair(left_k, right_k)
            if action == "force_link":
                force_links.add(pair)
                force_splits.discard(pair)
            elif action == "force_split":
                force_splits.add(pair)
                force_links.discard(pair)
    return force_links, force_splits


def _build_player_profiles(
    slots: Iterable[LineupSlotInput],
    explicit_profiles: dict[SourceRefKey, PlayerProfileSummary] | None = None,
) -> dict[SourceRefKey, PlayerProfileSummary]:
    """Merge explicit player profiles with metadata observed on lineup slots."""
    out: dict[SourceRefKey, PlayerProfileSummary] = dict(explicit_profiles or {})
    for s in slots:
        if not s.is_global_player_id:
            continue
        rk = s.ref_key()
        prev = out.get(rk)
        pos_grp = s.position_group or normalize_position_group(s.source_system, s.position_raw)
        if prev is None:
            out[rk] = PlayerProfileSummary(
                key=rk,
                canonical_name=s.player_name,
                dob=s.dob,
                dob_source_field=s.dob_source_field,
                birth_year=s.birth_year,
                nationality_code=s.nationality_raw,
                gender=s.gender,
                age_group=s.age_group,
                position_group=None if pos_grp in ("UNKNOWN", "SUB") else pos_grp,
                opta_id=s.opta_id,
            )
        else:
            out[rk] = PlayerProfileSummary(
                key=rk,
                canonical_name=prev.canonical_name or s.player_name,
                dob=prev.dob or s.dob,
                dob_source_field=prev.dob_source_field or s.dob_source_field,
                birth_year=prev.birth_year if prev.birth_year is not None else s.birth_year,
                nationality_code=prev.nationality_code or s.nationality_raw,
                gender=prev.gender or s.gender,
                age_group=prev.age_group or s.age_group,
                position_group=prev.position_group or (None if pos_grp in ("UNKNOWN", "SUB") else pos_grp),
                opta_id=prev.opta_id or s.opta_id,
            )
    return out


def verify_player_invariants(
    store: IdentityStore,
    *,
    profiles: dict[SourceRefKey, PlayerProfileSummary],
    match_appearances: Mapping[SourceRefKey, Mapping[str, Iterable[str] | str]],
    manual_force_links: set[tuple[SourceRefKey, SourceRefKey]] | None = None,
    preexisting_eid_by_ref: Mapping[SourceRefKey, str] | None = None,
    drift_pairs_out: list[tuple[SourceRefKey, SourceRefKey]] | None = None,
    cannot_link_drift_pairs_out: list[tuple[SourceRefKey, SourceRefKey, str]] | None = None,
) -> dict[str, Any]:
    """Verify P2 hard invariants over persisted player clusters in IdentityStore."""
    force_links = manual_force_links or set()
    rows = store.con.execute(
        """
        SELECT r.entity_id, r.source_system, r.source_id_type, r.source_scope, r.source_id, r.decision_id
        FROM source_ref_current r
        WHERE r.entity_type = 'player'
        ORDER BY r.entity_id, r.source_system, r.source_id_type, r.source_scope, r.source_id
        """
    ).fetchall()

    by_entity: dict[str, list[SourceRefKey]] = defaultdict(list)
    decision_ids: set[str] = set()
    for eid, ss, sit, scp, sid, dec_id in rows:
        by_entity[str(eid)].append(SourceRefKey(str(ss), str(sit), str(scp), str(sid)))
        if dec_id:
            decision_ids.add(str(dec_id))

    existing_decisions = {
        str(r[0])
        for r in store.con.execute(
            "SELECT decision_id FROM decision_log WHERE entity_type = 'player'"
        ).fetchall()
    }
    missing_decisions = sum(1 for r in rows if str(r[5]) not in existing_decisions)

    cannot_link_violations = 0
    preexisting_cannot_link_drift = 0
    gender_age_violations = 0
    confirmed_dob_violations = 0
    preexisting_dob_drift = 0
    same_source_dup_violations = 0

    for _eid, refs in by_entity.items():
        if len(refs) < 2:
            continue
        for i in range(len(refs)):
            ki = refs[i]
            pi = profiles.get(ki)
            ai = match_appearances.get(ki)
            for j in range(i + 1, len(refs)):
                kj = refs[j]
                pj = profiles.get(kj)
                aj = match_appearances.get(kj)
                if same_namespace(ki, kj) and ki.source_id != kj.source_id:
                    if _canonical_pair(ki, kj) not in force_links:
                        same_source_dup_violations += 1
                if ai and aj:
                    for mid in sorted(set(ai) & set(aj)):
                        is_same_ns = same_namespace(ki, kj)
                        if is_same_ns or _is_opposing_team_buckets(ai[mid], aj[mid]):
                            if (
                                not is_same_ns
                                and preexisting_eid_by_ref is not None
                                and preexisting_eid_by_ref.get(ki) == _eid
                                and preexisting_eid_by_ref.get(kj) == _eid
                            ):
                                preexisting_cannot_link_drift += 1
                                if cannot_link_drift_pairs_out is not None:
                                    cannot_link_drift_pairs_out.append((ki, kj, mid))
                                break
                            else:
                                cannot_link_violations += 1
                if pi and pj:
                    gi = (pi.gender or "").strip().lower()
                    gj = (pj.gender or "").strip().lower()
                    if gi in ("male", "female") and gj in ("male", "female") and gi != gj:
                        gender_age_violations += 1
                    ai_g = (pi.age_group or "").strip().lower()
                    aj_g = (pj.age_group or "").strip().lower()
                    if ai_g and aj_g and ai_g != "unknown" and aj_g != "unknown" and ai_g != aj_g:
                        gender_age_violations += 1
                    dob_rel, _ = compare_dobs(
                        pi.dob, pi.dob_source_field,
                        pj.dob, pj.dob_source_field,
                        left_birth_year=pi.birth_year,
                        right_birth_year=pj.birth_year,
                    )
                    if dob_rel == "confirmed_conflict":
                        if (
                            preexisting_eid_by_ref is not None
                            and preexisting_eid_by_ref.get(ki) == _eid
                            and preexisting_eid_by_ref.get(kj) == _eid
                        ):
                            preexisting_dob_drift += 1
                            if drift_pairs_out is not None:
                                drift_pairs_out.append((ki, kj))
                        else:
                            confirmed_dob_violations += 1

    # Evidence coverage check across active player assertions
    ev_rows = store.con.execute(
        """
        SELECT COUNT(*)
        FROM source_ref_current r
        WHERE r.entity_type = 'player'
          AND NOT EXISTS (
              SELECT 1 FROM evidence e
              WHERE e.candidate_pair_id = r.decision_id
          )
          AND NOT EXISTS (
              SELECT 1 FROM decision_log d
              JOIN evidence e ON e.candidate_pair_id = json_extract_string(d.details_json, '$.evidence_candidate_pair_id')
              WHERE d.decision_id = r.decision_id
          )
        """
    ).fetchone()[0]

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
            SELECT COUNT(*) FROM (
                SELECT entity_id FROM source_ref_current
                WHERE entity_type = 'player'
                GROUP BY entity_id
                HAVING COUNT(*) > 0
            ) t
            JOIN entity e ON e.entity_id = t.entity_id
            WHERE e.status = 'merged'
            """
        ).fetchone()[0]
    )

    all_ok = (
        cannot_link_violations == 0
        and gender_age_violations == 0
        and confirmed_dob_violations == 0
        and same_source_dup_violations == 0
        and missing_decisions == 0
        and int(ev_rows) == 0
        and broken_redirects == 0
        and reused_ids == 0
    )
    return {
        "active_player_assertions": len(rows),
        "player_entities": len(by_entity),
        "multi_source_player_entities": sum(1 for refs in by_entity.values() if len({r.source_system for r in refs}) >= 2),
        "missing_decision_ids": missing_decisions,
        "missing_evidence_rows": int(ev_rows),
        "cannot_link_violations": cannot_link_violations,
        "preexisting_cannot_link_drift": preexisting_cannot_link_drift,
        "gender_age_violations": gender_age_violations,
        "confirmed_dob_violations": confirmed_dob_violations,
        "preexisting_dob_drift": preexisting_dob_drift,
        "same_source_duplicate_violations": same_source_dup_violations,
        "broken_redirect_chains": broken_redirects,
        "reused_entity_ids": reused_ids,
        "all_ok": all_ok,
    }


def _should_cap_duckdb_for_python_stage(store: IdentityStore) -> bool:
    if store.db_path == ":memory:":
        return False
    ml = str(store.memory_limit or "").strip().upper()
    try:
        if ml.endswith("GB"):
            return float(ml[:-2].strip()) > 1.5
        if ml.endswith("G"):
            return float(ml[:-1].strip()) > 1.5
        if ml.endswith("MB"):
            return float(ml[:-2].strip()) > 1536.0
        if ml.endswith("MIB"):
            return float(ml[:-3].strip()) > 1536.0
    except ValueError:
        return False
    return False


def run_player_resolution(
    store: IdentityStore,
    lineup_slots: Sequence[LineupSlotInput] | None = None,
    *,
    season_batches: Iterable[tuple[str, Sequence[LineupSlotInput]]] | None = None,
    profiles: dict[SourceRefKey, PlayerProfileSummary] | None = None,
    reep: ReepPlayerBridgeIndex | None = None,
    use_reep_evidence: bool = False,
    batch_by_season: bool = True,
    reject_threshold: float = DEFAULT_REJECT_THRESHOLD,
    min_margin: float = DEFAULT_MIN_MARGIN,
    single_match_accept: float = DEFAULT_SINGLE_MATCH_ACCEPT,
    multi_match_accept: float = DEFAULT_MULTI_MATCH_ACCEPT,
    run_id: str = "p2_players_run",
    verify_invariants: bool = True,
    cannot_link_pairs: set[tuple[SourceRefKey, SourceRefKey]] | None = None,
) -> PlayerResolutionResult:
    """Execute full P2 player resolution pipeline and persist idempotently to IdentityStore.

    Pass either `lineup_slots` (in-memory) or `season_batches` (streaming one season at a
    time from Parquet to keep peak RSS strictly bounded).
    """
    capped_db = _should_cap_duckdb_for_python_stage(store)
    if capped_db:
        store.con.execute("SET memory_limit = '1536MB'")
    try:
        return _run_player_resolution_impl(
            store,
            lineup_slots,
            season_batches=season_batches,
            profiles=profiles,
            reep=reep,
            use_reep_evidence=use_reep_evidence,
            batch_by_season=batch_by_season,
            reject_threshold=reject_threshold,
            min_margin=min_margin,
            single_match_accept=single_match_accept,
            multi_match_accept=multi_match_accept,
            run_id=run_id,
            verify_invariants=verify_invariants,
            cannot_link_pairs=cannot_link_pairs,
        )
    finally:
        if capped_db:
            store.con.execute(f"SET memory_limit = '{store.memory_limit}'")


def _run_player_resolution_impl(
    store: IdentityStore,
    lineup_slots: Sequence[LineupSlotInput] | None = None,
    *,
    season_batches: Iterable[tuple[str, Sequence[LineupSlotInput]]] | None = None,
    profiles: dict[SourceRefKey, PlayerProfileSummary] | None = None,
    reep: ReepPlayerBridgeIndex | None = None,
    use_reep_evidence: bool = False,
    batch_by_season: bool = True,
    reject_threshold: float = DEFAULT_REJECT_THRESHOLD,
    min_margin: float = DEFAULT_MIN_MARGIN,
    single_match_accept: float = DEFAULT_SINGLE_MATCH_ACCEPT,
    multi_match_accept: float = DEFAULT_MULTI_MATCH_ACCEPT,
    run_id: str = "p2_players_run",
    verify_invariants: bool = True,
    cannot_link_pairs: set[tuple[SourceRefKey, SourceRefKey]] | None = None,
) -> PlayerResolutionResult:
    t0 = time.monotonic()
    if (lineup_slots is None) == (season_batches is None):
        raise ValueError("Specify exactly one of lineup_slots or season_batches")

    # Compact cross-season accumulators with interned strings & pooled SourceRefKey instances
    rk_pool: dict[SourceRefKey, SourceRefKey] = {}

    def _pool_rk(k: SourceRefKey) -> SourceRefKey:
        ik = SourceRefKey(
            sys.intern(k.source_system),
            sys.intern(k.source_id_type),
            sys.intern(k.source_scope),
            sys.intern(k.source_id),
        )
        return rk_pool.setdefault(ik, ik)

    pair_obs_by_match: dict[tuple[SourceRefKey, SourceRefKey], dict[str, SlotAssignment]] = defaultdict(dict)
    pair_vetoed: dict[tuple[SourceRefKey, SourceRefKey], list[SlotAssignment]] = defaultdict(list)
    match_appearances: dict[SourceRefKey, dict[str, str | tuple[str, ...]]] = defaultdict(dict)
    all_global_refs: set[SourceRefKey] = set()
    slot_assignments_count = 0
    secondary_count = 0
    anchor_counts: dict[str, int] = defaultdict(int)
    matches_seen: set[str] = set()
    multi_src_matches: set[str] = set()
    seasons_seen: set[str] = set()
    total_slots_multi_src = 0
    resolved_slots_multi_src = 0

    merged_profiles: dict[SourceRefKey, PlayerProfileSummary] = dict(profiles or {})

    if season_batches is not None:
        batch_iter: Iterable[tuple[str, Sequence[LineupSlotInput]]] = season_batches
    else:
        assert lineup_slots is not None
        grouped_s: dict[str, list[LineupSlotInput]] = defaultdict(list)
        for slot in lineup_slots:
            skey = slot.season_key if batch_by_season else "__all__"
            grouped_s[skey].append(slot)
        batch_iter = ((sk, grouped_s.pop(sk)) for sk in sorted(list(grouped_s)))

    # Process one season batch at a time
    for season_key, batch in batch_iter:
        if not batch:
            continue
        merged_profiles = _build_player_profiles(batch, merged_profiles)
        by_match: dict[str, dict[str, dict[str, list[LineupSlotInput]]]] = defaultdict(
            lambda: defaultdict(lambda: defaultdict(list))
        )
        for s in batch:
            seasons_seen.add(s.season_key)
            mid_i = sys.intern(s.canonical_match_id)
            tb_i = sys.intern(_team_bucket_key(s))
            by_match[mid_i][tb_i][sys.intern(s.source_system.lower())].append(s)
            if s.is_global_player_id:
                rk = _pool_rk(s.ref_key())
                all_global_refs.add(rk)
                app_m = match_appearances[rk]
                prev_tb = app_m.get(mid_i)
                if prev_tb is None:
                    app_m[mid_i] = tb_i
                elif isinstance(prev_tb, str):
                    if prev_tb != tb_i:
                        app_m[mid_i] = (prev_tb, tb_i)
                elif tb_i not in prev_tb:
                    app_m[mid_i] = (*prev_tb, tb_i)

        for match_id in sorted(by_match):
            matches_seen.add(match_id)
            teams_dict = by_match[match_id]
            match_sources = {
                src
                for tb_dict in teams_dict.values()
                for src in tb_dict
            }
            is_multi_src_match = len(match_sources) >= 2
            if is_multi_src_match:
                multi_src_matches.add(match_id)

            for tb in sorted(teams_dict):
                src_dict = teams_dict[tb]
                dedup_src = {src: _dedup_source_slots(sl) for src, sl in src_dict.items()}
                anchor_src, asg, vet, matched_refs = match_team_lineups_all_sources(
                    dedup_src,
                    reep=reep,
                    use_reep_evidence=use_reep_evidence,
                    reject_threshold=reject_threshold,
                )
                if anchor_src:
                    anchor_counts[anchor_src] += 1
                if is_multi_src_match and len(dedup_src) >= 2:
                    for src, sl in dedup_src.items():
                        for slot in sl:
                            total_slots_multi_src += 1
                            if slot.ref_key() in matched_refs:
                                resolved_slots_multi_src += 1
                for a in asg:
                    slot_assignments_count += 1
                    if a.is_secondary_match:
                        secondary_count += 1
                    if a.left_global and a.right_global:
                        pk = (_pool_rk(a.left_key), _pool_rk(a.right_key))
                        mid_k = sys.intern(a.canonical_match_id)
                        prev_a = pair_obs_by_match[pk].get(mid_k)
                        if prev_a is None or a.score > prev_a.score:
                            pair_obs_by_match[pk][mid_k] = a
                for v in vet:
                    if v.left_global and v.right_global:
                        pk = (_pool_rk(v.left_key), _pool_rk(v.right_key))
                        prev_v = pair_vetoed.get(pk)
                        if not prev_v or (-v.name_sim, v.canonical_match_id) < (
                            -prev_v[0].name_sim,
                            prev_v[0].canonical_match_id,
                        ):
                            pair_vetoed[pk] = [v]

        del batch
        del by_match

    # Cross-match edge aggregation
    pair_obs: dict[tuple[SourceRefKey, SourceRefKey], list[SlotAssignment]] = {
        pk: list(md.values()) for pk, md in pair_obs_by_match.items()
    }
    del pair_obs_by_match
    accepted_edges, review_edges, rejected_edges = _aggregate_edges(
        pair_obs,
        pair_vetoed,
        min_margin=min_margin,
        single_match_accept=single_match_accept,
        multi_match_accept=multi_match_accept,
    )
    del pair_obs, pair_vetoed
    store.trim_memory()

    # Load explicit manual overrides from IdentityStore
    manual_force_links, manual_force_splits = _load_manual_player_overrides(store)

    # Load existing state maps before clustering so commit-late checks see persisted assertions.
    assertions_map, redirect_map = _load_existing_state_maps(store)
    persisted_eid_by_ref, persisted_refs_by_eid = build_persisted_entity_ref_index(
        assertions_map, redirect_map, entity_prefix="plr_"
    )
    persisted_entity_attrs = {
        str(r[0]): (r[1], r[2])
        for r in store.con.execute(
            "SELECT entity_id, gender, age_group FROM entity WHERE entity_type = 'player' AND status IN ('active', 'provisional')"
        ).fetchall()
    }

    # Commit-late clustering with whole-cluster invariant checks
    clusters, committed_edges, broken_edges = cluster_players_commit_late(
        all_global_refs,
        accepted_edges,
        profiles=merged_profiles,
        match_appearances=match_appearances,
        cannot_link_pairs=cannot_link_pairs,
        manual_force_links=manual_force_links,
        manual_force_splits=manual_force_splits,
        persisted_eid_by_ref=persisted_eid_by_ref,
        persisted_refs_by_eid=persisted_refs_by_eid,
        persisted_entity_attrs=persisted_entity_attrs,
    )

    # Index committed edges per cluster root for evidence attachment
    committed_by_pair: dict[tuple[SourceRefKey, SourceRefKey], AggregatedPlayerEdge] = {
        (e.left_key, e.right_key): e for e in committed_edges
    }
    del all_global_refs, accepted_edges

    total_stats: dict[str, int] = defaultdict(int)
    reviews_created = 0
    player_eid_by_ref: dict[SourceRefKey, str] = {}

    buf = BulkWriteBuffer(store)
    buf.preload()
    store._buffer = buf
    try:
        for cluster in clusters:
            ordered_refs = sorted(cluster)
            # Determine canonical name & attributes deterministically
            first_prof = next((merged_profiles[r] for r in ordered_refs if r in merged_profiles), None)
            canon_name = first_prof.canonical_name if first_prof else ordered_refs[0].source_id
            gender = next((merged_profiles[r].gender for r in ordered_refs if r in merged_profiles and merged_profiles[r].gender), None)
            age_group = next((merged_profiles[r].age_group for r in ordered_refs if r in merged_profiles and merged_profiles[r].age_group), None)
            country = next((merged_profiles[r].nationality_code for r in ordered_refs if r in merged_profiles and merged_profiles[r].nationality_code), None)

            # Collect committed edges strictly inside this cluster
            c_pairs: list[dict[str, Any]] = []
            c_evidence: list[dict[str, Any]] = []
            has_manual_dup = False
            for i in range(len(ordered_refs)):
                for j in range(i + 1, len(ordered_refs)):
                    pair = (ordered_refs[i], ordered_refs[j])
                    if same_namespace(pair[0], pair[1]) and pair in manual_force_links:
                        has_manual_dup = True
                    ed = committed_by_pair.get(pair)
                    if ed is None:
                        continue
                    tag = f"{pair[0].as_token()}|{pair[1].as_token()}"
                    c_pairs.append(
                        {
                            "tag": tag,
                            "left_key": ed.left_key,
                            "right_key": ed.right_key,
                            "stratum": ed.stratum,
                            "raw_score": ed.avg_score,
                            "calibrated_probability": ed.avg_score,
                            "margin_vs_second": ed.max_margin,
                            "confidence_tier": ed.confidence_tier,
                            "decision_status": "accepted",
                            "features": {
                                "co_match_count": ed.co_match_count,
                                "avg_name_sim": ed.avg_name_sim,
                                "shirt_exact_matches": ed.shirt_exact_matches,
                                "sub_exact_matches": ed.sub_exact_matches,
                                "event_exact_matches": ed.event_exact_matches,
                                "dob_relation": ed.dob_relation,
                                "nationality_relation": ed.nationality_relation,
                                "reep_match": ed.reep_match,
                                "sample_match_id": ed.sample_match_id,
                            },
                        }
                    )
                    c_evidence.append(
                        {
                            "pair_tag": tag,
                            "evidence_source": "lineup_hungarian",
                            "evidence_type": ed.reason_code,
                            "supports_link": True,
                            "weight": ed.avg_score,
                            "payload": {
                                "co_match_count": ed.co_match_count,
                                "sample_match_id": ed.sample_match_id,
                                "dob_relation": ed.dob_relation,
                                "shirt_exact_matches": ed.shirt_exact_matches,
                                "sub_exact_matches": ed.sub_exact_matches,
                            },
                        }
                    )
                    if use_reep_evidence and reep is not None and ed.reep_match is True:
                        c_evidence.append(
                            {
                                "pair_tag": tag,
                                "evidence_source": "reep_v1",
                                "evidence_type": "reep_player_bridge",
                                "supports_link": True,
                                "weight": 0.14,
                                "source_release_id": reep.release_id,
                                "payload": {
                                    "left": ed.left_key.as_token(),
                                    "right": ed.right_key.as_token(),
                                },
                            }
                        )

            recs = []
            for rk in ordered_refs:
                pr = merged_profiles.get(rk)
                best_tier = "A" if len(ordered_refs) == 1 else "B"
                if any(cp["confidence_tier"] == "A" and (cp["left_key"] == rk or cp["right_key"] == rk) for cp in c_pairs):
                    best_tier = "A"
                best_score = max(
                    (cp["raw_score"] for cp in c_pairs if cp["left_key"] == rk or cp["right_key"] == rk),
                    default=1.0,
                )
                recs.append(
                    SourceRefRecord(
                        key=rk,
                        entity_type=EntityType.PLAYER,
                        canonical_name=pr.canonical_name if pr else canon_name,
                        gender=pr.gender if pr else gender,
                        age_group=pr.age_group if pr else age_group,
                        country_code=pr.nationality_code if pr else country,
                        is_provisional=False,
                        confidence_tier=best_tier,
                        link_method=("source_anchor" if len(ordered_refs) == 1 else "lineup_hungarian_1to1"),
                        calibrated_probability=best_score,
                    )
                )

            merge_meta = MergeCandidateMeta(
                left_gender=gender,
                right_gender=gender,
                left_age_group=age_group,
                right_age_group=age_group,
                same_source_duplicate_override=has_manual_dup,
            )
            eid, st = reconcile_cluster(
                store,
                run_id,
                EntityType.PLAYER,
                recs,
                canonical_name=canon_name,
                gender=gender,
                age_group=age_group,
                country_code=country,
                candidate_pairs=c_pairs,
                evidence_items=c_evidence,
                merge_meta=merge_meta,
                reason_code=("lineup_cluster_resolved" if len(ordered_refs) > 1 else "player_source_anchor"),
                policy_version=POLICY_VERSION,
                algorithm_version=ALGORITHM_VERSION,
                bypass_circuit_breaker=True,
                existing_assertions_map=assertions_map,
                redirect_map=redirect_map,
            )
            for rk in ordered_refs:
                player_eid_by_ref[rk] = eid
            for k, v in st.items():
                total_stats[k] += v

        # Route borderline, vetoed, and broken commit-late edges into review_item (deduped for 0-diff replay)
        for edge in review_edges:
            if (
                player_eid_by_ref.get(edge.left_key) is not None
                and player_eid_by_ref.get(edge.left_key) == player_eid_by_ref.get(edge.right_key)
            ):
                continue
            if _record_conflict_and_review(
                store,
                run_id=run_id,
                queue="player",
                entity_type=EntityType.PLAYER,
                reason_code=edge.reason_code,
                left_key=edge.left_key,
                right_key=edge.right_key,
                stratum=edge.stratum,
                raw_score=edge.avg_score,
                veto_code=None,
                evidence_source="lineup_hungarian",
                evidence_type=edge.reason_code,
                details={
                    "left_name": edge.left_name,
                    "right_name": edge.right_name,
                    "co_match_count": edge.co_match_count,
                    "avg_name_sim": edge.avg_name_sim,
                    "min_margin": edge.min_margin,
                    "max_margin": edge.max_margin,
                    "dob_relation": edge.dob_relation,
                    "nationality_relation": edge.nationality_relation,
                    "sample_match_id": edge.sample_match_id,
                },
                priority=40,
            ):
                reviews_created += 1

        for edge in rejected_edges:
            if _record_conflict_and_review(
                store,
                run_id=run_id,
                queue="player",
                entity_type=EntityType.PLAYER,
                reason_code=edge.reason_code,
                left_key=edge.left_key,
                right_key=edge.right_key,
                stratum=edge.stratum,
                raw_score=edge.avg_score,
                veto_code=edge.veto_code,
                evidence_source="lineup_hungarian",
                evidence_type="hard_veto",
                details={
                    "left_name": edge.left_name,
                    "right_name": edge.right_name,
                    "dob_relation": edge.dob_relation,
                    "veto_code": edge.veto_code,
                    "sample_match_id": edge.sample_match_id,
                },
                priority=20,
            ):
                reviews_created += 1

        for edge, break_reason in broken_edges:
            if _record_conflict_and_review(
                store,
                run_id=run_id,
                queue="player",
                entity_type=EntityType.PLAYER,
                reason_code=break_reason,
                left_key=edge.left_key,
                right_key=edge.right_key,
                stratum=edge.stratum,
                raw_score=edge.avg_score,
                veto_code=break_reason,
                evidence_source="commit_late_clustering",
                evidence_type="cluster_contradiction_edge_break",
                details={
                    "left_name": edge.left_name,
                    "right_name": edge.right_name,
                    "co_match_count": edge.co_match_count,
                    "avg_name_sim": edge.avg_name_sim,
                    "dob_relation": edge.dob_relation,
                    "sample_match_id": edge.sample_match_id,
                },
                priority=15,
            ):
                reviews_created += 1

        buf.flush()
    finally:
        store._buffer = None

    del buf, assertions_map, redirect_map, committed_by_pair
    store.trim_memory()

    preexisting_dob_drift_pairs: list[tuple[SourceRefKey, SourceRefKey]] = []
    preexisting_cannot_link_drift_pairs: list[tuple[SourceRefKey, SourceRefKey, str]] = []
    invariants = (
        verify_player_invariants(
            store,
            profiles=merged_profiles,
            match_appearances=match_appearances,
            manual_force_links=manual_force_links,
            preexisting_eid_by_ref=persisted_eid_by_ref,
            drift_pairs_out=preexisting_dob_drift_pairs,
            cannot_link_drift_pairs_out=preexisting_cannot_link_drift_pairs,
        )
        if verify_invariants
        else {}
    )
    if verify_invariants and not invariants["all_ok"]:
        raise RuntimeError(f"P2 player invariants failed: {invariants}")

    for ki, kj in preexisting_dob_drift_pairs:
        pi = merged_profiles.get(ki)
        pj = merged_profiles.get(kj)
        if _record_conflict_and_review(
            store,
            run_id=run_id,
            queue="player",
            entity_type=EntityType.PLAYER,
            reason_code="persisted_dob_drift",
            left_key=ki,
            right_key=kj,
            stratum="top_leagues",
            raw_score=0.0,
            veto_code="confirmed_dob_conflict",
            evidence_source="persisted_profile_audit",
            evidence_type="persisted_dob_drift",
            details={
                "left_name": pi.canonical_name if pi else ki.source_id,
                "right_name": pj.canonical_name if pj else kj.source_id,
                "left_dob": pi.dob if pi else None,
                "right_dob": pj.dob if pj else None,
                "left_dob_field": pi.dob_source_field if pi else None,
                "right_dob_field": pj.dob_source_field if pj else None,
            },
            priority=25,
        ):
            reviews_created += 1

    for ki, kj, sample_mid in preexisting_cannot_link_drift_pairs:
        pi = merged_profiles.get(ki)
        pj = merged_profiles.get(kj)
        if _record_conflict_and_review(
            store,
            run_id=run_id,
            queue="player",
            entity_type=EntityType.PLAYER,
            reason_code="persisted_cannot_link_drift",
            left_key=ki,
            right_key=kj,
            stratum="top_leagues",
            raw_score=0.0,
            veto_code="cannot_link_same_match",
            evidence_source="persisted_profile_audit",
            evidence_type="persisted_cannot_link_drift",
            details={
                "left_name": pi.canonical_name if pi else ki.source_id,
                "right_name": pj.canonical_name if pj else kj.source_id,
                "sample_match_id": sample_mid,
            },
            priority=20,
        ):
            reviews_created += 1

    review_total = int(store.con.execute("SELECT COUNT(*) FROM review_item").fetchone()[0])
    slot_rate = (
        round(resolved_slots_multi_src / total_slots_multi_src, 4)
        if total_slots_multi_src > 0
        else 1.0
    )
    multi_src_clusters = sum(1 for c in clusters if len({r.source_system for r in c}) >= 2)
    wall = round(time.monotonic() - t0, 3)
    num_global_clusters = len(clusters)
    del match_appearances, merged_profiles, clusters, rk_pool
    parse_person_name.cache_clear()
    score_person_names.cache_clear()
    store.trim_memory()

    return PlayerResolutionResult(
        run_id=run_id,
        use_reep_evidence=use_reep_evidence,
        batch_by_season=batch_by_season,
        seasons_processed=len(seasons_seen),
        matches_processed=len(matches_seen),
        multi_source_matches=len(multi_src_matches),
        total_lineup_slots_multi_src=total_slots_multi_src,
        resolved_lineup_slots_multi_src=resolved_slots_multi_src,
        slot_resolution_rate=slot_rate,
        global_player_clusters=num_global_clusters,
        multi_source_player_clusters=multi_src_clusters,
        accepted_edges=len(committed_edges),
        review_edges=len(review_edges),
        rejected_edges=len(rejected_edges),
        broken_edges_in_clustering=len(broken_edges),
        cannot_link_violations=int(invariants.get("cannot_link_violations", 0)),
        review_items_created=reviews_created,
        review_items_total=review_total,
        store_stats=dict(total_stats),
        invariants=invariants,
        wall_seconds=wall,
        player_entity_by_ref=player_eid_by_ref,
        accepted_edge_list=committed_edges,
        review_edge_list=review_edges + [e for e, _ in broken_edges],
        slot_assignments_count=slot_assignments_count,
        secondary_slot_assignments_count=secondary_count,
        anchor_counts_by_source=dict(sorted(anchor_counts.items())),
    )
