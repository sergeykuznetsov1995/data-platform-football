"""Hierarchical P1 Entity Resolution engine (Epic #2883 / P1 #2885).

Resolves:
1. Competitions, seasons, and phases (FotMob split seasons, ESPN duplicate editions)
2. Clubs vs Teams (first / reserve / U21 / U19 / women / national) with hard isolation
3. Generic iterative Teams <-> Matches confirmation loop (reusable by P3 ClubElo)
   plus Transfermarkt clubs and competitions (players stay in P2/P3)
4. Deterministic canonical matches (UTC +- 1 day, score types, neutral venue,
   postponed/abandoned/forfeit, 3-day rematches, club friendlies -> review_item)

Hard rules:
- All Reep v1 bridges are verifiable evidence only; hard vetoes ALWAYS fire first.
- Every active assertion has a decision_id AND linked evidence record (100%).
- Identical replay against saved IdentityStore yields 0 changes across all 14 tables.
- Ambiguous/conflicting cases go to review_item (deduped, never re-opened if resolved).
"""

from __future__ import annotations

import time
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from typing import Any, Callable, Mapping, Sequence

import numpy as np
from rapidfuzz import fuzz
from scipy.optimize import linear_sum_assignment

from identity.backbone_models import (
    BACKBONE_SOURCES,
    MATCH_SOURCES,
    BackboneRunResult,
    CompetitionInput,
    MatchInput,
    MatchParticipation,
    ReepBridgeIndex,
    ResolvedCompetitionContext,
    SeasonInput,
    TeamInput,
    TeamProfile,
    competition_ref_key,
    derive_team_profile,
    extract_parent_club_name,
    infer_competition_context,
    match_ref_key,
    normalize_country_code,
    normalize_match_status,
    normalize_season_phase,
    normalize_team_name,
    parent_club_ref_key,
    parse_iso_date,
    resolve_match_scores,
    season_ref_key,
    team_ref_key,
)
from identity.contracts import classify_stratum, load_policy
from identity.ids import EntityType, SourceRefKey
from identity.store import (
    IdentityStore,
    MergeCandidateMeta,
    SourceRefRecord,
    add_review_item_deduped,
    reconcile_cluster,
    record_candidate_pair,
    record_evidence,
    upsert_canonical_match,
    upsert_club_team,
    upsert_season_phase,
    verify_backbone_invariants,
)

POLICY_VERSION = "2026-12-26.1"
ALGORITHM_VERSION = "identity-p1-backbone-0.1.0"

_SOURCE_PRIORITY: dict[str, int] = {
    "sofascore": 1,
    "fotmob": 2,
    "whoscored": 3,
    "espn": 4,
    "fbref": 5,
    "transfermarkt": 6,
}


# ---------------------------------------------------------------------------
# Safe deterministic Disjoint-Set (checks within-source exclusivity & vetoes)
# ---------------------------------------------------------------------------


class _SafeDisjointSet:
    def __init__(
        self,
        keys: Sequence[SourceRefKey],
        *,
        allow_same_ns_fn: Callable[[SourceRefKey, SourceRefKey], bool] | None = None,
    ) -> None:
        self._parent: dict[SourceRefKey, SourceRefKey] = {k: k for k in keys}
        self._members: dict[SourceRefKey, list[SourceRefKey]] = {k: [k] for k in keys}
        self._namespaces: dict[SourceRefKey, set[tuple[str, str, str]]] = {
            k: {(k.source_system, k.source_id_type, k.source_scope)} for k in keys
        }
        self._allow_same_ns_fn = allow_same_ns_fn

    def find(self, key: SourceRefKey) -> SourceRefKey:
        root = key
        while self._parent[root] != root:
            root = self._parent[root]
        cur = key
        while self._parent[cur] != root:
            nxt = self._parent[cur]
            self._parent[cur] = root
            cur = nxt
        return root

    def union(self, a: SourceRefKey, b: SourceRefKey) -> tuple[bool, str | None]:
        ra = self.find(a)
        rb = self.find(b)
        if ra == rb:
            return False, None
        overlap = self._namespaces[ra] & self._namespaces[rb]
        if overlap:
            allowed = False
            if self._allow_same_ns_fn is not None:
                allowed = all(
                    self._allow_same_ns_fn(x, y)
                    for x in self._members[ra]
                    for y in self._members[rb]
                    if (x.source_system, x.source_id_type, x.source_scope)
                    == (y.source_system, y.source_id_type, y.source_scope)
                )
            if not allowed:
                return False, "same_source_duplicate_id"
        # Deterministic root: smallest SourceRefKey
        if rb < ra:
            ra, rb = rb, ra
        self._parent[rb] = ra
        self._members[ra].extend(self._members[rb])
        self._members[ra].sort()
        self._namespaces[ra].update(self._namespaces[rb])
        del self._members[rb]
        del self._namespaces[rb]
        return True, None

    def clusters(self) -> list[list[SourceRefKey]]:
        out = [sorted(v) for v in self._members.values()]
        out.sort(key=lambda cl: cl[0])
        return out


# ---------------------------------------------------------------------------
# Generic match-signature scorer (shared between P1 match sources & P3 ClubElo)
# ---------------------------------------------------------------------------


def score_team_match_signatures(
    participations: Sequence[MatchParticipation],
    team_equiv_fn: Callable[[str], str],
    *,
    window_days: int = 1,
    min_signatures: int = 3,
    allow_neutral_swapped: bool = True,
) -> dict[tuple[str, str], dict[str, Any]]:
    """Score cross-source team pairs by corroborated match signatures (UTC +- window_days).

    Reusable directly by P3 ClubElo without changing core logic.
    Returns mapping (left_team_ref, right_team_ref) with left_team_ref < right_team_ref ->
    {count, weight_sum, direct_count, neutral_swapped_count, meets_threshold, sample_pairs}.
    """
    by_date_bucket: dict[tuple[date, str, str, str], list[MatchParticipation]] = defaultdict(list)
    for p in participations:
        if p.match_status not in ("completed", "forfeit"):
            continue
        if p.goals_for is None or p.goals_against is None:
            continue
        if p.age_group == "unknown" or p.gender == "unknown":
            continue
        by_date_bucket[(p.match_date_utc, p.gender, p.age_group, p.team_kind)].append(p)

    # Pre-index by (date, gender, age_group, team_kind, opponent_equiv, goals_for, goals_against)
    # so lookup is O(1) instead of O(N^2) on busy Saturday matchdays.
    indexed_right: dict[
        tuple[date, str, str, str, str, int, int], list[MatchParticipation]
    ] = defaultdict(list)
    for (b_date, gender, age_group, team_kind), items in by_date_bucket.items():
        items.sort(key=lambda x: (x.source_system, x.team_ref, x.match_ref, x.side))
        for p in items:
            opp_eq = team_equiv_fn(p.opponent_ref)
            indexed_right[(b_date, gender, age_group, team_kind, opp_eq, int(p.goals_for), int(p.goals_against))].append(p)
            if p.alt_goals_for is not None and p.alt_goals_against is not None:
                alt_pair = (int(p.alt_goals_for), int(p.alt_goals_against))
                if alt_pair != (int(p.goals_for), int(p.goals_against)):
                    indexed_right[(b_date, gender, age_group, team_kind, opp_eq, alt_pair[0], alt_pair[1])].append(p)

    sig_sets: dict[tuple[str, str], set[tuple[str, str]]] = defaultdict(set)
    # Track unique real match dates per pair so multi-copy same-day rows don't double-count
    unique_sig_keys: dict[tuple[str, str], set[tuple[date, str, int, int, str]]] = defaultdict(set)
    weights: dict[tuple[str, str], float] = defaultdict(float)
    direct_counts: dict[tuple[str, str], int] = defaultdict(int)
    neutral_counts: dict[tuple[str, str], int] = defaultdict(int)
    samples: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)

    all_buckets = sorted(by_date_bucket.keys())
    deltas = range(-window_days, window_days + 1)

    for b_date, gender, age_group, team_kind in all_buckets:
        left_list = by_date_bucket[(b_date, gender, age_group, team_kind)]
        for lp in left_list:
            l_opp = team_equiv_fn(lp.opponent_ref)
            score_options = [(int(lp.goals_for), int(lp.goals_against))]
            if lp.alt_goals_for is not None and lp.alt_goals_against is not None:
                alt_p = (int(lp.alt_goals_for), int(lp.alt_goals_against))
                if alt_p not in score_options:
                    score_options.append(alt_p)
            for delta in deltas:
                r_date = b_date + timedelta(days=delta)
                matched_rps: list[tuple[int, int, MatchParticipation]] = []
                for gf, ga in score_options:
                    right_list = indexed_right.get((r_date, gender, age_group, team_kind, l_opp, gf, ga))
                    if right_list:
                        matched_rps.extend((gf, ga, rp) for rp in right_list)
                if not matched_rps:
                    continue
                for gf, ga, rp in matched_rps:
                    if lp.source_system >= rp.source_system:
                        continue
                    if lp.side == rp.side:
                        orient_w = 1.0
                        is_swapped = False
                    elif allow_neutral_swapped and (lp.is_neutral_venue or rp.is_neutral_venue):
                        orient_w = 0.6
                        is_swapped = True
                    else:
                        continue

                    pair_key = (lp.team_ref, rp.team_ref) if lp.team_ref < rp.team_ref else (rp.team_ref, lp.team_ref)
                    m_pair = (lp.match_ref, rp.match_ref)
                    if m_pair in sig_sets[pair_key]:
                        continue
                    # Deduplicate identical match signature on same date+opponent+score+side
                    dedup_sig = (lp.match_date_utc, l_opp, gf, ga, lp.side)
                    if dedup_sig in unique_sig_keys[pair_key]:
                        continue
                    sig_sets[pair_key].add(m_pair)
                    unique_sig_keys[pair_key].add(dedup_sig)
                    weights[pair_key] += orient_w
                    if is_swapped:
                        neutral_counts[pair_key] += 1
                    else:
                        direct_counts[pair_key] += 1
                    if len(samples[pair_key]) < 5:
                        samples[pair_key].append(
                            {
                                "left_match": lp.match_ref,
                                "right_match": rp.match_ref,
                                "date": lp.match_date_utc.isoformat(),
                                "score": f"{gf}-{ga}",
                                "side": lp.side,
                                "neutral_swapped": is_swapped,
                            }
                        )

    result: dict[tuple[str, str], dict[str, Any]] = {}
    for pair_key in sorted(sig_sets):
        cnt = len(unique_sig_keys[pair_key])
        result[pair_key] = {
            "count": cnt,
            "weight_sum": round(weights[pair_key], 3),
            "direct_count": direct_counts[pair_key],
            "neutral_swapped_count": neutral_counts[pair_key],
            "meets_threshold": cnt >= min_signatures,
            "sample_pairs": samples[pair_key],
        }
    return result


# ---------------------------------------------------------------------------
# Helpers for review items and evidence accumulation
# ---------------------------------------------------------------------------


def _pair_review_refs(a: SourceRefKey, b: SourceRefKey) -> tuple[str, str]:
    ta, tb = a.as_token(), b.as_token()
    return (ta, tb) if ta <= tb else (tb, ta)


def _record_conflict_and_review(
    store: IdentityStore,
    *,
    run_id: str,
    queue: str,
    entity_type: EntityType | str,
    reason_code: str,
    left_key: SourceRefKey,
    right_key: SourceRefKey,
    stratum: str | None = None,
    raw_score: float | None = None,
    veto_code: str | None = None,
    evidence_source: str = "backbone_engine",
    evidence_type: str = "conflict",
    source_release_id: str | None = None,
    details: dict[str, Any] | None = None,
    priority: int = 50,
) -> bool:
    """Persist deduped review_item + negative evidence/candidate_pair when newly created."""
    lr, rr = _pair_review_refs(left_key, right_key)
    rev_id, created = add_review_item_deduped(
        store,
        queue=queue,
        entity_type=entity_type,
        reason_code=reason_code,
        run_id=run_id,
        stratum=stratum,
        priority=priority,
        left_ref=lr,
        right_ref=rr,
        details=details,
    )
    if not created:
        return False
    cp_id = record_candidate_pair(
        store,
        run_id=run_id,
        entity_type=entity_type,
        left_key=left_key,
        right_key=right_key,
        confidence_tier="D",
        decision_status="queued" if veto_code is None else "rejected",
        stratum=stratum,
        raw_score=raw_score,
        calibrated_probability=None,
        veto_code=veto_code,
        features=details,
    )
    record_evidence(
        store,
        candidate_pair_id=cp_id,
        evidence_source=evidence_source,
        evidence_type=evidence_type,
        supports_link=False,
        weight=raw_score,
        source_release_id=source_release_id,
        payload=details,
    )
    if store._buffer is not None:
        store._buffer.attach_review_candidate(rev_id, cp_id)
    else:
        store.con.execute(
            "UPDATE review_item SET candidate_pair_id = ? WHERE review_item_id = ?",
            [cp_id, rev_id],
        )
    return True


def _compat_country(a: str | None, b: str | None) -> bool:
    if not a or not b:
        return True
    if a == "INT" or b == "INT":
        return a == b
    return a == b


def _comp_type_bucket(ctype: str) -> str:
    if ctype in ("cup", "super_cup"):
        return "cup"
    return ctype


def _team_compat(p1: TeamProfile, p2: TeamProfile) -> tuple[bool, str | None]:
    if p1.conflict_reason or p2.conflict_reason:
        return False, p1.conflict_reason or p2.conflict_reason
    if p1.is_friendly_only or p2.is_friendly_only:
        return False, "friendly_squad_level_ambiguity"
    if p1.gender in ("male", "female") and p2.gender in ("male", "female") and p1.gender != p2.gender:
        return False, "gender_age_group_isolation"
    if p1.age_group != p2.age_group:
        return False, "gender_age_group_isolation"
    if p1.team_kind != p2.team_kind:
        return False, "team_level_conflict"
    return True, None


def _load_existing_state_maps(
    store: IdentityStore,
) -> tuple[dict[SourceRefKey, dict[str, Any]], dict[str, str]]:
    assertions = store._latest_assertions()
    rows = store.con.execute("SELECT old_entity_id, current_entity_id FROM redirect").fetchall()
    redirects = {str(r[0]): str(r[1]) for r in rows}
    return assertions, redirects


def _make_evidence_key(a: SourceRefKey, b: SourceRefKey) -> tuple[SourceRefKey, SourceRefKey]:
    return (a, b) if a <= b else (b, a)


def _index_cluster_pairs_and_evidence(
    clusters: Sequence[Sequence[SourceRefKey]],
    accepted_pairs: Mapping[tuple[SourceRefKey, SourceRefKey], dict[str, Any]],
    accepted_ev: Mapping[tuple[SourceRefKey, SourceRefKey], Sequence[dict[str, Any]]],
) -> tuple[dict[int, list[dict[str, Any]]], dict[int, list[dict[str, Any]]]]:
    key_to_cidx: dict[SourceRefKey, int] = {
        rk: idx for idx, cl in enumerate(clusters) for rk in cl
    }
    cps_by_cidx: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for (lk, rk), v in accepted_pairs.items():
        ci = key_to_cidx.get(lk)
        if ci is not None and ci == key_to_cidx.get(rk):
            cps_by_cidx[ci].append(v)
    evs_by_cidx: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for (lk, rk), evs in accepted_ev.items():
        ci = key_to_cidx.get(lk)
        if ci is not None and ci == key_to_cidx.get(rk):
            evs_by_cidx[ci].extend(evs)
    return cps_by_cidx, evs_by_cidx


# ---------------------------------------------------------------------------
# Stage 1: Competitions, Seasons, and Phases
# ---------------------------------------------------------------------------


def _resolve_competitions(
    store: IdentityStore,
    competitions: Sequence[CompetitionInput],
    *,
    reep: ReepBridgeIndex,
    use_reep_evidence: bool,
    min_margin: float,
    run_id: str,
    assertions_map: dict[SourceRefKey, dict[str, Any]],
    redirect_map: dict[str, str],
) -> tuple[
    dict[SourceRefKey, str],
    dict[tuple[str, str], ResolvedCompetitionContext],
    dict[tuple[str, str], str],
    dict[str, int],
    int,
]:
    """Resolve competition clusters across 6 sources with hard gender/age/type isolation."""
    # Dedup deterministically by (source_system, source_competition_id)
    by_id: dict[tuple[str, str], CompetitionInput] = {}
    for c in sorted(competitions, key=lambda x: (x.source_system.lower(), str(x.source_competition_id))):
        by_id[(c.source_system.lower(), str(c.source_competition_id))] = c

    ctx_by_id: dict[tuple[str, str], ResolvedCompetitionContext] = {}
    key_by_id: dict[tuple[str, str], SourceRefKey] = {}
    id_by_key: dict[SourceRefKey, tuple[str, str]] = {}
    for pair, c in by_id.items():
        ctx_by_id[pair] = infer_competition_context(c)
        rk = competition_ref_key(pair[0], pair[1])
        key_by_id[pair] = rk
        id_by_key[rk] = pair

    all_keys = sorted(id_by_key.keys())
    dsu = _SafeDisjointSet(all_keys)
    accepted_pairs: dict[tuple[SourceRefKey, SourceRefKey], dict[str, Any]] = {}
    accepted_ev: dict[tuple[SourceRefKey, SourceRefKey], list[dict[str, Any]]] = defaultdict(list)
    reviews_created = 0

    def _link(
        ka: SourceRefKey,
        kb: SourceRefKey,
        tier: str,
        score: float,
        margin: float,
        method: str,
        ev_source: str,
        ev_type: str,
        stratum: str,
        details: dict[str, Any],
        release_id: str | None = None,
    ) -> bool:
        ok, veto = dsu.union(ka, kb)
        if not ok:
            if veto == "same_source_duplicate_id":
                nonlocal reviews_created
                if _record_conflict_and_review(
                    store,
                    run_id=run_id,
                    queue="competition",
                    entity_type=EntityType.COMPETITION,
                    reason_code="same_source_duplicate_id",
                    left_key=ka,
                    right_key=kb,
                    stratum=stratum,
                    raw_score=score,
                    veto_code=veto,
                    evidence_source=ev_source,
                    evidence_type=ev_type,
                    source_release_id=release_id,
                    details=details,
                ):
                    reviews_created += 1
            return False
        ek = _make_evidence_key(ka, kb)
        accepted_pairs[ek] = {
            "tag": f"{ek[0].as_token()}|{ek[1].as_token()}",
            "left_key": ek[0],
            "right_key": ek[1],
            "raw_score": round(score, 4),
            "calibrated_probability": round(score, 4),
            "margin_vs_second": round(margin, 4),
            "confidence_tier": tier,
            "decision_status": "accepted",
            "stratum": stratum,
            "features": details,
        }
        accepted_ev[ek].append(
            {
                "pair_tag": accepted_pairs[ek]["tag"],
                "evidence_source": ev_source,
                "evidence_type": ev_type,
                "weight": round(score, 4),
                "supports_link": True,
                "source_release_id": release_id,
                "payload": details,
            }
        )
        return True

    # 1) Canonical key hint (exact match inside hard isolation)
    by_hint: dict[str, list[SourceRefKey]] = defaultdict(list)
    for rk in all_keys:
        pair = id_by_key[rk]
        ctx = ctx_by_id[pair]
        if ctx.is_aggregate or not ctx.canonical_key_hint:
            continue
        by_hint[ctx.canonical_key_hint].append(rk)

    for hint in sorted(by_hint):
        group = sorted(by_hint[hint])
        if len(group) < 2:
            continue
        anchor = group[0]
        ctx_a = ctx_by_id[id_by_key[anchor]]
        for other in group[1:]:
            ctx_o = ctx_by_id[id_by_key[other]]
            if ctx_a.gender != ctx_o.gender or ctx_a.age_group != ctx_o.age_group or _comp_type_bucket(ctx_a.competition_type) != _comp_type_bucket(ctx_o.competition_type):
                if _record_conflict_and_review(
                    store,
                    run_id=run_id,
                    queue="competition",
                    entity_type=EntityType.COMPETITION,
                    reason_code="competition_context_conflict",
                    left_key=anchor,
                    right_key=other,
                    stratum=ctx_a.stratum,
                    veto_code="gender_age_group_isolation",
                    details={"hint": hint, "left_ctx": ctx_a.__dict__, "right_ctx": ctx_o.__dict__},
                ):
                    reviews_created += 1
                continue
            tier = "A" if use_reep_evidence and (
                reep.get_competition(*id_by_key[anchor]) is not None
                and reep.get_competition(*id_by_key[anchor]) == reep.get_competition(*id_by_key[other])
            ) else "B"
            _link(
                anchor,
                other,
                tier=tier,
                score=0.999 if tier == "A" else 0.995,
                margin=1.0,
                method="canonical_competition_override",
                ev_source="competition_dictionary",
                ev_type="canonical_key_match",
                stratum=ctx_a.stratum,
                details={"canonical_key_hint": hint},
            )

    # 2) Verified Reep v1 competition bridges (never override isolation/country/aggregate)
    if use_reep_evidence:
        by_reep: dict[str, list[SourceRefKey]] = defaultdict(list)
        for rk in all_keys:
            pair = id_by_key[rk]
            if ctx_by_id[pair].is_aggregate:
                continue
            rid = reep.get_competition(pair[0], pair[1])
            if rid:
                by_reep[rid].append(rk)
        for rid in sorted(by_reep):
            group = sorted(by_reep[rid])
            if len(group) < 2:
                continue
            anchor = group[0]
            ctx_a = ctx_by_id[id_by_key[anchor]]
            for other in group[1:]:
                ctx_o = ctx_by_id[id_by_key[other]]
                if (
                    ctx_a.gender != ctx_o.gender
                    or ctx_a.age_group != ctx_o.age_group
                    or _comp_type_bucket(ctx_a.competition_type) != _comp_type_bucket(ctx_o.competition_type)
                    or not _compat_country(ctx_a.country_code, ctx_o.country_code)
                    or (
                        ctx_a.canonical_key_hint
                        and ctx_o.canonical_key_hint
                        and ctx_a.canonical_key_hint != ctx_o.canonical_key_hint
                    )
                ):
                    if _record_conflict_and_review(
                        store,
                        run_id=run_id,
                        queue="competition",
                        entity_type=EntityType.COMPETITION,
                        reason_code="reep_bridge_conflict",
                        left_key=anchor,
                        right_key=other,
                        stratum=ctx_a.stratum,
                        veto_code="gender_age_group_isolation",
                        evidence_source="reep_v1",
                        evidence_type="reep_competition_bridge",
                        source_release_id=reep.release_id,
                        details={"reep_id": rid, "left_ctx": ctx_a.__dict__, "right_ctx": ctx_o.__dict__},
                    ):
                        reviews_created += 1
                    continue
                ek = _make_evidence_key(anchor, other)
                if dsu.find(anchor) == dsu.find(other):
                    if ek in accepted_pairs:
                        accepted_ev[ek].append(
                            {
                                "pair_tag": accepted_pairs[ek]["tag"],
                                "evidence_source": "reep_v1",
                                "evidence_type": "reep_competition_bridge",
                                "weight": 0.99,
                                "supports_link": True,
                                "source_release_id": reep.release_id,
                                "payload": {"reep_id": rid},
                            }
                        )
                    continue
                _link(
                    anchor,
                    other,
                    tier="A",
                    score=0.99,
                    margin=0.99,
                    method="reep_competition_bridge",
                    ev_source="reep_v1",
                    ev_type="reep_competition_bridge",
                    stratum=ctx_a.stratum,
                    details={"reep_id": rid},
                    release_id=reep.release_id,
                )

    # 3) Normalized (country, gender, age_group, type_bucket) + name similarity
    buckets: dict[tuple[str | None, str, str, str], list[SourceRefKey]] = defaultdict(list)
    for rk in all_keys:
        pair = id_by_key[rk]
        ctx = ctx_by_id[pair]
        if ctx.is_aggregate or not ctx.country_code or not ctx.norm_name:
            continue
        buckets[(ctx.country_code, ctx.gender, ctx.age_group, _comp_type_bucket(ctx.competition_type))].append(rk)

    for bkey in sorted(buckets):
        members = sorted(buckets[bkey])
        if len(members) < 2:
            continue
        for i, ka in enumerate(members):
            ctx_a = ctx_by_id[id_by_key[ka]]
            candidates_by_src: dict[str, list[tuple[float, SourceRefKey]]] = defaultdict(list)
            for kb in members[i + 1 :]:
                if ka.source_system == kb.source_system:
                    continue
                if dsu.find(ka) == dsu.find(kb):
                    continue
                ctx_b = ctx_by_id[id_by_key[kb]]
                if (
                    ctx_a.canonical_key_hint
                    and ctx_b.canonical_key_hint
                    and ctx_a.canonical_key_hint != ctx_b.canonical_key_hint
                ):
                    continue
                sim = fuzz.token_set_ratio(ctx_a.norm_name, ctx_b.norm_name) / 100.0
                if sim >= 0.80:
                    candidates_by_src[kb.source_system].append((sim, kb))
            for src, cands in sorted(candidates_by_src.items()):
                cands.sort(key=lambda t: (-t[0], t[1]))
                best_sim, best_kb = cands[0]
                second_sim = cands[1][0] if len(cands) > 1 else 0.0
                margin = best_sim - second_sim
                if best_sim >= 0.92 and margin >= min_margin:
                    _link(
                        ka,
                        best_kb,
                        tier="B",
                        score=best_sim,
                        margin=margin,
                        method="competition_name_country",
                        ev_source="backbone_engine",
                        ev_type="competition_name_similarity",
                        stratum=ctx_a.stratum,
                        details={"left_name": ctx_a.norm_name, "right_name": ctx_by_id[id_by_key[best_kb]].norm_name, "sim": round(best_sim, 4)},
                    )
                elif best_sim >= 0.82:
                    if _record_conflict_and_review(
                        store,
                        run_id=run_id,
                        queue="competition",
                        entity_type=EntityType.COMPETITION,
                        reason_code="ambiguous_competition_name",
                        left_key=ka,
                        right_key=best_kb,
                        stratum=ctx_a.stratum,
                        raw_score=best_sim,
                        details={"sim": round(best_sim, 4), "margin": round(margin, 4)},
                    ):
                        reviews_created += 1

    # Persist competition clusters
    comp_eid_by_ref: dict[SourceRefKey, str] = {}
    comp_eid_by_src_id: dict[tuple[str, str], str] = {}
    store_stats: dict[str, int] = defaultdict(int)
    comp_clusters = dsu.clusters()
    comp_cps_by_cidx, comp_evs_by_cidx = _index_cluster_pairs_and_evidence(comp_clusters, accepted_pairs, accepted_ev)
    for cidx, cl in enumerate(comp_clusters):
        anchor_pair = id_by_key[cl[0]]
        anchor_ctx = ctx_by_id[anchor_pair]
        anchor_input = by_id[anchor_pair]
        cl_cps = comp_cps_by_cidx.get(cidx, [])
        cl_evs = comp_evs_by_cidx.get(cidx, [])
        recs = [
            SourceRefRecord(
                key=rk,
                entity_type=EntityType.COMPETITION,
                canonical_name=anchor_ctx.canonical_key_hint or by_id[id_by_key[rk]].competition_name,
                gender=ctx_by_id[id_by_key[rk]].gender,
                age_group=ctx_by_id[id_by_key[rk]].age_group,
                country_code=ctx_by_id[id_by_key[rk]].country_code,
                confidence_tier="A" if cl_cps and any(cp["confidence_tier"] == "A" for cp in cl_cps) else "B",
                link_method="reep_competition_bridge" if any(e["evidence_source"] == "reep_v1" for e in cl_evs) else (
                    "canonical_competition_override" if anchor_ctx.canonical_key_hint else "source_anchor"
                ),
            )
            for rk in cl
        ]
        eid, st = reconcile_cluster(
            store,
            run_id,
            EntityType.COMPETITION,
            recs,
            canonical_name=anchor_ctx.canonical_key_hint or anchor_input.competition_name,
            gender=anchor_ctx.gender,
            age_group=anchor_ctx.age_group,
            country_code=anchor_ctx.country_code,
            candidate_pairs=cl_cps,
            evidence_items=cl_evs,
            reason_code="competition_resolved",
            policy_version=POLICY_VERSION,
            algorithm_version=ALGORITHM_VERSION,
            bypass_circuit_breaker=True,
            existing_assertions_map=assertions_map,
            redirect_map=redirect_map,
        )
        for k, v in st.items():
            store_stats[k] += v
        for rk in cl:
            comp_eid_by_ref[rk] = eid
            comp_eid_by_src_id[id_by_key[rk]] = eid

    return comp_eid_by_ref, ctx_by_id, comp_eid_by_src_id, dict(store_stats), reviews_created


def _resolve_seasons_and_phases(
    store: IdentityStore,
    seasons: Sequence[SeasonInput],
    comp_eid_by_src_id: dict[tuple[str, str], str],
    *,
    run_id: str,
    assertions_map: dict[SourceRefKey, dict[str, Any]],
    redirect_map: dict[str, str],
) -> tuple[
    dict[SourceRefKey, str],
    dict[SourceRefKey, str],
    dict[tuple[str, str, str], tuple[str, str]],
    int,
    int,
    dict[str, int],
]:
    """Resolve season (sea_) and season_phase (phs_) entities.

    Handles:
    - FotMob split seasons (Apertura / Clausura share parent sea_, distinct phs_ rows)
    - ESPN is_duplicate_edition=True (keeps all source refs, canonical attributes from False)
    """
    store_stats: dict[str, int] = defaultdict(int)
    season_groups: dict[tuple[str, str, str], list[tuple[SourceRefKey, SeasonInput, str, str, str, int]]] = defaultdict(list)

    for s in sorted(
        seasons,
        key=lambda x: (
            x.source_system.lower(),
            str(x.source_competition_id),
            str(x.source_season_id),
        ),
    ):
        comp_eid = comp_eid_by_src_id.get((s.source_system.lower(), str(s.source_competition_id)))
        if not comp_eid:
            continue
        canon_key, phase_name, fmt, order = normalize_season_phase(s)
        rk = season_ref_key(s.source_system, s.source_competition_id, s.source_season_id)
        season_groups[(comp_eid, canon_key, fmt)].append((rk, s, canon_key, phase_name, fmt, order))

    season_eid_by_ref: dict[SourceRefKey, str] = {}
    phase_eid_by_ref: dict[SourceRefKey, str] = {}
    ids_by_tuple: dict[tuple[str, str, str], tuple[str, str]] = {}
    phase_rows_written = 0

    for (comp_eid, canon_key, fmt), items in sorted(season_groups.items()):
        # Group source refs into parent season cluster respecting within-source exclusivity
        # (Split phases like FotMob Apertura/Clausura attach distinct phs_ rows to the SAME sea_ entity.)
        primary_sea_items: list[tuple[SourceRefKey, SeasonInput, str, str, str, int]] = []
        seen_sea_ns: set[tuple[str, str, str]] = set()
        for item in sorted(items, key=lambda it: (it[1].is_duplicate_edition, it[5], it[0])):
            rk = item[0]
            ns = (rk.source_system, rk.source_id_type, rk.source_scope)
            if ns not in seen_sea_ns:
                seen_sea_ns.add(ns)
                primary_sea_items.append(item)

        # Deterministic season anchor key (prefer non-duplicate, full phase)
        sea_recs = [
            SourceRefRecord(
                key=SourceRefKey(rk.source_system, "season_entity", comp_eid, f"{canon_key}:{rk.source_id}"),
                entity_type=EntityType.SEASON,
                canonical_name=f"{canon_key}",
                confidence_tier="A",
                link_method="season_semantics_canonical" if not s.is_duplicate_edition else "espn_duplicate_edition",
            )
            for rk, s, _, _, _, _ in primary_sea_items
        ]
        sea_eid, st = reconcile_cluster(
            store,
            run_id,
            EntityType.SEASON,
            sea_recs,
            canonical_name=canon_key,
            reason_code="season_resolved",
            policy_version=POLICY_VERSION,
            algorithm_version=ALGORITHM_VERSION,
            bypass_circuit_breaker=True,
            existing_assertions_map=assertions_map,
            redirect_map=redirect_map,
        )
        for k, v in st.items():
            store_stats[k] += v

        # Phase grouping: (phase_name, order)
        by_phase: dict[str, list[tuple[SourceRefKey, SeasonInput, int]]] = defaultdict(list)
        for rk, s, _ck, pname, _fmt, order in items:
            by_phase[pname].append((rk, s, order))

        # First persist "full" or parent phase if present so child split phases can reference it
        phase_order_sorted = sorted(by_phase.items(), key=lambda kv: (kv[1][0][2], kv[0]))
        full_phase_eid: str | None = None
        for pname, p_items in phase_order_sorted:
            # Canonical attributes come strictly from is_duplicate_edition=False when available
            canonical_items = [it for it in p_items if not it[1].is_duplicate_edition] or p_items
            starts = [parse_iso_date(it[1].start_date) for it in canonical_items if parse_iso_date(it[1].start_date)]
            ends = [parse_iso_date(it[1].end_date) for it in canonical_items if parse_iso_date(it[1].end_date)]
            p_start = min(starts) if starts else None
            p_end = max(ends) if ends else None
            p_order = canonical_items[0][2]

            # Respect within-source exclusivity when persisting phase assertions
            grouped_ns_batches: list[list[tuple[SourceRefKey, SeasonInput, int]]] = []
            for it in sorted(p_items, key=lambda x: (x[1].is_duplicate_edition, x[0])):
                ns = (it[0].source_system, it[0].source_id_type, it[0].source_scope)
                placed = False
                for batch in grouped_ns_batches:
                    if ns not in {(b[0].source_system, b[0].source_id_type, b[0].source_scope) for b in batch}:
                        batch.append(it)
                        placed = True
                        break
                if not placed:
                    grouped_ns_batches.append([it])

            primary_phase_eid: str | None = None
            for b_idx, batch in enumerate(grouped_ns_batches):
                phs_recs = [
                    SourceRefRecord(
                        key=rk,
                        entity_type=EntityType.SEASON_PHASE,
                        canonical_name=f"{canon_key} - {pname}" if pname != "full" else canon_key,
                        confidence_tier="A",
                        link_method="espn_duplicate_edition" if s.is_duplicate_edition else (
                            "fotmob_split_phase" if s.source_system == "fotmob" and pname != "full" else "season_phase_resolved"
                        ),
                    )
                    for rk, s, _ord in batch
                ]
                phs_eid, st = reconcile_cluster(
                    store,
                    run_id,
                    EntityType.SEASON_PHASE,
                    phs_recs,
                    canonical_name=f"{canon_key} - {pname}" if pname != "full" else canon_key,
                    reason_code="season_phase_resolved",
                    policy_version=POLICY_VERSION,
                    algorithm_version=ALGORITHM_VERSION,
                    bypass_circuit_breaker=True,
                    existing_assertions_map=assertions_map,
                    redirect_map=redirect_map,
                )
                for k, v in st.items():
                    store_stats[k] += v
                if b_idx == 0:
                    primary_phase_eid = phs_eid
                upsert_season_phase(
                    store,
                    phase_entity_id=phs_eid,
                    season_entity_id=sea_eid,
                    competition_entity_id=comp_eid,
                    canonical_season_key=canon_key,
                    season_format=fmt,
                    phase_name=pname,
                    phase_order=p_order,
                    start_date=p_start,
                    end_date=p_end,
                    parent_phase_entity_id=(full_phase_eid if pname != "full" else primary_phase_eid if b_idx > 0 else None),
                )
                phase_rows_written += 1
                for rk, s, _ord in batch:
                    season_eid_by_ref[rk] = sea_eid
                    phase_eid_by_ref[rk] = phs_eid
                    ids_by_tuple[(s.source_system.lower(), str(s.source_competition_id), str(s.source_season_id))] = (sea_eid, phs_eid)
            if pname == "full" and primary_phase_eid is not None:
                full_phase_eid = primary_phase_eid

    return (
        season_eid_by_ref,
        phase_eid_by_ref,
        ids_by_tuple,
        len(season_groups),
        phase_rows_written,
        dict(store_stats),
    )


# ---------------------------------------------------------------------------
# Stage 2 & 3: Iterative Teams <-> Matches + TM Clubs + Parent Clubs
# ---------------------------------------------------------------------------


def _build_participations(
    matches: Sequence[MatchInput],
    team_profiles: dict[tuple[str, str], TeamProfile],
    comp_eid_by_src_id: dict[tuple[str, str], str],
    ctx_by_comp_id: dict[tuple[str, str], ResolvedCompetitionContext],
) -> list[MatchParticipation]:
    parts: list[MatchParticipation] = []
    for m in matches:
        if m.is_duplicate_edition:
            continue
        src = m.source_system.lower()
        md = parse_iso_date(m.match_date_utc)
        if md is None:
            continue
        m_status, score_type = normalize_match_status(m)
        h_reg, a_reg, h_et, a_et, _, _ = resolve_match_scores(m)
        alt_h = h_et if score_type in ("extra_time", "penalties") and h_et is not None and a_et is not None else None
        alt_a = a_et if score_type in ("extra_time", "penalties") and h_et is not None and a_et is not None else None
        h_key = team_ref_key(src, m.home_team_id).as_token()
        a_key = team_ref_key(src, m.away_team_id).as_token()
        m_key = match_ref_key(
            src,
            m.source_match_id,
            competition_slug=m.source_competition_id if src == "espn" else None,
            season_year=m.season_year if src == "espn" else None,
        ).as_token()
        comp_eid = comp_eid_by_src_id.get((src, str(m.source_competition_id)))
        comp_ctx = ctx_by_comp_id.get((src, str(m.source_competition_id)))
        hp = team_profiles.get((src, str(m.home_team_id)))
        ap = team_profiles.get((src, str(m.away_team_id)))
        gender = hp.gender if hp else (comp_ctx.gender if comp_ctx else "unknown")
        age_group = hp.age_group if hp else (comp_ctx.age_group if comp_ctx else "unknown")
        team_kind = hp.team_kind if hp else "first"
        # Skip club friendlies or cross-level team pairings in signature confirmation
        if comp_ctx and comp_ctx.competition_type == "friendly" and "national_team" not in comp_ctx.edge_case_tags:
            continue
        if hp and ap and (hp.team_kind != ap.team_kind or hp.gender != ap.gender):
            # Allow mixed senior vs reserve leagues (e.g. 3. Liga / Eerste Divisie)
            if not ({hp.team_kind, ap.team_kind} == {"first", "reserve"} and hp.gender == ap.gender):
                continue

        parts.append(
            MatchParticipation(
                team_ref=h_key,
                source_system=src,
                match_ref=m_key,
                match_date_utc=md,
                side="home",
                opponent_ref=a_key,
                goals_for=h_reg,
                goals_against=a_reg,
                is_neutral_venue=bool(m.is_neutral_venue),
                competition_entity_id=comp_eid,
                match_status=m_status,
                gender=gender,
                age_group=age_group,
                team_kind=team_kind,
                alt_goals_for=alt_h,
                alt_goals_against=alt_a,
            )
        )
        parts.append(
            MatchParticipation(
                team_ref=a_key,
                source_system=src,
                match_ref=m_key,
                match_date_utc=md,
                side="away",
                opponent_ref=h_key,
                goals_for=a_reg,
                goals_against=h_reg,
                is_neutral_venue=bool(m.is_neutral_venue),
                competition_entity_id=comp_eid,
                match_status=m_status,
                gender=(ap.gender if ap else gender),
                age_group=(ap.age_group if ap else age_group),
                team_kind=(ap.team_kind if ap else team_kind),
                alt_goals_for=alt_a,
                alt_goals_against=alt_h,
            )
        )
    return parts


def _resolve_clubs_and_teams(
    store: IdentityStore,
    teams: Sequence[TeamInput],
    matches: Sequence[MatchInput],
    *,
    ctx_by_comp_id: dict[tuple[str, str], ResolvedCompetitionContext],
    comp_eid_by_src_id: dict[tuple[str, str], str],
    season_ids_by_tuple: dict[tuple[str, str, str], tuple[str, str]],
    reep: ReepBridgeIndex,
    use_reep_evidence: bool,
    min_match_signatures: int,
    window_days: int,
    min_margin: float,
    max_iterations: int,
    run_id: str,
    assertions_map: dict[SourceRefKey, dict[str, Any]],
    redirect_map: dict[str, str],
) -> tuple[
    dict[SourceRefKey, str],
    dict[tuple[str, str], str],
    dict[tuple[str, str], TeamProfile],
    dict[str, str | None],
    int,
    int,
    int,
    int,
    dict[str, int],
    int,
]:
    """Run iterative Teams <-> Matches confirmation + TM clubs + parent clubs."""
    # Deduplicate teams and enrich competition/season context from matches too
    comp_ids_acc: dict[tuple[str, str], set[str]] = defaultdict(set)
    season_refs_acc: dict[tuple[str, str], set[tuple[str, str]]] = defaultdict(set)
    team_by_id: dict[tuple[str, str], TeamInput] = {}

    for t in sorted(teams, key=lambda x: (x.source_system.lower(), str(x.source_team_id))):
        tid = (t.source_system.lower(), str(t.source_team_id))
        team_by_id[tid] = t
        comp_ids_acc[tid].update(t.competition_ids)
        season_refs_acc[tid].update(t.season_refs)

    for m in matches:
        src = m.source_system.lower()
        for t_id, t_name in ((str(m.home_team_id), m.home_team_name), (str(m.away_team_id), m.away_team_name)):
            tid = (src, t_id)
            comp_ids_acc[tid].add(str(m.source_competition_id))
            season_refs_acc[tid].add((str(m.source_competition_id), str(m.source_season_id)))
            if tid not in team_by_id:
                team_by_id[tid] = TeamInput(
                    source_system=src,
                    source_team_id=t_id,
                    team_name=t_name,
                    gender_raw=m.gender_raw,
                )

    # Rebuild enriched TeamInputs and derive profiles strictly from competition context
    profiles: dict[tuple[str, str], TeamProfile] = {}
    comp_eids_by_team: dict[tuple[str, str], set[str]] = defaultdict(set)
    sea_eids_by_team: dict[tuple[str, str], set[tuple[str, str]]] = defaultdict(set)
    key_by_id: dict[tuple[str, str], SourceRefKey] = {}
    id_by_key: dict[SourceRefKey, tuple[str, str]] = {}
    tok_to_key: dict[str, SourceRefKey] = {}
    country_by_id: dict[tuple[str, str], str | None] = {}
    norm_name_by_id: dict[tuple[str, str], str] = {}
    parent_name_by_id: dict[tuple[str, str], str] = {}

    for tid in sorted(team_by_id):
        t = team_by_id[tid]
        src, _raw_id = tid
        enriched = TeamInput(
            source_system=src,
            source_team_id=t.source_team_id,
            team_name=t.team_name,
            country_raw=t.country_raw,
            gender_raw=t.gender_raw,
            team_type_raw=t.team_type_raw,
            is_national_team=t.is_national_team,
            parent_team_id=t.parent_team_id,
            parent_team_name=t.parent_team_name,
            competition_ids=tuple(sorted(comp_ids_acc[tid])),
            season_refs=tuple(sorted(season_refs_acc[tid])),
        )
        team_by_id[tid] = enriched
        local_ctx = {cid: ctx_by_comp_id[(src, cid)] for cid in enriched.competition_ids if (src, cid) in ctx_by_comp_id}
        prof = derive_team_profile(enriched, local_ctx)
        profiles[tid] = prof

        cc = normalize_country_code(t.country_raw)
        if cc is None and local_ctx:
            domestic = sorted({c.country_code for c in local_ctx.values() if c.country_code and c.country_code != "INT"})
            if len(domestic) == 1:
                cc = domestic[0]
        country_by_id[tid] = cc
        norm_name_by_id[tid] = normalize_team_name(t.team_name)
        parent_name_by_id[tid] = extract_parent_club_name(t.team_name)

        for cid in enriched.competition_ids:
            ceid = comp_eid_by_src_id.get((src, cid))
            if ceid:
                comp_eids_by_team[tid].add(ceid)
        for cid, sid in enriched.season_refs:
            ceid = comp_eid_by_src_id.get((src, cid))
            sp = season_ids_by_tuple.get((src, cid, sid))
            if ceid and sp:
                sea_eids_by_team[tid].add((ceid, sp[0]))

        rk = team_ref_key(src, t.source_team_id)
        key_by_id[tid] = rk
        id_by_key[rk] = tid
        tok_to_key[rk.as_token()] = rk

    def _stratum_for_team(tid: tuple[str, str]) -> str:
        prof = profiles[tid]
        src = tid[0]
        best_tier = None
        ctype = "league"
        for cid in team_by_id[tid].competition_ids:
            ctx = ctx_by_comp_id.get((src, cid))
            if ctx and ctx.tier is not None:
                if best_tier is None or ctx.tier < best_tier:
                    best_tier = ctx.tier
                    ctype = ctx.competition_type
        st, _ = classify_stratum(
            tier=best_tier,
            gender=prof.gender,
            age_group=prof.age_group,
            competition_type=ctype,
        )
        return st

    all_keys = sorted(id_by_key.keys())
    reviews_created = 0

    # --- Seed step (Iteration 0): provisional opponent hints (NOT committed!) ---
    match_team_keys = [rk for rk in all_keys if rk.source_system in MATCH_SOURCES]
    seed_dsu = _SafeDisjointSet(match_team_keys)
    reep_verified_pairs: set[tuple[SourceRefKey, SourceRefKey]] = set()

    # Seed 0a: Reep team bridge (hard vetoes checked FIRST)
    if use_reep_evidence:
        by_reep: dict[str, list[SourceRefKey]] = defaultdict(list)
        for rk in match_team_keys:
            tid = id_by_key[rk]
            rid = reep.get_team(tid[0], tid[1])
            if rid:
                by_reep[rid].append(rk)
        for rid in sorted(by_reep):
            group = sorted(by_reep[rid])
            if len(group) < 2:
                continue
            anchor = group[0]
            pa = profiles[id_by_key[anchor]]
            for other in group[1:]:
                po = profiles[id_by_key[other]]
                ok, veto = _team_compat(pa, po)
                if not ok:
                    if _record_conflict_and_review(
                        store,
                        run_id=run_id,
                        queue="club_team",
                        entity_type=EntityType.TEAM,
                        reason_code="reep_bridge_conflict",
                        left_key=anchor,
                        right_key=other,
                        stratum=_stratum_for_team(id_by_key[anchor]),
                        veto_code=veto,
                        evidence_source="reep_v1",
                        evidence_type="reep_team_bridge",
                        source_release_id=reep.release_id,
                        details={"reep_id": rid, "left_profile": pa.__dict__, "right_profile": po.__dict__},
                    ):
                        reviews_created += 1
                    continue
                if not _compat_country(country_by_id[id_by_key[anchor]], country_by_id[id_by_key[other]]):
                    if _record_conflict_and_review(
                        store,
                        run_id=run_id,
                        queue="club_team",
                        entity_type=EntityType.TEAM,
                        reason_code="reep_bridge_conflict",
                        left_key=anchor,
                        right_key=other,
                        stratum=_stratum_for_team(id_by_key[anchor]),
                        veto_code="country_mismatch",
                        evidence_source="reep_v1",
                        evidence_type="reep_team_bridge",
                        source_release_id=reep.release_id,
                        details={"reep_id": rid, "left_country": country_by_id[id_by_key[anchor]], "right_country": country_by_id[id_by_key[other]]},
                    ):
                        reviews_created += 1
                    continue
                u_ok, _ = seed_dsu.union(anchor, other)
                if u_ok:
                    reep_verified_pairs.add(_make_evidence_key(anchor, other))

    # Seed 0b: Name + country inside shared linked (competition_entity_id, season_entity_id)
    seed_buckets: dict[tuple[str, str, str, str, str], list[SourceRefKey]] = defaultdict(list)
    for rk in match_team_keys:
        tid = id_by_key[rk]
        prof = profiles[tid]
        if prof.conflict_reason or prof.is_friendly_only or prof.age_group == "unknown" or prof.gender == "unknown":
            continue
        for ceid, seid in sorted(sea_eids_by_team[tid]):
            seed_buckets[(ceid, seid, prof.gender, prof.age_group, prof.team_kind)].append(rk)

    for bkey in sorted(seed_buckets):
        members = sorted(set(seed_buckets[bkey]))
        if len(members) < 2:
            continue
        for i, ka in enumerate(members):
            na = norm_name_by_id[id_by_key[ka]]
            if not na:
                continue
            for kb in members[i + 1 :]:
                if ka.source_system == kb.source_system:
                    continue
                if seed_dsu.find(ka) == seed_dsu.find(kb):
                    continue
                nb = norm_name_by_id[id_by_key[kb]]
                if not nb:
                    continue
                if not _compat_country(country_by_id[id_by_key[ka]], country_by_id[id_by_key[kb]]):
                    continue
                sim = 1.0 if na == nb else (fuzz.token_set_ratio(na, nb) / 100.0)
                if sim >= 0.88:
                    seed_dsu.union(ka, kb)

    # --- Iterative confirmation loop: Teams <-> Matches ---
    confirmed_dsu = _SafeDisjointSet(all_keys)
    participations = _build_participations(matches, profiles, comp_eid_by_src_id, ctx_by_comp_id)
    accepted_pairs: dict[tuple[SourceRefKey, SourceRefKey], dict[str, Any]] = {}
    accepted_ev: dict[tuple[SourceRefKey, SourceRefKey], list[dict[str, Any]]] = defaultdict(list)
    sig_count_by_team_key: dict[SourceRefKey, int] = defaultdict(int)
    last_scores: dict[tuple[str, str], dict[str, Any]] = {}
    iterations_used = 0

    for it in range(1, max_iterations + 1):
        iterations_used = it

        def _equiv(tok: str) -> str:
            rk = tok_to_key.get(tok)
            if rk is None:
                return tok
            c_root = confirmed_dsu.find(rk)
            # If already confirmed with another source, use confirmed root; else provisional seed root
            if c_root != rk or rk not in seed_dsu._parent:
                return c_root.as_token()
            return seed_dsu.find(rk).as_token()

        scores = score_team_match_signatures(
            participations,
            _equiv,
            window_days=window_days,
            min_signatures=min_match_signatures,
            allow_neutral_swapped=True,
        )
        last_scores = scores

        # Group candidate partners per (left_key, right_source) for margin/ambiguity check
        by_left_src: dict[tuple[SourceRefKey, str], list[tuple[int, float, SourceRefKey, dict[str, Any]]]] = defaultdict(list)
        for (ltok, rtok), info in scores.items():
            if not info["meets_threshold"]:
                continue
            lk = tok_to_key[ltok]
            rk = tok_to_key[rtok]
            by_left_src[(lk, rk.source_system)].append((info["count"], info["weight_sum"], rk, info))
            by_left_src[(rk, lk.source_system)].append((info["count"], info["weight_sum"], lk, info))

        new_confirmed = 0
        for (lk, r_src) in sorted(by_left_src):
            cands = by_left_src[(lk, r_src)]
            cands.sort(key=lambda x: (-x[0], -x[1], x[2]))
            best_cnt, best_w, best_rk, best_info = cands[0]
            if lk.source_system >= best_rk.source_system:
                continue
            if confirmed_dsu.find(lk) == confirmed_dsu.find(best_rk):
                continue

            # Ambiguity guard: rival in same partner source with close signature count
            second_cnt = cands[1][0] if len(cands) > 1 else 0
            sig_margin = (best_cnt - second_cnt) / max(best_cnt, 1)
            if second_cnt >= 2 and sig_margin < min_margin:
                if _record_conflict_and_review(
                    store,
                    run_id=run_id,
                    queue="club_team",
                    entity_type=EntityType.TEAM,
                    reason_code="ambiguous_club_name",
                    left_key=lk,
                    right_key=best_rk,
                    stratum=_stratum_for_team(id_by_key[lk]),
                    raw_score=float(best_cnt),
                    details={"best_sigs": best_cnt, "second_sigs": second_cnt, "iteration": it},
                ):
                    reviews_created += 1
                continue

            pl = profiles[id_by_key[lk]]
            pr = profiles[id_by_key[best_rk]]
            ok, veto = _team_compat(pl, pr)
            if not ok:
                if _record_conflict_and_review(
                    store,
                    run_id=run_id,
                    queue="club_team",
                    entity_type=EntityType.TEAM,
                    reason_code=veto or "team_level_conflict",
                    left_key=lk,
                    right_key=best_rk,
                    stratum=_stratum_for_team(id_by_key[lk]),
                    veto_code=veto,
                    details={"best_sigs": best_cnt, "iteration": it},
                ):
                    reviews_created += 1
                continue

            u_ok, u_veto = confirmed_dsu.union(lk, best_rk)
            if not u_ok:
                if u_veto == "same_source_duplicate_id":
                    if _record_conflict_and_review(
                        store,
                        run_id=run_id,
                        queue="club_team",
                        entity_type=EntityType.TEAM,
                        reason_code="same_source_duplicate_id",
                        left_key=lk,
                        right_key=best_rk,
                        stratum=_stratum_for_team(id_by_key[lk]),
                        veto_code=u_veto,
                        details={"best_sigs": best_cnt},
                    ):
                        reviews_created += 1
                continue

            new_confirmed += 1
            sig_count_by_team_key[lk] = max(sig_count_by_team_key[lk], best_cnt)
            sig_count_by_team_key[best_rk] = max(sig_count_by_team_key[best_rk], best_cnt)
            ek = _make_evidence_key(lk, best_rk)
            has_reep = use_reep_evidence and (ek in reep_verified_pairs)
            tier = "A" if has_reep else "B"
            cp_tag = f"{ek[0].as_token()}|{ek[1].as_token()}"
            accepted_pairs[ek] = {
                "tag": cp_tag,
                "left_key": ek[0],
                "right_key": ek[1],
                "raw_score": best_info["weight_sum"],
                "calibrated_probability": 0.999 if tier == "A" else 0.996,
                "margin_vs_second": round(sig_margin, 4),
                "confidence_tier": tier,
                "decision_status": "accepted",
                "stratum": _stratum_for_team(id_by_key[lk]),
                "features": {
                    "match_signatures": best_cnt,
                    "direct_count": best_info["direct_count"],
                    "neutral_swapped_count": best_info["neutral_swapped_count"],
                    "iteration": it,
                },
            }
            accepted_ev[ek].append(
                {
                    "pair_tag": cp_tag,
                    "evidence_source": "match_signature",
                    "evidence_type": "iterative_team_match_signatures",
                    "weight": best_info["weight_sum"],
                    "supports_link": True,
                    "payload": {
                        "count": best_cnt,
                        "iteration": it,
                        "samples": best_info["sample_pairs"],
                    },
                }
            )
            if has_reep:
                accepted_ev[ek].append(
                    {
                        "pair_tag": cp_tag,
                        "evidence_source": "reep_v1",
                        "evidence_type": "reep_team_bridge",
                        "weight": 0.99,
                        "supports_link": True,
                        "source_release_id": reep.release_id,
                        "payload": {"reep_id": reep.get_team(*id_by_key[ek[0]])},
                    }
                )

        if new_confirmed == 0:
            break

    # Route unconfirmed match-source pairs with 1 <= sigs < N to review_item
    for (ltok, rtok), info in sorted(last_scores.items()):
        if info["meets_threshold"] or info["count"] < 1:
            continue
        lk = tok_to_key[ltok]
        rk = tok_to_key[rtok]
        if confirmed_dsu.find(lk) == confirmed_dsu.find(rk):
            continue
        if _record_conflict_and_review(
            store,
            run_id=run_id,
            queue="club_team",
            entity_type=EntityType.TEAM,
            reason_code="insufficient_match_signatures",
            left_key=lk,
            right_key=rk,
            stratum=_stratum_for_team(id_by_key[lk]),
            raw_score=float(info["count"]),
            evidence_source="match_signature",
            evidence_type="insufficient_match_signatures",
            details={
                "observed_signatures": info["count"],
                "required_signatures": min_match_signatures,
                "samples": info["sample_pairs"],
            },
        ):
            reviews_created += 1

    # --- Transfermarkt clubs (matchless by design: Reep + comp-season 1-to-1 Hungarian) ---
    tm_keys = [rk for rk in all_keys if rk.source_system == "transfermarkt"]
    tm_linked_keys: set[SourceRefKey] = set()

    if use_reep_evidence and tm_keys:
        # Index non-TM teams by reep_id
        non_tm_by_reep: dict[str, list[SourceRefKey]] = defaultdict(list)
        for rk in match_team_keys:
            rid = reep.get_team(*id_by_key[rk])
            if rid:
                non_tm_by_reep[rid].append(rk)
        for tm_rk in tm_keys:
            tm_id = id_by_key[tm_rk]
            rid = reep.get_team(tm_id[0], tm_id[1])
            if not rid or rid not in non_tm_by_reep:
                continue
            tm_prof = profiles[tm_id]
            for partner_rk in sorted(non_tm_by_reep[rid]):
                p_id = id_by_key[partner_rk]
                p_prof = profiles[p_id]
                ok, veto = _team_compat(tm_prof, p_prof)
                if not ok:
                    if _record_conflict_and_review(
                        store,
                        run_id=run_id,
                        queue="club_team",
                        entity_type=EntityType.TEAM,
                        reason_code="reep_bridge_conflict",
                        left_key=partner_rk,
                        right_key=tm_rk,
                        stratum=_stratum_for_team(p_id),
                        veto_code=veto,
                        evidence_source="reep_v1",
                        evidence_type="reep_tm_club_bridge",
                        source_release_id=reep.release_id,
                        details={"reep_id": rid},
                    ):
                        reviews_created += 1
                    continue
                if not _compat_country(country_by_id[tm_id], country_by_id[p_id]):
                    if _record_conflict_and_review(
                        store,
                        run_id=run_id,
                        queue="club_team",
                        entity_type=EntityType.TEAM,
                        reason_code="reep_bridge_conflict",
                        left_key=partner_rk,
                        right_key=tm_rk,
                        stratum=_stratum_for_team(p_id),
                        veto_code="country_mismatch",
                        evidence_source="reep_v1",
                        evidence_type="reep_tm_club_bridge",
                        source_release_id=reep.release_id,
                        details={"reep_id": rid},
                    ):
                        reviews_created += 1
                    continue
                u_ok, _ = confirmed_dsu.union(partner_rk, tm_rk)
                if u_ok:
                    tm_linked_keys.add(tm_rk)
                    ek = _make_evidence_key(partner_rk, tm_rk)
                    cp_tag = f"{ek[0].as_token()}|{ek[1].as_token()}"
                    accepted_pairs[ek] = {
                        "tag": cp_tag,
                        "left_key": ek[0],
                        "right_key": ek[1],
                        "raw_score": 0.99,
                        "calibrated_probability": 0.996,
                        "margin_vs_second": 1.0,
                        "confidence_tier": "A",
                        "decision_status": "accepted",
                        "stratum": _stratum_for_team(p_id),
                        "features": {"reep_id": rid, "link_method": "reep_tm_club_bridge"},
                    }
                    accepted_ev[ek].append(
                        {
                            "pair_tag": cp_tag,
                            "evidence_source": "reep_v1",
                            "evidence_type": "reep_tm_club_bridge",
                            "weight": 0.99,
                            "supports_link": True,
                            "source_release_id": reep.release_id,
                            "payload": {"reep_id": rid},
                        }
                    )
                    break

    # Remaining TM clubs: 1-to-1 Hungarian inside shared (competition_entity_id, season_entity_id, gender, age_group, team_kind)
    remaining_tm = [rk for rk in tm_keys if rk not in tm_linked_keys]
    if remaining_tm:
        # Build cluster representatives per (ceid, seid, gender, age_group, team_kind)
        non_tm_buckets: dict[tuple[str, str, str, str, str], dict[SourceRefKey, list[SourceRefKey]]] = defaultdict(lambda: defaultdict(list))
        for rk in match_team_keys:
            tid = id_by_key[rk]
            prof = profiles[tid]
            if prof.conflict_reason or prof.is_friendly_only or prof.gender == "unknown" or prof.age_group == "unknown":
                continue
            root = confirmed_dsu.find(rk)
            for ceid, seid in sea_eids_by_team[tid]:
                non_tm_buckets[(ceid, seid, prof.gender, prof.age_group, prof.team_kind)][root].append(rk)

        tm_buckets: dict[tuple[str, str, str, str, str], list[SourceRefKey]] = defaultdict(list)
        for tm_rk in remaining_tm:
            tid = id_by_key[tm_rk]
            prof = profiles[tid]
            if prof.conflict_reason or prof.gender == "unknown" or prof.age_group == "unknown":
                continue
            for ceid, seid in sea_eids_by_team[tid]:
                tm_buckets[(ceid, seid, prof.gender, prof.age_group, prof.team_kind)].append(tm_rk)

        for bkey in sorted(tm_buckets):
            tm_list = sorted(set(tm_buckets[bkey]) - tm_linked_keys)
            roots_map = non_tm_buckets.get(bkey)
            if not tm_list or not roots_map:
                continue
            root_list = sorted(roots_map.keys())
            n, m = len(tm_list), len(root_list)
            sim_mat = np.zeros((n, m), dtype=float)
            for i, tm_rk in enumerate(tm_list):
                t_name = norm_name_by_id[id_by_key[tm_rk]]
                t_parent = parent_name_by_id[id_by_key[tm_rk]]
                for j, root_rk in enumerate(root_list):
                    best_s = 0.0
                    for member_rk in roots_map[root_rk]:
                        m_name = norm_name_by_id[id_by_key[member_rk]]
                        m_parent = parent_name_by_id[id_by_key[member_rk]]
                        if t_name and m_name:
                            if t_name == m_name or (t_parent and m_parent and t_parent == m_parent):
                                best_s = 1.0
                                break
                            s_val = fuzz.token_set_ratio(t_name, m_name) / 100.0
                            if s_val > best_s:
                                best_s = s_val
                    sim_mat[i, j] = best_s
            row_ind, col_ind = linear_sum_assignment(1.0 - sim_mat)
            for i, j in zip(row_ind, col_ind):
                tm_rk = tm_list[int(i)]
                if tm_rk in tm_linked_keys:
                    continue
                root_rk = root_list[int(j)]
                best_s = float(sim_mat[int(i), int(j)])
                other_s = sorted(
                    [float(sim_mat[int(i), k]) for k in range(m) if k != int(j)],
                    reverse=True,
                )
                second = other_s[0] if other_s else 0.0
                margin = best_s - second
                if best_s >= 0.85 and margin >= min_margin:
                    u_ok, _ = confirmed_dsu.union(root_rk, tm_rk)
                    if u_ok:
                        tm_linked_keys.add(tm_rk)
                        ek = _make_evidence_key(root_rk, tm_rk)
                        cp_tag = f"{ek[0].as_token()}|{ek[1].as_token()}"
                        accepted_pairs[ek] = {
                            "tag": cp_tag,
                            "left_key": ek[0],
                            "right_key": ek[1],
                            "raw_score": round(best_s, 4),
                            "calibrated_probability": round(best_s, 4),
                            "margin_vs_second": round(margin, 4),
                            "confidence_tier": "B",
                            "decision_status": "accepted",
                            "stratum": _stratum_for_team(id_by_key[root_rk]),
                            "features": {"link_method": "tm_club_comp_season_hungarian", "sim": round(best_s, 4)},
                        }
                        accepted_ev[ek].append(
                            {
                                "pair_tag": cp_tag,
                                "evidence_source": "backbone_engine",
                                "evidence_type": "tm_club_name_comp_season",
                                "weight": round(best_s, 4),
                                "supports_link": True,
                                "payload": {"sim": round(best_s, 4), "margin": round(margin, 4), "comp_season": [bkey[0], bkey[1]]},
                            }
                        )
                elif best_s >= 0.72:
                    if _record_conflict_and_review(
                        store,
                        run_id=run_id,
                        queue="club_team",
                        entity_type=EntityType.TEAM,
                        reason_code="ambiguous_club_name",
                        left_key=root_rk,
                        right_key=tm_rk,
                        stratum=_stratum_for_team(id_by_key[root_rk]),
                        raw_score=round(best_s, 4),
                        details={"sim": round(best_s, 4), "margin": round(margin, 4)},
                    ):
                        reviews_created += 1

    # --- Persist parent CLUB (clb_) clusters for non-national teams ---
    # Parent club key: explicit parent_team_id name if present, else (country_code, extract_parent_club_name)
    club_group_refs: dict[tuple[str, str], list[SourceRefKey]] = defaultdict(list)
    club_display_by_group: dict[tuple[str, str], str] = {}
    team_club_group_by_key: dict[SourceRefKey, tuple[str, str]] = {}

    for rk in all_keys:
        tid = id_by_key[rk]
        prof = profiles[tid]
        if prof.team_kind == "national":
            continue
        t = team_by_id[tid]
        parent_name = t.parent_team_name or t.team_name
        pnorm = extract_parent_club_name(parent_name)
        if not pnorm:
            pnorm = normalize_team_name(t.team_name)
        cc = country_by_id[tid] or "UNK"
        # Use team's confirmed cluster country if available
        gkey = (cc, pnorm)
        team_club_group_by_key[rk] = gkey
        p_ref = parent_club_ref_key(tid[0], tid[1])
        club_group_refs[gkey].append(p_ref)
        if gkey not in club_display_by_group:
            club_display_by_group[gkey] = t.parent_team_name or t.team_name

    # Reconcile parent clubs safely (respecting within-source exclusivity: distinct squads
    # of the same club from the same source like Arsenal + Arsenal Women attach to the same clb_
    # via club_team.club_entity_id, while only unique parent_club refs go on source_ref_assertion).
    def _follow_club_eid(eid: str) -> str:
        seen: set[str] = set()
        cur = eid
        while cur in redirect_map and cur not in seen:
            seen.add(cur)
            cur = redirect_map[cur]
        return cur

    active_club_ns_by_eid: dict[str, dict[tuple[str, str, str], str]] = defaultdict(dict)
    for ak, ap in assertions_map.items():
        if ap["status"] == "active" and ak.source_scope == "parent_club":
            active_club_ns_by_eid[_follow_club_eid(ap["entity_id"])][
                (ak.source_system, ak.source_id_type, ak.source_scope)
            ] = ak.source_id

    club_eid_by_group: dict[tuple[str, str], str] = {}
    store_stats: dict[str, int] = defaultdict(int)
    for gkey in sorted(club_group_refs):
        refs = sorted(set(club_group_refs[gkey]))
        # Group parent_club candidate refs by (source_system, source_id_type, source_scope).
        refs_by_ns: dict[tuple[str, str, str], list[SourceRefKey]] = defaultdict(list)
        for prk in refs:
            ns = (prk.source_system, prk.source_id_type, prk.source_scope)
            refs_by_ns[ns].append(prk)

        existing_eids = sorted({
            _follow_club_eid(prev["entity_id"])
            for prk in refs
            if (prev := assertions_map.get(prk)) is not None and prev["status"] in ("active", "stale")
        })
        occupied_ns_ids: dict[tuple[str, str, str], set[str]] = defaultdict(set)
        for eid in existing_eids:
            for ns, sid in active_club_ns_by_eid.get(eid, {}).items():
                occupied_ns_ids[ns].add(sid)

        # If two distinct existing clb_ entities already hold different active parent_club refs
        # in the same namespace, keep only the canonical earliest entity (plus brand-new refs
        # for unoccupied namespaces) so we never trigger a within-source merge veto.
        if len(existing_eids) > 1 and any(len(sids) > 1 for sids in occupied_ns_ids.values()):
            canon_eid = existing_eids[0]
            filtered_by_ns: dict[tuple[str, str, str], list[SourceRefKey]] = defaultdict(list)
            for ns, ns_refs in refs_by_ns.items():
                for prk in ns_refs:
                    prev = assertions_map.get(prk)
                    if prev is not None and prev["status"] in ("active", "stale"):
                        if _follow_club_eid(prev["entity_id"]) == canon_eid:
                            filtered_by_ns[ns].append(prk)
                    else:
                        filtered_by_ns[ns].append(prk)
            refs_by_ns = filtered_by_ns
            existing_eids = [canon_eid]
            occupied_ns_ids = defaultdict(set)
            for ns, sid in active_club_ns_by_eid.get(canon_eid, {}).items():
                occupied_ns_ids[ns].add(sid)

        dedup_refs: list[SourceRefKey] = []
        for ns in sorted(refs_by_ns):
            ns_refs = refs_by_ns[ns]
            active_hits = [
                prk for prk in ns_refs
                if (prev := assertions_map.get(prk)) is not None and prev["status"] == "active"
            ]
            if active_hits:
                dedup_refs.append(active_hits[0])
                continue
            occ = occupied_ns_ids.get(ns)
            stale_hits = [
                prk for prk in ns_refs
                if (prev := assertions_map.get(prk)) is not None
                and prev["status"] == "stale"
                and (not occ or prk.source_id in occ)
            ]
            if stale_hits:
                dedup_refs.append(stale_hits[0])
                continue
            if occ:
                # Existing clb_ entity already holds another squad's parent_club ref for ns
                # (possibly absent from this slice); link the new squad via club_team only.
                continue
            dedup_refs.append(ns_refs[0])

        if not dedup_refs and existing_eids:
            club_eid_by_group[gkey] = existing_eids[0]
            continue

        cc = None if gkey[0] == "UNK" else gkey[0]
        c_recs = [
            SourceRefRecord(
                key=prk,
                entity_type=EntityType.CLUB,
                canonical_name=club_display_by_group[gkey],
                country_code=cc,
                confidence_tier="B",
                link_method="parent_club_derivation",
            )
            for prk in dedup_refs
        ]
        c_eid, st = reconcile_cluster(
            store,
            run_id,
            EntityType.CLUB,
            c_recs,
            canonical_name=club_display_by_group[gkey],
            country_code=cc,
            reason_code="parent_club_resolved",
            policy_version=POLICY_VERSION,
            algorithm_version=ALGORITHM_VERSION,
            bypass_circuit_breaker=True,
            existing_assertions_map=assertions_map,
            redirect_map=redirect_map,
        )
        for eid in existing_eids:
            if eid != c_eid:
                merged_map = active_club_ns_by_eid.pop(eid, {})
                for ns, sid in merged_map.items():
                    active_club_ns_by_eid[c_eid].setdefault(ns, sid)
        for prk in dedup_refs:
            active_club_ns_by_eid[c_eid][(prk.source_system, prk.source_id_type, prk.source_scope)] = prk.source_id
        for k, v in st.items():
            store_stats[k] += v
        club_eid_by_group[gkey] = c_eid

    # --- Persist TEAM (tem_) clusters & club_team rows ---
    team_eid_by_ref: dict[SourceRefKey, str] = {}
    team_eid_by_src_id: dict[tuple[str, str], str] = {}
    club_eid_by_team_eid: dict[str, str | None] = {}
    team_clusters_list = confirmed_dsu.clusters()
    confirmed_pair_count = len(accepted_pairs)
    team_cps_by_cidx, team_evs_by_cidx = _index_cluster_pairs_and_evidence(team_clusters_list, accepted_pairs, accepted_ev)

    for cidx, cl in enumerate(team_clusters_list):
        anchor_id = id_by_key[cl[0]]
        anchor_prof = profiles[anchor_id]
        anchor_team = team_by_id[anchor_id]
        cl_cps = team_cps_by_cidx.get(cidx, [])
        cl_evs = team_evs_by_cidx.get(cidx, [])

        # Derive club_entity_id: national -> None; else deterministic majority/anchor club group
        club_eid: str | None = None
        if anchor_prof.team_kind != "national":
            groups = sorted({team_club_group_by_key[rk] for rk in cl if rk in team_club_group_by_key})
            if groups:
                # Prefer non-UNK country group
                chosen_g = sorted(groups, key=lambda g: (1 if g[0] == "UNK" else 0, g))[0]
                club_eid = club_eid_by_group.get(chosen_g)

        # Country: prefer non-null from cluster
        cc_vals = sorted({country_by_id[id_by_key[rk]] for rk in cl if country_by_id[id_by_key[rk]]})
        cc = cc_vals[0] if cc_vals else None
        is_prov = anchor_prof.is_friendly_only or anchor_prof.conflict_reason is not None
        max_sigs = max((sig_count_by_team_key.get(rk, 0) for rk in cl), default=0)

        t_recs = [
            SourceRefRecord(
                key=rk,
                entity_type=EntityType.TEAM,
                canonical_name=team_by_id[id_by_key[rk]].team_name,
                gender=profiles[id_by_key[rk]].gender,
                age_group=profiles[id_by_key[rk]].age_group,
                country_code=cc,
                is_provisional=is_prov,
                confidence_tier="A" if any(cp["confidence_tier"] == "A" for cp in cl_cps) else ("B" if cl_cps else ("D" if is_prov else "B")),
                link_method="iterative_team_match_signatures" if cl_cps else "source_anchor",
            )
            for rk in cl
        ]
        t_eid, st = reconcile_cluster(
            store,
            run_id,
            EntityType.TEAM,
            t_recs,
            canonical_name=anchor_team.team_name,
            gender=anchor_prof.gender,
            age_group=anchor_prof.age_group,
            country_code=cc,
            is_provisional=is_prov,
            candidate_pairs=cl_cps,
            evidence_items=cl_evs,
            reason_code="team_resolved",
            policy_version=POLICY_VERSION,
            algorithm_version=ALGORITHM_VERSION,
            bypass_circuit_breaker=True,
            existing_assertions_map=assertions_map,
            redirect_map=redirect_map,
        )
        for k, v in st.items():
            store_stats[k] += v

        upsert_club_team(
            store,
            team_entity_id=t_eid,
            club_entity_id=club_eid,
            team_kind=anchor_prof.team_kind,
            gender=anchor_prof.gender,
            age_group=anchor_prof.age_group,
            country_code=cc,
            display_name=anchor_team.team_name,
            is_provisional=is_prov,
            confirmed_match_signatures=max_sigs,
        )
        club_eid_by_team_eid[t_eid] = club_eid
        for rk in cl:
            team_eid_by_ref[rk] = t_eid
            team_eid_by_src_id[id_by_key[rk]] = t_eid

    return (
        team_eid_by_ref,
        team_eid_by_src_id,
        profiles,
        club_eid_by_team_eid,
        len(club_eid_by_group),
        len(team_clusters_list),
        confirmed_pair_count,
        iterations_used,
        dict(store_stats),
        reviews_created,
    )


# ---------------------------------------------------------------------------
# Stage 4: Deterministic Canonical Matches
# ---------------------------------------------------------------------------


def _score_match_candidate(
    lm: MatchInput,
    rm: MatchInput,
    lh_eid: str,
    la_eid: str,
    rh_eid: str,
    ra_eid: str,
    l_status: str,
    r_status: str,
    l_stype: str,
    r_stype: str,
    l_scores: tuple[int | None, ...],
    r_scores: tuple[int | None, ...],
    l_comp_ctx: ResolvedCompetitionContext | None,
    r_comp_ctx: ResolvedCompetitionContext | None,
    l_home_prof: TeamProfile | None,
    r_home_prof: TeamProfile | None,
) -> tuple[bool, float, str | None, str]:
    """Check hard vetoes + team/status/score compatibility.

    Returns (compatible, weight, veto_or_review_reason, orientation).
    """
    # Hard veto: gender/age isolation
    lg = l_comp_ctx.gender if l_comp_ctx else (l_home_prof.gender if l_home_prof else "unknown")
    rg = r_comp_ctx.gender if r_comp_ctx else (r_home_prof.gender if r_home_prof else "unknown")
    if lg in ("male", "female") and rg in ("male", "female") and lg != rg:
        return False, 0.0, "gender_age_group_isolation", "none"
    lag = l_comp_ctx.age_group if l_comp_ctx else (l_home_prof.age_group if l_home_prof else "unknown")
    rag = r_comp_ctx.age_group if r_comp_ctx else (r_home_prof.age_group if r_home_prof else "unknown")
    if lag != "unknown" and rag != "unknown" and lag != rag:
        return False, 0.0, "gender_age_group_isolation", "none"

    # Friendly club ambiguity guard: never auto-merge club friendlies with unknown squad level
    l_is_club_friendly = bool(
        l_comp_ctx and l_comp_ctx.competition_type == "friendly" and "national_team" not in l_comp_ctx.edge_case_tags
    )
    r_is_club_friendly = bool(
        r_comp_ctx and r_comp_ctx.competition_type == "friendly" and "national_team" not in r_comp_ctx.edge_case_tags
    )
    if l_is_club_friendly or r_is_club_friendly:
        return False, 0.0, "friendly_squad_level_ambiguity", "none"

    # Team pair orientation
    neutral = bool(lm.is_neutral_venue or rm.is_neutral_venue)
    if lh_eid == rh_eid and la_eid == ra_eid:
        orient = "direct"
        orient_w = 1.0
    elif lh_eid == ra_eid and la_eid == rh_eid:
        if not neutral:
            return False, 0.0, "non_neutral_swapped_teams", "none"
        orient = "neutral_swapped"
        orient_w = 0.65
    else:
        return False, 0.0, "team_mismatch", "none"

    # Status compatibility: never collapse postponed/abandoned with completed
    if l_status != r_status and "unknown" not in (l_status, r_status):
        return False, 0.0, "status_conflict_in_window", orient

    # Regular-time score check for completed/forfeit matches
    if l_status in ("completed", "forfeit") or r_status in ("completed", "forfeit"):
        lh, la, lh_et, la_et, _, _ = l_scores
        rh, ra, rh_et, ra_et, _, _ = r_scores
        if lh is not None and la is not None and rh is not None and ra is not None:
            expected_r = (ra, rh) if orient == "neutral_swapped" else (rh, ra)
            if (lh, la) != expected_r:
                # Allow 120' AET / pre-shootout PEN score overlap when at least one side
                # is extra_time/penalties, while keeping strict equality on regular_90 matches.
                et_ok = False
                if l_stype in ("extra_time", "penalties") or r_stype in ("extra_time", "penalties"):
                    left_opts = {(lh, la)}
                    if lh_et is not None and la_et is not None:
                        left_opts.add((lh_et, la_et))
                    right_opts = {expected_r}
                    if rh_et is not None and ra_et is not None:
                        et_exp = (ra_et, rh_et) if orient == "neutral_swapped" else (rh_et, ra_et)
                        right_opts.add(et_exp)
                    et_ok = bool(left_opts & right_opts)
                if not et_ok:
                    return False, 0.0, "score_mismatch_in_window", orient

    ld = parse_iso_date(lm.match_date_utc)
    rd = parse_iso_date(rm.match_date_utc)
    day_diff = abs((ld - rd).days) if (ld and rd) else 99
    if day_diff > 1:
        return False, 0.0, "outside_date_window", orient
    date_bonus = 1.0 if day_diff == 0 else 0.92
    return True, round(orient_w * date_bonus, 4), None, orient


def _resolve_canonical_matches(
    store: IdentityStore,
    matches: Sequence[MatchInput],
    *,
    ctx_by_comp_id: dict[tuple[str, str], ResolvedCompetitionContext],
    comp_eid_by_src_id: dict[tuple[str, str], str],
    season_ids_by_tuple: dict[tuple[str, str, str], tuple[str, str]],
    team_eid_by_src_id: dict[tuple[str, str], str],
    team_profiles: dict[tuple[str, str], TeamProfile],
    reep: ReepBridgeIndex,
    use_reep_evidence: bool,
    window_days: int,
    run_id: str,
    assertions_map: dict[SourceRefKey, dict[str, Any]],
    redirect_map: dict[str, str],
) -> tuple[dict[SourceRefKey, str], int, dict[str, int], int]:
    """Deterministically resolve canonical matches in UTC +- 1 day window."""
    # Build SourceRefKey for every input match
    match_by_key: dict[SourceRefKey, MatchInput] = {}
    meta_by_key: dict[SourceRefKey, dict[str, Any]] = {}
    for m in matches:
        src = m.source_system.lower()
        rk = match_ref_key(
            src,
            m.source_match_id,
            competition_slug=m.source_competition_id if src == "espn" else None,
            season_year=m.season_year if src == "espn" else None,
        )
        match_by_key[rk] = m
        md = parse_iso_date(m.match_date_utc)
        if md is None:
            continue
        m_status, s_type = normalize_match_status(m)
        scores = resolve_match_scores(m)
        comp_ctx = ctx_by_comp_id.get((src, str(m.source_competition_id)))
        meta_by_key[rk] = {
            "date": md,
            "status": m_status,
            "score_type": s_type,
            "scores": scores,
            "comp_ctx": comp_ctx,
            "comp_eid": comp_eid_by_src_id.get((src, str(m.source_competition_id))),
            "season_pair": season_ids_by_tuple.get((src, str(m.source_competition_id), str(m.source_season_id))),
            "home_eid": team_eid_by_src_id.get((src, str(m.home_team_id))),
            "away_eid": team_eid_by_src_id.get((src, str(m.away_team_id))),
            "home_prof": team_profiles.get((src, str(m.home_team_id))),
        }

    all_keys = sorted(meta_by_key.keys())
    dsu = _SafeDisjointSet(all_keys)
    accepted_pairs: dict[tuple[SourceRefKey, SourceRefKey], dict[str, Any]] = {}
    accepted_ev: dict[tuple[SourceRefKey, SourceRefKey], list[dict[str, Any]]] = defaultdict(list)
    reviews_created = 0

    # 1) Index non-duplicate matches by date
    by_date: dict[date, list[SourceRefKey]] = defaultdict(list)
    espn_dups: list[SourceRefKey] = []
    for rk in all_keys:
        m = match_by_key[rk]
        if m.is_duplicate_edition:
            espn_dups.append(rk)
        else:
            by_date[meta_by_key[rk]["date"]].append(rk)

    # Link ESPN duplicate editions to canonical is_duplicate_edition=False match records
    espn_canon_by_event_id: dict[str, list[SourceRefKey]] = defaultdict(list)
    espn_canon_by_sig: dict[tuple[str | None, str | None, date], list[SourceRefKey]] = defaultdict(list)
    for rk in all_keys:
        m = match_by_key[rk]
        if m.source_system.lower() == "espn" and not m.is_duplicate_edition:
            espn_canon_by_event_id[str(m.source_match_id)].append(rk)
            mt = meta_by_key[rk]
            espn_canon_by_sig[(mt["home_eid"], mt["away_eid"], mt["date"])].append(rk)

    for dup_rk in espn_dups:
        dup_m = match_by_key[dup_rk]
        dup_mt = meta_by_key[dup_rk]
        cands = []
        if dup_m.duplicate_of:
            cands = espn_canon_by_event_id.get(str(dup_m.duplicate_of), [])
        if not cands:
            cands = espn_canon_by_sig.get((dup_mt["home_eid"], dup_mt["away_eid"], dup_mt["date"]), [])
        if cands:
            target_rk = sorted(cands)[0]
            ok, veto = dsu.union(target_rk, dup_rk)
            if ok:
                ek = _make_evidence_key(target_rk, dup_rk)
                cp_tag = f"{ek[0].as_token()}|{ek[1].as_token()}"
                accepted_pairs[ek] = {
                    "tag": cp_tag,
                    "left_key": ek[0],
                    "right_key": ek[1],
                    "raw_score": 1.0,
                    "calibrated_probability": 1.0,
                    "margin_vs_second": 1.0,
                    "confidence_tier": "A",
                    "decision_status": "accepted",
                    "stratum": (dup_mt["comp_ctx"].stratum if dup_mt["comp_ctx"] else None),
                    "features": {"link_method": "espn_duplicate_edition"},
                }
                accepted_ev[ek].append(
                    {
                        "pair_tag": cp_tag,
                        "evidence_source": "backbone_engine",
                        "evidence_type": "espn_duplicate_edition",
                        "weight": 1.0,
                        "supports_link": True,
                        "payload": {"duplicate_of": dup_m.duplicate_of, "canonical_ref": target_rk.as_token()},
                    }
                )
            elif veto == "same_source_duplicate_id":
                if _record_conflict_and_review(
                    store,
                    run_id=run_id,
                    queue="match",
                    entity_type=EntityType.MATCH,
                    reason_code="same_source_duplicate_id",
                    left_key=target_rk,
                    right_key=dup_rk,
                    veto_code=veto,
                    details={"duplicate_of": dup_m.duplicate_of},
                ):
                    reviews_created += 1

    # 2) Cross-source match candidate discovery indexed strictly by (team_pair_unordered, date)
    team_pair_by_date: dict[tuple[frozenset[str], date], list[SourceRefKey]] = defaultdict(list)
    for d, rks in by_date.items():
        for rk in rks:
            mt = meta_by_key[rk]
            if not mt["home_eid"] or not mt["away_eid"]:
                continue
            tp = frozenset((mt["home_eid"], mt["away_eid"]))
            team_pair_by_date[(tp, d)].append(rk)

    # Evaluate candidate pairs within UTC +- window_days
    passed_by_left_src: dict[tuple[SourceRefKey, str], list[tuple[float, SourceRefKey, str, bool]]] = defaultdict(list)
    passed_pairs_all: dict[tuple[SourceRefKey, SourceRefKey], tuple[float, str, bool]] = {}
    review_logged_pairs: set[tuple[SourceRefKey, SourceRefKey]] = set()
    deltas = range(-window_days, window_days + 1)

    for (tp, d) in sorted(team_pair_by_date, key=lambda item: (item[1], sorted(item[0]))):
        left_rks = sorted(team_pair_by_date[(tp, d)])
        for delta in deltas:
            r_rks = team_pair_by_date.get((tp, d + timedelta(days=delta)))
            if not r_rks:
                continue
            for lk in left_rks:
                lmt = meta_by_key[lk]
                lm = match_by_key[lk]
                for rk in r_rks:
                    if lk.source_system >= rk.source_system:
                        continue
                    ek = (lk, rk)
                    if ek in passed_pairs_all or ek in review_logged_pairs:
                        continue
                    rmt = meta_by_key[rk]
                    rm = match_by_key[rk]
                    ok, weight, reason, orient = _score_match_candidate(
                        lm,
                        rm,
                        lmt["home_eid"],
                        lmt["away_eid"],
                        rmt["home_eid"],
                        rmt["away_eid"],
                        lmt["status"],
                        rmt["status"],
                        lmt["score_type"],
                        rmt["score_type"],
                        lmt["scores"],
                        rmt["scores"],
                        lmt["comp_ctx"],
                        rmt["comp_ctx"],
                        lmt["home_prof"],
                        rmt["home_prof"],
                    )
                    reep_agrees = False
                    if use_reep_evidence:
                        l_rid = reep.get_match(lm.source_system.lower(), lm.source_match_id)
                        r_rid = reep.get_match(rm.source_system.lower(), rm.source_match_id)
                        if l_rid and r_rid and l_rid == r_rid:
                            if ok:
                                reep_agrees = True
                            else:
                                # Reep CANNOT override hard vetoes or score/status conflicts
                                review_logged_pairs.add(ek)
                                if _record_conflict_and_review(
                                    store,
                                    run_id=run_id,
                                    queue="match",
                                    entity_type=EntityType.MATCH,
                                    reason_code="reep_bridge_conflict",
                                    left_key=lk,
                                    right_key=rk,
                                    stratum=(lmt["comp_ctx"].stratum if lmt["comp_ctx"] else None),
                                    veto_code=reason,
                                    evidence_source="reep_v1",
                                    evidence_type="reep_match_bridge",
                                    source_release_id=reep.release_id,
                                    details={"reep_id": l_rid, "blocked_reason": reason},
                                ):
                                    reviews_created += 1
                                continue
                    if not ok:
                        if reason in (
                            "friendly_squad_level_ambiguity",
                            "score_mismatch_in_window",
                            "status_conflict_in_window",
                            "non_neutral_swapped_teams",
                        ):
                            review_logged_pairs.add(ek)
                            if _record_conflict_and_review(
                                store,
                                run_id=run_id,
                                queue="match",
                                entity_type=EntityType.MATCH,
                                reason_code=reason,
                                left_key=lk,
                                right_key=rk,
                                stratum=(lmt["comp_ctx"].stratum if lmt["comp_ctx"] else None),
                                veto_code=reason if reason == "non_neutral_swapped_teams" else None,
                                evidence_source="backbone_engine",
                                evidence_type="match_candidate_conflict",
                                details={
                                    "left_date": lmt["date"].isoformat(),
                                    "right_date": rmt["date"].isoformat(),
                                    "left_score": list(lmt["scores"][:2]),
                                    "right_score": list(rmt["scores"][:2]),
                                    "left_status": lmt["status"],
                                    "right_status": rmt["status"],
                                },
                            ):
                                reviews_created += 1
                        continue
                    passed_pairs_all[ek] = (weight, orient, reep_agrees)
                    passed_by_left_src[(lk, rk.source_system)].append((weight, rk, orient, reep_agrees))
                    passed_by_left_src[(rk, lk.source_system)].append((weight, lk, orient, reep_agrees))

    # 3) Multiplicity guard: reject ambiguous windows (>1 candidate in same partner source)
    ambiguous_pairs: set[tuple[SourceRefKey, SourceRefKey]] = set()
    for (_src_k, _partner_src), cands in passed_by_left_src.items():
        if len(cands) > 1:
            cands.sort(key=lambda t: (-t[0], t[1]))
            for _w, partner_rk, _or, _re in cands:
                ek = _make_evidence_key(_src_k, partner_rk)
                ambiguous_pairs.add(ek)

    for ek in sorted(ambiguous_pairs):
        lk, rk = ek
        lmt = meta_by_key[lk]
        if _record_conflict_and_review(
            store,
            run_id=run_id,
            queue="match",
            entity_type=EntityType.MATCH,
            reason_code="ambiguous_match_window",
            left_key=lk,
            right_key=rk,
            stratum=(lmt["comp_ctx"].stratum if lmt["comp_ctx"] else None),
            details={"window_days": window_days},
        ):
            reviews_created += 1

    # Commit unambiguous match pairs
    for ek in sorted(passed_pairs_all):
        if ek in ambiguous_pairs:
            continue
        lk, rk = ek
        weight, orient, reep_agrees = passed_pairs_all[ek]
        lmt = meta_by_key[lk]
        ok, veto = dsu.union(lk, rk)
        if not ok:
            if veto == "same_source_duplicate_id":
                if _record_conflict_and_review(
                    store,
                    run_id=run_id,
                    queue="match",
                    entity_type=EntityType.MATCH,
                    reason_code="same_source_duplicate_id",
                    left_key=lk,
                    right_key=rk,
                    stratum=(lmt["comp_ctx"].stratum if lmt["comp_ctx"] else None),
                    veto_code=veto,
                ):
                    reviews_created += 1
            continue
        tier = "A" if reep_agrees else ("B" if orient == "direct" else "C")
        cp_tag = f"{ek[0].as_token()}|{ek[1].as_token()}"
        accepted_pairs[ek] = {
            "tag": cp_tag,
            "left_key": ek[0],
            "right_key": ek[1],
            "raw_score": weight,
            "calibrated_probability": 0.999 if tier == "A" else (0.996 if tier == "B" else 0.97),
            "margin_vs_second": 1.0,
            "confidence_tier": tier,
            "decision_status": "accepted",
            "stratum": (lmt["comp_ctx"].stratum if lmt["comp_ctx"] else None),
            "features": {"orientation": orient, "window_days": window_days},
        }
        accepted_ev[ek].append(
            {
                "pair_tag": cp_tag,
                "evidence_source": "match_signature",
                "evidence_type": f"canonical_match_{orient}",
                "weight": weight,
                "supports_link": True,
                "payload": {
                    "left_date": lmt["date"].isoformat(),
                    "right_date": meta_by_key[rk]["date"].isoformat(),
                    "orientation": orient,
                    "regular_score": list(lmt["scores"][:2]),
                },
            }
        )
        if reep_agrees:
            accepted_ev[ek].append(
                {
                    "pair_tag": cp_tag,
                    "evidence_source": "reep_v1",
                    "evidence_type": "reep_match_bridge",
                    "weight": 0.99,
                    "supports_link": True,
                    "source_release_id": reep.release_id,
                    "payload": {"reep_id": reep.get_match(lk.source_system, match_by_key[lk].source_match_id)},
                }
            )

    # Persist canonical match clusters & canonical_match domain table
    match_eid_by_ref: dict[SourceRefKey, str] = {}
    store_stats: dict[str, int] = defaultdict(int)
    clusters = dsu.clusters()
    match_cps_by_cidx, match_evs_by_cidx = _index_cluster_pairs_and_evidence(clusters, accepted_pairs, accepted_ev)
    for cidx, cl in enumerate(clusters):
        cl_cps = match_cps_by_cidx.get(cidx, [])
        cl_evs = match_evs_by_cidx.get(cidx, [])

        # Canonical representative: prefer is_duplicate_edition=False, completed, lowest source priority
        ordered_rep = sorted(
            cl,
            key=lambda rk: (
                1 if match_by_key[rk].is_duplicate_edition else 0,
                0 if meta_by_key[rk]["status"] in ("completed", "forfeit") else 1,
                _SOURCE_PRIORITY.get(rk.source_system, 99),
                rk,
            ),
        )
        rep_rk = ordered_rep[0]
        rep_m = match_by_key[rep_rk]
        rep_mt = meta_by_key[rep_rk]
        rep_ctx: ResolvedCompetitionContext | None = rep_mt["comp_ctx"]

        # Aggregate best non-null scores across non-duplicate members
        non_dup = [rk for rk in ordered_rep if not match_by_key[rk].is_duplicate_edition] or ordered_rep
        h_reg = next((meta_by_key[r]["scores"][0] for r in non_dup if meta_by_key[r]["scores"][0] is not None), None)
        a_reg = next((meta_by_key[r]["scores"][1] for r in non_dup if meta_by_key[r]["scores"][1] is not None), None)
        h_et = next((meta_by_key[r]["scores"][2] for r in non_dup if meta_by_key[r]["scores"][2] is not None), None)
        a_et = next((meta_by_key[r]["scores"][3] for r in non_dup if meta_by_key[r]["scores"][3] is not None), None)
        h_pen = next((meta_by_key[r]["scores"][4] for r in non_dup if meta_by_key[r]["scores"][4] is not None), None)
        a_pen = next((meta_by_key[r]["scores"][5] for r in non_dup if meta_by_key[r]["scores"][5] is not None), None)
        is_neutral = any(match_by_key[r].is_neutral_venue for r in non_dup)
        best_status = next((meta_by_key[r]["status"] for r in non_dup if meta_by_key[r]["status"] != "unknown"), "unknown")
        best_stype = next((meta_by_key[r]["score_type"] for r in non_dup if meta_by_key[r]["score_type"] != "none"), "none")
        if h_pen is not None and a_pen is not None:
            best_stype = "penalties"
        elif h_et is not None and a_et is not None and best_stype == "regular_90":
            best_stype = "extra_time"

        stratum, tags = classify_stratum(
            tier=(rep_ctx.tier if rep_ctx else rep_m.tier_raw),
            gender=(rep_ctx.gender if rep_ctx else rep_m.gender_raw),
            age_group=(rep_ctx.age_group if rep_ctx else rep_m.age_group_raw),
            competition_type=(rep_ctx.competition_type if rep_ctx else rep_m.competition_type_raw),
            competition_name=(rep_m.competition_name or ""),
            is_neutral_venue=is_neutral,
            match_status=best_status,
        )
        if best_stype in ("extra_time", "penalties") and "extra_time_or_penalties" not in tags:
            tags.append("extra_time_or_penalties")
        edge_payload = {
            "tags": sorted(set(tags)),
            "score_type": best_stype,
            "has_espn_duplicate": any(match_by_key[r].is_duplicate_edition for r in cl),
            "neutral_swapped": any(cp.get("features", {}).get("orientation") == "neutral_swapped" for cp in cl_cps),
        }

        tier = "A" if any(cp["confidence_tier"] == "A" for cp in cl_cps) else (
            "B" if any(cp["confidence_tier"] == "B" for cp in cl_cps) else (
                "C" if any(cp["confidence_tier"] == "C" for cp in cl_cps) else "B"
            )
        )
        sp = rep_mt["season_pair"]
        m_recs = [
            SourceRefRecord(
                key=rk,
                entity_type=EntityType.MATCH,
                canonical_name=f"{match_by_key[rk].home_team_name} vs {match_by_key[rk].away_team_name}",
                gender=(meta_by_key[rk]["comp_ctx"].gender if meta_by_key[rk]["comp_ctx"] else None),
                age_group=(meta_by_key[rk]["comp_ctx"].age_group if meta_by_key[rk]["comp_ctx"] else None),
                confidence_tier=tier,
                link_method="espn_duplicate_edition" if match_by_key[rk].is_duplicate_edition else (
                    "canonical_match_linked" if cl_cps else "source_anchor"
                ),
            )
            for rk in cl
        ]
        m_eid, st = reconcile_cluster(
            store,
            run_id,
            EntityType.MATCH,
            m_recs,
            canonical_name=f"{rep_m.home_team_name} vs {rep_m.away_team_name}",
            gender=(rep_ctx.gender if rep_ctx else None),
            age_group=(rep_ctx.age_group if rep_ctx else None),
            country_code=(rep_ctx.country_code if rep_ctx else None),
            candidate_pairs=cl_cps,
            evidence_items=cl_evs,
            reason_code="canonical_match_resolved",
            policy_version=POLICY_VERSION,
            algorithm_version=ALGORITHM_VERSION,
            bypass_circuit_breaker=True,
            existing_assertions_map=assertions_map,
            redirect_map=redirect_map,
        )
        for k, v in st.items():
            store_stats[k] += v

        upsert_canonical_match(
            store,
            match_entity_id=m_eid,
            competition_entity_id=rep_mt["comp_eid"],
            season_entity_id=(sp[0] if sp else None),
            phase_entity_id=(sp[1] if sp else None),
            home_team_entity_id=rep_mt["home_eid"],
            away_team_entity_id=rep_mt["away_eid"],
            match_date_utc=rep_mt["date"],
            kickoff_utc=rep_m.kickoff_utc,
            home_score_regular=h_reg,
            away_score_regular=a_reg,
            home_score_extra_time=h_et,
            away_score_extra_time=a_et,
            home_score_penalties=h_pen,
            away_score_penalties=a_pen,
            match_status=best_status,
            is_neutral_venue=is_neutral,
            stratum=stratum,
            edge_case_tags=edge_payload,
            confidence_tier=tier,
            created_run_id=run_id,
        )
        for rk in cl:
            match_eid_by_ref[rk] = m_eid

    return match_eid_by_ref, len(clusters), dict(store_stats), reviews_created


# ---------------------------------------------------------------------------
# Top-level entrypoint
# ---------------------------------------------------------------------------


def run_backbone_resolution(
    store: IdentityStore,
    *,
    competitions: Sequence[CompetitionInput],
    seasons: Sequence[SeasonInput],
    teams: Sequence[TeamInput],
    matches: Sequence[MatchInput],
    reep_index: ReepBridgeIndex | None = None,
    use_reep_evidence: bool = True,
    run_id: str = "p1_backbone_run",
    max_iterations: int = 8,
    verify_invariants: bool = True,
) -> BackboneRunResult:
    """Execute full P1 hierarchical upper backbone resolution into IdentityStore."""
    t0 = time.monotonic()
    policy = load_policy()
    thresholds = policy["thresholds"]
    min_sigs = int(thresholds["team_confirmation_min_match_signatures"])
    window_days = int(thresholds["match_date_window_days"])
    min_margin = float(thresholds["min_candidate_margin"])
    reep = reep_index or ReepBridgeIndex()

    from identity.store import BulkWriteBuffer

    assertions_map, redirect_map = _load_existing_state_maps(store)
    total_stats: dict[str, int] = defaultdict(int)
    reviews_created = 0

    buf = BulkWriteBuffer(store)
    buf.preload()
    store._buffer = buf
    try:
        comp_eid_by_ref, ctx_by_comp_id, comp_eid_by_src_id, st1, rev1 = _resolve_competitions(
            store,
            competitions,
            reep=reep,
            use_reep_evidence=use_reep_evidence,
            min_margin=min_margin,
            run_id=run_id,
            assertions_map=assertions_map,
            redirect_map=redirect_map,
        )
        for k, v in st1.items():
            total_stats[k] += v
        reviews_created += rev1

        season_eid_by_ref, phase_eid_by_ref, season_ids_by_tuple, n_seasons, n_phases, st2 = _resolve_seasons_and_phases(
            store,
            seasons,
            comp_eid_by_src_id,
            run_id=run_id,
            assertions_map=assertions_map,
            redirect_map=redirect_map,
        )
        for k, v in st2.items():
            total_stats[k] += v

        (
            team_eid_by_ref,
            team_eid_by_src_id,
            team_profiles,
            club_eid_by_team_eid,
            n_clubs,
            n_teams,
            n_team_pairs,
            iterations_used,
            st3,
            rev3,
        ) = _resolve_clubs_and_teams(
            store,
            teams,
            matches,
            ctx_by_comp_id=ctx_by_comp_id,
            comp_eid_by_src_id=comp_eid_by_src_id,
            season_ids_by_tuple=season_ids_by_tuple,
            reep=reep,
            use_reep_evidence=use_reep_evidence,
            min_match_signatures=min_sigs,
            window_days=window_days,
            min_margin=min_margin,
            max_iterations=max_iterations,
            run_id=run_id,
            assertions_map=assertions_map,
            redirect_map=redirect_map,
        )
        for k, v in st3.items():
            total_stats[k] += v
        reviews_created += rev3

        match_eid_by_ref, n_matches, st4, rev4 = _resolve_canonical_matches(
            store,
            matches,
            ctx_by_comp_id=ctx_by_comp_id,
            comp_eid_by_src_id=comp_eid_by_src_id,
            season_ids_by_tuple=season_ids_by_tuple,
            team_eid_by_src_id=team_eid_by_src_id,
            team_profiles=team_profiles,
            reep=reep,
            use_reep_evidence=use_reep_evidence,
            window_days=window_days,
            run_id=run_id,
            assertions_map=assertions_map,
            redirect_map=redirect_map,
        )
        for k, v in st4.items():
            total_stats[k] += v
        reviews_created += rev4

        buf.flush()
    finally:
        store._buffer = None

    # Keep entity.(gender, age_group) in sync when club_team classification is refined
    # across incremental runs (e.g., Willem II reclassified from legacy 'reserve' to 'senior').
    now_sync = datetime.now(timezone.utc).replace(tzinfo=None)
    store.con.execute(
        """
        UPDATE entity
        SET
            gender = CASE
                WHEN ct.gender IN ('male', 'female') THEN ct.gender
                ELSE entity.gender
            END,
            age_group = CASE
                WHEN ct.age_group <> 'unknown' THEN ct.age_group
                ELSE entity.age_group
            END,
            country_code = COALESCE(entity.country_code, ct.country_code),
            is_provisional = CASE
                WHEN ct.is_provisional = FALSE THEN FALSE
                ELSE entity.is_provisional
            END,
            status = CASE
                WHEN entity.status = 'provisional' AND ct.is_provisional = FALSE THEN 'active'
                ELSE entity.status
            END,
            updated_at = ?
        FROM club_team AS ct
        WHERE entity.entity_id = ct.team_entity_id
          AND entity.entity_type = 'team'
          AND entity.status IN ('active', 'provisional')
          AND (
              (ct.gender IN ('male', 'female') AND COALESCE(entity.gender, 'unknown') <> ct.gender)
              OR (ct.age_group <> 'unknown' AND COALESCE(entity.age_group, 'unknown') <> ct.age_group)
              OR (entity.country_code IS NULL AND ct.country_code IS NOT NULL)
              OR (entity.is_provisional = TRUE AND ct.is_provisional = FALSE)
              OR (entity.status = 'provisional' AND ct.is_provisional = FALSE)
          )
        """,
        [now_sync],
    )

    invariants = verify_backbone_invariants(store) if verify_invariants else {}
    if verify_invariants and not invariants["all_ok"]:
        raise RuntimeError(f"P1 backbone invariants failed: {invariants}")

    review_total = int(store.con.execute("SELECT COUNT(*) FROM review_item").fetchone()[0])
    wall = round(time.monotonic() - t0, 3)

    return BackboneRunResult(
        run_id=run_id,
        use_reep_evidence=use_reep_evidence,
        iterations_to_converge=iterations_used,
        competition_clusters=len(set(comp_eid_by_ref.values())),
        season_clusters=n_seasons,
        phase_rows=n_phases,
        club_clusters=n_clubs,
        team_clusters=n_teams,
        match_clusters=n_matches,
        confirmed_team_pairs=n_team_pairs,
        review_items_created=reviews_created,
        review_items_total=review_total,
        store_stats=dict(total_stats),
        invariants=invariants,
        wall_seconds=wall,
        comp_entity_by_ref=comp_eid_by_ref,
        season_entity_by_ref=season_eid_by_ref,
        phase_entity_by_ref=phase_eid_by_ref,
        team_entity_by_ref=team_eid_by_ref,
        club_entity_by_team_eid=club_eid_by_team_eid,
        match_entity_by_ref=match_eid_by_ref,
    )
