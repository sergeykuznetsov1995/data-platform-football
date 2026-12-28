"""P4a Referee resolution (`ref_`) anchored on canonical matches (#2890).

Key invariants:
- Match-anchored co-occurrence on `canonical_match_id` is the sole cross-source auto-merge backbone.
- Name without a shared canonical match is ALWAYS candidate/review-only (`referee_name_only_without_match`).
- Homonym referees (identical name, 0 shared canonical matches) stay separate `ref_` entities.
- Hard vetoes: confirmed non-Jan1 DOB conflict, within-source duplicate ID, country conflict
  (unless >= 3 shared matches with exact name >= 0.95), ambiguous 1-to-many co-occurrence.
- Transfermarkt `transfermarkt_referee_aggregates` stay provisional without Reep; with Reep ON,
  links are accepted ONLY when corroborated by overlapping (competition, season) activity.
- Every active assertion carries decision_id + evidence; replay yields 0 changes across all 14 tables.
"""

from __future__ import annotations

import time
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from typing import Any, Mapping, Sequence

from identity.backbone_models import normalize_country_code
from identity.contracts import load_policy, normalize_name
from identity.ids import (
    EntityType,
    SourceRefKey,
    build_persisted_entity_ref_index,
    has_persisted_namespace_conflict,
)
from identity.staff_models import (
    DeterministicUnionFind,
    ReepStaffBridgeIndex,
    classify_dob_status,
    compare_staff_names,
    countries_compatible,
    load_assertions_and_redirects_for_type,
    parse_confirmed_dob,
    referee_global_key,
    referee_match_scoped_key,
    verify_p4a_invariants,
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

REFEREE_ALGO_VERSION = "identity-p4a-referees-0.1.0"


@dataclass(frozen=True)
class MatchRefereeObs:
    """One source's main referee observation on a canonical match."""

    source_system: str
    source_match_id: str
    canonical_match_id: str
    referee_id: str | None
    referee_name: str | None
    country_code: str | None = None
    dob: str | None = None
    dob_source_field: str | None = None
    competition_entity_id: str | None = None
    season_entity_id: str | None = None
    stratum: str = "lower_leagues"
    edge_case_tags: tuple[str, ...] = ()
    match_date_utc: str | None = None

    @property
    def has_global_id(self) -> bool:
        rid = str(self.referee_id or "").strip()
        return bool(rid) and rid != "0"

    @property
    def ref_key(self) -> SourceRefKey:
        if self.has_global_id:
            return referee_global_key(self.source_system, str(self.referee_id).strip())
        return referee_match_scoped_key(
            self.source_system,
            self.source_match_id,
            self.referee_name or "unknown",
        )


@dataclass(frozen=True)
class RefereeProfileInput:
    """Normalized profile metadata from sofascore_referee_profiles."""

    source_system: str
    referee_id: str
    name: str | None = None
    country_code: str | None = None
    dob: str | None = None
    dob_source_field: str | None = "sofascore.date_of_birth"
    requested_referee_id: str | None = None


@dataclass(frozen=True)
class TMRefereeAggregateInput:
    """Season-level aggregate entry from transfermarkt_referee_aggregates."""

    referee_id: int
    competition_id: str
    edition_id: str
    canonical_competition_id: str | None = None
    canonical_season_key: str | None = None
    matches_officiated: int | None = None
    yellow_cards: int | None = None
    direct_red_cards: int | None = None
    second_yellow_cards: int | None = None
    penalties_awarded: int | None = None
    referee_name: str | None = None

    @property
    def ref_key(self) -> SourceRefKey:
        return referee_global_key("transfermarkt", self.referee_id)


@dataclass
class RefereeResolutionResult:
    run_id: str
    use_reep_evidence: bool
    observations_total: int
    canonical_matches_with_referee: int
    global_referees_seen: int
    global_clusters: int
    multi_source_global_clusters: int
    match_scoped_attached: int
    match_scoped_standalone: int
    tm_aggregates_seen: int
    tm_linked_via_reep_and_comp_season: int
    tm_standalone_provisional: int
    accepted_edges: int
    review_items_created: int
    homonym_pairs_kept_separate: int
    name_only_candidates_queued: int
    veto_counts: dict[str, int]
    store_stats: dict[str, int]
    invariants: dict[str, Any]
    wall_seconds: float
    entity_by_ref: dict[SourceRefKey, str] = field(default_factory=dict)


@dataclass
class _GlobalRefMeta:
    key: SourceRefKey
    names: Counter[str] = field(default_factory=Counter)
    countries: Counter[str] = field(default_factory=Counter)
    confirmed_dobs: Counter[str] = field(default_factory=Counter)
    matches: set[str] = field(default_factory=set)
    comp_seasons: set[tuple[str, str]] = field(default_factory=set)
    strata: Counter[str] = field(default_factory=Counter)

    @property
    def display_name(self) -> str:
        if not self.names:
            return self.key.source_id
        # Deterministic pick: highest count, then lexicographically smallest
        return sorted(self.names.items(), key=lambda kv: (-kv[1], kv[0]))[0][0]

    @property
    def primary_country(self) -> str | None:
        if not self.countries:
            return None
        return sorted(self.countries.items(), key=lambda kv: (-kv[1], kv[0]))[0][0]

    @property
    def confirmed_dob(self) -> str | None:
        if not self.confirmed_dobs:
            return None
        return sorted(self.confirmed_dobs.items(), key=lambda kv: (-kv[1], kv[0]))[0][0]

    @property
    def primary_stratum(self) -> str:
        if not self.strata:
            return "lower_leagues"
        return sorted(self.strata.items(), key=lambda kv: (-kv[1], kv[0]))[0][0]


def _pick_namespace(key: SourceRefKey) -> tuple[str, str, str]:
    return (key.source_system, key.source_id_type, key.source_scope)


def _merge_stats(dst: dict[str, int], src: Mapping[str, int]) -> None:
    for k, v in src.items():
        dst[k] = dst.get(k, 0) + int(v)


def _is_ref_name_compatible(left_name: str | None, right_name: str | None) -> tuple[bool, float, bool]:
    cmp_res = compare_staff_names(left_name, right_name)
    if cmp_res.first_name_conflict:
        return False, cmp_res.similarity, True
    if cmp_res.exact_norm:
        return True, 1.0, False
    if cmp_res.initial_match and cmp_res.similarity >= 0.84:
        return True, cmp_res.similarity, False
    if cmp_res.surname_only_match and cmp_res.similarity >= 0.84:
        return True, cmp_res.similarity, False
    return cmp_res.similarity >= 0.85, cmp_res.similarity, False


def _queue_review_with_candidate(
    store: IdentityStore,
    *,
    run_id: str,
    left_key: SourceRefKey,
    right_key: SourceRefKey,
    reason_code: str,
    stratum: str | None,
    confidence_tier: str = "D",
    decision_status: str = "queued",
    veto_code: str | None = None,
    raw_score: float | None = None,
    margin_vs_second: float | None = None,
    features: dict[str, Any] | None = None,
    evidence_source: str = "match_cooccurrence",
    evidence_type: str = "referee_review_signal",
    supports_link: bool = False,
    details: dict[str, Any] | None = None,
    priority: int = 50,
) -> bool:
    """Record a review_item + candidate_pair/evidence strictly once (0-diff on replay)."""
    a, b = (left_key, right_key) if left_key <= right_key else (right_key, left_key)
    rev_id, created = add_review_item_deduped(
        store,
        queue="referee",
        entity_type=EntityType.REFEREE,
        reason_code=reason_code,
        run_id=run_id,
        stratum=stratum,
        priority=priority,
        left_ref=a.as_token(),
        right_ref=b.as_token(),
        details=details,
    )
    if not created:
        return False
    cp_id = record_candidate_pair(
        store,
        run_id=run_id,
        entity_type=EntityType.REFEREE,
        left_key=a,
        right_key=b,
        confidence_tier=confidence_tier,
        decision_status=decision_status,
        stratum=stratum,
        raw_score=raw_score,
        calibrated_probability=None,
        margin_vs_second=margin_vs_second,
        veto_code=veto_code,
        features=features,
    )
    record_evidence(
        store,
        candidate_pair_id=cp_id,
        evidence_source=evidence_source,
        evidence_type=evidence_type,
        weight=raw_score,
        supports_link=supports_link,
        payload=features or details,
    )
    if store._buffer is not None:
        store._buffer.attach_review_candidate(rev_id, cp_id)
    else:
        store.con.execute(
            "UPDATE review_item SET candidate_pair_id = ? WHERE review_item_id = ?",
            [cp_id, rev_id],
        )
    return True


def run_referee_resolution(
    store: IdentityStore,
    match_obs: Sequence[MatchRefereeObs],
    *,
    profiles: Sequence[RefereeProfileInput] = (),
    tm_aggregates: Sequence[TMRefereeAggregateInput] = (),
    reep: ReepStaffBridgeIndex | None = None,
    use_reep_evidence: bool = False,
    run_id: str = "p4a_referees",
    verify_invariants: bool = True,
) -> RefereeResolutionResult:
    """Resolve referees (`ref_`) deterministically across match sources and optional TM aggregates."""
    t0 = time.monotonic()
    policy = load_policy()
    policy_version = str(policy["policy_version"])
    min_margin = float(policy["thresholds"]["min_candidate_margin"])

    # 1. Build global referee metadata index from profiles + match observations
    global_meta: dict[SourceRefKey, _GlobalRefMeta] = {}

    def _get_meta(key: SourceRefKey) -> _GlobalRefMeta:
        m = global_meta.get(key)
        if m is None:
            m = _GlobalRefMeta(key=key)
            global_meta[key] = m
        return m

    for prof in sorted(profiles, key=lambda p: (p.source_system, str(p.referee_id))):
        rid = str(prof.referee_id or "").strip()
        if not rid or rid == "0":
            continue
        k = referee_global_key(prof.source_system, rid)
        m = _get_meta(k)
        if prof.name and str(prof.name).strip():
            m.names[str(prof.name).strip()] += 1
        cc = normalize_country_code(prof.country_code)
        if cc:
            m.countries[cc] += 1
        cdob = parse_confirmed_dob(prof.dob, dob_source_field=prof.dob_source_field)
        if cdob:
            m.confirmed_dobs[cdob] += 1

    # Deduplicate observations deterministically
    by_match: dict[str, list[MatchRefereeObs]] = defaultdict(list)
    seen_obs_keys: set[tuple[str, SourceRefKey]] = set()
    ordered_obs = sorted(
        match_obs,
        key=lambda o: (o.canonical_match_id, o.ref_key, o.source_match_id),
    )
    for obs in ordered_obs:
        if not obs.canonical_match_id:
            continue
        if not obs.has_global_id and not (obs.referee_name and str(obs.referee_name).strip()):
            continue
        dedup_k = (obs.canonical_match_id, obs.ref_key)
        if dedup_k in seen_obs_keys:
            continue
        seen_obs_keys.add(dedup_k)
        by_match[obs.canonical_match_id].append(obs)
        if obs.has_global_id:
            m = _get_meta(obs.ref_key)
            if obs.referee_name and str(obs.referee_name).strip():
                m.names[str(obs.referee_name).strip()] += 1
            cc = normalize_country_code(obs.country_code)
            if cc:
                m.countries[cc] += 1
            cdob = parse_confirmed_dob(obs.dob, dob_source_field=obs.dob_source_field)
            if cdob:
                m.confirmed_dobs[cdob] += 1
            m.matches.add(obs.canonical_match_id)
            if obs.competition_entity_id and obs.season_entity_id:
                m.comp_seasons.add((obs.competition_entity_id, obs.season_entity_id))
            m.strata[obs.stratum or "lower_leagues"] += 1

    # 2. Match-level co-occurrence aggregation for global referee IDs
    veto_counts: Counter[str] = Counter()
    review_items_created = 0
    store_stats: dict[str, int] = {}

    pair_stats: dict[tuple[SourceRefKey, SourceRefKey], dict[str, Any]] = {}
    same_match_global_conflict: set[tuple[SourceRefKey, SourceRefKey]] = set()
    match_scoped_obs_by_match: dict[str, list[MatchRefereeObs]] = defaultdict(list)

    # Track per-(ref, match) for within-source duplicates
    buf = BulkWriteBuffer(store)
    buf.preload()
    store._buffer = buf
    try:
        existing_assertions, redirect_map = load_assertions_and_redirects_for_type(store, EntityType.REFEREE.value)

        for cm_id in sorted(by_match):
            obs_list = by_match[cm_id]
            global_obs = [o for o in obs_list if o.has_global_id]
            scoped_obs = [o for o in obs_list if not o.has_global_id]
            match_scoped_obs_by_match[cm_id].extend(scoped_obs)

            # Check within-source duplicate global referee IDs on the same match
            by_src_global: dict[str, list[MatchRefereeObs]] = defaultdict(list)
            for o in global_obs:
                by_src_global[o.source_system.lower()].append(o)
            for src_name, items in sorted(by_src_global.items()):
                if len(items) > 1:
                    for i in range(len(items)):
                        for j in range(i + 1, len(items)):
                            veto_counts["same_source_duplicate_id"] += 1
                            if _queue_review_with_candidate(
                                store,
                                run_id=run_id,
                                left_key=items[i].ref_key,
                                right_key=items[j].ref_key,
                                reason_code="same_source_duplicate_id",
                                stratum=items[i].stratum,
                                decision_status="rejected",
                                veto_code="same_source_duplicate_id",
                                details={
                                    "canonical_match_id": cm_id,
                                    "left_name": items[i].referee_name,
                                    "right_name": items[j].referee_name,
                                },
                            ):
                                review_items_created += 1

            # Compare cross-source global referee pairs sharing this canonical match
            for i in range(len(global_obs)):
                for j in range(i + 1, len(global_obs)):
                    o1, o2 = global_obs[i], global_obs[j]
                    k1, k2 = o1.ref_key, o2.ref_key
                    if _pick_namespace(k1) == _pick_namespace(k2):
                        continue
                    a_obs, b_obs = (o1, o2) if k1 <= k2 else (o2, o1)
                    a_key, b_key = a_obs.ref_key, b_obs.ref_key

                    # DOB check (confirmed non-Jan1 only)
                    a_dob = global_meta[a_key].confirmed_dob or parse_confirmed_dob(a_obs.dob, dob_source_field=a_obs.dob_source_field)
                    b_dob = global_meta[b_key].confirmed_dob or parse_confirmed_dob(b_obs.dob, dob_source_field=b_obs.dob_source_field)
                    dob_conflict = bool(a_dob and b_dob and a_dob != b_dob)
                    dob_exact = bool(a_dob and b_dob and a_dob == b_dob)

                    name_a = a_obs.referee_name or global_meta[a_key].display_name
                    name_b = b_obs.referee_name or global_meta[b_key].display_name
                    name_ok, name_sim, first_conflict = _is_ref_name_compatible(name_a, name_b)

                    cc_a = normalize_country_code(a_obs.country_code) or global_meta[a_key].primary_country
                    cc_b = normalize_country_code(b_obs.country_code) or global_meta[b_key].primary_country
                    cc_compat = countries_compatible(cc_a, cc_b)

                    ps = pair_stats.get((a_key, b_key))
                    if ps is None:
                        ps = {
                            "matches": set(),
                            "name_sims": [],
                            "dob_exact": False,
                            "dob_conflict": False,
                            "cc_compat_vals": [],
                            "name_conflict_matches": 0,
                            "sample_match": cm_id,
                            "stratum": a_obs.stratum or b_obs.stratum or "lower_leagues",
                            "left_name": name_a,
                            "right_name": name_b,
                            "left_country": cc_a,
                            "right_country": cc_b,
                            "left_dob": a_dob,
                            "right_dob": b_dob,
                        }
                        pair_stats[(a_key, b_key)] = ps
                    ps["matches"].add(cm_id)
                    ps["name_sims"].append(name_sim)
                    if dob_exact:
                        ps["dob_exact"] = True
                    if dob_conflict:
                        ps["dob_conflict"] = True
                    if cc_compat is not None:
                        ps["cc_compat_vals"].append(cc_compat)
                    if not name_ok or first_conflict:
                        ps["name_conflict_matches"] += 1
                        same_match_global_conflict.add((a_key, b_key))

        # Evaluate aggregated global pairs with ambiguity margin check
        candidate_edges: list[tuple[SourceRefKey, SourceRefKey, dict[str, Any]]] = []
        best_count_by_side_ns: dict[tuple[SourceRefKey, tuple[str, str, str]], list[tuple[int, SourceRefKey]]] = defaultdict(list)

        for (a_key, b_key), ps in sorted(pair_stats.items()):
            n_matches = len(ps["matches"])
            avg_sim = sum(ps["name_sims"]) / len(ps["name_sims"])
            cc_vals = ps["cc_compat_vals"]
            any_cc_match = any(v is True for v in cc_vals)
            all_cc_conflict = bool(cc_vals) and all(v is False for v in cc_vals)

            if ps["dob_conflict"]:
                veto_counts["confirmed_dob_conflict"] += 1
                if _queue_review_with_candidate(
                    store,
                    run_id=run_id,
                    left_key=a_key,
                    right_key=b_key,
                    reason_code="confirmed_dob_conflict",
                    stratum=ps["stratum"],
                    decision_status="rejected",
                    veto_code="confirmed_dob_conflict",
                    raw_score=round(avg_sim, 4),
                    details={
                        "shared_matches": n_matches,
                        "left_name": ps["left_name"],
                        "right_name": ps["right_name"],
                        "left_dob": ps["left_dob"],
                        "right_dob": ps["right_dob"],
                        "sample_match": ps["sample_match"],
                    },
                ):
                    review_items_created += 1
                continue

            if ps["name_conflict_matches"] > 0 or avg_sim < 0.85:
                veto_counts["referee_match_name_conflict"] += 1
                if _queue_review_with_candidate(
                    store,
                    run_id=run_id,
                    left_key=a_key,
                    right_key=b_key,
                    reason_code="referee_match_name_conflict",
                    stratum=ps["stratum"],
                    raw_score=round(avg_sim, 4),
                    details={
                        "shared_matches": n_matches,
                        "left_name": ps["left_name"],
                        "right_name": ps["right_name"],
                        "name_conflict_matches": ps["name_conflict_matches"],
                        "sample_match": ps["sample_match"],
                    },
                ):
                    review_items_created += 1
                continue

            if all_cc_conflict and not (n_matches >= 3 and avg_sim >= 0.95):
                veto_counts["referee_country_conflict"] += 1
                if _queue_review_with_candidate(
                    store,
                    run_id=run_id,
                    left_key=a_key,
                    right_key=b_key,
                    reason_code="referee_country_conflict",
                    stratum=ps["stratum"],
                    decision_status="rejected",
                    veto_code="referee_country_conflict",
                    raw_score=round(avg_sim, 4),
                    details={
                        "shared_matches": n_matches,
                        "left_name": ps["left_name"],
                        "right_name": ps["right_name"],
                        "left_country": ps["left_country"],
                        "right_country": ps["right_country"],
                        "sample_match": ps["sample_match"],
                    },
                ):
                    review_items_created += 1
                continue

            # Optional Reep evidence check (never bypasses hard vetoes)
            reep_rel: str | None = None
            if use_reep_evidence and reep is not None:
                l_ns = "person" if a_key.source_system == "fotmob" else a_key.source_system
                r_ns = "person" if b_key.source_system == "fotmob" else b_key.source_system
                reep_rel = reep.pair_relation(
                    a_key.source_system, l_ns, a_key.source_id,
                    b_key.source_system, r_ns, b_key.source_id,
                )

            if n_matches >= 2 or (n_matches == 1 and (any_cc_match or ps["dob_exact"]) and avg_sim >= 0.90):
                tier = "A"
            elif n_matches == 1 and avg_sim >= 0.80:
                tier = "B"
            else:
                veto_counts["referee_low_single_match_confidence"] += 1
                if _queue_review_with_candidate(
                    store,
                    run_id=run_id,
                    left_key=a_key,
                    right_key=b_key,
                    reason_code="referee_low_single_match_confidence",
                    stratum=ps["stratum"],
                    raw_score=round(avg_sim, 4),
                    details={
                        "shared_matches": n_matches,
                        "left_name": ps["left_name"],
                        "right_name": ps["right_name"],
                        "sample_match": ps["sample_match"],
                    },
                ):
                    review_items_created += 1
                continue

            info = {
                **ps,
                "n_matches": n_matches,
                "avg_sim": avg_sim,
                "any_cc_match": any_cc_match,
                "tier": tier,
                "reep_rel": reep_rel,
            }
            candidate_edges.append((a_key, b_key, info))
            best_count_by_side_ns[(a_key, _pick_namespace(b_key))].append((n_matches, b_key))
            best_count_by_side_ns[(b_key, _pick_namespace(a_key))].append((n_matches, a_key))

        # Margin check against competing 1-to-many co-occurrences
        accepted_edges: list[tuple[SourceRefKey, SourceRefKey, dict[str, Any]]] = []
        for a_key, b_key, info in sorted(
            candidate_edges,
            key=lambda x: (-x[2]["n_matches"], -x[2]["avg_sim"], x[0], x[1]),
        ):
            n_cur = info["n_matches"]
            a_list = sorted(best_count_by_side_ns[(a_key, _pick_namespace(b_key))], key=lambda t: (-t[0], t[1]))
            b_list = sorted(best_count_by_side_ns[(b_key, _pick_namespace(a_key))], key=lambda t: (-t[0], t[1]))

            def _margin(lst: list[tuple[int, SourceRefKey]], peer: SourceRefKey) -> float:
                others = [c for c, k in lst if k != peer]
                if not others:
                    return 1.0
                return (n_cur - others[0]) / max(n_cur, others[0], 1)

            margin = min(_margin(a_list, b_key), _margin(b_list, a_key))
            if margin < min_margin:
                veto_counts["referee_ambiguous_cooccurrence"] += 1
                if _queue_review_with_candidate(
                    store,
                    run_id=run_id,
                    left_key=a_key,
                    right_key=b_key,
                    reason_code="referee_ambiguous_cooccurrence",
                    stratum=info["stratum"],
                    raw_score=round(info["avg_sim"], 4),
                    margin_vs_second=round(margin, 4),
                    details={
                        "shared_matches": n_cur,
                        "left_name": info["left_name"],
                        "right_name": info["right_name"],
                        "margin": round(margin, 4),
                        "sample_match": info["sample_match"],
                    },
                ):
                    review_items_created += 1
                continue

            info["margin"] = round(margin, 4)
            accepted_edges.append((a_key, b_key, info))

        # 3. Deterministic clustering of global referee IDs (strict component checks)
        persisted_eid_by_ref, persisted_refs_by_eid = build_persisted_entity_ref_index(
            existing_assertions, redirect_map, entity_prefix="ref_"
        )
        all_global_keys = sorted(global_meta)
        uf = DeterministicUnionFind(all_global_keys)
        comp_members: dict[SourceRefKey, set[SourceRefKey]] = {k: {k} for k in all_global_keys}
        by_persisted_eid: dict[str, list[SourceRefKey]] = defaultdict(list)
        for k in all_global_keys:
            peid = persisted_eid_by_ref.get(k)
            if peid is not None:
                by_persisted_eid[peid].append(k)
        for peid in sorted(by_persisted_eid):
            group = sorted(by_persisted_eid[peid])
            for other in group[1:]:
                ra, rb = uf.find(group[0]), uf.find(other)
                if ra != rb:
                    ma, mb = comp_members[ra], comp_members[rb]
                    nr = uf.union(ra, rb)
                    comp_members[nr] = ma | mb
        edge_evidence_by_pair: dict[tuple[SourceRefKey, SourceRefKey], dict[str, Any]] = {}

        for a_key, b_key, info in accepted_edges:
            ra, rb = uf.find(a_key), uf.find(b_key)
            if ra == rb:
                edge_evidence_by_pair[(a_key, b_key)] = info
                continue
            ma, mb = comp_members[ra], comp_members[rb]
            # Within-source duplicate guard across full merged component + persisted assertions
            if has_persisted_namespace_conflict(ma, mb, persisted_eid_by_ref, persisted_refs_by_eid):
                veto_counts["same_source_duplicate_id"] += 1
                if _queue_review_with_candidate(
                    store,
                    run_id=run_id,
                    left_key=a_key,
                    right_key=b_key,
                    reason_code="same_source_duplicate_id",
                    stratum=info["stratum"],
                    decision_status="rejected",
                    veto_code="same_source_duplicate_id",
                    details={"stage": "component_merge", "left_name": info["left_name"], "right_name": info["right_name"]},
                ):
                    review_items_created += 1
                continue
            # Component-wide DOB / same-match conflict veto
            dobs_a = {global_meta[k].confirmed_dob for k in ma if global_meta[k].confirmed_dob}
            dobs_b = {global_meta[k].confirmed_dob for k in mb if global_meta[k].confirmed_dob}
            if dobs_a and dobs_b and len(dobs_a | dobs_b) > 1:
                veto_counts["confirmed_dob_conflict"] += 1
                continue
            conflict_found = False
            for ka in ma:
                for kb in mb:
                    pair_s = (ka, kb) if ka <= kb else (kb, ka)
                    if pair_s in same_match_global_conflict:
                        conflict_found = True
                        break
                if conflict_found:
                    break
            if conflict_found:
                veto_counts["referee_component_conflict"] += 1
                continue
            new_root = uf.union(ra, rb)
            comp_members[new_root] = ma | mb
            edge_evidence_by_pair[(a_key, b_key)] = info

        global_components = uf.components()
        entity_by_ref: dict[SourceRefKey, str] = {}
        comp_meta_by_eid: dict[str, dict[str, Any]] = {}
        multi_source_global_clusters = 0

        for comp in global_components:
            if len(comp) >= 2:
                multi_source_global_clusters += 1
            names = Counter()
            countries = Counter()
            comp_seasons: set[tuple[str, str]] = set()
            strata = Counter()
            for k in comp:
                gm = global_meta[k]
                names.update(gm.names)
                countries.update(gm.countries)
                comp_seasons.update(gm.comp_seasons)
                strata.update(gm.strata)
            canon_name = sorted(names.items(), key=lambda kv: (-kv[1], kv[0]))[0][0] if names else comp[0].source_id
            canon_cc = sorted(countries.items(), key=lambda kv: (-kv[1], kv[0]))[0][0] if countries else None
            canon_stratum = sorted(strata.items(), key=lambda kv: (-kv[1], kv[0]))[0][0] if strata else "lower_leagues"

            comp_set = set(comp)
            cps = []
            evs = []
            best_tier = "A"
            for (ak, bk), info in sorted(edge_evidence_by_pair.items()):
                if ak in comp_set and bk in comp_set:
                    tag = f"{ak.as_token()}|{bk.as_token()}"
                    if info["tier"] == "B":
                        best_tier = "B"
                    cps.append(
                        {
                            "tag": tag,
                            "left_key": ak,
                            "right_key": bk,
                            "stratum": info["stratum"],
                            "raw_score": round(info["avg_sim"], 4),
                            "calibrated_probability": 0.998 if info["tier"] == "A" else 0.995,
                            "margin_vs_second": info["margin"],
                            "confidence_tier": info["tier"],
                            "decision_status": "accepted",
                            "features": {
                                "shared_matches": info["n_matches"],
                                "name_sim": round(info["avg_sim"], 4),
                                "country_match": info["any_cc_match"],
                                "dob_exact": info["dob_exact"],
                                "left_name": info["left_name"],
                                "right_name": info["right_name"],
                                "sample_match_id": info["sample_match"],
                                **({"reep_relation": info["reep_rel"]} if info["reep_rel"] else {}),
                            },
                        }
                    )
                    evs.append(
                        {
                            "pair_tag": tag,
                            "evidence_source": "match_cooccurrence",
                            "evidence_type": "canonical_match_referee_link",
                            "weight": float(info["n_matches"]),
                            "supports_link": True,
                            "payload": {
                                "shared_matches": info["n_matches"],
                                "name_sim": round(info["avg_sim"], 4),
                                "sample_match_id": info["sample_match"],
                            },
                        }
                    )

            recs = [
                SourceRefRecord(
                    key=k,
                    entity_type=EntityType.REFEREE,
                    canonical_name=global_meta[k].display_name,
                    country_code=global_meta[k].primary_country,
                    is_provisional=(len(comp) == 1 and not global_meta[k].matches),
                    confidence_tier=("A" if len(comp) == 1 else best_tier),
                    link_method=("source_anchor" if len(comp) == 1 else "canonical_match_referee"),
                    calibrated_probability=(1.0 if len(comp) == 1 else (0.998 if best_tier == "A" else 0.995)),
                )
                for k in comp
            ]
            eid, st = reconcile_cluster(
                store,
                run_id,
                EntityType.REFEREE,
                recs,
                canonical_name=canon_name,
                country_code=canon_cc,
                is_provisional=(len(comp) == 1 and not any(global_meta[k].matches for k in comp)),
                candidate_pairs=cps,
                evidence_items=evs,
                reason_code=("source_anchor_referee" if len(comp) == 1 else "match_cooccurrence_referee"),
                algorithm_version=REFEREE_ALGO_VERSION,
                existing_assertions_map=existing_assertions,
                redirect_map=redirect_map,
            )
            _merge_stats(store_stats, st)
            merged_refs = persisted_refs_by_eid.setdefault(eid, set())
            for k in comp:
                old_eid = persisted_eid_by_ref.get(k)
                if old_eid is not None and old_eid != eid:
                    merged_refs.update(persisted_refs_by_eid.pop(old_eid, ()))
                entity_by_ref[k] = eid
                persisted_eid_by_ref[k] = eid
            merged_refs.update(comp)
            comp_meta_by_eid[eid] = {
                "name": canon_name,
                "country": canon_cc,
                "comp_seasons": comp_seasons,
                "stratum": canon_stratum,
                "members": comp,
                "norm_names": {normalize_name(n, kind="person") for n in names if n},
            }

        # 4. Homonym guard telemetry: identical normalized names with 0 shared matches stay SEPARATE
        homonym_pairs_kept_separate = 0
        by_norm_name: dict[str, list[SourceRefKey]] = defaultdict(list)
        for k in all_global_keys:
            nn = normalize_name(global_meta[k].display_name, kind="person")
            if nn and len(nn.split()) >= 2:
                by_norm_name[nn].append(k)
        for nn, keys in sorted(by_norm_name.items()):
            if len(keys) < 2:
                continue
            for i in range(len(keys)):
                for j in range(i + 1, len(keys)):
                    ka, kb = keys[i], keys[j]
                    if entity_by_ref[ka] == entity_by_ref[kb]:
                        continue
                    if global_meta[ka].matches & global_meta[kb].matches:
                        continue
                    homonym_pairs_kept_separate += 1
                    cc_compat = countries_compatible(global_meta[ka].primary_country, global_meta[kb].primary_country)
                    if cc_compat is True:
                        if _queue_review_with_candidate(
                            store,
                            run_id=run_id,
                            left_key=ka,
                            right_key=kb,
                            reason_code="referee_homonym_without_shared_match",
                            stratum=global_meta[ka].primary_stratum,
                            raw_score=1.0,
                            details={
                                "normalized_name": nn,
                                "left_country": global_meta[ka].primary_country,
                                "right_country": global_meta[kb].primary_country,
                                "left_matches": len(global_meta[ka].matches),
                                "right_matches": len(global_meta[kb].matches),
                            },
                        ):
                            review_items_created += 1

        # Index global entities by normalized name for candidate-only reporting of unmatched name-only obs
        global_eids_by_norm_name: dict[str, list[tuple[str, SourceRefKey]]] = defaultdict(list)
        for eid, meta in sorted(comp_meta_by_eid.items()):
            rep_k = meta["members"][0]
            for nn in sorted(meta["norm_names"]):
                if nn:
                    global_eids_by_norm_name[nn].append((eid, rep_k))

        # 5. Attach match-scoped name-only observations (ESPN, FBref, FotMob without referee_id)
        match_scoped_attached = 0
        match_scoped_standalone = 0
        name_only_candidates_queued = 0

        for cm_id in sorted(match_scoped_obs_by_match):
            scoped_list = match_scoped_obs_by_match[cm_id]
            if not scoped_list:
                continue
            global_on_match = [o for o in by_match[cm_id] if o.has_global_id]
            global_eids_on_match = sorted({entity_by_ref[o.ref_key] for o in global_on_match if o.ref_key in entity_by_ref})

            attached_in_match: list[MatchRefereeObs] = []
            unmatched_in_match: list[MatchRefereeObs] = []

            if len(global_eids_on_match) == 1:
                tgt_eid = global_eids_on_match[0]
                tgt_meta = comp_meta_by_eid[tgt_eid]
                tgt_anchor = tgt_meta["members"][0]
                tgt_names = [o.referee_name or global_meta[o.ref_key].display_name for o in global_on_match]
                tgt_cc = tgt_meta["country"]

                # Group by source to avoid adding two conflicting scoped refs from the same source
                by_src_scoped: dict[str, list[MatchRefereeObs]] = defaultdict(list)
                for so in scoped_list:
                    by_src_scoped[so.source_system.lower()].append(so)

                for src_name, items in sorted(by_src_scoped.items()):
                    if len(items) > 1:
                        unmatched_in_match.extend(items)
                        continue
                    so = items[0]
                    best_sim = 0.0
                    any_ok = False
                    any_first_conflict = False
                    for tn in tgt_names:
                        ok, sim, fc = _is_ref_name_compatible(so.referee_name, tn)
                        if sim > best_sim:
                            best_sim = sim
                        if ok:
                            any_ok = True
                        if fc:
                            any_first_conflict = True
                    cc_compat = countries_compatible(so.country_code, tgt_cc)
                    if any_ok and not any_first_conflict and cc_compat is not False:
                        if has_persisted_namespace_conflict([so.ref_key], [tgt_anchor], persisted_eid_by_ref, persisted_refs_by_eid):
                            veto_counts["same_source_duplicate_id"] += 1
                            unmatched_in_match.append(so)
                            continue
                        attached_in_match.append(so)
                        cp_id_key = f"{so.ref_key.as_token()}|{tgt_anchor.as_token()}"
                        rec = SourceRefRecord(
                            key=so.ref_key,
                            entity_type=EntityType.REFEREE,
                            canonical_name=so.referee_name,
                            country_code=normalize_country_code(so.country_code),
                            confidence_tier=("A" if best_sim >= 0.90 else "B"),
                            link_method="canonical_match_referee_name_attach",
                            calibrated_probability=(0.998 if best_sim >= 0.90 else 0.995),
                        )
                        _, st = reconcile_cluster(
                            store,
                            run_id,
                            EntityType.REFEREE,
                            [rec, SourceRefRecord(
                                key=tgt_anchor,
                                entity_type=EntityType.REFEREE,
                                canonical_name=tgt_meta["name"],
                                country_code=tgt_cc,
                            )],
                            canonical_name=tgt_meta["name"],
                            country_code=tgt_cc,
                            candidate_pairs=[
                                {
                                    "tag": cp_id_key,
                                    "left_key": so.ref_key,
                                    "right_key": tgt_anchor,
                                    "stratum": so.stratum,
                                    "raw_score": round(best_sim, 4),
                                    "calibrated_probability": 0.998 if best_sim >= 0.90 else 0.995,
                                    "margin_vs_second": 1.0,
                                    "confidence_tier": "A" if best_sim >= 0.90 else "B",
                                    "decision_status": "accepted",
                                    "features": {
                                        "canonical_match_id": cm_id,
                                        "name_sim": round(best_sim, 4),
                                        "left_name": so.referee_name,
                                        "right_name": tgt_meta["name"],
                                        "attach_mode": "match_anchored_scoped",
                                    },
                                }
                            ],
                            evidence_items=[
                                {
                                    "pair_tag": cp_id_key,
                                    "evidence_source": "match_cooccurrence",
                                    "evidence_type": "canonical_match_referee_attach",
                                    "weight": 1.0,
                                    "supports_link": True,
                                    "payload": {"canonical_match_id": cm_id, "name_sim": round(best_sim, 4)},
                                }
                            ],
                            reason_code="match_anchored_scoped_referee",
                            algorithm_version=REFEREE_ALGO_VERSION,
                            existing_assertions_map=existing_assertions,
                            redirect_map=redirect_map,
                        )
                        _merge_stats(store_stats, st)
                        entity_by_ref[so.ref_key] = tgt_eid
                        persisted_eid_by_ref[so.ref_key] = tgt_eid
                        persisted_refs_by_eid.setdefault(tgt_eid, set()).add(so.ref_key)
                        match_scoped_attached += 1
                    else:
                        reason = (
                            "referee_country_conflict"
                            if cc_compat is False
                            else "referee_match_name_conflict"
                        )
                        veto_counts[reason] += 1
                        if _queue_review_with_candidate(
                            store,
                            run_id=run_id,
                            left_key=so.ref_key,
                            right_key=tgt_anchor,
                            reason_code=reason,
                            stratum=so.stratum,
                            raw_score=round(best_sim, 4),
                            details={
                                "canonical_match_id": cm_id,
                                "left_name": so.referee_name,
                                "right_name": tgt_meta["name"],
                                "left_country": normalize_country_code(so.country_code),
                                "right_country": tgt_cc,
                            },
                        ):
                            review_items_created += 1
                        unmatched_in_match.append(so)
            elif len(global_eids_on_match) == 0 and len(scoped_list) >= 2:
                # Multiple name-only sources on the exact same canonical match (no global ID)
                uf_s = DeterministicUnionFind([so.ref_key for so in scoped_list])
                scoped_by_key = {so.ref_key: so for so in scoped_list}
                s_edges: dict[tuple[SourceRefKey, SourceRefKey], float] = {}
                for i in range(len(scoped_list)):
                    for j in range(i + 1, len(scoped_list)):
                        o1, o2 = scoped_list[i], scoped_list[j]
                        if _pick_namespace(o1.ref_key) == _pick_namespace(o2.ref_key):
                            continue
                        ok, sim, fc = _is_ref_name_compatible(o1.referee_name, o2.referee_name)
                        cc_compat = countries_compatible(o1.country_code, o2.country_code)
                        if ok and not fc and cc_compat is not False:
                            ra, rb = uf_s.find(o1.ref_key), uf_s.find(o2.ref_key)
                            if ra != rb:
                                uf_s.union(ra, rb)
                                a, b = (o1.ref_key, o2.ref_key) if o1.ref_key <= o2.ref_key else (o2.ref_key, o1.ref_key)
                                s_edges[(a, b)] = sim
                        else:
                            veto_counts["referee_match_name_conflict"] += 1
                            if _queue_review_with_candidate(
                                store,
                                run_id=run_id,
                                left_key=o1.ref_key,
                                right_key=o2.ref_key,
                                reason_code="referee_match_name_conflict",
                                stratum=o1.stratum,
                                raw_score=round(sim, 4),
                                details={"canonical_match_id": cm_id, "left_name": o1.referee_name, "right_name": o2.referee_name},
                            ):
                                review_items_created += 1
                for comp in uf_s.components():
                    if len(comp) == 1:
                        unmatched_in_match.append(scoped_by_key[comp[0]])
                        continue
                    # Verify no duplicate sources in comp
                    if len({k.source_system for k in comp}) < len(comp):
                        for k in comp:
                            unmatched_in_match.append(scoped_by_key[k])
                        continue
                    lead = scoped_by_key[comp[0]]
                    comp_set = set(comp)
                    cps = []
                    evs = []
                    for (ak, bk), sim in sorted(s_edges.items()):
                        if ak in comp_set and bk in comp_set:
                            tag = f"{ak.as_token()}|{bk.as_token()}"
                            cps.append(
                                {
                                    "tag": tag,
                                    "left_key": ak,
                                    "right_key": bk,
                                    "stratum": lead.stratum,
                                    "raw_score": round(sim, 4),
                                    "calibrated_probability": 0.995,
                                    "margin_vs_second": 1.0,
                                    "confidence_tier": "B",
                                    "decision_status": "accepted",
                                    "features": {
                                        "canonical_match_id": cm_id,
                                        "name_sim": round(sim, 4),
                                        "left_name": scoped_by_key[ak].referee_name,
                                        "right_name": scoped_by_key[bk].referee_name,
                                        "attach_mode": "match_only_name_sources",
                                    },
                                }
                            )
                            evs.append(
                                {
                                    "pair_tag": tag,
                                    "evidence_source": "match_cooccurrence",
                                    "evidence_type": "canonical_match_referee_link",
                                    "weight": 1.0,
                                    "supports_link": True,
                                    "payload": {"canonical_match_id": cm_id, "name_sim": round(sim, 4)},
                                }
                            )
                    recs = [
                        SourceRefRecord(
                            key=k,
                            entity_type=EntityType.REFEREE,
                            canonical_name=scoped_by_key[k].referee_name,
                            country_code=normalize_country_code(scoped_by_key[k].country_code),
                            is_provisional=True,
                            confidence_tier="B",
                            link_method="canonical_match_referee",
                            calibrated_probability=0.995,
                        )
                        for k in comp
                    ]
                    eid, st = reconcile_cluster(
                        store,
                        run_id,
                        EntityType.REFEREE,
                        recs,
                        canonical_name=lead.referee_name,
                        country_code=normalize_country_code(lead.country_code),
                        is_provisional=True,
                        candidate_pairs=cps,
                        evidence_items=evs,
                        reason_code="match_cooccurrence_referee",
                        algorithm_version=REFEREE_ALGO_VERSION,
                        existing_assertions_map=existing_assertions,
                        redirect_map=redirect_map,
                    )
                    _merge_stats(store_stats, st)
                    for k in comp:
                        entity_by_ref[k] = eid
                        attached_in_match.append(scoped_by_key[k])
                    match_scoped_attached += len(comp)
            else:
                unmatched_in_match.extend(scoped_list)

            # Unmatched name-only observations stay standalone provisional (NEVER auto-merged by name alone!)
            for so in unmatched_in_match:
                if so.ref_key in entity_by_ref:
                    continue
                eid, st = reconcile_cluster(
                    store,
                    run_id,
                    EntityType.REFEREE,
                    [
                        SourceRefRecord(
                            key=so.ref_key,
                            entity_type=EntityType.REFEREE,
                            canonical_name=so.referee_name,
                            country_code=normalize_country_code(so.country_code),
                            is_provisional=True,
                            confidence_tier="A",
                            link_method="source_anchor_provisional",
                            calibrated_probability=1.0,
                        )
                    ],
                    canonical_name=so.referee_name,
                    country_code=normalize_country_code(so.country_code),
                    is_provisional=True,
                    reason_code="source_anchor_referee_provisional",
                    algorithm_version=REFEREE_ALGO_VERSION,
                    existing_assertions_map=existing_assertions,
                    redirect_map=redirect_map,
                )
                _merge_stats(store_stats, st)
                entity_by_ref[so.ref_key] = eid
                match_scoped_standalone += 1
                # If normalized name exists on a global referee (WITHOUT shared match), log candidate only
                nn = normalize_name(so.referee_name, kind="person")
                if nn and nn in global_eids_by_norm_name:
                    cand_eid, cand_ref = global_eids_by_norm_name[nn][0]
                    if cand_eid != eid:
                        name_only_candidates_queued += 1
                        if _queue_review_with_candidate(
                            store,
                            run_id=run_id,
                            left_key=so.ref_key,
                            right_key=cand_ref,
                            reason_code="referee_name_only_without_match",
                            stratum=so.stratum,
                            raw_score=1.0,
                            details={
                                "canonical_match_id": cm_id,
                                "name": so.referee_name,
                                "candidate_entity_id": cand_eid,
                            },
                        ):
                            review_items_created += 1

        # 6. Transfermarkt referee aggregates (optional; never auto-merged by name without match)
        season_key_by_eid: dict[str, str] = {
            str(r[0]): str(r[1])
            for r in store.con.execute(
                "SELECT DISTINCT season_entity_id, canonical_season_key FROM season_phase"
            ).fetchall()
            if r[0] and r[1]
        }

        tm_by_id: dict[int, list[TMRefereeAggregateInput]] = defaultdict(list)
        for agg in tm_aggregates:
            tm_by_id[int(agg.referee_id)].append(agg)

        fotmob_to_eid: dict[str, str] = {}
        for k, eid in entity_by_ref.items():
            if k.source_system == "fotmob" and k.source_id_type == "referee_id" and k.source_scope == "global":
                fotmob_to_eid[k.source_id] = eid

        tm_linked = 0
        tm_standalone = 0
        for tm_rid in sorted(tm_by_id):
            aggs = tm_by_id[tm_rid]
            tm_key = referee_global_key("transfermarkt", tm_rid)
            tm_name = next((a.referee_name for a in aggs if a.referee_name), None)
            tm_cs = {
                (a.canonical_competition_id, a.canonical_season_key)
                for a in aggs
                if a.canonical_competition_id and a.canonical_season_key
            }

            linked_eid: str | None = None
            linked_fm_key: SourceRefKey | None = None
            overlap_cs: list[tuple[str, str]] = []

            if use_reep_evidence and reep is not None and tm_cs:
                peers = sorted(
                    reep.counterparts_for(
                        "transfermarkt", "schiedsrichter", str(tm_rid),
                        target_provider="fotmob", target_namespace="person",
                    )
                )
                matched_targets: list[tuple[str, SourceRefKey, list[tuple[str, str]]]] = []
                for _, _, fm_id in peers:
                    cand_eid = fotmob_to_eid.get(fm_id)
                    if not cand_eid:
                        continue
                    c_meta = comp_meta_by_eid.get(cand_eid)
                    if not c_meta:
                        continue
                    # Do not violate within-source TM duplicate guard
                    if any(m.source_system == "transfermarkt" for m in c_meta["members"]):
                        continue
                    expanded_cs: set[tuple[str, str]] = set(c_meta["comp_seasons"])
                    for cid_e, sid_e in c_meta["comp_seasons"]:
                        sk = season_key_by_eid.get(sid_e)
                        if sk:
                            expanded_cs.add((cid_e, sk))
                            # Match split-year season prefix (e.g. '2025-26' <-> '2025')
                            if "-" in sk:
                                expanded_cs.add((cid_e, sk.split("-", 1)[0]))
                    ov = sorted(tm_cs & expanded_cs)
                    if ov:
                        matched_targets.append((cand_eid, referee_global_key("fotmob", fm_id), ov))
                if len(matched_targets) == 1:
                    linked_eid, linked_fm_key, overlap_cs = matched_targets[0]

            if (
                linked_eid is not None
                and linked_fm_key is not None
                and has_persisted_namespace_conflict([tm_key], [linked_fm_key], persisted_eid_by_ref, persisted_refs_by_eid)
            ):
                veto_counts["same_source_duplicate_id"] += 1
                linked_eid = None
                linked_fm_key = None

            if linked_eid is not None and linked_fm_key is not None:
                c_meta = comp_meta_by_eid[linked_eid]
                tag = f"{tm_key.as_token()}|{linked_fm_key.as_token()}"
                _, st = reconcile_cluster(
                    store,
                    run_id,
                    EntityType.REFEREE,
                    [
                        SourceRefRecord(
                            key=tm_key,
                            entity_type=EntityType.REFEREE,
                            canonical_name=tm_name or c_meta["name"],
                            country_code=c_meta["country"],
                            confidence_tier="B",
                            link_method="reep_corroborated_comp_season",
                            calibrated_probability=0.995,
                        ),
                        SourceRefRecord(
                            key=linked_fm_key,
                            entity_type=EntityType.REFEREE,
                            canonical_name=c_meta["name"],
                            country_code=c_meta["country"],
                        ),
                    ],
                    canonical_name=c_meta["name"],
                    country_code=c_meta["country"],
                    candidate_pairs=[
                        {
                            "tag": tag,
                            "left_key": tm_key,
                            "right_key": linked_fm_key,
                            "stratum": c_meta["stratum"],
                            "raw_score": 1.0,
                            "calibrated_probability": 0.995,
                            "margin_vs_second": 1.0,
                            "confidence_tier": "B",
                            "decision_status": "accepted",
                            "features": {
                                "reep_release_id": reep.release_id if reep else None,
                                "overlapping_comp_seasons": [f"{c}:{s}" for c, s in overlap_cs],
                                "link_mode": "tm_aggregate_reep_and_comp_season",
                            },
                        }
                    ],
                    evidence_items=[
                        {
                            "pair_tag": tag,
                            "evidence_source": "reep_v1",
                            "evidence_type": "reep_bridge_corroborated_by_comp_season",
                            "weight": float(len(overlap_cs)),
                            "supports_link": True,
                            "source_release_id": reep.release_id if reep else None,
                            "payload": {"overlapping_comp_seasons": [f"{c}:{s}" for c, s in overlap_cs]},
                        }
                    ],
                    reason_code="reep_corroborated_tm_referee",
                    algorithm_version=REFEREE_ALGO_VERSION,
                    existing_assertions_map=existing_assertions,
                    redirect_map=redirect_map,
                )
                _merge_stats(store_stats, st)
                c_meta["members"].append(tm_key)
                entity_by_ref[tm_key] = linked_eid
                persisted_eid_by_ref[tm_key] = linked_eid
                persisted_refs_by_eid.setdefault(linked_eid, set()).add(tm_key)
                tm_linked += 1
            else:
                eid, st = reconcile_cluster(
                    store,
                    run_id,
                    EntityType.REFEREE,
                    [
                        SourceRefRecord(
                            key=tm_key,
                            entity_type=EntityType.REFEREE,
                            canonical_name=tm_name,
                            is_provisional=True,
                            confidence_tier="A",
                            link_method="source_anchor_provisional",
                            calibrated_probability=1.0,
                        )
                    ],
                    canonical_name=tm_name,
                    is_provisional=True,
                    reason_code="tm_referee_aggregate_provisional",
                    algorithm_version=REFEREE_ALGO_VERSION,
                    existing_assertions_map=existing_assertions,
                    redirect_map=redirect_map,
                )
                _merge_stats(store_stats, st)
                entity_by_ref[tm_key] = eid
                tm_standalone += 1
                # Name without match is candidate only (never auto-merged!)
                if tm_name:
                    nn = normalize_name(tm_name, kind="person")
                    if nn and nn in global_eids_by_norm_name:
                        cand_eid, cand_ref = global_eids_by_norm_name[nn][0]
                        name_only_candidates_queued += 1
                        if _queue_review_with_candidate(
                            store,
                            run_id=run_id,
                            left_key=tm_key,
                            right_key=cand_ref,
                            reason_code="referee_name_only_without_match",
                            stratum="lower_leagues",
                            raw_score=1.0,
                            details={
                                "tm_referee_name": tm_name,
                                "candidate_entity_id": cand_eid,
                            },
                        ):
                            review_items_created += 1
    finally:
        buf.flush()
        store._buffer = None

    invariants = verify_p4a_invariants(store) if verify_invariants else {}
    return RefereeResolutionResult(
        run_id=run_id,
        use_reep_evidence=use_reep_evidence,
        observations_total=len(ordered_obs),
        canonical_matches_with_referee=len(by_match),
        global_referees_seen=len(global_meta),
        global_clusters=len(global_components),
        multi_source_global_clusters=multi_source_global_clusters,
        match_scoped_attached=match_scoped_attached,
        match_scoped_standalone=match_scoped_standalone,
        tm_aggregates_seen=len(tm_by_id),
        tm_linked_via_reep_and_comp_season=tm_linked,
        tm_standalone_provisional=tm_standalone,
        accepted_edges=len(accepted_edges),
        review_items_created=review_items_created,
        homonym_pairs_kept_separate=homonym_pairs_kept_separate,
        name_only_candidates_queued=name_only_candidates_queued,
        veto_counts=dict(veto_counts),
        store_stats=store_stats,
        invariants=invariants,
        wall_seconds=round(time.monotonic() - t0, 3),
        entity_by_ref=entity_by_ref,
    )
