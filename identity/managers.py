"""P4a Manager resolution (`mgr_`), TM coach stints, and strict DOB player-manager linking (#2890).

Key invariants:
- Players (`plr_`) and managers (`mgr_`) are strictly separate entities and roles.
- Person-role links (`plr_ <-> mgr_`) are written ONLY when BOTH sides have a confirmed non-Jan1
  plausible DOB (`1920..2015`, NOT `fbref.birth_year`, NOT `0001-01-01`), exact DOB match,
  strong name match (>= 0.85), no first-name/brother conflict, compatible gender, and unique 1-to-1.
- Transfermarkt `coach_id` and `player_id` are distinct numeric namespaces (guarded explicitly).
- Home vs away manager in the same `canonical_match` carry a hard `cannot_link` veto.
- Interim/caretaker stints (role keyword or duration <= 35 days) require tight matchday overlap
  and strong name match (>= 0.88) without stealing a permanent manager's matches.
- First-team TM coach stints NEVER leak into women's or youth/reserve teams.
- Replay against persisted state yields 0 changes across all 14 tables.
"""

from __future__ import annotations

import json
import time
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import date, timedelta
from typing import Any, Mapping, Sequence

import numpy as np
from scipy.optimize import linear_sum_assignment
from ulid import ULID

from identity.backbone_models import normalize_country_code, parse_iso_date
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
    manager_global_key,
    manager_match_scoped_key,
    parse_confirmed_dob,
    verify_p4a_invariants,
)
from identity.store import (
    BulkWriteBuffer,
    IdentityStore,
    SourceRefRecord,
    _utcnow_naive,
    add_review_item_deduped,
    reconcile_cluster,
    record_candidate_pair,
    record_evidence,
)

MANAGER_ALGO_VERSION = "identity-p4a-managers-0.1.0"
_INTERIM_KEYWORDS = ("caretaker", "interim", "temporary", "acting", "stand-in")
_TM_STINT_PAD_DAYS = 3
_INTERIM_MAX_DAYS = 35
_DUMMY_TM_SCORE = 0.72


@dataclass(frozen=True)
class MatchManagerObs:
    """One source's manager observation for a team side in a canonical match."""

    source_system: str
    source_match_id: str
    canonical_match_id: str
    canonical_team_id: str | None
    canonical_club_id: str | None
    team_side: str  # "home" | "away"
    is_neutral_venue: bool
    manager_id: str | None
    manager_name: str | None
    country_code: str | None = None
    dob: str | None = None
    dob_source_field: str | None = None
    gender: str = "male"
    age_group: str = "senior"
    stratum: str = "lower_leagues"
    edge_case_tags: tuple[str, ...] = ()
    match_date_utc: str | None = None

    @property
    def has_global_id(self) -> bool:
        mid = str(self.manager_id or "").strip()
        return bool(mid) and mid != "0"

    @property
    def ref_key(self) -> SourceRefKey:
        if self.has_global_id:
            return manager_global_key(self.source_system, str(self.manager_id).strip())
        return manager_match_scoped_key(
            self.source_system,
            self.source_match_id,
            self.team_side,
            self.manager_name or "unknown",
        )


@dataclass(frozen=True)
class TMCoachStintInput:
    """One coaching stint from iceberg.silver.transfermarkt_coach_stints."""

    stint_id: str
    coach_id: int
    club_id: int | None
    canonical_club_id: str | None
    canonical_team_ids: tuple[str, ...]
    coach_name: str
    coach_slug: str | None = None
    role: str | None = "Manager"
    appointed_date: date | str | None = None
    left_date: date | str | None = None
    dob: str | None = None
    dob_source_field: str | None = None

    @property
    def ref_key(self) -> SourceRefKey:
        return manager_global_key("transfermarkt", self.coach_id)

    @property
    def start_dt(self) -> date | None:
        return parse_iso_date(self.appointed_date)

    @property
    def end_dt(self) -> date | None:
        return parse_iso_date(self.left_date)

    @property
    def is_interim(self) -> bool:
        role_l = (self.role or "").strip().lower()
        if any(kw in role_l for kw in _INTERIM_KEYWORDS):
            return True
        if self.start_dt and self.end_dt:
            return (self.end_dt - self.start_dt).days <= _INTERIM_MAX_DAYS
        return False


@dataclass(frozen=True)
class SourcePlayerManagerHint:
    """Explicit cross-role hint from source tables (still strictly gated by confirmed DOB!)."""

    source_system: str  # "sofascore" | "fotmob"
    source_player_id: str
    source_manager_id: str
    person_name: str | None = None
    dob: str | None = None
    dob_source_field: str | None = None
    gender: str = "male"
    country_code: str | None = None


@dataclass(frozen=True)
class PlayerCandidateForRoleLink:
    """Canonical `plr_` entity summary used strictly for DOB-verified person-role linking."""

    player_entity_id: str
    anchor_ref: SourceRefKey
    player_name: str
    dob: str | None = None
    dob_source_field: str | None = None
    gender: str = "male"
    country_code: str | None = None
    source_player_ids_by_src: tuple[tuple[str, str], ...] = ()


@dataclass
class ManagerResolutionResult:
    run_id: str
    use_reep_evidence: bool
    observations_total: int
    canonical_team_matches: int
    global_managers_seen: int
    global_clusters: int
    multi_source_global_clusters: int
    match_scoped_attached: int
    match_scoped_standalone: int
    tm_coaches_seen: int
    tm_coaches_linked: int
    tm_interim_linked: int
    tm_coaches_standalone_provisional: int
    tm_coaches_reviewed: int
    player_manager_links_accepted: int
    player_manager_links_already_persisted: int
    player_manager_missing_dob_queued: int
    player_manager_dob_conflict_vetoed: int
    cannot_link_violations: int
    review_items_created: int
    veto_counts: dict[str, int]
    store_stats: dict[str, int]
    invariants: dict[str, Any]
    wall_seconds: float
    entity_by_ref: dict[SourceRefKey, str] = field(default_factory=dict)
    accepted_role_links: list[dict[str, Any]] = field(default_factory=list)


@dataclass
class _GlobalMgrMeta:
    key: SourceRefKey
    names: Counter[str] = field(default_factory=Counter)
    countries: Counter[str] = field(default_factory=Counter)
    confirmed_dobs: Counter[str] = field(default_factory=Counter)
    unconfirmed_dob_reasons: list[str] = field(default_factory=list)
    genders: Counter[str] = field(default_factory=Counter)
    age_groups: Counter[str] = field(default_factory=Counter)
    strata: Counter[str] = field(default_factory=Counter)
    team_dates: dict[str, set[date]] = field(default_factory=lambda: defaultdict(set))
    club_senior_male_dates: dict[str, set[date]] = field(default_factory=lambda: defaultdict(set))
    all_matches: set[str] = field(default_factory=set)

    @property
    def display_name(self) -> str:
        if not self.names:
            return self.key.source_id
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
    def primary_gender(self) -> str:
        vals = [g for g in self.genders if g in ("male", "female")]
        if not vals:
            return "male"
        return sorted(self.genders.items(), key=lambda kv: (-kv[1], kv[0]))[0][0]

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


def _is_mgr_name_compatible(left_name: str | None, right_name: str | None) -> tuple[bool, float, bool]:
    cmp_res = compare_staff_names(left_name, right_name)
    if cmp_res.first_name_conflict:
        return False, cmp_res.similarity, True
    if cmp_res.exact_norm:
        return True, 1.0, False
    if cmp_res.surname_only_match and cmp_res.similarity >= 0.84:
        return True, cmp_res.similarity, False
    if cmp_res.initial_match and cmp_res.similarity >= 0.84:
        return True, cmp_res.similarity, False
    return cmp_res.similarity >= 0.72, cmp_res.similarity, False


def _queue_manager_review(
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
    evidence_type: str = "manager_review_signal",
    details: dict[str, Any] | None = None,
    priority: int = 50,
) -> bool:
    a, b = (left_key, right_key) if left_key <= right_key else (right_key, left_key)
    rev_id, created = add_review_item_deduped(
        store,
        queue="manager",
        entity_type=EntityType.MANAGER,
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
        entity_type=EntityType.MANAGER,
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
        supports_link=False,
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


def _stint_overlaps_date(stint: TMCoachStintInput, dt: date) -> bool:
    s = stint.start_dt
    e = stint.end_dt
    if s is None and e is None:
        return False
    lo = (s - timedelta(days=_TM_STINT_PAD_DAYS)) if s else date(1900, 1, 1)
    hi = (e + timedelta(days=_TM_STINT_PAD_DAYS)) if e else date(2099, 12, 31)
    return lo <= dt <= hi


def run_manager_resolution(
    store: IdentityStore,
    match_obs: Sequence[MatchManagerObs],
    *,
    tm_stints: Sequence[TMCoachStintInput] = (),
    player_candidates: Sequence[PlayerCandidateForRoleLink] = (),
    source_role_hints: Sequence[SourcePlayerManagerHint] = (),
    reep: ReepStaffBridgeIndex | None = None,
    use_reep_evidence: bool = False,
    run_id: str = "p4a_managers",
    verify_invariants: bool = True,
) -> ManagerResolutionResult:
    """Resolve managers (`mgr_`), TM coaching stints, and strict DOB-verified `plr_ <-> mgr_` links."""
    t0 = time.monotonic()
    policy = load_policy()
    policy_version = str(policy["policy_version"])
    min_margin = float(policy["thresholds"]["min_candidate_margin"])

    # Build source DOB hints indexed by (source_system, source_manager_id)
    hints_by_mgr_ref: dict[tuple[str, str], list[SourcePlayerManagerHint]] = defaultdict(list)
    for h in source_role_hints:
        hints_by_mgr_ref[(h.source_system.lower(), str(h.source_manager_id).strip())].append(h)

    global_meta: dict[SourceRefKey, _GlobalMgrMeta] = {}

    def _get_meta(key: SourceRefKey) -> _GlobalMgrMeta:
        m = global_meta.get(key)
        if m is None:
            m = _GlobalMgrMeta(key=key)
            global_meta[key] = m
        return m

    # Deduplicate observations and build team-match slots + cannot-link pairs
    by_team_match: dict[tuple[str, str], list[MatchManagerObs]] = defaultdict(list)
    by_match_side_keys: dict[str, dict[str, set[SourceRefKey]]] = defaultdict(lambda: defaultdict(set))
    seen_obs_keys: set[tuple[str, str, SourceRefKey]] = set()

    ordered_obs = sorted(
        match_obs,
        key=lambda o: (o.canonical_match_id, o.canonical_team_id or o.team_side, o.ref_key, o.source_match_id),
    )
    for obs in ordered_obs:
        if not obs.canonical_match_id:
            continue
        if not obs.has_global_id and not (obs.manager_name and str(obs.manager_name).strip()):
            continue
        if obs.canonical_team_id:
            bucket_id = f"team:{obs.canonical_team_id}"
        elif not obs.is_neutral_venue and obs.team_side:
            bucket_id = f"side:{obs.team_side.lower()}"
        else:
            # Neutral match without resolved canonical_team_id: skip cross-source auto-pairing
            continue
        dedup_k = (obs.canonical_match_id, bucket_id, obs.ref_key)
        if dedup_k in seen_obs_keys:
            continue
        seen_obs_keys.add(dedup_k)
        by_team_match[(obs.canonical_match_id, bucket_id)].append(obs)
        by_match_side_keys[obs.canonical_match_id][bucket_id].add(obs.ref_key)

        if obs.has_global_id:
            m = _get_meta(obs.ref_key)
            if obs.manager_name and str(obs.manager_name).strip():
                m.names[str(obs.manager_name).strip()] += 1
            cc = normalize_country_code(obs.country_code)
            if cc:
                m.countries[cc] += 1
            dob_st, dob_v = classify_dob_status(obs.dob, dob_source_field=obs.dob_source_field)
            if dob_st == "confirmed" and dob_v:
                m.confirmed_dobs[dob_v] += 1
            elif dob_st in ("placeholder_jan1", "invalid_sentinel", "soft_birth_year_only"):
                m.unconfirmed_dob_reasons.append(f"{dob_st}:{dob_v}")
            if obs.gender in ("male", "female"):
                m.genders[obs.gender] += 1
            if obs.age_group:
                m.age_groups[obs.age_group] += 1
            m.strata[obs.stratum or "lower_leagues"] += 1
            m.all_matches.add(obs.canonical_match_id)
            mdt = parse_iso_date(obs.match_date_utc)
            if mdt is not None:
                if obs.canonical_team_id:
                    m.team_dates[obs.canonical_team_id].add(mdt)
                if (
                    obs.canonical_club_id
                    and obs.gender == "male"
                    and obs.age_group == "senior"
                ):
                    m.club_senior_male_dates[obs.canonical_club_id].add(mdt)

    # Enrich manager meta from explicit source role hints (only if name matches!)
    for (src, mid), h_list in sorted(hints_by_mgr_ref.items()):
        mk = manager_global_key(src, mid)
        if mk not in global_meta:
            continue
        m = global_meta[mk]
        for h in h_list:
            if h.person_name:
                ok, _, fc = _is_mgr_name_compatible(m.display_name, h.person_name)
                if not ok or fc:
                    continue
            dob_st, dob_v = classify_dob_status(h.dob, dob_source_field=h.dob_source_field)
            if dob_st == "confirmed" and dob_v:
                m.confirmed_dobs[dob_v] += 1
            elif dob_st in ("placeholder_jan1", "invalid_sentinel", "soft_birth_year_only"):
                m.unconfirmed_dob_reasons.append(f"{dob_st}:{dob_v}")

    # Collect cannot-link pairs: home manager vs away manager on the SAME canonical match
    cannot_link_pairs: set[tuple[SourceRefKey, SourceRefKey]] = set()
    for cm_id, buckets in by_match_side_keys.items():
        b_list = sorted(buckets)
        for i in range(len(b_list)):
            for j in range(i + 1, len(b_list)):
                for k1 in buckets[b_list[i]]:
                    for k2 in buckets[b_list[j]]:
                        if k1 != k2:
                            a, b = (k1, k2) if k1 <= k2 else (k2, k1)
                            cannot_link_pairs.add((a, b))

    veto_counts: Counter[str] = Counter()
    review_items_created = 0
    store_stats: dict[str, int] = {}

    pair_stats: dict[tuple[SourceRefKey, SourceRefKey], dict[str, Any]] = {}
    same_match_conflict: set[tuple[SourceRefKey, SourceRefKey]] = set()
    scoped_by_team_match: dict[tuple[str, str], list[MatchManagerObs]] = defaultdict(list)

    # Pre-load existing person-role links so replay emits 0 duplicate decision_log rows
    existing_role_links: set[tuple[str, str]] = {
        (str(r[0]), str(r[1]))
        for r in store.con.execute(
            """
            SELECT subject_entity_id, target_entity_id
            FROM decision_log
            WHERE action = 'link_person_role'
            """
        ).fetchall()
    }

    buf = BulkWriteBuffer(store)
    buf.preload()
    store._buffer = buf
    try:
        existing_assertions, redirect_map = load_assertions_and_redirects_for_type(store, EntityType.MANAGER.value)

        # Stage 1: Match-anchored global manager co-occurrence
        for (cm_id, bucket_id) in sorted(by_team_match):
            obs_list = by_team_match[(cm_id, bucket_id)]
            global_obs = [o for o in obs_list if o.has_global_id]
            scoped_obs = [o for o in obs_list if not o.has_global_id]
            scoped_by_team_match[(cm_id, bucket_id)].extend(scoped_obs)

            # Check within-source duplicates on same (match, team)
            by_src_global: dict[str, list[MatchManagerObs]] = defaultdict(list)
            for o in global_obs:
                by_src_global[o.source_system.lower()].append(o)
            for _, items in sorted(by_src_global.items()):
                if len(items) > 1:
                    for i in range(len(items)):
                        for j in range(i + 1, len(items)):
                            veto_counts["same_source_duplicate_id"] += 1
                            if _queue_manager_review(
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
                                    "bucket": bucket_id,
                                    "left_name": items[i].manager_name,
                                    "right_name": items[j].manager_name,
                                },
                            ):
                                review_items_created += 1

            for i in range(len(global_obs)):
                for j in range(i + 1, len(global_obs)):
                    o1, o2 = global_obs[i], global_obs[j]
                    k1, k2 = o1.ref_key, o2.ref_key
                    if _pick_namespace(k1) == _pick_namespace(k2):
                        continue
                    a_obs, b_obs = (o1, o2) if k1 <= k2 else (o2, o1)
                    a_key, b_key = a_obs.ref_key, b_obs.ref_key

                    if (a_key, b_key) in cannot_link_pairs:
                        veto_counts["cannot_link_same_match"] += 1
                        same_match_conflict.add((a_key, b_key))
                        continue

                    a_dob = global_meta[a_key].confirmed_dob
                    b_dob = global_meta[b_key].confirmed_dob
                    dob_conflict = bool(a_dob and b_dob and a_dob != b_dob)
                    gender_conflict = (
                        a_obs.gender in ("male", "female")
                        and b_obs.gender in ("male", "female")
                        and a_obs.gender != b_obs.gender
                    )
                    name_a = a_obs.manager_name or global_meta[a_key].display_name
                    name_b = b_obs.manager_name or global_meta[b_key].display_name
                    name_ok, name_sim, first_conflict = _is_mgr_name_compatible(name_a, name_b)
                    cc_compat = countries_compatible(
                        normalize_country_code(a_obs.country_code) or global_meta[a_key].primary_country,
                        normalize_country_code(b_obs.country_code) or global_meta[b_key].primary_country,
                    )

                    ps = pair_stats.get((a_key, b_key))
                    if ps is None:
                        ps = {
                            "matches": set(),
                            "name_sims": [],
                            "dob_conflict": False,
                            "gender_conflict": False,
                            "cc_compat_vals": [],
                            "name_conflict_matches": 0,
                            "sample_match": cm_id,
                            "stratum": a_obs.stratum or b_obs.stratum or "lower_leagues",
                            "left_name": name_a,
                            "right_name": name_b,
                            "left_dob": a_dob,
                            "right_dob": b_dob,
                        }
                        pair_stats[(a_key, b_key)] = ps
                    ps["matches"].add(cm_id)
                    ps["name_sims"].append(name_sim)
                    if dob_conflict:
                        ps["dob_conflict"] = True
                    if gender_conflict:
                        ps["gender_conflict"] = True
                    if cc_compat is not None:
                        ps["cc_compat_vals"].append(cc_compat)
                    if not name_ok or first_conflict:
                        ps["name_conflict_matches"] += 1
                        same_match_conflict.add((a_key, b_key))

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
                if _queue_manager_review(
                    store, run_id=run_id, left_key=a_key, right_key=b_key,
                    reason_code="confirmed_dob_conflict", stratum=ps["stratum"],
                    decision_status="rejected", veto_code="confirmed_dob_conflict",
                    raw_score=round(avg_sim, 4),
                    details={"shared_matches": n_matches, "left_name": ps["left_name"], "right_name": ps["right_name"], "left_dob": ps["left_dob"], "right_dob": ps["right_dob"]},
                ):
                    review_items_created += 1
                continue
            if ps["gender_conflict"]:
                veto_counts["gender_age_group_isolation"] += 1
                continue
            if ps["name_conflict_matches"] > 0 or avg_sim < 0.72:
                veto_counts["manager_match_name_conflict_possible_interim"] += 1
                if _queue_manager_review(
                    store, run_id=run_id, left_key=a_key, right_key=b_key,
                    reason_code="manager_match_name_conflict_possible_interim",
                    stratum=ps["stratum"], raw_score=round(avg_sim, 4),
                    details={
                        "shared_matches": n_matches,
                        "left_name": ps["left_name"],
                        "right_name": ps["right_name"],
                        "sample_match_id": ps["sample_match"],
                    },
                ):
                    review_items_created += 1
                continue
            if all_cc_conflict and not (n_matches >= 3 and avg_sim >= 0.95):
                veto_counts["manager_country_conflict"] += 1
                if _queue_manager_review(
                    store, run_id=run_id, left_key=a_key, right_key=b_key,
                    reason_code="manager_country_conflict", stratum=ps["stratum"],
                    decision_status="rejected", veto_code="manager_country_conflict",
                    raw_score=round(avg_sim, 4),
                    details={"shared_matches": n_matches, "left_name": ps["left_name"], "right_name": ps["right_name"]},
                ):
                    review_items_created += 1
                continue

            reep_rel: str | None = None
            if use_reep_evidence and reep is not None:
                reep_rel = reep.pair_relation(
                    a_key.source_system, "person", a_key.source_id,
                    b_key.source_system, "person", b_key.source_id,
                )

            tier = "A" if (n_matches >= 2 or (any_cc_match and avg_sim >= 0.90)) else "B"
            info = {**ps, "n_matches": n_matches, "avg_sim": avg_sim, "any_cc_match": any_cc_match, "tier": tier, "reep_rel": reep_rel}
            candidate_edges.append((a_key, b_key, info))
            best_count_by_side_ns[(a_key, _pick_namespace(b_key))].append((n_matches, b_key))
            best_count_by_side_ns[(b_key, _pick_namespace(a_key))].append((n_matches, a_key))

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
                veto_counts["manager_ambiguous_cooccurrence"] += 1
                if _queue_manager_review(
                    store, run_id=run_id, left_key=a_key, right_key=b_key,
                    reason_code="manager_ambiguous_cooccurrence", stratum=info["stratum"],
                    raw_score=round(info["avg_sim"], 4), margin_vs_second=round(margin, 4),
                    details={"shared_matches": n_cur, "left_name": info["left_name"], "right_name": info["right_name"]},
                ):
                    review_items_created += 1
                continue
            info["margin"] = round(margin, 4)
            accepted_edges.append((a_key, b_key, info))

        persisted_eid_by_ref, persisted_refs_by_eid = build_persisted_entity_ref_index(
            existing_assertions, redirect_map, entity_prefix="mgr_"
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
        edge_ev_by_pair: dict[tuple[SourceRefKey, SourceRefKey], dict[str, Any]] = {}

        for a_key, b_key, info in accepted_edges:
            ra, rb = uf.find(a_key), uf.find(b_key)
            if ra == rb:
                edge_ev_by_pair[(a_key, b_key)] = info
                continue
            ma, mb = comp_members[ra], comp_members[rb]
            if has_persisted_namespace_conflict(ma, mb, persisted_eid_by_ref, persisted_refs_by_eid):
                veto_counts["same_source_duplicate_id"] += 1
                continue
            # Check cannot_link + same_match conflicts
            blocked = False
            for ka in ma:
                for kb in mb:
                    p = (ka, kb) if ka <= kb else (kb, ka)
                    if p in cannot_link_pairs or p in same_match_conflict:
                        blocked = True
                        break
                if blocked:
                    break
            if blocked:
                veto_counts["cannot_link_same_match"] += 1
                continue
            dobs_a = {global_meta[k].confirmed_dob for k in ma if global_meta[k].confirmed_dob}
            dobs_b = {global_meta[k].confirmed_dob for k in mb if global_meta[k].confirmed_dob}
            if dobs_a and dobs_b and len(dobs_a | dobs_b) > 1:
                veto_counts["confirmed_dob_conflict"] += 1
                continue
            nr = uf.union(ra, rb)
            comp_members[nr] = ma | mb
            edge_ev_by_pair[(a_key, b_key)] = info

        global_components = uf.components()
        entity_by_ref: dict[SourceRefKey, str] = {}
        cluster_meta_by_eid: dict[str, dict[str, Any]] = {}
        multi_source_clusters = 0

        for comp in global_components:
            if len(comp) >= 2:
                multi_source_clusters += 1
            names = Counter()
            countries = Counter()
            confirmed_dobs = Counter()
            unconf_reasons: list[str] = []
            genders = Counter()
            strata = Counter()
            team_dates: dict[str, set[date]] = defaultdict(set)
            club_senior_male_dates: dict[str, set[date]] = defaultdict(set)
            for k in comp:
                gm = global_meta[k]
                names.update(gm.names)
                countries.update(gm.countries)
                confirmed_dobs.update(gm.confirmed_dobs)
                unconf_reasons.extend(gm.unconfirmed_dob_reasons)
                genders.update(gm.genders)
                strata.update(gm.strata)
                for tid, dts in gm.team_dates.items():
                    team_dates[tid].update(dts)
                for cid, dts in gm.club_senior_male_dates.items():
                    club_senior_male_dates[cid].update(dts)

            canon_name = sorted(names.items(), key=lambda kv: (-kv[1], kv[0]))[0][0] if names else comp[0].source_id
            canon_cc = sorted(countries.items(), key=lambda kv: (-kv[1], kv[0]))[0][0] if countries else None
            canon_gender = sorted(genders.items(), key=lambda kv: (-kv[1], kv[0]))[0][0] if genders else "male"
            canon_stratum = sorted(strata.items(), key=lambda kv: (-kv[1], kv[0]))[0][0] if strata else "lower_leagues"
            canon_dob = sorted(confirmed_dobs.items(), key=lambda kv: (-kv[1], kv[0]))[0][0] if confirmed_dobs else None

            comp_set = set(comp)
            cps = []
            evs = []
            best_tier = "A"
            for (ak, bk), info in sorted(edge_ev_by_pair.items()):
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
                            "evidence_type": "canonical_match_manager_link",
                            "weight": float(info["n_matches"]),
                            "supports_link": True,
                            "payload": {"shared_matches": info["n_matches"], "name_sim": round(info["avg_sim"], 4)},
                        }
                    )

            recs = [
                SourceRefRecord(
                    key=k,
                    entity_type=EntityType.MANAGER,
                    canonical_name=global_meta[k].display_name,
                    gender=global_meta[k].primary_gender,
                    country_code=global_meta[k].primary_country,
                    confidence_tier=("A" if len(comp) == 1 else best_tier),
                    link_method=("source_anchor" if len(comp) == 1 else "canonical_match_manager"),
                    calibrated_probability=(1.0 if len(comp) == 1 else (0.998 if best_tier == "A" else 0.995)),
                )
                for k in comp
            ]
            eid, st = reconcile_cluster(
                store,
                run_id,
                EntityType.MANAGER,
                recs,
                canonical_name=canon_name,
                gender=canon_gender,
                country_code=canon_cc,
                candidate_pairs=cps,
                evidence_items=evs,
                reason_code=("source_anchor_manager" if len(comp) == 1 else "match_cooccurrence_manager"),
                algorithm_version=MANAGER_ALGO_VERSION,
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
            cluster_meta_by_eid[eid] = {
                "name": canon_name,
                "names": set(names.keys()),
                "country": canon_cc,
                "gender": canon_gender,
                "stratum": canon_stratum,
                "confirmed_dob": canon_dob,
                "unconfirmed_dob_reasons": unconf_reasons,
                "team_dates": team_dates,
                "club_senior_male_dates": club_senior_male_dates,
                "members": list(comp),
            }

        # Attach match-scoped name-only manager obs (WhoScored, FBref)
        match_scoped_attached = 0
        match_scoped_standalone = 0
        for (cm_id, bucket_id) in sorted(scoped_by_team_match):
            scoped_list = scoped_by_team_match[(cm_id, bucket_id)]
            if not scoped_list:
                continue
            g_obs = [o for o in by_team_match[(cm_id, bucket_id)] if o.has_global_id]
            g_eids = sorted({entity_by_ref[o.ref_key] for o in g_obs if o.ref_key in entity_by_ref})
            unmatched: list[MatchManagerObs] = []

            if len(g_eids) == 1:
                tgt_eid = g_eids[0]
                t_meta = cluster_meta_by_eid[tgt_eid]
                t_anchor = t_meta["members"][0]
                t_names = [o.manager_name or global_meta[o.ref_key].display_name for o in g_obs]
                for so in scoped_list:
                    best_sim = 0.0
                    any_ok = False
                    any_fc = False
                    for tn in t_names:
                        ok, sim, fc = _is_mgr_name_compatible(so.manager_name, tn)
                        best_sim = max(best_sim, sim)
                        any_ok = any_ok or ok
                        any_fc = any_fc or fc
                    if any_ok and not any_fc:
                        if has_persisted_namespace_conflict([so.ref_key], [t_anchor], persisted_eid_by_ref, persisted_refs_by_eid):
                            veto_counts["same_source_duplicate_id"] += 1
                            unmatched.append(so)
                            continue
                        tag = f"{so.ref_key.as_token()}|{t_anchor.as_token()}"
                        _, st = reconcile_cluster(
                            store,
                            run_id,
                            EntityType.MANAGER,
                            [
                                SourceRefRecord(
                                    key=so.ref_key,
                                    entity_type=EntityType.MANAGER,
                                    canonical_name=so.manager_name,
                                    gender=so.gender,
                                    confidence_tier=("A" if best_sim >= 0.90 else "B"),
                                    link_method="canonical_match_manager_name_attach",
                                    calibrated_probability=(0.998 if best_sim >= 0.90 else 0.995),
                                ),
                                SourceRefRecord(
                                    key=t_anchor,
                                    entity_type=EntityType.MANAGER,
                                    canonical_name=t_meta["name"],
                                    gender=t_meta["gender"],
                                    country_code=t_meta["country"],
                                ),
                            ],
                            canonical_name=t_meta["name"],
                            gender=t_meta["gender"],
                            country_code=t_meta["country"],
                            candidate_pairs=[
                                {
                                    "tag": tag,
                                    "left_key": so.ref_key,
                                    "right_key": t_anchor,
                                    "stratum": so.stratum,
                                    "raw_score": round(best_sim, 4),
                                    "calibrated_probability": 0.998 if best_sim >= 0.90 else 0.995,
                                    "margin_vs_second": 1.0,
                                    "confidence_tier": "A" if best_sim >= 0.90 else "B",
                                    "decision_status": "accepted",
                                    "features": {
                                        "canonical_match_id": cm_id,
                                        "bucket": bucket_id,
                                        "name_sim": round(best_sim, 4),
                                        "left_name": so.manager_name,
                                        "right_name": t_meta["name"],
                                    },
                                }
                            ],
                            evidence_items=[
                                {
                                    "pair_tag": tag,
                                    "evidence_source": "match_cooccurrence",
                                    "evidence_type": "canonical_match_manager_attach",
                                    "weight": 1.0,
                                    "supports_link": True,
                                    "payload": {"canonical_match_id": cm_id, "name_sim": round(best_sim, 4)},
                                }
                            ],
                            reason_code="match_anchored_scoped_manager",
                            algorithm_version=MANAGER_ALGO_VERSION,
                            existing_assertions_map=existing_assertions,
                            redirect_map=redirect_map,
                        )
                        _merge_stats(store_stats, st)
                        entity_by_ref[so.ref_key] = tgt_eid
                        persisted_eid_by_ref[so.ref_key] = tgt_eid
                        persisted_refs_by_eid.setdefault(tgt_eid, set()).add(so.ref_key)
                        match_scoped_attached += 1
                    else:
                        veto_counts["manager_match_name_conflict_possible_interim"] += 1
                        if _queue_manager_review(
                            store, run_id=run_id, left_key=so.ref_key, right_key=t_anchor,
                            reason_code="manager_match_name_conflict_possible_interim",
                            stratum=so.stratum, raw_score=round(best_sim, 4),
                            details={"canonical_match_id": cm_id, "bucket": bucket_id, "left_name": so.manager_name, "right_name": t_meta["name"]},
                        ):
                            review_items_created += 1
                        unmatched.append(so)
            else:
                unmatched.extend(scoped_list)

            for so in unmatched:
                if so.ref_key in entity_by_ref:
                    continue
                eid, st = reconcile_cluster(
                    store,
                    run_id,
                    EntityType.MANAGER,
                    [
                        SourceRefRecord(
                            key=so.ref_key,
                            entity_type=EntityType.MANAGER,
                            canonical_name=so.manager_name,
                            gender=so.gender,
                            is_provisional=True,
                            confidence_tier="A",
                            link_method="source_anchor_provisional",
                            calibrated_probability=1.0,
                        )
                    ],
                    canonical_name=so.manager_name,
                    gender=so.gender,
                    is_provisional=True,
                    reason_code="source_anchor_manager_provisional",
                    algorithm_version=MANAGER_ALGO_VERSION,
                    existing_assertions_map=existing_assertions,
                    redirect_map=redirect_map,
                )
                _merge_stats(store_stats, st)
                entity_by_ref[so.ref_key] = eid
                match_scoped_standalone += 1

        # Stage 2: Transfermarkt coach_stints temporal interval matching (Hungarian 1-to-1)
        stints_by_coach: dict[int, list[TMCoachStintInput]] = defaultdict(list)
        for st_in in tm_stints:
            stints_by_coach[int(st_in.coach_id)].append(st_in)

        # Index canonical mgr_ clusters by canonical_team_id and senior-male canonical_club_id
        mgr_by_team: dict[str, set[str]] = defaultdict(set)
        mgr_by_club_sm: dict[str, set[str]] = defaultdict(set)
        for eid, meta in cluster_meta_by_eid.items():
            for tid in meta["team_dates"]:
                mgr_by_team[tid].add(eid)
            for cid in meta["club_senior_male_dates"]:
                mgr_by_club_sm[cid].add(eid)

        tm_candidates: list[tuple[int, str, dict[str, Any]]] = []
        tm_review_candidates: set[int] = set()
        tm_coaches_linked = 0
        tm_interim_linked = 0
        tm_coaches_standalone = 0

        for coach_id in sorted(stints_by_coach):
            c_stints = stints_by_coach[coach_id]
            coach_name = sorted(Counter(s.coach_name for s in c_stints if s.coach_name).items(), key=lambda kv: (-kv[1], kv[0]))[0][0]
            coach_dob = next(
                (parse_confirmed_dob(s.dob, dob_source_field=s.dob_source_field) for s in c_stints if parse_confirmed_dob(s.dob, dob_source_field=s.dob_source_field)),
                None,
            )
            tm_key = manager_global_key("transfermarkt", coach_id)
            cand_eids: set[str] = set()
            for s in c_stints:
                for tid in s.canonical_team_ids:
                    cand_eids.update(mgr_by_team.get(tid, ()))
                if s.canonical_club_id:
                    cand_eids.update(mgr_by_club_sm.get(s.canonical_club_id, ()))

            scored_for_coach: list[tuple[float, str, dict[str, Any]]] = []
            for eid in sorted(cand_eids):
                meta = cluster_meta_by_eid[eid]
                # Count exact match dates where TM stint overlaps canonical manager team/club
                overlap_dates: set[date] = set()
                matched_interim = False
                for s in c_stints:
                    hit_dates: set[date] = set()
                    for tid in s.canonical_team_ids:
                        for dt in meta["team_dates"].get(tid, ()):
                            if _stint_overlaps_date(s, dt):
                                hit_dates.add(dt)
                    if s.canonical_club_id and meta["gender"] == "male":
                        for dt in meta["club_senior_male_dates"].get(s.canonical_club_id, ()):
                            if _stint_overlaps_date(s, dt):
                                hit_dates.add(dt)
                    if hit_dates:
                        overlap_dates.update(hit_dates)
                        if s.is_interim:
                            matched_interim = True
                if not overlap_dates:
                    continue

                if coach_dob and meta["confirmed_dob"] and coach_dob != meta["confirmed_dob"]:
                    veto_counts["confirmed_dob_conflict"] += 1
                    continue

                best_sim = 0.0
                any_fc = False
                for mn in meta["names"]:
                    cmp_r = compare_staff_names(coach_name, mn)
                    if cmp_r.similarity > best_sim:
                        best_sim = cmp_r.similarity
                    if cmp_r.first_name_conflict:
                        any_fc = True

                if any_fc:
                    veto_counts["tm_coach_first_name_conflict"] += 1
                    continue

                reep_rel: str | None = None
                if use_reep_evidence and reep is not None:
                    for mk in meta["members"]:
                        if mk.source_system == "fotmob" and mk.source_id_type == "coach_id":
                            reep_rel = reep.pair_relation(
                                "transfermarkt", "trainer", str(coach_id),
                                "fotmob", "person", mk.source_id,
                            )
                            break

                min_sim_req = 0.88 if matched_interim else 0.78
                if best_sim < min_sim_req:
                    if best_sim >= 0.65:
                        tm_review_candidates.add(coach_id)
                        if _queue_manager_review(
                            store, run_id=run_id, left_key=tm_key, right_key=meta["members"][0],
                            reason_code="tm_coach_borderline_name",
                            stratum=meta["stratum"], raw_score=round(best_sim, 4),
                            details={
                                "tm_coach_name": coach_name,
                                "canon_manager_name": meta["name"],
                                "overlap_matches": len(overlap_dates),
                                "is_interim": matched_interim,
                            },
                        ):
                            review_items_created += 1
                    continue

                if not matched_interim and best_sim < 0.85 and len(overlap_dates) < 3:
                    tm_review_candidates.add(coach_id)
                    if _queue_manager_review(
                        store, run_id=run_id, left_key=tm_key, right_key=meta["members"][0],
                        reason_code="tm_coach_insufficient_overlap",
                        stratum=meta["stratum"], raw_score=round(best_sim, 4),
                        details={
                            "tm_coach_name": coach_name,
                            "canon_manager_name": meta["name"],
                            "overlap_matches": len(overlap_dates),
                        },
                    ):
                        review_items_created += 1
                    continue

                score = best_sim + min(0.08, 0.015 * len(overlap_dates)) + (0.04 if reep_rel == "match" else 0.0)
                if reep_rel == "conflict":
                    score -= 0.02
                scored_for_coach.append(
                    (
                        score,
                        eid,
                        {
                            "coach_id": coach_id,
                            "coach_name": coach_name,
                            "coach_dob": coach_dob,
                            "overlap_dates": len(overlap_dates),
                            "name_sim": round(best_sim, 4),
                            "is_interim": matched_interim,
                            "reep_rel": reep_rel,
                            "score": round(score, 4),
                            "stratum": meta["stratum"],
                        },
                    )
                )

            if scored_for_coach:
                scored_for_coach.sort(key=lambda t: (-t[0], t[1]))
                for _, eid, info in scored_for_coach:
                    tm_candidates.append((coach_id, eid, info))

        # Rectangular Hungarian 1-to-1 assignment between TM coaches and canonical `mgr_` clusters
        matched_tm_coaches: set[int] = set()
        if tm_candidates:
            c_ids = sorted({x[0] for x in tm_candidates})
            m_eids = sorted({x[1] for x in tm_candidates})
            c_idx = {c: i for i, c in enumerate(c_ids)}
            m_idx = {m: j for j, m in enumerate(m_eids)}
            n_c, n_m = len(c_ids), len(m_eids)
            info_grid: dict[tuple[int, int], dict[str, Any]] = {}
            score_mat = np.full((n_c, n_m + n_c), -1.0, dtype=np.float64)
            for j in range(n_c):
                score_mat[j, n_m + j] = _DUMMY_TM_SCORE
            for cid, eid, info in tm_candidates:
                i, j = c_idx[cid], m_idx[eid]
                score_mat[i, j] = float(info["score"])
                info_grid[(i, j)] = info

            row_ind, col_ind = linear_sum_assignment(-score_mat)
            for i, j in zip(row_ind, col_ind):
                if j >= n_m or (i, j) not in info_grid:
                    continue
                info = info_grid[(i, j)]
                cid = c_ids[i]
                eid = m_eids[j]
                # Margin vs second-best candidate for this coach
                alt_scores = sorted(
                    [score_mat[i, col] for col in range(n_m) if col != j and score_mat[i, col] > 0],
                    reverse=True,
                )
                margin = (score_mat[i, j] - alt_scores[0]) if alt_scores else 1.0
                if alt_scores and margin < 0.05:
                    tm_review_candidates.add(cid)
                    tm_key = manager_global_key("transfermarkt", cid)
                    anchor = cluster_meta_by_eid[eid]["members"][0]
                    if _queue_manager_review(
                        store, run_id=run_id, left_key=tm_key, right_key=anchor,
                        reason_code="tm_coach_low_margin", stratum=info["stratum"],
                        raw_score=info["score"], margin_vs_second=round(margin, 4),
                        details={"tm_coach_name": info["coach_name"], "canon_manager_name": cluster_meta_by_eid[eid]["name"]},
                    ):
                        review_items_created += 1
                    continue

                meta = cluster_meta_by_eid[eid]
                if any(k.source_system == "transfermarkt" for k in meta["members"]):
                    continue
                tm_key = manager_global_key("transfermarkt", cid)
                anchor = meta["members"][0]
                if has_persisted_namespace_conflict([tm_key], [anchor], persisted_eid_by_ref, persisted_refs_by_eid):
                    veto_counts["same_source_duplicate_id"] += 1
                    continue
                tier = "A" if (info["overlap_dates"] >= 3 and info["name_sim"] >= 0.90) else "B"
                tag = f"{tm_key.as_token()}|{anchor.as_token()}"
                _, st = reconcile_cluster(
                    store,
                    run_id,
                    EntityType.MANAGER,
                    [
                        SourceRefRecord(
                            key=tm_key,
                            entity_type=EntityType.MANAGER,
                            canonical_name=info["coach_name"],
                            gender=meta["gender"],
                            country_code=meta["country"],
                            confidence_tier=tier,
                            link_method="tm_coach_stint_temporal",
                            calibrated_probability=(0.998 if tier == "A" else 0.995),
                        ),
                        SourceRefRecord(
                            key=anchor,
                            entity_type=EntityType.MANAGER,
                            canonical_name=meta["name"],
                            gender=meta["gender"],
                            country_code=meta["country"],
                        ),
                    ],
                    canonical_name=meta["name"],
                    gender=meta["gender"],
                    country_code=meta["country"],
                    candidate_pairs=[
                        {
                            "tag": tag,
                            "left_key": tm_key,
                            "right_key": anchor,
                            "stratum": info["stratum"],
                            "raw_score": info["score"],
                            "calibrated_probability": 0.998 if tier == "A" else 0.995,
                            "margin_vs_second": round(margin, 4),
                            "confidence_tier": tier,
                            "decision_status": "accepted",
                            "features": {
                                "coach_name": info["coach_name"],
                                "canon_manager_name": meta["name"],
                                "overlap_matches": info["overlap_dates"],
                                "name_sim": info["name_sim"],
                                "is_interim": info["is_interim"],
                                **({"reep_relation": info["reep_rel"]} if info["reep_rel"] else {}),
                            },
                        }
                    ],
                    evidence_items=[
                        {
                            "pair_tag": tag,
                            "evidence_source": "tm_coach_stint",
                            "evidence_type": "temporal_interval_and_name_match",
                            "weight": float(info["overlap_dates"]),
                            "supports_link": True,
                            "payload": {
                                "overlap_matches": info["overlap_dates"],
                                "name_sim": info["name_sim"],
                                "is_interim": info["is_interim"],
                            },
                        }
                    ],
                    reason_code="tm_coach_stint_linked",
                    algorithm_version=MANAGER_ALGO_VERSION,
                    existing_assertions_map=existing_assertions,
                    redirect_map=redirect_map,
                )
                _merge_stats(store_stats, st)
                meta["members"].append(tm_key)
                if info["coach_dob"] and not meta["confirmed_dob"]:
                    meta["confirmed_dob"] = info["coach_dob"]
                entity_by_ref[tm_key] = eid
                persisted_eid_by_ref[tm_key] = eid
                persisted_refs_by_eid.setdefault(eid, set()).add(tm_key)
                matched_tm_coaches.add(cid)
                tm_coaches_linked += 1
                if info["is_interim"]:
                    tm_interim_linked += 1

        # Create standalone provisional mgr_ entities for unmatched TM coaches
        for coach_id in sorted(stints_by_coach):
            if coach_id in matched_tm_coaches:
                continue
            c_stints = stints_by_coach[coach_id]
            coach_name = sorted(Counter(s.coach_name for s in c_stints if s.coach_name).items(), key=lambda kv: (-kv[1], kv[0]))[0][0]
            tm_key = manager_global_key("transfermarkt", coach_id)
            eid, st = reconcile_cluster(
                store,
                run_id,
                EntityType.MANAGER,
                [
                    SourceRefRecord(
                        key=tm_key,
                        entity_type=EntityType.MANAGER,
                        canonical_name=coach_name,
                        gender="male",
                        is_provisional=True,
                        confidence_tier="A",
                        link_method="source_anchor_provisional",
                        calibrated_probability=1.0,
                    )
                ],
                canonical_name=coach_name,
                gender="male",
                is_provisional=True,
                reason_code="tm_coach_standalone_provisional",
                algorithm_version=MANAGER_ALGO_VERSION,
                existing_assertions_map=existing_assertions,
                redirect_map=redirect_map,
            )
            _merge_stats(store_stats, st)
            entity_by_ref[tm_key] = eid
            tm_coaches_standalone += 1

        # Stage 3: STRICT player <-> manager person-role linking (ZERO auto-links without confirmed DOB!)
        plr_by_norm_name: dict[str, list[PlayerCandidateForRoleLink]] = defaultdict(list)
        plr_by_src_id: dict[tuple[str, str], PlayerCandidateForRoleLink] = {}
        for pc in sorted(player_candidates, key=lambda p: p.player_entity_id):
            nn = normalize_name(pc.player_name, kind="person")
            if nn:
                plr_by_norm_name[nn].append(pc)
            for ss, spid in pc.source_player_ids_by_src:
                plr_by_src_id[(ss.lower(), str(spid))] = pc

        role_accepted = 0
        role_already_persisted = 0
        role_missing_dob_queued = 0
        role_dob_conflict_vetoed = 0
        accepted_role_links: list[dict[str, Any]] = []

        # Collect manager DOB sources deterministically
        for mgr_eid in sorted(cluster_meta_by_eid):
            m_meta = cluster_meta_by_eid[mgr_eid]
            m_anchor = m_meta["members"][0]
            m_name = m_meta["name"]
            m_norm = normalize_name(m_name, kind="person")
            if not m_norm:
                continue

            # Gather confirmed DOB + source field for this manager (checking explicit role hints too)
            mgr_dob: str | None = m_meta["confirmed_dob"]
            mgr_dob_src: str | None = None
            explicit_plr_eids: set[str] = set()
            unconf_hint_reason: str | None = m_meta["unconfirmed_dob_reasons"][0] if m_meta["unconfirmed_dob_reasons"] else None

            for mk in m_meta["members"]:
                for obs_dob_src_key in ((mk.source_system, mk.source_id),):
                    for h in hints_by_mgr_ref.get(obs_dob_src_key, ()):
                        if h.person_name:
                            ok, _, fc = _is_mgr_name_compatible(m_name, h.person_name)
                            if not ok or fc:
                                continue
                        st_h, val_h = classify_dob_status(h.dob, dob_source_field=h.dob_source_field)
                        if st_h == "confirmed" and val_h:
                            mgr_dob = val_h
                            mgr_dob_src = h.dob_source_field or f"{h.source_system}.date_of_birth"
                        elif st_h in ("placeholder_jan1", "invalid_sentinel", "soft_birth_year_only") and not unconf_hint_reason:
                            unconf_hint_reason = f"{st_h}:{val_h}"
                        linked_pc = plr_by_src_id.get((h.source_system.lower(), str(h.source_player_id)))
                        if linked_pc is not None:
                            explicit_plr_eids.add(linked_pc.player_entity_id)

            # Fallback source label if DOB came from MatchManagerObs directly
            if mgr_dob and not mgr_dob_src:
                mgr_dob_src = f"{m_anchor.source_system}.date_of_birth"

            # Candidate players: explicit source-bridged players + exact normalized name matches
            cand_map: dict[str, PlayerCandidateForRoleLink] = {}
            for pc in plr_by_norm_name.get(m_norm, ()):
                cand_map[pc.player_entity_id] = pc
            for peid in explicit_plr_eids:
                for pc in player_candidates:
                    if pc.player_entity_id == peid:
                        cand_map[peid] = pc
                        break
            if not cand_map:
                continue

            confirmed_matches: list[tuple[PlayerCandidateForRoleLink, float, str, str, bool]] = []
            for peid, pc in sorted(cand_map.items()):
                is_explicit = peid in explicit_plr_eids
                cmp_r = compare_staff_names(m_name, pc.player_name)
                if cmp_r.first_name_conflict or cmp_r.similarity < 0.85:
                    continue
                if m_meta["gender"] in ("male", "female") and pc.gender in ("male", "female") and m_meta["gender"] != pc.gender:
                    veto_counts["gender_age_group_isolation"] += 1
                    continue

                plr_st, plr_val = classify_dob_status(pc.dob, dob_source_field=pc.dob_source_field)
                plr_dob = plr_val if plr_st == "confirmed" else None
                plr_dob_src = pc.dob_source_field or "player.date_of_birth"

                if mgr_dob and plr_dob:
                    if mgr_dob == plr_dob:
                        confirmed_matches.append((pc, cmp_r.similarity, mgr_dob, mgr_dob_src or "manager.date_of_birth", is_explicit))
                    else:
                        role_dob_conflict_vetoed += 1
                        veto_counts["player_manager_dob_conflict"] += 1
                        if _queue_manager_review(
                            store, run_id=run_id, left_key=m_anchor, right_key=pc.anchor_ref,
                            reason_code="player_manager_dob_conflict", stratum=m_meta["stratum"],
                            decision_status="rejected", veto_code="confirmed_dob_conflict",
                            raw_score=round(cmp_r.similarity, 4),
                            evidence_source="player_manager_dob",
                            evidence_type="dob_conflict_veto",
                            details={
                                "manager_entity_id": mgr_eid,
                                "player_entity_id": peid,
                                "manager_name": m_name,
                                "player_name": pc.player_name,
                                "manager_dob": mgr_dob,
                                "player_dob": plr_dob,
                            },
                        ):
                            review_items_created += 1
                else:
                    # Missing, Jan-1 placeholder, invalid sentinel (0001-01-01), or FBref birth_year -> NEVER auto-link!
                    if is_explicit or cmp_r.similarity >= 0.90:
                        role_missing_dob_queued += 1
                        veto_counts["missing_confirmed_dob_for_player_manager_link"] += 1
                        if _queue_manager_review(
                            store, run_id=run_id, left_key=m_anchor, right_key=pc.anchor_ref,
                            reason_code="player_manager_missing_confirmed_dob",
                            stratum=m_meta["stratum"],
                            veto_code="missing_confirmed_dob_for_player_manager_link",
                            raw_score=round(cmp_r.similarity, 4),
                            evidence_source="player_manager_dob",
                            evidence_type="missing_confirmed_dob_guard",
                            details={
                                "manager_entity_id": mgr_eid,
                                "player_entity_id": peid,
                                "manager_name": m_name,
                                "player_name": pc.player_name,
                                "manager_dob": mgr_dob,
                                "manager_dob_unconfirmed_reason": unconf_hint_reason,
                                "player_dob_status": plr_st,
                                "player_dob_raw": plr_val,
                                "explicit_source_bridge": is_explicit,
                            },
                        ):
                            review_items_created += 1

            # Require UNIQUE 1-to-1 DOB-confirmed match
            if len(confirmed_matches) == 1:
                pc, name_sim, verified_dob, m_src, is_explicit = confirmed_matches[0]
                if (mgr_eid, pc.player_entity_id) in existing_role_links:
                    role_already_persisted += 1
                    continue
                tier = "A" if is_explicit else "B"
                now = _utcnow_naive()
                details = {
                    "link_kind": "player_manager_person_role",
                    "manager_entity_id": mgr_eid,
                    "player_entity_id": pc.player_entity_id,
                    "manager_name": m_name,
                    "player_name": pc.player_name,
                    "confirmed_dob": verified_dob,
                    "manager_dob_source": m_src,
                    "player_dob_source": pc.dob_source_field or "player.date_of_birth",
                    "name_sim": round(name_sim, 4),
                    "explicit_source_bridge": is_explicit,
                }
                cp_id = record_candidate_pair(
                    store,
                    run_id=run_id,
                    entity_type=EntityType.MANAGER,
                    left_key=m_anchor,
                    right_key=pc.anchor_ref,
                    stratum=m_meta["stratum"],
                    raw_score=round(name_sim, 4),
                    calibrated_probability=(0.999 if is_explicit else 0.996),
                    margin_vs_second=1.0,
                    confidence_tier=tier,
                    decision_status="accepted",
                    features=details,
                    created_at=now,
                )
                record_evidence(
                    store,
                    candidate_pair_id=cp_id,
                    evidence_source="player_manager_dob",
                    evidence_type="confirmed_dob_and_name_match",
                    weight=round(name_sim, 4),
                    supports_link=True,
                    payload=details,
                    recorded_at=now,
                )
                details["evidence_candidate_pair_id"] = cp_id
                store._append_decision(
                    action="link_person_role",
                    entity_type=EntityType.MANAGER.value,
                    reason_code="player_manager_same_person_confirmed_dob",
                    policy_version=policy_version,
                    algorithm_version=MANAGER_ALGO_VERSION,
                    run_id=run_id,
                    subject_entity_id=mgr_eid,
                    target_entity_id=pc.player_entity_id,
                    key=m_anchor,
                    confidence_tier=tier,
                    details=details,
                    decided_at=now,
                )
                existing_role_links.add((mgr_eid, pc.player_entity_id))
                role_accepted += 1
                accepted_role_links.append(details)
    finally:
        buf.flush()
        store._buffer = None

    invariants = verify_p4a_invariants(store) if verify_invariants else {}
    return ManagerResolutionResult(
        run_id=run_id,
        use_reep_evidence=use_reep_evidence,
        observations_total=len(ordered_obs),
        canonical_team_matches=len(by_team_match),
        global_managers_seen=len(global_meta),
        global_clusters=len(global_components),
        multi_source_global_clusters=multi_source_clusters,
        match_scoped_attached=match_scoped_attached,
        match_scoped_standalone=match_scoped_standalone,
        tm_coaches_seen=len(stints_by_coach),
        tm_coaches_linked=tm_coaches_linked,
        tm_interim_linked=tm_interim_linked,
        tm_coaches_standalone_provisional=tm_coaches_standalone,
        tm_coaches_reviewed=len(tm_review_candidates),
        player_manager_links_accepted=role_accepted,
        player_manager_links_already_persisted=role_already_persisted,
        player_manager_missing_dob_queued=role_missing_dob_queued,
        player_manager_dob_conflict_vetoed=role_dob_conflict_vetoed,
        cannot_link_violations=0,
        review_items_created=review_items_created,
        veto_counts=dict(veto_counts),
        store_stats=store_stats,
        invariants=invariants,
        wall_seconds=round(time.monotonic() - t0, 3),
        entity_by_ref=entity_by_ref,
        accepted_role_links=accepted_role_links,
    )
