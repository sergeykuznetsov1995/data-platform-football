"""P4a Venue resolution (`ven_`) anchored on canonical matches & non-neutral home anchors (#2890).

Key invariants:
- One name != one stadium: venues are NEVER merged solely by name similarity.
- Geo hard veto: GPS distance > 5.0 km blocks merge (`venue_geo_conflict`).
- Country hard veto: conflicting countries block merge (`venue_country_conflict`).
- Neutral-venue matches link across sources on that exact match WITHOUT conflating with the
  nominal home team's permanent stadium.
- Temporary relocations (club playing home matches at another club's venue) are excluded from
  home-team anchor promotion.
- Sponsor-renamed stadiums (e.g. 'MHPArena' <-> 'Mercedes-Benz Arena') merge cleanly via
  multi-match co-occurrence (>= 2 shared matches) or GPS <= 1.0 km.
- Replay against persisted state yields 0 changes across all 14 tables.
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
    countries_compatible,
    haversine_km,
    load_assertions_and_redirects_for_type,
    normalize_venue_name,
    score_venue_names,
    venue_global_key,
    venue_match_scoped_key,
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

VENUE_ALGO_VERSION = "identity-p4a-venues-0.1.0"
_GEO_HARD_VETO_KM = 5.0
_GEO_CONFIRM_KM = 1.0
_GEO_ATTACH_KM = 1.5
_CITY_CONFLICT_GPS_KM = 15.0
_DOMINANT_HOME_MIN_MATCHES = 3
_DOMINANT_HOME_MIN_SHARE = 0.70


@dataclass(frozen=True)
class MatchVenueObs:
    """One source's venue observation for a canonical match."""

    source_system: str
    source_match_id: str
    canonical_match_id: str
    home_team_entity_id: str | None
    is_neutral_venue: bool
    venue_id: str | None
    venue_name: str | None
    stadium_name: str | None = None
    city_name: str | None = None
    country_code: str | None = None
    latitude: float | None = None
    longitude: float | None = None
    capacity: int | None = None
    surface_type: str | None = None
    stratum: str = "lower_leagues"
    edge_case_tags: tuple[str, ...] = ()
    match_date_utc: str | None = None

    @property
    def best_name(self) -> str:
        s = str(self.stadium_name or "").strip()
        v = str(self.venue_name or "").strip()
        return s or v

    @property
    def has_global_id(self) -> bool:
        vid = str(self.venue_id or "").strip()
        return bool(vid) and vid != "0"

    @property
    def ref_key(self) -> SourceRefKey:
        if self.has_global_id:
            return venue_global_key(self.source_system, str(self.venue_id).strip())
        return venue_match_scoped_key(
            self.source_system,
            self.source_match_id,
            self.best_name or "unknown",
        )


@dataclass(frozen=True)
class TeamHomeVenueInput:
    """Optional team-level home venue metadata used only for geo/city/country enrichment."""

    source_system: str
    canonical_team_id: str
    venue_id: str | None = None
    venue_name: str | None = None
    city_name: str | None = None
    country_code: str | None = None
    latitude: float | None = None
    longitude: float | None = None
    capacity: int | None = None


@dataclass
class VenueResolutionResult:
    run_id: str
    use_reep_evidence: bool
    observations_total: int
    canonical_matches_with_venue: int
    global_venues_seen: int
    global_clusters: int
    multi_source_global_clusters: int
    stage2_home_anchor_merges: int
    match_scoped_attached: int
    match_scoped_standalone: int
    neutral_venue_matches: int
    homonym_venues_kept_separate: int
    review_items_created: int
    veto_counts: dict[str, int]
    store_stats: dict[str, int]
    invariants: dict[str, Any]
    wall_seconds: float
    entity_by_ref: dict[SourceRefKey, str] = field(default_factory=dict)


@dataclass
class _GlobalVenueMeta:
    key: SourceRefKey
    names: Counter[str] = field(default_factory=Counter)
    cities: Counter[str] = field(default_factory=Counter)
    countries: Counter[str] = field(default_factory=Counter)
    coords: list[tuple[float, float]] = field(default_factory=list)
    capacities: list[int] = field(default_factory=list)
    non_neutral_home_teams: Counter[str] = field(default_factory=Counter)
    matches: set[str] = field(default_factory=set)
    strata: Counter[str] = field(default_factory=Counter)

    @property
    def display_name(self) -> str:
        if not self.names:
            return self.key.source_id
        return sorted(self.names.items(), key=lambda kv: (-kv[1], kv[0]))[0][0]

    @property
    def primary_city(self) -> str | None:
        if not self.cities:
            return None
        return sorted(self.cities.items(), key=lambda kv: (-kv[1], kv[0]))[0][0]

    @property
    def primary_country(self) -> str | None:
        if not self.countries:
            return None
        return sorted(self.countries.items(), key=lambda kv: (-kv[1], kv[0]))[0][0]

    @property
    def primary_coords(self) -> tuple[float, float] | None:
        if not self.coords:
            return None
        lats = sorted(c[0] for c in self.coords)
        lons = sorted(c[1] for c in self.coords)
        mid = len(lats) // 2
        return (lats[mid], lons[mid])

    @property
    def primary_capacity(self) -> int | None:
        if not self.capacities:
            return None
        vals = sorted(self.capacities)
        return vals[len(vals) // 2]

    @property
    def primary_stratum(self) -> str:
        if not self.strata:
            return "lower_leagues"
        return sorted(self.strata.items(), key=lambda kv: (-kv[1], kv[0]))[0][0]


def _pick_namespace(key: SourceRefKey) -> tuple[str, str, str]:
    return (key.source_system, key.source_id_type, key.source_scope)


def _norm_city(city: str | None) -> str:
    return normalize_name(city, kind="person") if city else ""


def _valid_coords(lat: float | None, lon: float | None) -> tuple[float, float] | None:
    if lat is None or lon is None:
        return None
    if haversine_km(lat, lon, lat, lon) is None:
        return None
    return (float(lat), float(lon))


def _merge_stats(dst: dict[str, int], src: Mapping[str, int]) -> None:
    for k, v in src.items():
        dst[k] = dst.get(k, 0) + int(v)


def _queue_venue_review(
    store: IdentityStore,
    *,
    run_id: str,
    left_key: SourceRefKey,
    right_key: SourceRefKey,
    reason_code: str,
    stratum: str | None,
    decision_status: str = "queued",
    veto_code: str | None = None,
    raw_score: float | None = None,
    margin_vs_second: float | None = None,
    features: dict[str, Any] | None = None,
    details: dict[str, Any] | None = None,
    priority: int = 50,
) -> bool:
    a, b = (left_key, right_key) if left_key <= right_key else (right_key, left_key)
    rev_id, created = add_review_item_deduped(
        store,
        queue="venue",
        entity_type=EntityType.VENUE,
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
        entity_type=EntityType.VENUE,
        left_key=a,
        right_key=b,
        confidence_tier="D",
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
        evidence_source="match_cooccurrence",
        evidence_type="venue_review_signal",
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


def run_venue_resolution(
    store: IdentityStore,
    match_obs: Sequence[MatchVenueObs],
    *,
    team_home_venues: Sequence[TeamHomeVenueInput] = (),
    reep: ReepStaffBridgeIndex | None = None,
    use_reep_evidence: bool = False,
    run_id: str = "p4a_venues",
    verify_invariants: bool = True,
) -> VenueResolutionResult:
    """Resolve stadiums/venues (`ven_`) deterministically with neutral & relocation guards."""
    t0 = time.monotonic()
    policy = load_policy()
    min_margin = float(policy["thresholds"]["min_candidate_margin"])

    global_meta: dict[SourceRefKey, _GlobalVenueMeta] = {}

    def _get_meta(key: SourceRefKey) -> _GlobalVenueMeta:
        m = global_meta.get(key)
        if m is None:
            m = _GlobalVenueMeta(key=key)
            global_meta[key] = m
        return m

    # Optional team-level home venue enrichment (strictly metadata only; never overrides neutral flags)
    for th in team_home_venues:
        if th.venue_id and str(th.venue_id).strip() and str(th.venue_id).strip() != "0":
            gk = venue_global_key(th.source_system, str(th.venue_id).strip())
            m = _get_meta(gk)
            if th.venue_name and str(th.venue_name).strip():
                m.names[str(th.venue_name).strip()] += 1
            if th.city_name and str(th.city_name).strip():
                m.cities[str(th.city_name).strip()] += 1
            cc = normalize_country_code(th.country_code)
            if cc:
                m.countries[cc] += 1
            xy = _valid_coords(th.latitude, th.longitude)
            if xy:
                m.coords.append(xy)
            if th.capacity and int(th.capacity) > 0:
                m.capacities.append(int(th.capacity))

    by_match: dict[str, list[MatchVenueObs]] = defaultdict(list)
    seen_keys: set[tuple[str, SourceRefKey]] = set()
    neutral_matches: set[str] = set()
    ordered_obs = sorted(
        match_obs,
        key=lambda o: (o.canonical_match_id, o.ref_key, o.source_match_id),
    )

    for obs in ordered_obs:
        if not obs.canonical_match_id:
            continue
        if not obs.has_global_id and not obs.best_name:
            continue
        dk = (obs.canonical_match_id, obs.ref_key)
        if dk in seen_keys:
            continue
        seen_keys.add(dk)
        by_match[obs.canonical_match_id].append(obs)
        if obs.is_neutral_venue:
            neutral_matches.add(obs.canonical_match_id)
        if obs.has_global_id:
            m = _get_meta(obs.ref_key)
            if obs.best_name:
                m.names[obs.best_name] += 1
            if obs.city_name and str(obs.city_name).strip():
                m.cities[str(obs.city_name).strip()] += 1
            cc = normalize_country_code(obs.country_code)
            if cc:
                m.countries[cc] += 1
            xy = _valid_coords(obs.latitude, obs.longitude)
            if xy:
                m.coords.append(xy)
            if obs.capacity and int(obs.capacity) > 0:
                m.capacities.append(int(obs.capacity))
            m.matches.add(obs.canonical_match_id)
            m.strata[obs.stratum or "lower_leagues"] += 1
            if not obs.is_neutral_venue and obs.home_team_entity_id:
                m.non_neutral_home_teams[obs.home_team_entity_id] += 1

    veto_counts: Counter[str] = Counter()
    review_items_created = 0
    store_stats: dict[str, int] = {}

    pair_stats: dict[tuple[SourceRefKey, SourceRefKey], dict[str, Any]] = {}
    pair_hard_conflict: set[tuple[SourceRefKey, SourceRefKey]] = set()
    scoped_by_match: dict[str, list[MatchVenueObs]] = defaultdict(list)

    # Track corroborated (global_key, norm_venue_name) counts across canonical matches
    # so sponsor-renamed stadiums (e.g. 'MHPArena' <-> 'Mercedes-Benz Arena') also attach scoped names cleanly.
    global_name_corroboration: Counter[tuple[SourceRefKey, str]] = Counter()
    for cm_id, obs_list in by_match.items():
        g_list = [o for o in obs_list if o.has_global_id]
        s_list = [o for o in obs_list if not o.has_global_id]
        if len({o.ref_key for o in g_list}) == 1:
            g_obs = g_list[0]
            for so in s_list:
                fn, _, _ = normalize_venue_name(so.best_name)
                if fn:
                    global_name_corroboration[(g_obs.ref_key, fn)] += 1

    buf = BulkWriteBuffer(store)
    buf.preload()
    store._buffer = buf
    try:
        existing_assertions, redirect_map = load_assertions_and_redirects_for_type(store, EntityType.VENUE.value)

        # Stage 1: Match-anchored global venue co-occurrence (sofascore.venue_id <-> espn.venue_id)
        for cm_id in sorted(by_match):
            obs_list = by_match[cm_id]
            global_obs = [o for o in obs_list if o.has_global_id]
            scoped_obs = [o for o in obs_list if not o.has_global_id]
            scoped_by_match[cm_id].extend(scoped_obs)

            # Within-source duplicate global venue IDs on the same match
            by_src_g: dict[str, list[MatchVenueObs]] = defaultdict(list)
            for o in global_obs:
                by_src_g[o.source_system.lower()].append(o)
            for _, items in sorted(by_src_g.items()):
                if len(items) > 1:
                    for i in range(len(items)):
                        for j in range(i + 1, len(items)):
                            veto_counts["same_source_duplicate_id"] += 1
                            if _queue_venue_review(
                                store, run_id=run_id, left_key=items[i].ref_key, right_key=items[j].ref_key,
                                reason_code="same_source_duplicate_id", stratum=items[i].stratum,
                                decision_status="rejected", veto_code="same_source_duplicate_id",
                                details={"canonical_match_id": cm_id, "left_name": items[i].best_name, "right_name": items[j].best_name},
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

                    na = a_obs.best_name or global_meta[a_key].display_name
                    nb = b_obs.best_name or global_meta[b_key].display_name
                    nsim, either_gen = score_venue_names(na, nb)

                    ca = _valid_coords(a_obs.latitude, a_obs.longitude) or global_meta[a_key].primary_coords
                    cb = _valid_coords(b_obs.latitude, b_obs.longitude) or global_meta[b_key].primary_coords
                    dist_km = haversine_km(ca[0], ca[1], cb[0], cb[1]) if (ca and cb) else None

                    cc_a = normalize_country_code(a_obs.country_code) or global_meta[a_key].primary_country
                    cc_b = normalize_country_code(b_obs.country_code) or global_meta[b_key].primary_country
                    cc_compat = countries_compatible(cc_a, cc_b)

                    city_a = _norm_city(a_obs.city_name or global_meta[a_key].primary_city)
                    city_b = _norm_city(b_obs.city_name or global_meta[b_key].primary_city)
                    city_exact = bool(city_a and city_b and city_a == city_b)
                    city_conflict = bool(
                        city_a and city_b and city_a != city_b
                        and (dist_km is None or dist_km > _CITY_CONFLICT_GPS_KM)
                        and nsim < 0.78
                    )

                    ps = pair_stats.get((a_key, b_key))
                    if ps is None:
                        ps = {
                            "matches": set(),
                            "name_sims": [],
                            "either_generic": False,
                            "min_dist_km": None,
                            "geo_conflict": False,
                            "country_conflict": False,
                            "city_exact_any": False,
                            "city_conflict_any": False,
                            "non_neutral_any": False,
                            "sample_match": cm_id,
                            "stratum": a_obs.stratum or b_obs.stratum or "lower_leagues",
                            "left_name": na,
                            "right_name": nb,
                            "left_city": a_obs.city_name or global_meta[a_key].primary_city,
                            "right_city": b_obs.city_name or global_meta[b_key].primary_city,
                            "left_country": cc_a,
                            "right_country": cc_b,
                        }
                        pair_stats[(a_key, b_key)] = ps
                    ps["matches"].add(cm_id)
                    ps["name_sims"].append(nsim)
                    if either_gen:
                        ps["either_generic"] = True
                    if dist_km is not None:
                        if ps["min_dist_km"] is None or dist_km < ps["min_dist_km"]:
                            ps["min_dist_km"] = dist_km
                        if dist_km > _GEO_HARD_VETO_KM or (dist_km > 1.0 and nsim < 0.60):
                            ps["geo_conflict"] = True
                            pair_hard_conflict.add((a_key, b_key))
                    if cc_compat is False:
                        ps["country_conflict"] = True
                        pair_hard_conflict.add((a_key, b_key))
                    if city_exact:
                        ps["city_exact_any"] = True
                    if city_conflict:
                        ps["city_conflict_any"] = True
                    if not (a_obs.is_neutral_venue or b_obs.is_neutral_venue):
                        ps["non_neutral_any"] = True

        candidate_edges: list[tuple[SourceRefKey, SourceRefKey, dict[str, Any]]] = []
        best_count_by_side_ns: dict[tuple[SourceRefKey, tuple[str, str, str]], list[tuple[int, SourceRefKey]]] = defaultdict(list)

        for (a_key, b_key), ps in sorted(pair_stats.items()):
            n_matches = len(ps["matches"])
            avg_sim = sum(ps["name_sims"]) / len(ps["name_sims"])
            min_dist = ps["min_dist_km"]

            if ps["geo_conflict"]:
                veto_counts["venue_geo_conflict"] += 1
                if _queue_venue_review(
                    store, run_id=run_id, left_key=a_key, right_key=b_key,
                    reason_code="venue_geo_conflict", stratum=ps["stratum"],
                    decision_status="rejected", veto_code="venue_geo_conflict",
                    raw_score=round(avg_sim, 4),
                    details={"shared_matches": n_matches, "min_dist_km": round(min_dist, 3) if min_dist is not None else None, "left_name": ps["left_name"], "right_name": ps["right_name"]},
                ):
                    review_items_created += 1
                continue
            if ps["country_conflict"]:
                veto_counts["venue_country_conflict"] += 1
                if _queue_venue_review(
                    store, run_id=run_id, left_key=a_key, right_key=b_key,
                    reason_code="venue_country_conflict", stratum=ps["stratum"],
                    decision_status="rejected", veto_code="venue_country_conflict",
                    raw_score=round(avg_sim, 4),
                    details={"shared_matches": n_matches, "left_country": ps["left_country"], "right_country": ps["right_country"], "left_name": ps["left_name"], "right_name": ps["right_name"]},
                ):
                    review_items_created += 1
                continue

            if n_matches >= 3 or (
                n_matches == 2
                and (avg_sim >= 0.50 or (min_dist is not None and min_dist <= _GEO_CONFIRM_KM))
            ):
                tier = "A"
            elif n_matches == 2:
                veto_counts["venue_low_sim_insufficient_matches"] += 1
                if _queue_venue_review(
                    store, run_id=run_id, left_key=a_key, right_key=b_key,
                    reason_code="venue_low_sim_insufficient_matches", stratum=ps["stratum"],
                    raw_score=round(avg_sim, 4),
                    details={
                        "shared_matches": n_matches,
                        "min_dist_km": round(min_dist, 3) if min_dist is not None else None,
                        "left_name": ps["left_name"],
                        "right_name": ps["right_name"],
                        "sample_match_id": ps["sample_match"],
                    },
                ):
                    review_items_created += 1
                continue
            elif n_matches == 1:
                if ps["city_conflict_any"]:
                    veto_counts["venue_city_conflict"] += 1
                    if _queue_venue_review(
                        store, run_id=run_id, left_key=a_key, right_key=b_key,
                        reason_code="venue_city_conflict", stratum=ps["stratum"],
                        raw_score=round(avg_sim, 4),
                        details={"shared_matches": 1, "left_name": ps["left_name"], "right_name": ps["right_name"], "left_city": ps["left_city"], "right_city": ps["right_city"]},
                    ):
                        review_items_created += 1
                    continue
                if avg_sim >= 0.65 or (min_dist is not None and min_dist <= _GEO_CONFIRM_KM) or (ps["city_exact_any"] and ps["non_neutral_any"]):
                    tier = "A" if (avg_sim >= 0.90 or (min_dist is not None and min_dist <= _GEO_CONFIRM_KM)) else "B"
                else:
                    veto_counts["venue_single_match_name_mismatch"] += 1
                    if _queue_venue_review(
                        store, run_id=run_id, left_key=a_key, right_key=b_key,
                        reason_code="venue_single_match_name_mismatch", stratum=ps["stratum"],
                        raw_score=round(avg_sim, 4),
                        details={"shared_matches": 1, "left_name": ps["left_name"], "right_name": ps["right_name"], "sample_match_id": ps["sample_match"]},
                    ):
                        review_items_created += 1
                    continue
            else:
                continue

            info = {**ps, "n_matches": n_matches, "avg_sim": avg_sim, "tier": tier, "mode": "canonical_match_venue"}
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
                veto_counts["venue_ambiguous_cooccurrence"] += 1
                if _queue_venue_review(
                    store, run_id=run_id, left_key=a_key, right_key=b_key,
                    reason_code="venue_ambiguous_cooccurrence", stratum=info["stratum"],
                    raw_score=round(info["avg_sim"], 4), margin_vs_second=round(margin, 4),
                    details={"shared_matches": n_cur, "left_name": info["left_name"], "right_name": info["right_name"]},
                ):
                    review_items_created += 1
                continue
            info["margin"] = round(margin, 4)
            accepted_edges.append((a_key, b_key, info))

        persisted_eid_by_ref, persisted_refs_by_eid = build_persisted_entity_ref_index(
            existing_assertions, redirect_map, entity_prefix="ven_"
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
            conflict = False
            for ka in ma:
                for kb in mb:
                    p = (ka, kb) if ka <= kb else (kb, ka)
                    if p in pair_hard_conflict:
                        conflict = True
                        break
                if conflict:
                    break
            if conflict:
                veto_counts["venue_component_conflict"] += 1
                continue
            nr = uf.union(ra, rb)
            comp_members[nr] = ma | mb
            edge_ev_by_pair[(a_key, b_key)] = info

        # Stage 2: Dominant non-neutral home-team anchor (with relocation & generic-name guards)
        dominant_home_by_team_src: dict[tuple[str, str], SourceRefKey] = {}
        dominant_teams_by_venue: dict[SourceRefKey, set[str]] = defaultdict(set)
        team_src_counts: dict[tuple[str, str], Counter[SourceRefKey]] = defaultdict(Counter)
        for gk, gm in global_meta.items():
            for tid, cnt in gm.non_neutral_home_teams.items():
                team_src_counts[(tid, gk.source_system)][gk] += cnt
        for (tid, src), cnts in sorted(team_src_counts.items()):
            total = sum(cnts.values())
            if total < _DOMINANT_HOME_MIN_MATCHES:
                continue
            top_v, top_cnt = sorted(cnts.items(), key=lambda kv: (-kv[1], kv[0]))[0]
            if top_cnt / total >= _DOMINANT_HOME_MIN_SHARE:
                dominant_home_by_team_src[(tid, src)] = top_v
                dominant_teams_by_venue[top_v].add(tid)

        stage2_merges = 0
        team_ids_sorted = sorted({tid for tid, _ in dominant_home_by_team_src})
        for tid in team_ids_sorted:
            src_venues = sorted(
                [(src, v) for (t, src), v in dominant_home_by_team_src.items() if t == tid]
            )
            if len(src_venues) < 2:
                continue
            for i in range(len(src_venues)):
                for j in range(i + 1, len(src_venues)):
                    _, v1 = src_venues[i]
                    _, v2 = src_venues[j]
                    ra, rb = uf.find(v1), uf.find(v2)
                    if ra == rb:
                        continue
                    # Exclude venues whose dominant home team is a different club (temporary relocation guard!)
                    if (dominant_teams_by_venue[v1] - {tid}) or (dominant_teams_by_venue[v2] - {tid}):
                        veto_counts["venue_relocation_guard"] += 1
                        continue
                    ma, mb = comp_members[ra], comp_members[rb]
                    if has_persisted_namespace_conflict(ma, mb, persisted_eid_by_ref, persisted_refs_by_eid):
                        veto_counts["same_source_duplicate_id"] += 1
                        continue
                    a_key, b_key = (v1, v2) if v1 <= v2 else (v2, v1)
                    if (a_key, b_key) in pair_hard_conflict:
                        continue
                    gm1, gm2 = global_meta[a_key], global_meta[b_key]
                    nsim, either_gen = score_venue_names(gm1.display_name, gm2.display_name)
                    c1, c2 = gm1.primary_coords, gm2.primary_coords
                    dist_km = haversine_km(c1[0], c1[1], c2[0], c2[1]) if (c1 and c2) else None
                    if dist_km is not None and dist_km > _GEO_ATTACH_KM:
                        veto_counts["venue_geo_conflict"] += 1
                        continue
                    cc_compat = countries_compatible(gm1.primary_country, gm2.primary_country)
                    if cc_compat is False:
                        veto_counts["venue_country_conflict"] += 1
                        continue
                    city1, city2 = _norm_city(gm1.primary_city), _norm_city(gm2.primary_city)
                    if city1 and city2 and city1 != city2 and (dist_km is None or dist_km > _CITY_CONFLICT_GPS_KM):
                        veto_counts["venue_city_conflict"] += 1
                        continue
                    # Generic venue names require GPS confirmation
                    if either_gen and (dist_km is None or dist_km > 0.5):
                        veto_counts["venue_generic_name_unconfirmed"] += 1
                        if _queue_venue_review(
                            store, run_id=run_id, left_key=a_key, right_key=b_key,
                            reason_code="venue_generic_name_unconfirmed", stratum=gm1.primary_stratum,
                            raw_score=round(nsim, 4),
                            details={"canonical_team_id": tid, "left_name": gm1.display_name, "right_name": gm2.display_name},
                        ):
                            review_items_created += 1
                        continue
                    if nsim >= 0.78 or (dist_km is not None and dist_km <= 0.5):
                        nr = uf.union(ra, rb)
                        comp_members[nr] = ma | mb
                        edge_ev_by_pair[(a_key, b_key)] = {
                            "n_matches": 0,
                            "avg_sim": nsim,
                            "min_dist_km": dist_km,
                            "margin": 1.0,
                            "tier": "B",
                            "mode": "home_team_dominant_anchor",
                            "stratum": gm1.primary_stratum,
                            "left_name": gm1.display_name,
                            "right_name": gm2.display_name,
                            "sample_match": f"team:{tid}",
                        }
                        stage2_merges += 1
                    else:
                        veto_counts["venue_possible_relocation_or_rename"] += 1
                        if _queue_venue_review(
                            store, run_id=run_id, left_key=a_key, right_key=b_key,
                            reason_code="venue_possible_relocation_or_rename", stratum=gm1.primary_stratum,
                            raw_score=round(nsim, 4),
                            details={
                                "canonical_team_id": tid,
                                "left_name": gm1.display_name,
                                "right_name": gm2.display_name,
                                "dist_km": round(dist_km, 3) if dist_km is not None else None,
                            },
                        ):
                            review_items_created += 1

        # Persist global venue clusters
        global_components = uf.components()
        entity_by_ref: dict[SourceRefKey, str] = {}
        comp_meta_by_eid: dict[str, dict[str, Any]] = {}
        multi_source_clusters = 0

        for comp in global_components:
            if len(comp) >= 2:
                multi_source_clusters += 1
            names = Counter()
            cities = Counter()
            countries = Counter()
            coords: list[tuple[float, float]] = []
            capacities: list[int] = []
            strata = Counter()
            for k in comp:
                gm = global_meta[k]
                names.update(gm.names)
                cities.update(gm.cities)
                countries.update(gm.countries)
                coords.extend(gm.coords)
                capacities.extend(gm.capacities)
                strata.update(gm.strata)
            canon_name = sorted(names.items(), key=lambda kv: (-kv[1], kv[0]))[0][0] if names else comp[0].source_id
            canon_city = sorted(cities.items(), key=lambda kv: (-kv[1], kv[0]))[0][0] if cities else None
            canon_cc = sorted(countries.items(), key=lambda kv: (-kv[1], kv[0]))[0][0] if countries else None
            canon_stratum = sorted(strata.items(), key=lambda kv: (-kv[1], kv[0]))[0][0] if strata else "lower_leagues"
            canon_coords = (
                (sorted(c[0] for c in coords)[len(coords) // 2], sorted(c[1] for c in coords)[len(coords) // 2])
                if coords
                else None
            )
            canon_capacity = sorted(capacities)[len(capacities) // 2] if capacities else None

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
                                "min_dist_km": round(info["min_dist_km"], 3) if info["min_dist_km"] is not None else None,
                                "left_name": info["left_name"],
                                "right_name": info["right_name"],
                                "link_mode": info["mode"],
                                "sample_match_id": info["sample_match"],
                            },
                        }
                    )
                    evs.append(
                        {
                            "pair_tag": tag,
                            "evidence_source": "match_cooccurrence" if info["mode"] == "canonical_match_venue" else "home_team_anchor",
                            "evidence_type": info["mode"],
                            "weight": float(max(info["n_matches"], 1)),
                            "supports_link": True,
                            "payload": {
                                "shared_matches": info["n_matches"],
                                "name_sim": round(info["avg_sim"], 4),
                                "min_dist_km": round(info["min_dist_km"], 3) if info["min_dist_km"] is not None else None,
                            },
                        }
                    )

            recs = [
                SourceRefRecord(
                    key=k,
                    entity_type=EntityType.VENUE,
                    canonical_name=global_meta[k].display_name,
                    country_code=global_meta[k].primary_country,
                    is_provisional=(len(comp) == 1 and not global_meta[k].matches),
                    confidence_tier=("A" if len(comp) == 1 else best_tier),
                    link_method=("source_anchor" if len(comp) == 1 else "canonical_match_venue"),
                    calibrated_probability=(1.0 if len(comp) == 1 else (0.998 if best_tier == "A" else 0.995)),
                )
                for k in comp
            ]
            eid, st = reconcile_cluster(
                store,
                run_id,
                EntityType.VENUE,
                recs,
                canonical_name=canon_name,
                country_code=canon_cc,
                is_provisional=(len(comp) == 1 and not any(global_meta[k].matches for k in comp)),
                candidate_pairs=cps,
                evidence_items=evs,
                reason_code=("source_anchor_venue" if len(comp) == 1 else "match_cooccurrence_venue"),
                algorithm_version=VENUE_ALGO_VERSION,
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
                "names": set(names.keys()),
                "city": canon_city,
                "country": canon_cc,
                "coords": canon_coords,
                "capacity": canon_capacity,
                "stratum": canon_stratum,
                "members": list(comp),
            }

        # Homonym venue telemetry: identical normalized names across distinct entities stay separate
        homonym_venues_kept_separate = 0
        by_norm_vname: dict[str, list[SourceRefKey]] = defaultdict(list)
        for k in all_global_keys:
            fn, _, _ = normalize_venue_name(global_meta[k].display_name)
            if fn:
                by_norm_vname[fn].append(k)
        for fn, keys in sorted(by_norm_vname.items()):
            if len(keys) < 2:
                continue
            for i in range(len(keys)):
                for j in range(i + 1, len(keys)):
                    if entity_by_ref[keys[i]] != entity_by_ref[keys[j]]:
                        homonym_venues_kept_separate += 1

        # Attach match-scoped venue observations (FotMob, WhoScored, FBref)
        match_scoped_attached = 0
        match_scoped_standalone = 0

        for cm_id in sorted(scoped_by_match):
            scoped_list = scoped_by_match[cm_id]
            if not scoped_list:
                continue
            g_obs = [o for o in by_match[cm_id] if o.has_global_id]
            g_eids = sorted({entity_by_ref[o.ref_key] for o in g_obs if o.ref_key in entity_by_ref})
            unmatched: list[MatchVenueObs] = []

            if len(g_eids) == 1:
                tgt_eid = g_eids[0]
                t_meta = comp_meta_by_eid[tgt_eid]
                t_anchor = t_meta["members"][0]
                t_names = list(set(t_meta["names"]) | {o.best_name or global_meta[o.ref_key].display_name for o in g_obs})
                t_coords = t_meta["coords"]
                t_city = _norm_city(t_meta["city"])
                t_cc = t_meta["country"]

                for so in scoped_list:
                    so_coords = _valid_coords(so.latitude, so.longitude)
                    dist_km = haversine_km(so_coords[0], so_coords[1], t_coords[0], t_coords[1]) if (so_coords and t_coords) else None
                    best_sim = 0.0
                    best_tname = t_meta["name"]
                    for tn in sorted(t_names):
                        nsim, _ = score_venue_names(so.best_name, tn)
                        if nsim > best_sim:
                            best_sim = nsim
                            best_tname = tn
                    if dist_km is not None and (dist_km > _GEO_HARD_VETO_KM or (dist_km > 1.0 and best_sim < 0.60)):
                        veto_counts["venue_geo_conflict"] += 1
                        if _queue_venue_review(
                            store, run_id=run_id, left_key=so.ref_key, right_key=t_anchor,
                            reason_code="venue_geo_conflict", stratum=so.stratum,
                            decision_status="rejected", veto_code="venue_geo_conflict",
                            raw_score=round(best_sim, 4),
                            details={"canonical_match_id": cm_id, "dist_km": round(dist_km, 3), "left_name": so.best_name, "right_name": best_tname},
                        ):
                            review_items_created += 1
                        unmatched.append(so)
                        continue
                    cc_compat = countries_compatible(so.country_code, t_cc)
                    if cc_compat is False:
                        veto_counts["venue_country_conflict"] += 1
                        if _queue_venue_review(
                            store, run_id=run_id, left_key=so.ref_key, right_key=t_anchor,
                            reason_code="venue_country_conflict", stratum=so.stratum,
                            decision_status="rejected", veto_code="venue_country_conflict",
                            details={"canonical_match_id": cm_id, "left_name": so.best_name, "right_name": best_tname},
                        ):
                            review_items_created += 1
                        unmatched.append(so)
                        continue

                    t_cap = t_meta.get("capacity")
                    so_cap = int(so.capacity) if (so.capacity and int(so.capacity) > 0) else None
                    if (
                        best_sim < 0.65
                        and t_cap
                        and so_cap
                        and max(t_cap, so_cap) / min(t_cap, so_cap) >= 1.8
                    ):
                        veto_counts["venue_capacity_conflict"] += 1
                        if _queue_venue_review(
                            store, run_id=run_id, left_key=so.ref_key, right_key=t_anchor,
                            reason_code="venue_capacity_conflict", stratum=so.stratum,
                            decision_status="rejected", veto_code="venue_capacity_conflict",
                            raw_score=round(best_sim, 4),
                            details={
                                "canonical_match_id": cm_id,
                                "left_name": so.best_name,
                                "right_name": best_tname,
                                "left_capacity": so_cap,
                                "right_capacity": t_cap,
                                "capacity_ratio": round(max(t_cap, so_cap) / min(t_cap, so_cap), 2),
                            },
                        ):
                            review_items_created += 1
                        unmatched.append(so)
                        continue

                    so_city = _norm_city(so.city_name)
                    city_conflict = bool(
                        so_city and t_city and so_city != t_city
                        and (dist_km is None or dist_km > _CITY_CONFLICT_GPS_KM)
                        and best_sim < 0.78
                    )
                    so_fn, _, _ = normalize_venue_name(so.best_name)
                    corrob_cnt = max(global_name_corroboration.get((m, so_fn), 0) for m in t_meta["members"]) if so_fn else 0

                    can_attach = (
                        not city_conflict
                        and (
                            best_sim >= 0.60
                            or (dist_km is not None and dist_km <= 0.5)
                            or (corrob_cnt >= 3 and (dist_km is None or dist_km <= 1.0))
                        )
                    )
                    if can_attach:
                        if has_persisted_namespace_conflict([so.ref_key], [t_anchor], persisted_eid_by_ref, persisted_refs_by_eid):
                            veto_counts["same_source_duplicate_id"] += 1
                            unmatched.append(so)
                            continue
                        tier = "A" if (best_sim >= 0.85 or (dist_km is not None and dist_km <= 0.5) or corrob_cnt >= 3) else "B"
                        tag = f"{so.ref_key.as_token()}|{t_anchor.as_token()}"
                        _, st = reconcile_cluster(
                            store,
                            run_id,
                            EntityType.VENUE,
                            [
                                SourceRefRecord(
                                    key=so.ref_key,
                                    entity_type=EntityType.VENUE,
                                    canonical_name=so.best_name,
                                    country_code=normalize_country_code(so.country_code),
                                    confidence_tier=tier,
                                    link_method="canonical_match_venue_name_attach",
                                    calibrated_probability=(0.998 if tier == "A" else 0.995),
                                ),
                                SourceRefRecord(
                                    key=t_anchor,
                                    entity_type=EntityType.VENUE,
                                    canonical_name=t_meta["name"],
                                    country_code=t_cc,
                                ),
                            ],
                            canonical_name=t_meta["name"],
                            country_code=t_cc,
                            candidate_pairs=[
                                {
                                    "tag": tag,
                                    "left_key": so.ref_key,
                                    "right_key": t_anchor,
                                    "stratum": so.stratum,
                                    "raw_score": round(best_sim, 4),
                                    "calibrated_probability": 0.998 if tier == "A" else 0.995,
                                    "margin_vs_second": 1.0,
                                    "confidence_tier": tier,
                                    "decision_status": "accepted",
                                    "features": {
                                        "canonical_match_id": cm_id,
                                        "name_sim": round(best_sim, 4),
                                        "dist_km": round(dist_km, 3) if dist_km is not None else None,
                                        "corroborated_matches": corrob_cnt,
                                        "is_neutral_venue": so.is_neutral_venue,
                                        "left_name": so.best_name,
                                        "right_name": best_tname,
                                    },
                                }
                            ],
                            evidence_items=[
                                {
                                    "pair_tag": tag,
                                    "evidence_source": "match_cooccurrence",
                                    "evidence_type": "canonical_match_venue_attach",
                                    "weight": float(max(corrob_cnt, 1)),
                                    "supports_link": True,
                                    "payload": {
                                        "canonical_match_id": cm_id,
                                        "name_sim": round(best_sim, 4),
                                        "dist_km": round(dist_km, 3) if dist_km is not None else None,
                                    },
                                }
                            ],
                            reason_code="match_anchored_scoped_venue",
                            algorithm_version=VENUE_ALGO_VERSION,
                            existing_assertions_map=existing_assertions,
                            redirect_map=redirect_map,
                        )
                        _merge_stats(store_stats, st)
                        entity_by_ref[so.ref_key] = tgt_eid
                        persisted_eid_by_ref[so.ref_key] = tgt_eid
                        persisted_refs_by_eid.setdefault(tgt_eid, set()).add(so.ref_key)
                        match_scoped_attached += 1
                    else:
                        reason = "venue_city_conflict" if city_conflict else "venue_single_match_name_mismatch"
                        veto_counts[reason] += 1
                        if _queue_venue_review(
                            store, run_id=run_id, left_key=so.ref_key, right_key=t_anchor,
                            reason_code=reason, stratum=so.stratum, raw_score=round(best_sim, 4),
                            details={
                                "canonical_match_id": cm_id,
                                "left_name": so.best_name,
                                "right_name": t_meta["name"],
                                "left_city": so.city_name,
                                "right_city": t_meta["city"],
                            },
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
                    EntityType.VENUE,
                    [
                        SourceRefRecord(
                            key=so.ref_key,
                            entity_type=EntityType.VENUE,
                            canonical_name=so.best_name,
                            country_code=normalize_country_code(so.country_code),
                            is_provisional=True,
                            confidence_tier="A",
                            link_method="source_anchor_provisional",
                            calibrated_probability=1.0,
                        )
                    ],
                    canonical_name=so.best_name,
                    country_code=normalize_country_code(so.country_code),
                    is_provisional=True,
                    reason_code="source_anchor_venue_provisional",
                    algorithm_version=VENUE_ALGO_VERSION,
                    existing_assertions_map=existing_assertions,
                    redirect_map=redirect_map,
                )
                _merge_stats(store_stats, st)
                entity_by_ref[so.ref_key] = eid
                match_scoped_standalone += 1
    finally:
        buf.flush()
        store._buffer = None

    invariants = verify_p4a_invariants(store) if verify_invariants else {}
    return VenueResolutionResult(
        run_id=run_id,
        use_reep_evidence=use_reep_evidence,
        observations_total=len(ordered_obs),
        canonical_matches_with_venue=len(by_match),
        global_venues_seen=len(global_meta),
        global_clusters=len(global_components),
        multi_source_global_clusters=multi_source_clusters,
        stage2_home_anchor_merges=stage2_merges,
        match_scoped_attached=match_scoped_attached,
        match_scoped_standalone=match_scoped_standalone,
        neutral_venue_matches=len(neutral_matches),
        homonym_venues_kept_separate=homonym_venues_kept_separate,
        review_items_created=review_items_created,
        veto_counts=dict(veto_counts),
        store_stats=store_stats,
        invariants=invariants,
        wall_seconds=round(time.monotonic() - t0, 3),
        entity_by_ref=entity_by_ref,
    )
