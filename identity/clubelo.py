"""P3 ClubElo resolution using shared P1 match signatures and strict ~CC:Name quarantine (#2886).

Hard guarantees:
- Normalization of club names is used ONLY to generate temporary opponent seeds for
  match-signature scoring — name-only auto-merge is strictly forbidden.
- A ClubElo club links automatically to a canonical team_entity_id ONLY after >= N
  independent unambiguous match signatures (N=3 from policy.yaml; UTC +-1 day,
  home/away orientation, resolved opponent, exact regular-time score).
- Provisional clubs with `~CC:Name` keys remain quarantined as standalone provisional
  entities: stripping `~CC:` and name-based matching are forbidden. Promotion occurs
  ONLY via >= N confirmed match signatures against already-confirmed canonical
  opponents or an explicit manual_override.
- Ambiguous matches (league/cup repeats inside the date window) are excluded from
  signature counts and routed to review_item.
- Zero edges to players are ever created from ClubElo.
- Rerunning on identical inputs against persisted state yields 0 changes across all 14 tables.
"""

from __future__ import annotations

import json
import re
import time
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import Any, Mapping, Sequence

from rapidfuzz import fuzz
from ulid import ULID

from identity.backbone import score_team_match_signatures
from identity.backbone_models import (
    MatchParticipation,
    normalize_country_code,
    normalize_team_name,
    parse_iso_date,
)
from identity.contracts import load_policy
from identity.ids import SourceRefKey, allocate_entity_id
from identity.store import (
    BulkWriteBuffer,
    IdentityStore,
    SourceRefRecord,
    add_review_item_deduped,
    reconcile_cluster,
    record_candidate_pair,
    record_evidence,
)

CLUBELO_ALGO_VERSION = "identity-p3-clubelo-0.1.0"
_SCORE_RE = re.compile(r"^\s*(\d{1,2})\s*[-:]\s*(\d{1,2})\s*$")


@dataclass(frozen=True)
class ClubEloClubInput:
    """Normalized ClubElo club row from iceberg.silver.clubelo_club."""

    club_key: str
    slug: str | None
    name: str
    manifest_club_name: str | None = None
    country: str | None = None
    level: int | None = None
    level_group: str | None = None
    level_section: str | None = None
    is_provisional: bool = False
    has_history: bool = False
    first_rating_date: date | None = None
    last_rating_date: date | None = None
    rating_days_count: int = 0

    @property
    def is_tilde_quarantined(self) -> bool:
        return str(self.club_key or "").startswith("~")

    @property
    def ref_key(self) -> SourceRefKey:
        return clubelo_club_ref_key(self.club_key, self.slug)

    @property
    def country_code(self) -> str | None:
        return normalize_country_code(self.country)


@dataclass(frozen=True)
class ClubEloMatchInput:
    """Canonicalized ClubElo match observation from clubelo_club_match or clubelo_result."""

    origin_table: str  # clubelo_club_match | clubelo_result
    match_key: str
    match_date: date
    home_club_key: str
    away_club_key: str
    home_slug: str | None
    away_slug: str | None
    home_name: str | None
    away_name: str | None
    home_country: str | None
    away_country: str | None
    home_goals: int | None
    away_goals: int | None
    is_neutral_venue: bool = False
    is_final: bool = True
    et_raw: str | None = None
    pen_raw: str | None = None


@dataclass
class ClubEloResolutionResult:
    """Summary of one offline ClubElo resolution pass."""

    clubs_seen: int = 0
    tilde_clubs_seen: int = 0
    tilde_clubs_quarantined: int = 0
    tilde_clubs_promoted_by_matches: int = 0
    tilde_clubs_promoted_by_override: int = 0
    clubs_linked_to_canonical: int = 0
    clubs_standalone_provisional: int = 0
    matches_deduped: int = 0
    matches_linked_to_canonical: int = 0
    matches_ambiguous_skipped: int = 0
    ambiguous_signature_rows_excluded: int = 0
    iterations_run: int = 0
    review_items_created: int = 0
    wall_seconds: float = 0.0
    store_stats: dict[str, int] = field(default_factory=dict)
    invariants: dict[str, Any] = field(default_factory=dict)


def clubelo_club_ref_key(club_key: str, slug: str | None) -> SourceRefKey:
    """Build canonical composite SourceRefKey for a ClubElo club.

    Quarantined `~CC:Name` keys (or rows without a slug) strictly use
    (clubelo, club_key, global, <raw club_key>) without stripping any prefix.
    """
    ck = str(club_key or "").strip()
    sl = str(slug or "").strip()
    if not ck or ck.startswith("~") or not sl:
        return SourceRefKey("clubelo", "club_key", "global", ck or sl)
    return SourceRefKey("clubelo", "club_slug", "global", sl)


def parse_clubelo_score(ft_raw: str | None) -> tuple[int, int] | None:
    """Parse ClubElo `ft` string like '2-1' into (goals_left, goals_right)."""
    if ft_raw is None:
        return None
    m = _SCORE_RE.match(str(ft_raw))
    if not m:
        return None
    return int(m.group(1)), int(m.group(2))


def club_match_row_to_input(
    row: Mapping[str, Any],
    *,
    club_by_slug: Mapping[str, ClubEloClubInput] | None = None,
) -> ClubEloMatchInput | None:
    """Convert a `clubelo_club_match` row into a home/away ClubEloMatchInput.

    CRITICAL (verified against live Trino): `clubelo_club_match.ft` is
    `self_goals - opp_goals` (goals_for - goals_against) even when venue == 'A'.
    """
    if row.get("has_result") is False:
        return None
    mdate = parse_iso_date(row.get("match_date"))
    parsed = parse_clubelo_score(row.get("ft"))
    slug = str(row.get("slug") or "").strip()
    opp_slug = str(row.get("opp_slug") or "").strip() or None
    opp_name = str(row.get("opp_name") or "").strip() or None
    opp_country = str(row.get("opp_country") or "").strip() or None
    if mdate is None or parsed is None or not slug:
        return None
    # Do not fabricate a slug from opp_name; quarantine slugless opponents explicitly.
    if opp_slug:
        opp_key = opp_slug
    else:
        cc = normalize_country_code(opp_country) or "UNK"
        opp_key = f"~{cc}:{opp_name or 'UNKNOWN'}"

    self_club = club_by_slug.get(slug) if club_by_slug else None
    self_name = self_club.name if self_club else slug
    self_country = self_club.country if self_club else None

    venue = str(row.get("venue") or "H").strip().upper()
    self_g, opp_g = parsed
    is_neutral = venue == "N"
    if venue == "A":
        home_key, away_key = opp_key, slug
        home_slug, away_slug = opp_slug, slug
        home_name, away_name = opp_name, self_name
        home_country, away_country = opp_country, self_country
        home_goals, away_goals = opp_g, self_g
    else:
        home_key, away_key = slug, opp_key
        home_slug, away_slug = slug, opp_slug
        home_name, away_name = self_name, opp_name
        home_country, away_country = self_country, opp_country
        home_goals, away_goals = self_g, opp_g

    row_seq = row.get("row_seq")
    return ClubEloMatchInput(
        origin_table="clubelo_club_match",
        match_key=f"cm:{slug}:{row_seq if row_seq is not None else mdate.isoformat()}",
        match_date=mdate,
        home_club_key=home_key,
        away_club_key=away_key,
        home_slug=home_slug,
        away_slug=away_slug,
        home_name=home_name,
        away_name=away_name,
        home_country=home_country,
        away_country=away_country,
        home_goals=home_goals,
        away_goals=away_goals,
        is_neutral_venue=is_neutral,
        is_final=True,
        et_raw=str(row.get("et") or "").strip() or None,
        pen_raw=str(row.get("pen") or "").strip() or None,
    )


def result_row_to_input(row: Mapping[str, Any]) -> ClubEloMatchInput | None:
    """Convert a `clubelo_result` row into a home/away ClubEloMatchInput.

    `clubelo_result.ft` is always `home_goals - away_goals`.
    """
    if row.get("is_final") is False:
        return None
    mdate = parse_iso_date(row.get("match_date"))
    parsed = parse_clubelo_score(row.get("ft"))
    home_key = str(row.get("home_key") or "").strip()
    away_key = str(row.get("away_key") or "").strip()
    if mdate is None or parsed is None or not home_key or not away_key:
        return None
    home_slug = str(row.get("home_slug") or "").strip() or None
    away_slug = str(row.get("away_slug") or "").strip() or None
    hg, ag = parsed
    return ClubEloMatchInput(
        origin_table="clubelo_result",
        match_key=f"res:{mdate.isoformat()}:{home_key}:{away_key}",
        match_date=mdate,
        home_club_key=home_key,
        away_club_key=away_key,
        home_slug=home_slug,
        away_slug=away_slug,
        home_name=str(row.get("home_name") or "").strip() or None,
        away_name=str(row.get("away_name") or "").strip() or None,
        home_country=str(row.get("home_country") or "").strip() or None,
        away_country=str(row.get("away_country") or "").strip() or None,
        home_goals=hg,
        away_goals=ag,
        is_neutral_venue=False,
        is_final=True,
        et_raw=str(row.get("et") or "").strip() or None,
        pen_raw=str(row.get("pen") or "").strip() or None,
    )


def deduplicate_clubelo_matches(matches: Sequence[ClubEloMatchInput]) -> list[ClubEloMatchInput]:
    """Deduplicate overlapping rows across clubelo_club_match and clubelo_result.

    Prefers `clubelo_result` (explicit home_key/away_key) when identical match tuples appear.
    """
    chosen: dict[tuple[date, str, str, int | None, int | None], ClubEloMatchInput] = {}
    ordered = sorted(
        matches,
        key=lambda m: (
            0 if m.origin_table == "clubelo_result" else 1,
            m.match_date,
            m.home_club_key,
            m.away_club_key,
            m.match_key,
        ),
    )
    for m in ordered:
        if not m.is_final or m.home_goals is None or m.away_goals is None:
            continue
        dedup_key = (m.match_date, m.home_club_key, m.away_club_key, m.home_goals, m.away_goals)
        if dedup_key not in chosen:
            chosen[dedup_key] = m
        elif m.is_neutral_venue and not chosen[dedup_key].is_neutral_venue:
            chosen[dedup_key] = m
    return sorted(chosen.values(), key=lambda m: (m.match_date, m.home_club_key, m.away_club_key, m.match_key))


def _load_canonical_backbone_context(
    store: IdentityStore,
) -> tuple[
    dict[str, dict[str, Any]],
    dict[str, dict[str, Any]],
    dict[str, list[str]],
    dict[tuple[date, str, str, str], list[dict[str, Any]]],
]:
    """Load canonical teams, matches, team name aliases, and date index from IdentityStore."""
    team_rows = store.con.execute(
        """
        SELECT ct.team_entity_id, ct.club_entity_id, ct.team_kind, ct.gender, ct.age_group,
               ct.country_code, ct.display_name, ct.is_provisional, ct.confirmed_match_signatures
        FROM club_team ct
        JOIN entity e ON e.entity_id = ct.team_entity_id
        WHERE e.status IN ('active', 'provisional')
        """
    ).fetchall()
    teams: dict[str, dict[str, Any]] = {}
    aliases_by_team: dict[str, set[str]] = defaultdict(set)
    for tid, cid, tkind, gender, age_group, cc, dname, is_prov, conf_sigs in team_rows:
        tid_s = str(tid)
        teams[tid_s] = {
            "team_entity_id": tid_s,
            "club_entity_id": str(cid) if cid else None,
            "team_kind": str(tkind or "first").lower(),
            "gender": str(gender or "male").lower(),
            "age_group": str(age_group or "senior").lower(),
            "country_code": normalize_country_code(str(cc)) if cc else None,
            "display_name": str(dname or ""),
            "is_provisional": bool(is_prov),
            "confirmed_match_signatures": int(conf_sigs or 0),
        }
        if dname:
            norm = normalize_team_name(str(dname))
            if norm:
                aliases_by_team[tid_s].add(norm)

    # Also harvest historical canonical names from entity table for aliased team names.
    ent_rows = store.con.execute(
        "SELECT entity_id, canonical_name FROM entity WHERE entity_type = 'team' AND canonical_name IS NOT NULL"
    ).fetchall()
    for tid, cname in ent_rows:
        tid_s = str(tid)
        if tid_s in teams and cname:
            norm = normalize_team_name(str(cname))
            if norm:
                aliases_by_team[tid_s].add(norm)

    # Filter out female and youth/reserve teams from senior ClubElo matching,
    # keeping them indexed separately so invariants verify 0 cross-gender/age merges.
    m_rows = store.con.execute(
        """
        SELECT cm.match_entity_id, cm.home_team_entity_id, cm.away_team_entity_id,
               cm.match_date_utc, cm.home_score_regular, cm.away_score_regular,
               cm.match_status, cm.is_neutral_venue, COALESCE(cm.edge_case_tags_json, '[]'),
               COALESCE(cm.stratum, 'unknown'), cm.competition_entity_id
        FROM canonical_match cm
        JOIN entity e ON e.entity_id = cm.match_entity_id
        WHERE e.status IN ('active', 'provisional')
          AND cm.home_team_entity_id IS NOT NULL
          AND cm.away_team_entity_id IS NOT NULL
          AND cm.home_score_regular IS NOT NULL
          AND cm.away_score_regular IS NOT NULL
          AND cm.match_status IN ('completed', 'forfeit')
        ORDER BY cm.match_date_utc, cm.match_entity_id
        """
    ).fetchall()
    matches: dict[str, dict[str, Any]] = {}
    matches_by_date_bucket: dict[tuple[date, str, str, str], list[dict[str, Any]]] = defaultdict(list)
    for meid, htid, atid, mdate, hg, ag, mstatus, is_neut, tags_json, stratum, ceid in m_rows:
        ht = teams.get(str(htid))
        at = teams.get(str(atid))
        if not ht or not at:
            continue
        try:
            tags = json.loads(tags_json) if tags_json else []
        except (ValueError, TypeError):
            tags = []
        # Skip club friendlies (same rule as P1 signature confirmation)
        if "friendly" in tags and "national_team" not in tags:
            continue
        if ht["gender"] != at["gender"]:
            continue
        md = parse_iso_date(mdate)
        if md is None:
            continue
        info = {
            "match_entity_id": str(meid),
            "home_team_entity_id": str(htid),
            "away_team_entity_id": str(atid),
            "match_date_utc": md,
            "home_goals": int(hg),
            "away_goals": int(ag),
            "match_status": str(mstatus),
            "is_neutral_venue": bool(is_neut),
            "stratum": str(stratum),
            "competition_entity_id": str(ceid) if ceid else None,
            "gender": ht["gender"],
            "age_group": ht["age_group"],
            "team_kind": ht["team_kind"],
        }
        matches[str(meid)] = info
        matches_by_date_bucket[(md, ht["gender"], ht["age_group"], ht["team_kind"])].append(info)

    return (
        teams,
        matches,
        {k: sorted(v) for k, v in aliases_by_team.items()},
        matches_by_date_bucket,
    )


def _load_manual_clubelo_overrides(
    store: IdentityStore,
) -> dict[SourceRefKey, str]:
    """Load explicit manual_override link/promote_provisional targeting ClubElo clubs."""
    rows = store.con.execute(
        """
        SELECT source_system, source_id_type, source_scope, source_id,
               target_entity_id, action
        FROM manual_override
        WHERE source_system = 'clubelo'
          AND action IN ('link', 'promote_provisional')
          AND target_entity_id IS NOT NULL
        ORDER BY created_at ASC, override_id ASC
        """
    ).fetchall()
    out: dict[SourceRefKey, str] = {}
    for ss, sit, scp, sid, target_eid, _action in rows:
        k = SourceRefKey(str(ss), str(sit), str(scp), str(sid))
        out[k] = store.resolve_redirect(str(target_eid))
    return out


def _build_opponent_name_seeds(
    clubs: Mapping[SourceRefKey, ClubEloClubInput],
    teams: Mapping[str, dict[str, Any]],
    aliases_by_team: Mapping[str, Sequence[str]],
) -> dict[SourceRefKey, str]:
    """Generate TEMPORARY candidate opponent seeds strictly for NON-tilde clubs.

    CRITICAL: Never returns a seed for `~CC:Name` clubs, and seeds are NEVER
    used to auto-merge any ClubElo club — only to bootstrap opponent equivalence
    inside the match-signature loop.
    """
    # Index eligible senior male canonical teams by (norm_name, country) and unique norm_name
    by_name_cc: dict[tuple[str, str], set[str]] = defaultdict(set)
    by_name: dict[str, set[str]] = defaultdict(set)
    by_cc: dict[str, list[tuple[str, str]]] = defaultdict(list)
    for tid, tinfo in teams.items():
        if tinfo["gender"] != "male" or tinfo["age_group"] != "senior" or tinfo["team_kind"] != "first":
            continue
        cc = tinfo["country_code"] or ""
        for norm in aliases_by_team.get(tid, ()):
            if not norm:
                continue
            by_name[norm].add(tid)
            if cc:
                by_name_cc[(norm, cc)].add(tid)
                by_cc[cc].append((norm, tid))

    seeds: dict[SourceRefKey, str] = {}
    for rk, club in sorted(clubs.items()):
        # Strictly forbid generating name seeds for ~CC:Name quarantined clubs.
        if club.is_tilde_quarantined:
            continue
        cc = club.country_code or ""
        raw_names = [n for n in (club.name, club.manifest_club_name, club.slug) if n]
        matched_tids: set[str] = set()
        for rn in raw_names:
            norm = normalize_team_name(rn)
            if not norm:
                continue
            if cc and (norm, cc) in by_name_cc:
                matched_tids |= by_name_cc[(norm, cc)]
            elif norm in by_name and len(by_name[norm]) == 1:
                cand_tid = next(iter(by_name[norm]))
                cand_cc = teams[cand_tid]["country_code"] or ""
                if not cc or not cand_cc or cc == cand_cc:
                    matched_tids.add(cand_tid)
        if len(matched_tids) == 1:
            seeds[rk] = next(iter(matched_tids))
            continue
        if len(matched_tids) > 1:
            confirmed_tids = [
                t for t in matched_tids if int(teams[t].get("confirmed_match_signatures", 0)) > 0
            ]
            if len(confirmed_tids) == 1:
                seeds[rk] = confirmed_tids[0]
                continue
        # Mild country-scoped fuzzy opponent seed (never a merge — still needs >= N match signatures)
        if cc and cc in by_cc and club.name:
            norm_q = normalize_team_name(club.name)
            if len(norm_q) >= 4:
                scored: dict[str, float] = {}
                for norm_t, tid in by_cc[cc]:
                    if norm_q in norm_t or norm_t in norm_q:
                        sc = min(len(norm_q), len(norm_t)) / max(len(norm_q), len(norm_t))
                        if sc >= 0.72:
                            scored[tid] = max(scored.get(tid, 0.0), 0.90)
                    else:
                        sc = fuzz.token_sort_ratio(norm_q, norm_t) / 100.0
                        if sc >= 0.88:
                            scored[tid] = max(scored.get(tid, 0.0), sc)
                if scored:
                    best_overall = max(scored.values())
                    confirmed_scored = {
                        tid: sc
                        for tid, sc in scored.items()
                        if int(teams[tid].get("confirmed_match_signatures", 0)) > 0
                    }
                    pool = (
                        confirmed_scored
                        if confirmed_scored and max(confirmed_scored.values()) >= best_overall - 0.02
                        else scored
                    )
                    best_tid, best_sc = max(pool.items(), key=lambda x: (x[1], x[0]))
                    second_sc = sorted(pool.values(), reverse=True)[1] if len(pool) > 1 else 0.0
                    if best_sc - second_sc >= 0.08:
                        seeds[rk] = best_tid
    return seeds


def _filter_ambiguous_participations(
    participations: Sequence[MatchParticipation],
    team_equiv_fn,
    *,
    window_days: int,
) -> tuple[list[MatchParticipation], int]:
    """Exclude ambiguous matches (league/cup repeats sharing date+-window, opponent, score, side).

    Returns (unambiguous_participations, excluded_count).
    """
    sig_groups: dict[tuple[str, str, str, str, int, int], list[MatchParticipation]] = defaultdict(list)
    for p in participations:
        if p.goals_for is None or p.goals_against is None:
            continue
        opp_eq = team_equiv_fn(p.opponent_ref)
        sig_groups[(p.source_system, p.team_ref, p.side, opp_eq, int(p.goals_for), int(p.goals_against))].append(p)

    ambiguous_match_refs: set[tuple[str, str, str]] = set()
    for grp in sig_groups.values():
        if len(grp) < 2:
            continue
        grp_sorted = sorted(grp, key=lambda x: (x.match_date_utc, x.match_ref))
        for i in range(len(grp_sorted) - 1):
            a, b = grp_sorted[i], grp_sorted[i + 1]
            if a.match_ref == b.match_ref:
                continue
            if abs((b.match_date_utc - a.match_date_utc).days) <= window_days:
                ambiguous_match_refs.add((a.source_system, a.team_ref, a.match_ref))
                ambiguous_match_refs.add((b.source_system, b.team_ref, b.match_ref))

    kept: list[MatchParticipation] = []
    excluded = 0
    for p in participations:
        if (p.source_system, p.team_ref, p.match_ref) in ambiguous_match_refs:
            excluded += 1
        else:
            kept.append(p)
    return kept, excluded


def _build_all_participations(
    canonical_matches: Mapping[str, dict[str, Any]],
    deduped_clubelo_matches: Sequence[ClubEloMatchInput],
    club_key_to_ref: Mapping[str, SourceRefKey],
) -> list[MatchParticipation]:
    parts: list[MatchParticipation] = []
    for mid, m in sorted(canonical_matches.items()):
        # Only senior male first teams participate in ClubElo signature alignment
        if m["gender"] != "male" or m["age_group"] != "senior" or m["team_kind"] != "first":
            continue
        parts.append(
            MatchParticipation(
                team_ref=m["home_team_entity_id"],
                source_system="canonical",
                match_ref=mid,
                match_date_utc=m["match_date_utc"],
                side="home",
                opponent_ref=m["away_team_entity_id"],
                goals_for=m["home_goals"],
                goals_against=m["away_goals"],
                is_neutral_venue=m["is_neutral_venue"],
                competition_entity_id=m["competition_entity_id"],
                match_status=m["match_status"],
                gender=m["gender"],
                age_group=m["age_group"],
                team_kind=m["team_kind"],
            )
        )
        parts.append(
            MatchParticipation(
                team_ref=m["away_team_entity_id"],
                source_system="canonical",
                match_ref=mid,
                match_date_utc=m["match_date_utc"],
                side="away",
                opponent_ref=m["home_team_entity_id"],
                goals_for=m["away_goals"],
                goals_against=m["home_goals"],
                is_neutral_venue=m["is_neutral_venue"],
                competition_entity_id=m["competition_entity_id"],
                match_status=m["match_status"],
                gender=m["gender"],
                age_group=m["age_group"],
                team_kind=m["team_kind"],
            )
        )

    for m in deduped_clubelo_matches:
        if m.home_goals is None or m.away_goals is None:
            continue
        h_ref = club_key_to_ref.get(m.home_club_key)
        a_ref = club_key_to_ref.get(m.away_club_key)
        if h_ref is None or a_ref is None:
            continue
        h_tok = h_ref.as_token()
        a_tok = a_ref.as_token()
        parts.append(
            MatchParticipation(
                team_ref=h_tok,
                source_system="clubelo",
                match_ref=m.match_key,
                match_date_utc=m.match_date,
                side="home",
                opponent_ref=a_tok,
                goals_for=m.home_goals,
                goals_against=m.away_goals,
                is_neutral_venue=m.is_neutral_venue,
                competition_entity_id=None,
                match_status="completed",
                gender="male",
                age_group="senior",
                team_kind="first",
            )
        )
        parts.append(
            MatchParticipation(
                team_ref=a_tok,
                source_system="clubelo",
                match_ref=m.match_key,
                match_date_utc=m.match_date,
                side="away",
                opponent_ref=h_tok,
                goals_for=m.away_goals,
                goals_against=m.home_goals,
                is_neutral_venue=m.is_neutral_venue,
                competition_entity_id=None,
                match_status="completed",
                gender="male",
                age_group="senior",
                team_kind="first",
            )
        )
    return parts


def _load_existing_clubelo_pair_keys(
    store: IdentityStore,
) -> set[tuple[str, str, str, str, str, str, str, str, str]]:
    rows = store.con.execute(
        """
        SELECT entity_type,
               left_source_system, left_source_id_type, left_source_scope, left_source_id,
               right_source_system, right_source_id_type, right_source_scope, right_source_id
        FROM candidate_pair
        WHERE left_source_system = 'clubelo' OR right_source_system = 'clubelo'
        """
    ).fetchall()
    return {tuple(str(x) for x in r) for r in rows}


def _existing_clubelo_match_index(store: IdentityStore) -> dict[SourceRefKey, str]:
    rows = store.con.execute(
        """
        SELECT source_system, source_id_type, source_scope, source_id, entity_id
        FROM source_ref_current
        WHERE source_system = 'clubelo'
        """
    ).fetchall()
    return {
        SourceRefKey(str(r[0]), str(r[1]), str(r[2]), str(r[3])): str(r[4])
        for r in rows
    }


def verify_clubelo_invariants(
    store: IdentityStore,
    *,
    min_match_signatures: int = 3,
) -> dict[str, Any]:
    """Verify P3 ClubElo hard invariants over persisted store."""
    # 1. Zero ClubElo player edges or candidate pairs
    clubelo_player_refs = int(
        store.con.execute(
            """
            SELECT COUNT(*) FROM source_ref_current
            WHERE source_system = 'clubelo' AND entity_type = 'player'
            """
        ).fetchone()[0]
    )
    clubelo_player_pairs = int(
        store.con.execute(
            """
            SELECT COUNT(*) FROM candidate_pair
            WHERE entity_type = 'player'
              AND (left_source_system = 'clubelo' OR right_source_system = 'clubelo')
            """
        ).fetchone()[0]
    )

    # 2. Zero ~CC:Name provisional clubs auto-merged by name (must be standalone provisional OR
    #    backed by >= min_match_signatures match signatures OR manual_override)
    tilde_rows = store.con.execute(
        """
        SELECT r.source_id, r.entity_id, r.link_method, r.decision_id, e.is_provisional, e.status
        FROM source_ref_current r
        JOIN entity e ON e.entity_id = r.entity_id
        WHERE r.source_system = 'clubelo'
          AND r.entity_type = 'team'
          AND r.source_id LIKE '~%'
        """
    ).fetchall()
    tilde_name_only_violations = 0
    tilde_quarantined = 0
    tilde_promoted = 0
    for sid, eid, method, dec_id, is_prov, status in tilde_rows:
        # Check if entity is shared with any non-clubelo source
        other_src = int(
            store.con.execute(
                """
                SELECT COUNT(*) FROM source_ref_current
                WHERE entity_id = ? AND source_system <> 'clubelo'
                """,
                [eid],
            ).fetchone()[0]
        )
        if other_src == 0:
            tilde_quarantined += 1
        else:
            tilde_promoted += 1
            if str(method) not in ("clubelo_match_signatures", "manual_override"):
                tilde_name_only_violations += 1
            elif str(method) == "clubelo_match_signatures":
                d_row = store.con.execute(
                    "SELECT details_json FROM decision_log WHERE decision_id = ?",
                    [dec_id],
                ).fetchone()
                sigs = 0
                if d_row and d_row[0]:
                    try:
                        sigs = int(json.loads(d_row[0]).get("match_signatures", 0))
                    except (ValueError, TypeError):
                        sigs = 0
                if sigs < min_match_signatures:
                    tilde_name_only_violations += 1

    # 3. Gender/age isolation across ClubElo-linked teams
    gender_age_violations = int(
        store.con.execute(
            """
            SELECT COUNT(*)
            FROM source_ref_current r
            JOIN club_team ct ON ct.team_entity_id = r.entity_id
            WHERE r.source_system = 'clubelo'
              AND r.entity_type = 'team'
              AND (ct.gender = 'female' OR ct.age_group NOT IN ('senior', 'unknown'))
            """
        ).fetchone()[0]
    )

    # 4. Same-source duplicate ClubElo team or match IDs on one entity (without manual override)
    same_source_dups = int(
        store.con.execute(
            """
            SELECT COUNT(*) FROM (
                SELECT entity_id, source_id_type, source_scope, COUNT(DISTINCT source_id) AS cnt
                FROM source_ref_current
                WHERE source_system = 'clubelo'
                GROUP BY 1, 2, 3
                HAVING COUNT(DISTINCT source_id) > 1
            )
            """
        ).fetchone()[0]
    )

    # 5. Decision & evidence coverage for active ClubElo assertions
    missing_decisions = int(
        store.con.execute(
            """
            SELECT COUNT(*) FROM source_ref_current r
            WHERE r.source_system = 'clubelo'
              AND NOT EXISTS (SELECT 1 FROM decision_log d WHERE d.decision_id = r.decision_id)
            """
        ).fetchone()[0]
    )
    missing_evidence = int(
        store.con.execute(
            """
            SELECT COUNT(*) FROM source_ref_current r
            WHERE r.source_system = 'clubelo'
              AND NOT EXISTS (SELECT 1 FROM evidence e WHERE e.candidate_pair_id = r.decision_id)
              AND NOT EXISTS (
                  SELECT 1 FROM decision_log d
                  JOIN evidence e ON e.candidate_pair_id = json_extract_string(d.details_json, '$.evidence_candidate_pair_id')
                  WHERE d.decision_id = r.decision_id
              )
            """
        ).fetchone()[0]
    )

    all_ok = (
        clubelo_player_refs == 0
        and clubelo_player_pairs == 0
        and tilde_name_only_violations == 0
        and gender_age_violations == 0
        and same_source_dups == 0
        and missing_decisions == 0
        and missing_evidence == 0
    )
    return {
        "clubelo_player_refs": clubelo_player_refs,
        "clubelo_player_pairs": clubelo_player_pairs,
        "tilde_quarantined": tilde_quarantined,
        "tilde_promoted": tilde_promoted,
        "tilde_name_only_violations": tilde_name_only_violations,
        "gender_age_violations": gender_age_violations,
        "same_source_duplicate_violations": same_source_dups,
        "missing_decision_ids": missing_decisions,
        "missing_evidence_rows": missing_evidence,
        "all_ok": all_ok,
    }


def run_clubelo_resolution(
    store: IdentityStore,
    clubs: Sequence[ClubEloClubInput],
    matches: Sequence[ClubEloMatchInput],
    *,
    run_id: str = "p3_clubelo",
    min_match_signatures: int | None = None,
    window_days: int | None = None,
    min_margin: float | None = None,
    max_iterations: int = 5,
    verify_invariants: bool = True,
) -> ClubEloResolutionResult:
    """Resolve ClubElo clubs and matches against P1 canonical backbone in IdentityStore."""
    t0 = time.monotonic()
    policy = load_policy()
    policy_ver = str(policy["policy_version"])
    n_min = int(
        min_match_signatures
        if min_match_signatures is not None
        else policy["thresholds"]["clubelo_min_match_signatures"]
    )
    win_days = int(
        window_days if window_days is not None else policy["thresholds"]["match_date_window_days"]
    )
    margin_min = float(
        min_margin if min_margin is not None else policy["thresholds"]["min_candidate_margin"]
    )

    result = ClubEloResolutionResult()

    # Deterministic dedup of incoming clubs
    club_by_ref: dict[SourceRefKey, ClubEloClubInput] = {}
    club_key_to_ref: dict[str, SourceRefKey] = {}
    for c in sorted(clubs, key=lambda x: (x.ref_key, x.club_key)):
        rk = c.ref_key
        club_by_ref[rk] = c
        club_key_to_ref[c.club_key] = rk
        if c.slug and not c.is_tilde_quarantined:
            club_key_to_ref.setdefault(c.slug, rk)

    # Ensure slugless ~CC:Name opponents appearing in match rows are registered as quarantined inputs
    deduped_matches = deduplicate_clubelo_matches(matches)
    result.matches_deduped = len(deduped_matches)
    for m in deduped_matches:
        for ck, sl, nm, cc in (
            (m.home_club_key, m.home_slug, m.home_name, m.home_country),
            (m.away_club_key, m.away_slug, m.away_name, m.away_country),
        ):
            if ck not in club_key_to_ref:
                rk = clubelo_club_ref_key(ck, sl)
                club_key_to_ref[ck] = rk
                if rk not in club_by_ref:
                    club_by_ref[rk] = ClubEloClubInput(
                        club_key=ck,
                        slug=sl if not ck.startswith("~") else None,
                        name=nm or ck,
                        country=cc,
                        is_provisional=True,
                    )

    result.clubs_seen = len(club_by_ref)
    result.tilde_clubs_seen = sum(1 for c in club_by_ref.values() if c.is_tilde_quarantined)

    teams, canonical_matches, aliases_by_team, matches_by_date_bucket = _load_canonical_backbone_context(store)
    manual_overrides = _load_manual_clubelo_overrides(store)
    opp_name_seeds = _build_opponent_name_seeds(club_by_ref, teams, aliases_by_team)

    # Build raw participations for both canonical backbone and ClubElo
    raw_parts = _build_all_participations(canonical_matches, deduped_matches, club_key_to_ref)
    token_to_ref = {rk.as_token(): rk for rk in club_by_ref}

    # Iterative match-signature confirmation loop (shared P1 scorer!)
    confirmed_team_by_ref: dict[SourceRefKey, str] = {}
    confirmed_meta_by_ref: dict[SourceRefKey, dict[str, Any]] = {}

    # Seed ONLY explicit manual overrides as already confirmed (never name seeds!)
    for rk, target_eid in sorted(manual_overrides.items()):
        if rk in club_by_ref and target_eid in teams:
            confirmed_team_by_ref[rk] = target_eid
            confirmed_meta_by_ref[rk] = {
                "method": "manual_override",
                "confidence_tier": "A",
                "match_signatures": 0,
                "direct_count": 0,
                "neutral_swapped_count": 0,
                "margin_vs_second": 1.0,
                "sample_pairs": [],
            }
            if club_by_ref[rk].is_tilde_quarantined:
                result.tilde_clubs_promoted_by_override += 1

    # Also track any non-conflicting already-persisted links in store to stay stable across reruns
    existing_assertions = store._latest_assertions()
    existing_redirects = {
        str(r[0]): str(r[1])
        for r in store.con.execute("SELECT old_entity_id, current_entity_id FROM redirect").fetchall()
    }
    def _follow_redir(eid: str) -> str:
        seen: set[str] = set()
        cur = eid
        while cur in existing_redirects and cur not in seen:
            seen.add(cur)
            cur = existing_redirects[cur]
        return cur

    used_team_eids: set[str] = set(confirmed_team_by_ref.values())
    persisted_ce_by_team_eid: dict[str, set[SourceRefKey]] = defaultdict(set)
    for ek, ep in existing_assertions.items():
        if ek.source_system == "clubelo" and ep.get("entity_type") == "team" and ep.get("status") == "active":
            persisted_ce_by_team_eid[_follow_redir(str(ep["entity_id"]))].add(ek)
    review_queue_pending: list[dict[str, Any]] = []
    near_miss_best: dict[SourceRefKey, dict[str, Any]] = {}
    excluded_total = 0

    for iteration in range(1, max_iterations + 1):
        result.iterations_run = iteration
        # Opponent equivalence: confirmed canonical team_entity_id first;
        # for NON-tilde clubs ONLY, temporary opponent name seed helps bootstrap Round 1.
        def _opp_equiv(ref_tok: str) -> str:
            if ref_tok in teams:
                return ref_tok
            rk = token_to_ref.get(ref_tok)
            if rk is None:
                return ref_tok
            if rk in confirmed_team_by_ref:
                return confirmed_team_by_ref[rk]
            if not club_by_ref[rk].is_tilde_quarantined and rk in opp_name_seeds:
                return opp_name_seeds[rk]
            return ref_tok

        def _strict_confirmed_equiv(ref_tok: str) -> str:
            if ref_tok in teams:
                return ref_tok
            rk = token_to_ref.get(ref_tok)
            if rk is not None and rk in confirmed_team_by_ref:
                return confirmed_team_by_ref[rk]
            return ref_tok

        # Run signature scoring against BOTH opponent-seeded (non-tilde only) and
        # strictly confirmed canonical opponents (mandatory for ~CC:Name promotion!).
        unambig_parts, exc_cnt = _filter_ambiguous_participations(
            raw_parts, _opp_equiv, window_days=win_days
        )
        if iteration == 1:
            excluded_total = exc_cnt

        scores_general = score_team_match_signatures(
            unambig_parts,
            _opp_equiv,
            window_days=win_days,
            min_signatures=n_min,
            allow_neutral_swapped=True,
        )
        unambig_strict, _ = _filter_ambiguous_participations(
            raw_parts, _strict_confirmed_equiv, window_days=win_days
        )
        scores_strict = score_team_match_signatures(
            unambig_strict,
            _strict_confirmed_equiv,
            window_days=win_days,
            min_signatures=n_min,
            allow_neutral_swapped=True,
        )

        # Group candidate canonical team_entity_ids per ClubElo club
        def _collect_cands(score_map: dict[tuple[str, str], dict[str, Any]]) -> dict[SourceRefKey, list[tuple[int, float, str, dict[str, Any]]]]:
            grouped: dict[SourceRefKey, list[tuple[int, float, str, dict[str, Any]]]] = defaultdict(list)
            for (l_tok, r_tok), info in score_map.items():
                if l_tok in token_to_ref and r_tok in teams:
                    rk, tid = token_to_ref[l_tok], r_tok
                elif r_tok in token_to_ref and l_tok in teams:
                    rk, tid = token_to_ref[r_tok], l_tok
                else:
                    continue
                grouped[rk].append((int(info["count"]), float(info["weight_sum"]), tid, info))
            for rk in grouped:
                grouped[rk].sort(key=lambda x: (-x[0], -x[1], x[2]))
            return grouped

        cands_general = _collect_cands(scores_general)
        cands_strict = _collect_cands(scores_strict)

        # Proposed best team per ClubElo club (enforce >= N, margin >= margin_min,
        # strict confirmed opponents for ~CC:Name, and gender/age isolation).
        proposed_by_club: dict[SourceRefKey, tuple[int, float, str, float, dict[str, Any]]] = {}
        for rk in sorted(club_by_ref):
            if rk in confirmed_team_by_ref:
                continue
            club = club_by_ref[rk]
            # CRITICAL: ~CC:Name promotion ONLY looks at scores_strict (confirmed opponents!)
            cands = cands_strict.get(rk, []) if club.is_tilde_quarantined else cands_general.get(rk, [])
            if not cands:
                continue
            best_cnt, best_w, best_tid, best_info = cands[0]
            t_info = teams[best_tid]
            # Gender / age / team_kind hard isolation
            if t_info["gender"] != "male" or t_info["age_group"] != "senior" or t_info["team_kind"] != "first":
                continue
            second_cnt = cands[1][0] if len(cands) > 1 else 0
            margin = (best_cnt - second_cnt) / max(best_cnt, 1)
            if best_cnt < n_min:
                prev_nm = near_miss_best.get(rk)
                if prev_nm is None or best_cnt > prev_nm["count"]:
                    near_miss_best[rk] = {
                        "target_tid": best_tid,
                        "count": best_cnt,
                        "margin": round(margin, 4),
                        "sample_pairs": best_info["sample_pairs"],
                    }
                continue
            if second_cnt >= 2 and margin < margin_min:
                review_queue_pending.append(
                    {
                        "reason_code": "ambiguous_match_signatures",
                        "left_ref": rk.as_token(),
                        "right_ref": best_tid,
                        "details": {
                            "best_sigs": best_cnt,
                            "second_sigs": second_cnt,
                            "margin": round(margin, 4),
                            "second_tid": cands[1][2],
                        },
                    }
                )
                continue
            # Require strict confirmed opponent support for Round >= 2 or ~CC:Name
            if club.is_tilde_quarantined:
                # Already guaranteed from cands_strict
                pass
            proposed_by_club[rk] = (best_cnt, best_w, best_tid, margin, best_info)

        # Enforce 1-to-1 exclusivity (same-source duplicate guard):
        # Two distinct ClubElo clubs may NOT auto-merge onto the same team_entity_id.
        claims_by_tid: dict[str, list[tuple[SourceRefKey, int, float, float, dict[str, Any]]]] = defaultdict(list)
        for rk, (cnt, w, tid, margin, info) in proposed_by_club.items():
            if tid in used_team_eids or bool(persisted_ce_by_team_eid.get(tid, set()) - {rk}):
                # Already claimed by another ClubElo club (persisted or earlier round) -> route to review
                review_queue_pending.append(
                    {
                        "reason_code": "same_source_duplicate_id",
                        "left_ref": rk.as_token(),
                        "right_ref": tid,
                        "details": {"match_signatures": cnt, "already_claimed_team": tid},
                    }
                )
                continue
            claims_by_tid[tid].append((rk, cnt, w, margin, info))

        added_this_round = 0
        for tid in sorted(claims_by_tid):
            claimants = sorted(
                claims_by_tid[tid],
                key=lambda x: (-x[1], -x[2], x[0]),
            )
            winner_rk, win_cnt, win_w, win_margin, win_info = claimants[0]
            if len(claimants) > 1:
                runner_cnt = claimants[1][1]
                claim_margin = (win_cnt - runner_cnt) / max(win_cnt, 1)
                if claim_margin < margin_min:
                    # Too close -> hold all claimants for review rather than guessing
                    for rk_c, cnt_c, _, _, _ in claimants:
                        review_queue_pending.append(
                            {
                                "reason_code": "same_source_duplicate_id",
                                "left_ref": rk_c.as_token(),
                                "right_ref": tid,
                                "details": {
                                    "match_signatures": cnt_c,
                                    "rival_count": len(claimants),
                                    "claim_margin": round(claim_margin, 4),
                                },
                            }
                        )
                    continue
                for loser_rk, loser_cnt, _, _, _ in claimants[1:]:
                    review_queue_pending.append(
                        {
                            "reason_code": "same_source_duplicate_id",
                            "left_ref": loser_rk.as_token(),
                            "right_ref": tid,
                            "details": {
                                "match_signatures": loser_cnt,
                                "winner_ref": winner_rk.as_token(),
                                "winner_sigs": win_cnt,
                            },
                        }
                    )
            confirmed_team_by_ref[winner_rk] = tid
            used_team_eids.add(tid)
            confirmed_meta_by_ref[winner_rk] = {
                "method": "clubelo_match_signatures",
                "confidence_tier": "A" if win_cnt >= n_min * 2 and win_margin >= 0.5 else "B",
                "match_signatures": win_cnt,
                "weight_sum": win_w,
                "direct_count": win_info["direct_count"],
                "neutral_swapped_count": win_info["neutral_swapped_count"],
                "margin_vs_second": round(win_margin, 4),
                "sample_pairs": win_info["sample_pairs"],
                "iteration": iteration,
            }
            if club_by_ref[winner_rk].is_tilde_quarantined:
                result.tilde_clubs_promoted_by_matches += 1
            added_this_round += 1

        if added_this_round == 0:
            break

    result.ambiguous_signature_rows_excluded = excluded_total

    # Collect existing candidate pair keys so reruns emit 0 duplicate rows
    existing_cp_keys = _load_existing_clubelo_pair_keys(store)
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

    provisional_promotions: list[tuple[str, str, str, datetime]] = []

    buf = BulkWriteBuffer(store)
    buf.preload()
    store._buffer = buf
    try:
        # 1. Persist confirmed ClubElo clubs onto their canonical team_entity_id
        for rk in sorted(club_by_ref):
            club = club_by_ref[rk]
            prev = existing_assertions.get(rk)
            already_active_eid = (
                _follow_redir(prev["entity_id"])
                if prev is not None and prev["status"] == "active"
                else None
            )

            if rk in confirmed_team_by_ref:
                target_tid = confirmed_team_by_ref[rk]
                meta = confirmed_meta_by_ref[rk]
                result.clubs_linked_to_canonical += 1

                # Idempotency: if already active on the exact canonical team_entity_id, zero writes!
                if already_active_eid == target_tid:
                    agg_stats["unchanged"] += 1
                    continue

                # Build anchor key from canonical team's existing source_ref_current so
                # reconcile_cluster attaches clubelo to target_tid without allocating a new ID.
                anchor_row = store.con.execute(
                    """
                    SELECT source_system, source_id_type, source_scope, source_id
                    FROM source_ref_current
                    WHERE entity_id = ? AND source_system <> 'clubelo'
                    ORDER BY source_system, source_id_type, source_scope, source_id
                    LIMIT 1
                    """,
                    [target_tid],
                ).fetchone()
                canon_ref_key = (
                    SourceRefKey(str(anchor_row[0]), str(anchor_row[1]), str(anchor_row[2]), str(anchor_row[3]))
                    if anchor_row
                    else SourceRefKey("canonical", "team_entity_id", "global", target_tid)
                )

                cp_tuple = (
                    "team",
                    rk.source_system, rk.source_id_type, rk.source_scope, rk.source_id,
                    canon_ref_key.source_system, canon_ref_key.source_id_type, canon_ref_key.source_scope, canon_ref_key.source_id,
                )
                cp_id = f"cnd_{str(ULID()).lower()}"
                prob = min(0.9999, 0.995 + 0.0005 * min(meta["match_signatures"], 9)) if meta["method"] == "clubelo_match_signatures" else 1.0
                if cp_tuple not in existing_cp_keys:
                    record_candidate_pair(
                        store,
                        run_id=run_id,
                        entity_type="team",
                        left_key=rk,
                        right_key=canon_ref_key,
                        stratum="top_leagues" if club.level == 1 else "lower_leagues",
                        raw_score=float(meta["match_signatures"]),
                        calibrated_probability=prob,
                        margin_vs_second=float(meta["margin_vs_second"]),
                        confidence_tier=meta["confidence_tier"],
                        decision_status="accepted",
                        features={
                            "method": meta["method"],
                            "match_signatures": meta["match_signatures"],
                            "direct_count": meta["direct_count"],
                            "neutral_swapped_count": meta["neutral_swapped_count"],
                            "club_key": club.club_key,
                            "is_tilde_quarantined": club.is_tilde_quarantined,
                            "sample_pairs": meta["sample_pairs"][:3],
                        },
                        candidate_pair_id=cp_id,
                    )
                    existing_cp_keys.add(cp_tuple)
                    record_evidence(
                        store,
                        candidate_pair_id=cp_id,
                        evidence_source="match_signature" if meta["method"] == "clubelo_match_signatures" else "manual_override",
                        evidence_type=meta["method"],
                        weight=float(meta["match_signatures"]),
                        supports_link=True,
                        payload={
                            "match_signatures": meta["match_signatures"],
                            "margin_vs_second": meta["margin_vs_second"],
                            "club_key": club.club_key,
                            "sample_pairs": meta["sample_pairs"][:3],
                        },
                    )
                    agg_stats["evidence_rows"] += 1

                # Persist source_ref_assertion + decision_log directly onto target_tid
                # (preserving canonical team's entity_id even if clubelo was never seen before).
                now = datetime.utcnow()
                if prev is not None:
                    prev_ts = store.con.execute(
                        """
                        SELECT MAX(asserted_at) FROM source_ref_assertion
                        WHERE source_system = ? AND source_id_type = ?
                          AND source_scope = ? AND source_id = ?
                        """,
                        [rk.source_system, rk.source_id_type, rk.source_scope, rk.source_id],
                    ).fetchone()[0]
                    if prev_ts is not None:
                        prev_naive = prev_ts.replace(tzinfo=None) if getattr(prev_ts, "tzinfo", None) else prev_ts
                        if prev_naive >= now:
                            now = prev_naive + timedelta(microseconds=1)
                dec_id = f"dec_{str(ULID()).lower()}"
                asrt_id = f"asr_{str(ULID()).lower()}"
                buf.rows["decision_log"].append(
                    (
                        dec_id,
                        "add_xref",
                        "team",
                        None,
                        target_tid,
                        rk.source_system,
                        rk.source_id_type,
                        rk.source_scope,
                        rk.source_id,
                        meta["confidence_tier"],
                        meta["method"],
                        json.dumps(
                            {
                                "match_signatures": meta["match_signatures"],
                                "margin_vs_second": meta["margin_vs_second"],
                                "is_tilde_quarantined": club.is_tilde_quarantined,
                                "evidence_candidate_pair_id": cp_id,
                            },
                            sort_keys=True,
                        ),
                        policy_ver,
                        CLUBELO_ALGO_VERSION,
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
                        target_tid,
                        "team",
                        "active",
                        meta["confidence_tier"],
                        meta["method"],
                        prob,
                        dec_id,
                        prev["assertion_id"] if prev else None,
                        now,
                        run_id,
                    )
                )
                agg_stats["added_xrefs"] += 1
                if already_active_eid is not None and already_active_eid != target_tid:
                    provisional_promotions.append((already_active_eid, target_tid, dec_id, now))
                # Also attach parent club ref onto club_team.club_entity_id if present
                # Note: kept strictly read-compatible with P1; no club merge is forced if missing.
            else:
                # Standalone provisional entity (strictly quarantined for ~CC:Name!)
                if club.is_tilde_quarantined:
                    result.tilde_clubs_quarantined += 1
                result.clubs_standalone_provisional += 1

                if already_active_eid is not None:
                    agg_stats["unchanged"] += 1
                    continue

                rec = SourceRefRecord(
                    key=rk,
                    entity_type="team",
                    canonical_name=club.name,
                    gender="male",
                    age_group="senior",
                    country_code=club.country_code,
                    is_provisional=True,
                    confidence_tier="D",
                    link_method="clubelo_provisional_quarantine" if club.is_tilde_quarantined else "clubelo_unconfirmed_standalone",
                    calibrated_probability=None,
                )
                _, st = reconcile_cluster(
                    store,
                    run_id,
                    "team",
                    [rec],
                    canonical_name=club.name,
                    gender="male",
                    age_group="senior",
                    country_code=club.country_code,
                    is_provisional=True,
                    reason_code="clubelo_provisional_quarantine" if club.is_tilde_quarantined else "clubelo_unconfirmed_standalone",
                    policy_version=policy_ver,
                    algorithm_version=CLUBELO_ALGO_VERSION,
                    existing_assertions_map=existing_assertions,
                    redirect_map=existing_redirects,
                )
                _merge_stats(st)

                # Record near-miss review item (1 <= signatures < N) without auto-merging
                nm = near_miss_best.get(rk)
                if nm is not None and nm["count"] >= 1:
                    review_queue_pending.append(
                        {
                            "reason_code": "clubelo_insufficient_match_signatures",
                            "left_ref": rk.as_token(),
                            "right_ref": nm["target_tid"],
                            "details": {
                                "match_signatures": nm["count"],
                                "required": n_min,
                                "is_tilde_quarantined": club.is_tilde_quarantined,
                                "club_name": club.name,
                            },
                        }
                    )

        # 2. Link ClubElo matches to canonical_match ONLY when BOTH home and away clubs are confirmed.
        cm_by_pair_date: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
        cm_by_pair_date_rev: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
        for mid, minfo in canonical_matches.items():
            if minfo["gender"] != "male" or minfo["age_group"] != "senior" or minfo["team_kind"] != "first":
                continue
            cm_by_pair_date[(minfo["home_team_entity_id"], minfo["away_team_entity_id"])].append(minfo)
            cm_by_pair_date_rev[(minfo["away_team_entity_id"], minfo["home_team_entity_id"])].append(minfo)

        used_match_eids: set[str] = set()
        for ek, ep in existing_assertions.items():
            if (
                (ek.source_system, ek.source_id_type, ek.source_scope) == ("clubelo", "match_key", "global")
                and ep.get("status") == "active"
            ):
                used_match_eids.add(_follow_redir(str(ep["entity_id"])))

        for m in deduped_matches:
            h_ref = club_key_to_ref.get(m.home_club_key)
            a_ref = club_key_to_ref.get(m.away_club_key)
            if h_ref is None or a_ref is None:
                continue
            h_tid = confirmed_team_by_ref.get(h_ref)
            a_tid = confirmed_team_by_ref.get(a_ref)
            if not h_tid or not a_tid:
                continue
            if m.home_goals is None or m.away_goals is None:
                continue

            hits: list[tuple[dict[str, Any], bool]] = []
            for cand in cm_by_pair_date.get((h_tid, a_tid), ()):
                if abs((cand["match_date_utc"] - m.match_date).days) <= win_days:
                    if cand["home_goals"] == m.home_goals and cand["away_goals"] == m.away_goals:
                        hits.append((cand, False))
            for cand in cm_by_pair_date_rev.get((h_tid, a_tid), ()):
                if (m.is_neutral_venue or cand["is_neutral_venue"]) and abs((cand["match_date_utc"] - m.match_date).days) <= win_days:
                    if cand["home_goals"] == m.away_goals and cand["away_goals"] == m.home_goals:
                        hits.append((cand, True))

            if len(hits) == 0:
                continue
            if len(hits) > 1:
                result.matches_ambiguous_skipped += 1
                review_queue_pending.append(
                    {
                        "reason_code": "clubelo_ambiguous_match_repeat",
                        "left_ref": f"clubelo:match_key:global:{m.match_key}",
                        "right_ref": ",".join(sorted(h[0]["match_entity_id"] for h in hits)),
                        "details": {
                            "match_date": m.match_date.isoformat(),
                            "score": f"{m.home_goals}-{m.away_goals}",
                            "candidate_count": len(hits),
                        },
                    }
                )
                continue

            target_cm, is_swapped = hits[0]
            target_mid = target_cm["match_entity_id"]
            m_rk = SourceRefKey("clubelo", "match_key", "global", m.match_key)
            prev_m = existing_assertions.get(m_rk)
            if prev_m is not None and prev_m["status"] == "active" and _follow_redir(prev_m["entity_id"]) == target_mid:
                result.matches_linked_to_canonical += 1
                agg_stats["unchanged"] += 1
                continue
            if target_mid in used_match_eids:
                agg_stats["unchanged"] += 1
                continue
            result.matches_linked_to_canonical += 1

            anchor_m = store.con.execute(
                """
                SELECT source_system, source_id_type, source_scope, source_id
                FROM source_ref_current
                WHERE entity_id = ? AND source_system <> 'clubelo'
                ORDER BY source_system, source_id_type, source_scope, source_id
                LIMIT 1
                """,
                [target_mid],
            ).fetchone()
            canon_m_key = (
                SourceRefKey(str(anchor_m[0]), str(anchor_m[1]), str(anchor_m[2]), str(anchor_m[3]))
                if anchor_m
                else SourceRefKey("canonical", "match_entity_id", "global", target_mid)
            )
            cp_id = f"cnd_{str(ULID()).lower()}"
            cp_tuple = (
                "match",
                m_rk.source_system, m_rk.source_id_type, m_rk.source_scope, m_rk.source_id,
                canon_m_key.source_system, canon_m_key.source_id_type, canon_m_key.source_scope, canon_m_key.source_id,
            )
            if cp_tuple not in existing_cp_keys:
                record_candidate_pair(
                    store,
                    run_id=run_id,
                    entity_type="match",
                    left_key=m_rk,
                    right_key=canon_m_key,
                    stratum=target_cm["stratum"],
                    raw_score=1.0 if not is_swapped else 0.8,
                    calibrated_probability=0.998 if not is_swapped else 0.995,
                    margin_vs_second=1.0,
                    confidence_tier="B",
                    decision_status="accepted",
                    features={
                        "origin_table": m.origin_table,
                        "date_diff_days": abs((target_cm["match_date_utc"] - m.match_date).days),
                        "score": f"{m.home_goals}-{m.away_goals}",
                        "neutral_swapped": is_swapped,
                        "home_team_entity_id": h_tid,
                        "away_team_entity_id": a_tid,
                    },
                    candidate_pair_id=cp_id,
                )
                existing_cp_keys.add(cp_tuple)
                record_evidence(
                    store,
                    candidate_pair_id=cp_id,
                    evidence_source="match_signature",
                    evidence_type="clubelo_match_exact",
                    weight=1.0 if not is_swapped else 0.8,
                    supports_link=True,
                    payload={
                        "match_date": m.match_date.isoformat(),
                        "canonical_date": target_cm["match_date_utc"].isoformat(),
                        "score": f"{m.home_goals}-{m.away_goals}",
                        "neutral_swapped": is_swapped,
                    },
                )
                agg_stats["evidence_rows"] += 1

            now = datetime.utcnow()
            dec_id = f"dec_{str(ULID()).lower()}"
            asrt_id = f"asr_{str(ULID()).lower()}"
            buf.rows["decision_log"].append(
                (
                    dec_id,
                    "add_xref",
                    "match",
                    None,
                    target_mid,
                    m_rk.source_system,
                    m_rk.source_id_type,
                    m_rk.source_scope,
                    m_rk.source_id,
                    "B",
                    "clubelo_match_exact",
                    json.dumps({"evidence_candidate_pair_id": cp_id, "origin_table": m.origin_table}, sort_keys=True),
                    policy_ver,
                    CLUBELO_ALGO_VERSION,
                    run_id,
                    "system",
                    now,
                )
            )
            buf.rows["source_ref_assertion"].append(
                (
                    asrt_id,
                    m_rk.source_system,
                    m_rk.source_id_type,
                    m_rk.source_scope,
                    m_rk.source_id,
                    target_mid,
                    "match",
                    "active",
                    "B",
                    "clubelo_match_exact",
                    0.998 if not is_swapped else 0.995,
                    dec_id,
                    prev_m["assertion_id"] if prev_m else None,
                    now,
                    run_id,
                )
            )
            used_match_eids.add(target_mid)
            agg_stats["added_xrefs"] += 1

        # 3. Emit deduplicated review items
        for rev in review_queue_pending:
            etype = "match" if rev["reason_code"] == "clubelo_ambiguous_match_repeat" else "team"
            _, created = add_review_item_deduped(
                store,
                queue="clubelo",
                entity_type=etype,
                reason_code=rev["reason_code"],
                run_id=run_id,
                left_ref=rev["left_ref"],
                right_ref=rev["right_ref"],
                details=rev["details"],
            )
            if created:
                result.review_items_created += 1

        buf.flush()
    finally:
        store._buffer = None

    for old_eid, raw_target_tid, dec_id, ts in provisional_promotions:
        target_tid = _follow_redir(raw_target_tid)
        if old_eid == target_tid:
            continue
        rem_active = int(
            store.con.execute(
                "SELECT COUNT(*) FROM source_ref_current WHERE entity_id = ?",
                [old_eid],
            ).fetchone()[0]
        )
        in_club_team = int(
            store.con.execute(
                "SELECT COUNT(*) FROM club_team WHERE team_entity_id = ?",
                [old_eid],
            ).fetchone()[0]
        )
        old_ent = store.con.execute(
            "SELECT status, is_provisional FROM entity WHERE entity_id = ?",
            [old_eid],
        ).fetchone()
        if (
            old_ent is not None
            and rem_active == 0
            and in_club_team == 0
            and str(old_ent[0]) in ("active", "provisional")
            and bool(old_ent[1])
        ):
            merge_dec_id = store._append_decision(
                action="merge",
                entity_type="team",
                subject_entity_id=old_eid,
                target_entity_id=target_tid,
                reason_code="clubelo_provisional_promoted_to_canonical",
                details={"source_add_xref_decision_id": dec_id},
                policy_version=policy_ver,
                algorithm_version=CLUBELO_ALGO_VERSION,
                run_id=run_id,
                actor="system",
                decided_at=ts,
            )
            store.con.execute(
                """
                UPDATE entity
                SET status = 'merged', merged_into_id = ?, updated_at = ?
                WHERE entity_id = ? AND status IN ('active', 'provisional')
                """,
                [target_tid, ts, old_eid],
            )
            collapsed_rows = store.con.execute(
                "SELECT old_entity_id FROM redirect WHERE current_entity_id = ?",
                [old_eid],
            ).fetchall()
            if collapsed_rows:
                store.con.execute(
                    """
                    UPDATE redirect
                    SET current_entity_id = ?, updated_at = ?
                    WHERE current_entity_id = ?
                    """,
                    [target_tid, ts, old_eid],
                )
                for (col_old_eid,) in collapsed_rows:
                    store.con.execute(
                        """
                        INSERT INTO change_feed (
                            event_id, run_id, event_type, entity_type,
                            old_entity_id, new_entity_id, decision_id,
                            payload_json, emitted_at
                        ) VALUES (?, ?, 'redirect_collapse', 'team', ?, ?, ?, ?, ?)
                        """,
                        [
                            f"chg_{str(ULID()).lower()}",
                            run_id,
                            str(col_old_eid),
                            target_tid,
                            merge_dec_id,
                            json.dumps({"collapsed_via": old_eid, "reason": "clubelo_provisional_promoted_to_canonical"}),
                            ts,
                        ],
                    )
            existing_red = store.con.execute(
                "SELECT 1 FROM redirect WHERE old_entity_id = ?",
                [old_eid],
            ).fetchone()
            if existing_red is None:
                store.con.execute(
                    """
                    INSERT INTO redirect (
                        old_entity_id, current_entity_id, entity_type,
                        reason, decision_id, created_at, updated_at
                    ) VALUES (?, ?, 'team', 'clubelo_provisional_promoted_to_canonical', ?, ?, ?)
                    """,
                    [old_eid, target_tid, merge_dec_id, ts, ts],
                )
            else:
                store.con.execute(
                    """
                    UPDATE redirect
                    SET current_entity_id = ?, reason = 'clubelo_provisional_promoted_to_canonical',
                        decision_id = ?, updated_at = ?
                    WHERE old_entity_id = ?
                    """,
                    [target_tid, merge_dec_id, ts, old_eid],
                )
            store.con.execute(
                """
                INSERT INTO change_feed (
                    event_id, run_id, event_type, entity_type,
                    old_entity_id, new_entity_id, decision_id,
                    payload_json, emitted_at
                ) VALUES (?, ?, 'merge', 'team', ?, ?, ?, ?, ?)
                """,
                [
                    f"chg_{str(ULID()).lower()}",
                    run_id,
                    old_eid,
                    target_tid,
                    merge_dec_id,
                    json.dumps({"reason": "clubelo_provisional_promoted_to_canonical", "source_add_xref_decision_id": dec_id}),
                    ts,
                ],
            )

    result.store_stats = agg_stats
    if verify_invariants:
        result.invariants = verify_clubelo_invariants(store, min_match_signatures=n_min)
    result.wall_seconds = round(time.monotonic() - t0, 3)
    return result
