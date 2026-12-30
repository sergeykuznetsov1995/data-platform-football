"""Shared typed models, strict DOB/namespace guards, name/geo helpers, and P4a invariants (#2890)."""

from __future__ import annotations

import json
import math
import re
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime
from functools import lru_cache
from typing import Any, Iterable, Sequence

import duckdb
from rapidfuzz import fuzz

from identity.backbone_models import normalize_country_code, parse_iso_date
from identity.contracts import normalize_name
from identity.ids import SourceRefKey
from identity.player_models import parse_person_name, score_person_names
from identity.store import IdentityStore, verify_backbone_invariants

# ---------------------------------------------------------------------------
# Strict confirmed DOB validation (ZERO auto-links without confirmed DOB)
# ---------------------------------------------------------------------------

MIN_PLAUSIBLE_BIRTH_YEAR = 1920
MAX_PLAUSIBLE_BIRTH_YEAR = 2015

_SOFT_DOB_FIELDS = frozenset({"fbref.birth_year", "birth_year"})


def classify_dob_status(
    dob: date | str | None,
    *,
    dob_source_field: str | None = None,
) -> tuple[str, str | None]:
    """Classify a DOB observation into strict P4a safety buckets.

    Returns (status, iso_or_raw) where status is one of:
      - 'confirmed'            valid non-Jan1 calendar date in [1920, 2015], not soft birth_year
      - 'placeholder_jan1'     valid date in [1920, 2015] ending in -01-01 (ignored by policy)
      - 'invalid_sentinel'     sentinel like 0001-01-01 or out-of-range year
      - 'soft_birth_year_only' fbref.birth_year (soft signal only, never hard DOB)
      - 'missing'              None / empty / unparseable
    """
    src = str(dob_source_field or "").strip().lower()
    if src in _SOFT_DOB_FIELDS:
        return "soft_birth_year_only", None
    if dob is None:
        return "missing", None
    raw = dob.isoformat() if isinstance(dob, date) else str(dob).strip()
    if not raw:
        return "missing", None
    parsed = parse_iso_date(raw)
    if parsed is None:
        return "missing", None
    if parsed.year < MIN_PLAUSIBLE_BIRTH_YEAR or parsed.year > MAX_PLAUSIBLE_BIRTH_YEAR:
        return "invalid_sentinel", parsed.isoformat()
    if parsed.month == 1 and parsed.day == 1:
        return "placeholder_jan1", parsed.isoformat()
    return "confirmed", parsed.isoformat()


def parse_confirmed_dob(
    dob: date | str | None,
    *,
    dob_source_field: str | None = None,
) -> str | None:
    """Return ISO YYYY-MM-DD strictly for confirmed non-Jan1 plausible DOBs, else None."""
    status, value = classify_dob_status(dob, dob_source_field=dob_source_field)
    return value if status == "confirmed" else None


# ---------------------------------------------------------------------------
# Incompatible namespace guards
# ---------------------------------------------------------------------------

class StaffNamespaceError(ValueError):
    """Raised when attempting to equate incompatible staff/player namespaces."""


def check_tm_role_namespace_guard(left: SourceRefKey, right: SourceRefKey) -> None:
    """Guard against direct numeric conflation of transfermarkt:coach_id and player_id."""
    pair = {
        (left.source_system.lower(), left.source_id_type.lower()),
        (right.source_system.lower(), right.source_id_type.lower()),
    }
    if pair == {("transfermarkt", "coach_id"), ("transfermarkt", "player_id")}:
        raise StaffNamespaceError(
            "transfermarkt.coach_id and transfermarkt.player_id belong to incompatible numeric "
            "namespaces; cross-role linking requires confirmed DOB + name verification."
        )


# ---------------------------------------------------------------------------
# Composite SourceRefKey constructors
# ---------------------------------------------------------------------------

def referee_global_key(source_system: str, referee_id: int | str) -> SourceRefKey:
    return SourceRefKey(
        source_system=str(source_system).strip().lower(),
        source_id_type="referee_id",
        source_scope="global",
        source_id=str(referee_id).strip(),
    )


def referee_match_scoped_key(
    source_system: str,
    source_match_id: str,
    referee_name: str,
) -> SourceRefKey:
    norm = normalize_name(referee_name, kind="person") or "unknown"
    return SourceRefKey(
        source_system=str(source_system).strip().lower(),
        source_id_type="referee_name",
        source_scope=f"match:{str(source_match_id).strip()}",
        source_id=norm,
    )


_MANAGER_GLOBAL_ID_TYPE: dict[str, str] = {
    "sofascore": "manager_id",
    "fotmob": "coach_id",
    "fbref": "manager_id",
    "transfermarkt": "coach_id",
}


def manager_global_key(source_system: str, manager_id: int | str) -> SourceRefKey:
    src = str(source_system).strip().lower()
    id_type = _MANAGER_GLOBAL_ID_TYPE.get(src, "manager_id")
    return SourceRefKey(
        source_system=src,
        source_id_type=id_type,
        source_scope="global",
        source_id=str(manager_id).strip(),
    )


def manager_match_scoped_key(
    source_system: str,
    source_match_id: str,
    team_side: str,
    manager_name: str,
) -> SourceRefKey:
    norm = normalize_name(manager_name, kind="person") or "unknown"
    side = (team_side or "unknown").strip().lower()
    return SourceRefKey(
        source_system=str(source_system).strip().lower(),
        source_id_type="manager_name",
        source_scope=f"match:{str(source_match_id).strip()}:{side}",
        source_id=norm,
    )


def venue_global_key(source_system: str, venue_id: int | str) -> SourceRefKey:
    return SourceRefKey(
        source_system=str(source_system).strip().lower(),
        source_id_type="venue_id",
        source_scope="global",
        source_id=str(venue_id).strip(),
    )


def venue_match_scoped_key(
    source_system: str,
    source_match_id: str,
    venue_name: str,
) -> SourceRefKey:
    full_norm, _, _ = normalize_venue_name(venue_name)
    return SourceRefKey(
        source_system=str(source_system).strip().lower(),
        source_id_type="venue_name",
        source_scope=f"match:{str(source_match_id).strip()}",
        source_id=full_norm or "unknown",
    )


# ---------------------------------------------------------------------------
# Country compatibility (UK home nations kept distinct, compatible with GBR)
# ---------------------------------------------------------------------------

_UK_HOME_NATIONS = frozenset({"ENG", "SCO", "WAL", "NIR"})


def countries_compatible(left: str | None, right: str | None) -> bool | None:
    """Return True if compatible, False if conflicting, None if either side is unknown.

    UK home nations (ENG/SCO/WAL/NIR) are compatible with GBR, while ENG != SCO stays False.
    """
    c1 = normalize_country_code(left)
    c2 = normalize_country_code(right)
    if not c1 or not c2:
        return None
    if c1 == c2:
        return True
    if (c1 == "GBR" and c2 in _UK_HOME_NATIONS) or (c2 == "GBR" and c1 in _UK_HOME_NATIONS):
        return True
    return False


# ---------------------------------------------------------------------------
# Staff person name comparison (referees & managers)
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class StaffNameComparison:
    similarity: float
    first_name_conflict: bool
    surname_only_match: bool
    initial_match: bool
    exact_norm: bool


@lru_cache(maxsize=262144)
def compare_staff_names(
    left_name: str | None,
    right_name: str | None,
) -> StaffNameComparison:
    """Compare referee or manager names handling initials, surname-only FBref,
    reversed order, accents, nicknames, and brother/first-name conflicts.
    """
    p1 = parse_person_name(left_name)
    p2 = parse_person_name(right_name)
    if not p1.normalized or not p2.normalized:
        return StaffNameComparison(0.0, False, False, False, False)

    if p1.normalized == p2.normalized or (p1.collapsed and p1.collapsed == p2.collapsed):
        return StaffNameComparison(1.0, False, False, False, True)

    sim, first_conflict, is_mono = score_person_names(left_name, right_name)
    c1, c2 = p1.core_tokens, p2.core_tokens

    # Reversed token order ("Guardiola Pep" <-> "Pep Guardiola")
    if len(c1) >= 2 and len(c2) >= 2 and sorted(c1) == sorted(c2):
        return StaffNameComparison(max(sim, 0.97), False, False, False, False)

    # Single-token surname matching (e.g., FBref "Lopetegui" vs "Julen Lopetegui")
    if (len(c1) == 1 and len(c2) >= 2) or (len(c2) == 1 and len(c1) >= 2):
        single = c1[0] if len(c1) == 1 else c2[0]
        multi = c2 if len(c1) == 1 else c1
        if len(single) >= 4 and (
            single == multi[-1]
            or (len(multi) >= 2 and single in multi[1:])
            or (len(multi[-1]) >= 4 and fuzz.ratio(single, multi[-1]) >= 90.0)
        ):
            return StaffNameComparison(max(sim, 0.86), False, True, False, False)

    # Initial + surname matching ("M. Oliver" vs "Michael Oliver")
    if len(c1) >= 2 and len(c2) >= 2:
        last_sim = fuzz.ratio(c1[-1], c2[-1]) / 100.0 if (c1[-1] and c2[-1]) else 0.0
        if c1[-1] == c2[-1] or (len(c1[-1]) >= 4 and len(c2[-1]) >= 4 and last_sim >= 0.85):
            f1, f2 = c1[0], c2[0]
            if (len(f1) == 1 and f2.startswith(f1)) or (len(f2) == 1 and f1.startswith(f2)):
                return StaffNameComparison(max(sim, 0.90), False, False, True, False)

    # Also catch abbreviated compound surnames like "A. Hernandez Hernandez" vs "Alejandro Jose Hernandez"
    if not first_conflict and len(c1) >= 2 and len(c2) >= 2:
        s1_set = set(c1[1:])
        s2_set = set(c2[1:])
        if s1_set and s2_set and (s1_set & s2_set):
            f1, f2 = c1[0], c2[0]
            if (len(f1) == 1 and f2.startswith(f1)) or (len(f2) == 1 and f1.startswith(f2)):
                return StaffNameComparison(max(sim, 0.84), False, False, True, False)

    _ = is_mono
    return StaffNameComparison(float(sim), bool(first_conflict), False, False, False)


# ---------------------------------------------------------------------------
# Venue name normalization & Haversine geo distance
# ---------------------------------------------------------------------------

_VENUE_STOPWORDS = frozenset(
    {
        "stadium", "stadion", "estadio", "stade", "stadio", "arena", "park",
        "field", "ground", "complex", "sportpark", "sports", "municipal",
        "comunale", "nacional", "national", "olympic", "olimpico", "olympia",
        "city", "the", "of", "de", "del", "la", "le", "el", "do", "da", "di",
        "des", "du", "fc", "sc", "cf", "ac", "fk", "sk", "sv", "club", "at",
        "football", "soccer", "centre", "center", "sport", "sportplatz",
        "idrettspark", "idrottsplats", "voetbalstadion", "camp",
    }
)

_GENERIC_VENUE_FULL_NORMS = frozenset(
    {
        "estadio municipal",
        "stadio comunale",
        "municipal stadium",
        "national stadium",
        "estadio nacional",
        "olympic stadium",
        "stadio olimpico",
        "city stadium",
        "sports complex",
        "sportpark",
        "stade municipal",
        "stade national",
        "stade olympique",
        "olympiastadion",
        "estadio olimpico",
        "estadio cidade",
        "stadion miejski",
        "gradski stadion",
        "stadionul municipal",
    }
)


@lru_cache(maxsize=65536)
def normalize_venue_name(name: str | None) -> tuple[str, str, bool]:
    """Return (full_norm, core_norm, is_generic) for a stadium/venue name."""
    raw = str(name or "").strip()
    if not raw:
        return "", "", True
    # Remove parenthetical city suffixes only in core norm comparison via tokenize
    full_norm = normalize_name(raw, kind="person")
    # Also strip trailing/embedded punctuation already folded to spaces
    full_norm = re.sub(r"\s+", " ", full_norm).strip()
    if not full_norm:
        return "", "", True
    tokens = full_norm.split()
    core_tokens = [t for t in tokens if t not in _VENUE_STOPWORDS and len(t) > 1]
    if not core_tokens:
        core_tokens = [t for t in tokens if t not in _VENUE_STOPWORDS]
    core_norm = " ".join(core_tokens)
    is_generic = (not core_norm) or (full_norm in _GENERIC_VENUE_FULL_NORMS)
    return full_norm, core_norm, is_generic


@lru_cache(maxsize=131072)
def score_venue_names(left_name: str | None, right_name: str | None) -> tuple[float, bool]:
    """Return (similarity [0..1], either_generic) for two venue names."""
    lf, lc, lg = normalize_venue_name(left_name)
    rf, rc, rg = normalize_venue_name(right_name)
    either_generic = lg or rg
    if not lf or not rf:
        return 0.0, True
    if lf == rf:
        return 1.0, either_generic
    full_ratio = fuzz.token_set_ratio(lf, rf) / 100.0
    full_sort = fuzz.token_sort_ratio(lf, rf) / 100.0
    full_raw = fuzz.ratio(lf, rf) / 100.0
    if lc and rc:
        if lc == rc:
            return (0.95 if not either_generic else 0.72), either_generic
        # Avoid inflating generic-only matches; compare distinctive core tokens.
        core_ratio = fuzz.token_set_ratio(lc, rc) / 100.0
        core_sort = fuzz.token_sort_ratio(lc, rc) / 100.0
        # Penalize token_set when one side is much shorter than the other unless subset is strong
        lc_set, rc_set = set(lc.split()), set(rc.split())
        if lc_set and rc_set and (lc_set <= rc_set or rc_set <= lc_set):
            # e.g. "Old Trafford" vs "Old Trafford Stadium" or "Anfield" vs "Anfield Road"
            sub_sim = max(0.84, core_sort * 0.95 + 0.05)
        else:
            sub_sim = 0.65 * core_sort + 0.35 * core_ratio
        score = max(sub_sim, 0.6 * full_sort + 0.4 * full_raw, 0.85 * full_ratio if not either_generic else 0.0)
        return round(min(1.0, score), 4), either_generic
    score = 0.65 * full_sort + 0.35 * full_raw
    return round(min(1.0, score), 4), either_generic


def haversine_km(
    lat1: float | None,
    lon1: float | None,
    lat2: float | None,
    lon2: float | None,
) -> float | None:
    """Great-circle distance in km between two valid WGS84 coordinates (rejects 0,0 sentinel)."""
    if lat1 is None or lon1 is None or lat2 is None or lon2 is None:
        return None
    try:
        la1, lo1, la2, lo2 = float(lat1), float(lon1), float(lat2), float(lon2)
    except (TypeError, ValueError):
        return None
    if any(math.isnan(v) or math.isinf(v) for v in (la1, lo1, la2, lo2)):
        return None
    if not (-90.0 <= la1 <= 90.0 and -90.0 <= la2 <= 90.0 and -180.0 <= lo1 <= 180.0 and -180.0 <= lo2 <= 180.0):
        return None
    # Reject null-island placeholders
    if (abs(la1) < 1e-6 and abs(lo1) < 1e-6) or (abs(la2) < 1e-6 and abs(lo2) < 1e-6):
        return None
    r_km = 6371.0088
    p1, p2 = math.radians(la1), math.radians(la2)
    dp = math.radians(la2 - la1)
    dl = math.radians(lo2 - lo1)
    a = math.sin(dp / 2.0) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2.0) ** 2
    return 2.0 * r_km * math.asin(min(1.0, math.sqrt(a)))


# ---------------------------------------------------------------------------
# Reep bridge index for referee / coach / venue (strictly evidence-only)
# ---------------------------------------------------------------------------

@dataclass
class ReepStaffBridgeIndex:
    """Read-only Reep v1 bridge index for referee, coach, or venue (evidence only)."""

    entity_type: str
    release_id: str
    reep_ids_by_ref: dict[tuple[str, str, str], set[str]] = field(default_factory=dict)
    refs_by_reep_id: dict[str, set[tuple[str, str, str]]] = field(default_factory=dict)

    def pair_relation(
        self,
        left_provider: str,
        left_ns: str,
        left_id: str,
        right_provider: str,
        right_ns: str,
        right_id: str,
    ) -> str:
        l_ids = self.reep_ids_by_ref.get((left_provider.lower(), left_ns.lower(), str(left_id)))
        r_ids = self.reep_ids_by_ref.get((right_provider.lower(), right_ns.lower(), str(right_id)))
        if not l_ids or not r_ids:
            return "missing"
        if l_ids & r_ids:
            return "match"
        return "conflict"

    def counterparts_for(
        self,
        provider: str,
        namespace: str,
        external_id: str,
        *,
        target_provider: str | None = None,
        target_namespace: str | None = None,
    ) -> set[tuple[str, str, str]]:
        reep_ids = self.reep_ids_by_ref.get((provider.lower(), namespace.lower(), str(external_id)), set())
        out: set[tuple[str, str, str]] = set()
        for rid in reep_ids:
            for ref in self.refs_by_reep_id.get(rid, ()):
                if ref == (provider.lower(), namespace.lower(), str(external_id)):
                    continue
                if target_provider and ref[0] != target_provider.lower():
                    continue
                if target_namespace and ref[1] != target_namespace.lower():
                    continue
                out.add(ref)
        return out


def load_reep_staff_bridge(
    con: duckdb.DuckDBPyConnection,
    *,
    entity_type: str,
    release_id: str = "2026-12-18.1",
) -> ReepStaffBridgeIndex:
    """Load Reep v1 bridge rows for entity_type in ('referee', 'coach', 'venue')."""
    if entity_type not in ("referee", "coach", "venue"):
        raise ValueError(f"Unsupported Reep staff entity_type: {entity_type!r}")
    rows = con.execute(
        """
        SELECT reep_id, provider, namespace, external_id
        FROM ref_reep_bridge
        WHERE entity_type = ? AND release_id = ?
        """,
        [entity_type, release_id],
    ).fetchall()
    reep_by_ref: dict[tuple[str, str, str], set[str]] = defaultdict(set)
    refs_by_reep: dict[str, set[tuple[str, str, str]]] = defaultdict(set)
    for rid, prov, ns, ext_id in rows:
        k = (str(prov).lower(), str(ns).lower(), str(ext_id))
        r = str(rid)
        reep_by_ref[k].add(r)
        refs_by_reep[r].add(k)
    return ReepStaffBridgeIndex(
        entity_type=entity_type,
        release_id=release_id,
        reep_ids_by_ref=dict(reep_by_ref),
        refs_by_reep_id=dict(refs_by_reep),
    )


# ---------------------------------------------------------------------------
# Deterministic Union-Find for small/medium staff graphs
# ---------------------------------------------------------------------------

class DeterministicUnionFind:
    """Deterministic disjoint-set union keeping the smallest SourceRefKey as root."""

    def __init__(self, items: Iterable[SourceRefKey]) -> None:
        self._parent: dict[SourceRefKey, SourceRefKey] = {k: k for k in items}

    def find(self, x: SourceRefKey) -> SourceRefKey:
        parent = self._parent
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    def union(self, a: SourceRefKey, b: SourceRefKey) -> SourceRefKey:
        ra, rb = self.find(a), self.find(b)
        if ra == rb:
            return ra
        if ra < rb:
            self._parent[rb] = ra
            return ra
        self._parent[ra] = rb
        return rb

    def components(self) -> list[list[SourceRefKey]]:
        groups: dict[SourceRefKey, list[SourceRefKey]] = defaultdict(list)
        for k in sorted(self._parent):
            groups[self.find(k)].append(k)
        return [sorted(v) for _, v in sorted(groups.items(), key=lambda kv: kv[0])]


# ---------------------------------------------------------------------------
# Store pre-loader helper (fast idempotent assertion lookup)
# ---------------------------------------------------------------------------

def load_assertions_and_redirects_for_type(
    store: IdentityStore,
    entity_type: str,
) -> tuple[dict[SourceRefKey, dict[str, Any]], dict[str, str]]:
    """Preload latest source_ref_assertion rows for entity_type and full redirect map."""
    rows = store.con.execute(
        """
        WITH ranked AS (
            SELECT
                assertion_id, source_system, source_id_type, source_scope, source_id,
                entity_id, entity_type, status, confidence_tier,
                ROW_NUMBER() OVER (
                    PARTITION BY source_system, source_id_type, source_scope, source_id
                    ORDER BY asserted_at DESC, assertion_id DESC
                ) AS rn
            FROM source_ref_assertion
            WHERE entity_type = ?
        )
        SELECT assertion_id, source_system, source_id_type, source_scope, source_id,
               entity_id, entity_type, status, confidence_tier
        FROM ranked
        WHERE rn = 1
        """,
        [entity_type],
    ).fetchall()
    assertions: dict[SourceRefKey, dict[str, Any]] = {}
    for r in rows:
        key = SourceRefKey(str(r[1]), str(r[2]), str(r[3]), str(r[4]))
        assertions[key] = {
            "assertion_id": str(r[0]),
            "entity_id": str(r[5]),
            "entity_type": str(r[6]),
            "status": str(r[7]),
            "confidence_tier": str(r[8]),
        }
    redir_rows = store.con.execute(
        "SELECT old_entity_id, current_entity_id FROM redirect"
    ).fetchall()
    redirects = {str(r[0]): str(r[1]) for r in redir_rows}
    return assertions, redirects


def load_p4a_scope_from_store(store: IdentityStore) -> dict[str, Any]:
    """Read match/team/club source-to-canonical maps from persisted P1/P2/P3 DuckDB."""
    match_map: dict[tuple[str, str], str] = {}
    match_meta: dict[str, dict[str, Any]] = {}
    for ss, sid, eid in store.con.execute(
        """
        SELECT source_system, source_id, entity_id
        FROM source_ref_current
        WHERE entity_type = 'match'
        """
    ).fetchall():
        match_map[(str(ss).lower(), str(sid))] = str(eid)

    for (
        mid, comp_id, sea_id, home_tid, away_tid, mdate,
        is_neutral, stratum, tags_json,
    ) in store.con.execute(
        """
        SELECT cm.match_entity_id, cm.competition_entity_id, cm.season_entity_id,
               cm.home_team_entity_id, cm.away_team_entity_id, cm.match_date_utc,
               cm.is_neutral_venue, cm.stratum, cm.edge_case_tags_json
        FROM canonical_match cm
        JOIN entity e ON e.entity_id = cm.match_entity_id
        WHERE e.status IN ('active', 'provisional')
        """
    ).fetchall():
        tags: list[str] = []
        if tags_json:
            try:
                parsed = json.loads(str(tags_json))
                if isinstance(parsed, list):
                    tags = [str(t) for t in parsed]
            except json.JSONDecodeError:
                tags = []
        match_meta[str(mid)] = {
            "competition_entity_id": str(comp_id) if comp_id else None,
            "season_entity_id": str(sea_id) if sea_id else None,
            "home_team_entity_id": str(home_tid) if home_tid else None,
            "away_team_entity_id": str(away_tid) if away_tid else None,
            "match_date_utc": str(mdate)[:10] if mdate else None,
            "is_neutral_venue": bool(is_neutral),
            "stratum": str(stratum) if stratum else "lower_leagues",
            "edge_case_tags": tuple(sorted(set(tags))),
        }

    team_club_map: dict[str, dict[str, Any]] = {}
    for tid, cid, tkind, gender, age_group, ccode in store.con.execute(
        """
        SELECT ct.team_entity_id, ct.club_entity_id, ct.team_kind, ct.gender, ct.age_group, ct.country_code
        FROM club_team ct
        JOIN entity e ON e.entity_id = ct.team_entity_id
        WHERE e.status IN ('active', 'provisional')
        """
    ).fetchall():
        team_club_map[str(tid)] = {
            "club_entity_id": str(cid) if cid else None,
            "team_kind": str(tkind),
            "gender": str(gender),
            "age_group": str(age_group),
            "country_code": str(ccode) if ccode else None,
        }

    tm_club_to_canon_club: dict[int, str] = {}
    tm_club_to_canon_teams: dict[int, set[str]] = defaultdict(set)
    for sit, sid, etype, eid in store.con.execute(
        """
        SELECT source_id_type, source_id, entity_type, entity_id
        FROM source_ref_current
        WHERE source_system = 'transfermarkt' AND entity_type IN ('club', 'team')
        """
    ).fetchall():
        if not str(sid).isdigit():
            continue
        cid_int = int(str(sid))
        if str(etype) == "club":
            tm_club_to_canon_club[cid_int] = str(eid)
        elif str(etype) == "team":
            tm_club_to_canon_teams[cid_int].add(str(eid))
            tc = team_club_map.get(str(eid))
            if tc and tc["club_entity_id"]:
                tm_club_to_canon_club.setdefault(cid_int, tc["club_entity_id"])

    club_to_canon_teams: dict[str, set[str]] = defaultdict(set)
    for tid, meta in team_club_map.items():
        if meta["club_entity_id"]:
            club_to_canon_teams[meta["club_entity_id"]].add(tid)

    return {
        "match_map": match_map,
        "match_meta": match_meta,
        "team_meta": team_club_map,
        "tm_club_to_canon_club": tm_club_to_canon_club,
        "tm_club_to_canon_teams": dict(tm_club_to_canon_teams),
        "club_to_canon_teams": dict(club_to_canon_teams),
    }


# ---------------------------------------------------------------------------
# Unified P4a invariant verification
# ---------------------------------------------------------------------------

def verify_p4a_invariants(store: IdentityStore) -> dict[str, Any]:
    """Verify P0-P3 backbone invariants plus strict P4a referee/manager/venue guards."""
    base = verify_backbone_invariants(store)

    # 1. Every player <-> manager person-role link MUST carry a confirmed non-Jan1 DOB
    role_rows = store.con.execute(
        """
        SELECT decision_id, subject_entity_id, target_entity_id, details_json
        FROM decision_log
        WHERE action = 'link_person_role'
        """
    ).fetchall()
    unconfirmed_dob_links = 0
    for dec_id, subj, tgt, details_json in role_rows:
        _ = dec_id
        if not (str(subj or "").startswith("mgr_") and str(tgt or "").startswith("plr_")):
            unconfirmed_dob_links += 1
            continue
        try:
            details = json.loads(str(details_json or "{}"))
        except json.JSONDecodeError:
            unconfirmed_dob_links += 1
            continue
        dob_val = details.get("confirmed_dob")
        mgr_dob_src = details.get("manager_dob_source")
        plr_dob_src = details.get("player_dob_source")
        if (
            not parse_confirmed_dob(dob_val, dob_source_field=mgr_dob_src)
            or not parse_confirmed_dob(dob_val, dob_source_field=plr_dob_src)
        ):
            unconfirmed_dob_links += 1

    # 2. Zero cross-role entity contamination (e.g., player/manager/referee/venue mixed)
    cross_role_contamination = int(
        store.con.execute(
            """
            SELECT COUNT(*) FROM (
                SELECT entity_id, COUNT(DISTINCT entity_type) AS n
                FROM source_ref_current
                GROUP BY 1
                HAVING COUNT(DISTINCT entity_type) > 1
            )
            """
        ).fetchone()[0]
    )

    # 3. Zero Transfermarkt coach_id <-> player_id namespace conflations
    tm_coach_player_conflation = int(
        store.con.execute(
            """
            SELECT COUNT(*)
            FROM source_ref_current
            WHERE source_system = 'transfermarkt'
              AND (
                (source_id_type = 'coach_id' AND entity_type <> 'manager')
                OR (source_id_type = 'player_id' AND entity_type <> 'player')
              )
            """
        ).fetchone()[0]
    )

    # 4. Zero referee name-only cross-match merges (name-only keys stay scoped or match-anchored)
    ref_name_only_cross_match_merges = int(
        store.con.execute(
            """
            SELECT COUNT(*)
            FROM decision_log
            WHERE entity_type = 'referee'
              AND action IN ('add_xref', 'merge')
              AND reason_code LIKE '%name_only%'
            """
        ).fetchone()[0]
    )

    # 5. Summary counts by P4a entity_type
    counts_by_type = {
        str(r[0]): {"total": int(r[1]), "active": int(r[2]), "provisional": int(r[3])}
        for r in store.con.execute(
            """
            SELECT entity_type,
                   COUNT(*),
                   SUM(CASE WHEN status = 'active' THEN 1 ELSE 0 END),
                   SUM(CASE WHEN status = 'provisional' THEN 1 ELSE 0 END)
            FROM entity
            WHERE entity_type IN ('referee', 'manager', 'venue')
            GROUP BY 1
            ORDER BY 1
            """
        ).fetchall()
    }

    p4a_ok = (
        bool(base["all_ok"])
        and unconfirmed_dob_links == 0
        and cross_role_contamination == 0
        and tm_coach_player_conflation == 0
        and ref_name_only_cross_match_merges == 0
    )
    return {
        **base,
        "player_manager_person_role_links": len(role_rows),
        "unconfirmed_dob_player_manager_links": unconfirmed_dob_links,
        "cross_role_entity_contamination": cross_role_contamination,
        "tm_coach_player_id_conflation": tm_coach_player_conflation,
        "referee_name_only_cross_match_merges": ref_name_only_cross_match_merges,
        "p4a_entity_counts": counts_by_type,
        "all_ok": p4a_ok,
    }
