"""Typed models, namespace guards, normalizers, and Reep player index for P2 (#2887)."""

from __future__ import annotations

import re
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime
from functools import lru_cache
from typing import Any, Iterable

import duckdb
from rapidfuzz import fuzz

from identity.backbone_models import normalize_country_code, parse_iso_date
from identity.contracts import load_player_nicknames, load_transliteration, normalize_name
from identity.ids import SourceRefKey

# Tiebreak priority when lineup completeness is equal (Issue #2887 / I10):
# WhoScored -> FotMob -> SofaScore -> ESPN -> FBref
MATCH_PLAYER_SOURCES: tuple[str, ...] = (
    "whoscored",
    "fotmob",
    "sofascore",
    "espn",
    "fbref",
)
ANCHOR_TIEBREAK_RANK: dict[str, int] = {
    src: idx for idx, src in enumerate(MATCH_PLAYER_SOURCES)
}

# Reep provider name -> canonical identity source_system (evidence only)
REEP_PLAYER_PROVIDER_MAP: dict[str, str] = {
    "sofascore": "sofascore",
    "fotmob": "fotmob",
    "whoscored": "whoscored",
    "fbref": "fbref",
    "transfermarkt": "transfermarkt",
}

# Global player ID type per match source
GLOBAL_PLAYER_ID_TYPE: dict[str, str] = {
    "sofascore": "player_id",
    "fotmob": "player_id",
    "whoscored": "player_id",
    "espn": "athlete_id",
    "fbref": "player_id",
}

# Match-scoped fallback ID type when global ID is missing/zero
LOCAL_PLAYER_ID_TYPE: dict[str, str] = {
    "fotmob": "local_player_key",
    "fbref": "player_key",
}


class NamespaceIncompatibleError(ValueError):
    """Raised when attempting to equate or cluster incompatible ID namespaces."""


def player_ref_key(
    source_system: str,
    source_player_id: str | None,
    *,
    is_local_key: bool = False,
    match_id: str | None = None,
    local_key_type: str | None = None,
) -> SourceRefKey:
    """Build canonical SourceRefKey for a global or match-scoped player reference."""
    src = str(source_system).strip().lower()
    pid = str(source_player_id or "").strip()
    if not pid:
        raise ValueError(f"Empty player ID for source {src!r}")
    if is_local_key:
        if not match_id:
            raise ValueError(f"match_id is required for local player key ({src}:{pid})")
        id_type = local_key_type or LOCAL_PLAYER_ID_TYPE.get(src, "local_player_key")
        return SourceRefKey(
            source_system=src,
            source_id_type=id_type,
            source_scope=f"match:{match_id}",
            source_id=pid,
        )
    id_type = GLOBAL_PLAYER_ID_TYPE.get(src, "player_id")
    return SourceRefKey(
        source_system=src,
        source_id_type=id_type,
        source_scope="global",
        source_id=pid,
    )


def is_global_player_ref(key: SourceRefKey) -> bool:
    """Return True iff key is a durable cross-match global player ID."""
    return key.source_scope == "global" and key.source_id_type in ("player_id", "athlete_id")


def check_namespace_compatibility(
    left: SourceRefKey,
    right: SourceRefKey,
    *,
    allow_local_within_match: bool = False,
) -> None:
    """Guard incompatible namespaces (fotmob.opta_id vs whoscored.player_id, local keys, etc.)."""
    pair = {
        (left.source_system, left.source_id_type),
        (right.source_system, right.source_id_type),
    }
    if {("fotmob", "opta_id"), ("whoscored", "player_id")} == pair:
        raise NamespaceIncompatibleError(
            "fotmob.opta_id and whoscored.player_id belong to incompatible numeric namespaces."
        )
    if not allow_local_within_match:
        if not is_global_player_ref(left):
            raise NamespaceIncompatibleError(
                f"Match-scoped key {left.as_token()} cannot enter global player clustering."
            )
        if not is_global_player_ref(right):
            raise NamespaceIncompatibleError(
                f"Match-scoped key {right.as_token()} cannot enter global player clustering."
            )


def same_namespace(left: SourceRefKey, right: SourceRefKey) -> bool:
    """True when two keys share the exact same authoritative (system, id_type, scope)."""
    return (
        left.source_system == right.source_system
        and left.source_id_type == right.source_id_type
        and left.source_scope == right.source_scope
    )


@dataclass(frozen=True, slots=True)
class LineupSlotInput:
    """One player appearance slot inside a match lineup from one of the 5 match sources."""

    source_system: str
    source_match_id: str
    canonical_match_id: str
    season_key: str
    source_team_id: str
    canonical_team_id: str | None
    team_side: str  # "home" | "away" | ""
    source_player_id: str | None  # None when missing/0 (e.g., FotMob local-only slot)
    local_player_key: str | None  # match-scoped fallback (FotMob local_player_key / FBref player_key)
    player_name: str
    opta_id: str | None = None
    shirt_number: int | None = None
    position_raw: str | None = None
    position_group: str | None = None
    is_starter: bool | None = None
    is_unused_sub: bool | None = None
    sub_in_minute: int | None = None
    sub_out_minute: int | None = None
    minutes_played: int | None = None
    goals: int = 0
    assists: int = 0
    own_goals: int = 0
    yellow_cards: int = 0
    red_cards: int = 0
    goal_minutes: tuple[int, ...] = ()
    card_minutes: tuple[int, ...] = ()
    assist_minutes: tuple[int, ...] = ()
    dob: str | None = None
    dob_source_field: str | None = None  # e.g., "sofascore.date_of_birth", "fbref.birth_year"
    birth_year: int | None = None
    age: int | None = None
    nationality_raw: str | None = None
    gender: str | None = None
    age_group: str | None = None
    stratum: str = "unknown"
    edge_case_tags: tuple[str, ...] = ()
    match_date_utc: str | None = None

    @property
    def is_global_player_id(self) -> bool:
        pid = str(self.source_player_id or "").strip()
        return bool(pid) and pid != "0"

    def ref_key(self) -> SourceRefKey:
        if self.is_global_player_id:
            return player_ref_key(self.source_system, self.source_player_id)
        local_id = str(self.local_player_key or "").strip()
        if not local_id:
            # Deterministic synthetic slot key so malformed rows never crash sorting
            local_id = f"{self.team_side or 'u'}:{self.shirt_number or 'x'}:{normalize_name(self.player_name) or 'unknown'}"
        return player_ref_key(
            self.source_system,
            local_id,
            is_local_key=True,
            match_id=self.source_match_id,
        )

    def sort_key(self) -> tuple[str, str, str, str, str, str]:
        rk = self.ref_key()
        return (
            rk.source_system,
            rk.source_id_type,
            rk.source_scope,
            rk.source_id,
            str(self.local_player_key or ""),
            str(self.player_name or ""),
        )


@dataclass(frozen=True, slots=True)
class PlayerProfileSummary:
    """Aggregated player-level metadata observed across a player's appearances and profile table."""

    key: SourceRefKey
    canonical_name: str
    dob: str | None = None
    dob_source_field: str | None = None
    birth_year: int | None = None
    nationality_code: str | None = None
    gender: str | None = None
    age_group: str | None = None
    position_group: str | None = None
    opta_id: str | None = None


@dataclass(frozen=True, slots=True)
class SlotAssignment:
    """One 1-to-1 slot match produced by rectangular Hungarian assignment."""

    canonical_match_id: str
    team_bucket: str
    season_key: str
    stratum: str
    edge_case_tags: tuple[str, ...]
    left_key: SourceRefKey
    right_key: SourceRefKey
    left_global: bool
    right_global: bool
    left_name: str
    right_name: str
    score: float
    margin_vs_second: float
    name_sim: float
    shirt_exact: bool
    sub_exact: bool
    event_exact: bool
    dob_relation: str
    nationality_relation: str
    position_relation: str
    first_name_conflict: bool
    reep_match: bool | None
    veto_code: str | None
    review_reason: str | None
    is_secondary_match: bool
    features: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class AggregatedPlayerEdge:
    """Cross-match aggregated link candidate between two global player SourceRefKeys."""

    left_key: SourceRefKey
    right_key: SourceRefKey
    stratum: str
    edge_case_tags: tuple[str, ...]
    co_match_count: int
    avg_score: float
    max_score: float
    min_margin: float
    max_margin: float
    avg_name_sim: float
    shirt_exact_matches: int
    sub_exact_matches: int
    event_exact_matches: int
    dob_relation: str
    nationality_relation: str
    position_compat: bool
    first_name_conflict: bool
    reep_match: bool | None
    confidence_tier: str  # "A" | "B" | "D"
    status: str  # "accepted" | "review" | "rejected"
    reason_code: str
    veto_code: str | None
    sample_match_id: str
    left_name: str
    right_name: str


@dataclass
class ReepPlayerBridgeIndex:
    """Read-only Reep v1 player bridge index (strictly evidence-only)."""

    release_id: str
    reep_ids_by_ref: dict[tuple[str, str], set[str]] = field(default_factory=dict)

    def pair_relation(
        self,
        left_system: str,
        left_id: str,
        right_system: str,
        right_id: str,
    ) -> str:
        """Return 'match' | 'conflict' | 'missing' based on Reep v1 player bridges."""
        ls, rs = left_system.lower(), right_system.lower()
        l_ids = self.reep_ids_by_ref.get((ls, str(left_id)))
        r_ids = self.reep_ids_by_ref.get((rs, str(right_id)))
        if not l_ids or not r_ids:
            return "missing"
        if l_ids & r_ids:
            return "match"
        return "conflict"


@dataclass
class PlayerResolutionResult:
    """Summary and outputs of a P2 player resolution run."""

    run_id: str
    use_reep_evidence: bool
    batch_by_season: bool
    seasons_processed: int
    matches_processed: int
    multi_source_matches: int
    total_lineup_slots_multi_src: int
    resolved_lineup_slots_multi_src: int
    slot_resolution_rate: float
    global_player_clusters: int
    multi_source_player_clusters: int
    accepted_edges: int
    review_edges: int
    rejected_edges: int
    broken_edges_in_clustering: int
    cannot_link_violations: int
    review_items_created: int
    review_items_total: int
    store_stats: dict[str, int]
    invariants: dict[str, Any]
    wall_seconds: float
    player_entity_by_ref: dict[SourceRefKey, str]
    accepted_edge_list: list[AggregatedPlayerEdge] = field(default_factory=list)
    review_edge_list: list[AggregatedPlayerEdge] = field(default_factory=list)
    slot_assignments_count: int = 0
    secondary_slot_assignments_count: int = 0
    anchor_counts_by_source: dict[str, int] = field(default_factory=dict)


# ---------------------------------------------------------------------------
# Position normalization across 5 match sources
# ---------------------------------------------------------------------------

def normalize_position_group(
    source_system: str,
    position_raw: str | int | None,
    *,
    usual_position_id: int | None = None,
) -> str:
    """Map source-specific position codes into {'GK','DEF','MID','FWD','SUB','UNKNOWN'}."""
    src = str(source_system).strip().lower()
    if src == "fotmob":
        if usual_position_id is not None:
            if usual_position_id == 0:
                return "GK"
            if usual_position_id == 1:
                return "DEF"
            if usual_position_id == 2:
                return "MID"
            if usual_position_id == 3:
                return "FWD"
        if position_raw is not None and str(position_raw).strip() != "":
            try:
                pid = int(float(str(position_raw).strip()))
            except ValueError:
                pid = -1
            if pid == 11:
                return "GK"
            if 30 <= pid <= 39:
                return "DEF"
            if 50 <= pid <= 89:
                return "MID"
            if 100 <= pid <= 119:
                return "FWD"
            if pid == 0:
                return "SUB"

    raw = str(position_raw or "").strip().upper()
    if not raw:
        return "UNKNOWN"
    if raw in ("SUB", "SUBSTITUTE", "UNUSED", "BENCH"):
        return "SUB"

    # Handle FBref comma-separated multi-positions ("DF,MF") -> primary token
    first_tok = raw.split(",")[0].strip()
    if first_tok in ("G", "GK", "GOALKEEPER") or "GOALKEEPER" in raw or "KEEPER" in raw:
        return "GK"
    if first_tok in ("D", "DF", "CB", "LB", "RB", "WB", "LWB", "RWB", "DC", "DL", "DR", "SW"):
        return "DEF"
    if any(k in raw for k in ("DEFENDER", "FULLBACK", "CENTRE-BACK", "CENTER-BACK", "CENTER BACK", "LEFT BACK", "RIGHT BACK", "SWEEPER")):
        return "DEF"
    if first_tok in ("M", "MF", "DM", "DMC", "DML", "DMR", "CM", "MC", "ML", "MR", "AM", "AMC", "AML", "AMR", "LM", "RM"):
        return "MID"
    if "MIDFIELD" in raw:
        return "MID"
    if first_tok in ("F", "FW", "CF", "ST", "LW", "RW", "SS", "FWL", "FWR", "FL", "FR", "ATT"):
        return "FWD"
    if any(k in raw for k in ("FORWARD", "STRIKER", "WINGER", "ATTACKER")):
        return "FWD"
    return "UNKNOWN"


def compare_positions(left_pos: str | None, right_pos: str | None) -> tuple[str, float]:
    """Compare normalized position groups; return (relation, score_delta)."""
    lp = (left_pos or "UNKNOWN").upper()
    rp = (right_pos or "UNKNOWN").upper()
    if lp in ("UNKNOWN", "SUB") or rp in ("UNKNOWN", "SUB"):
        return "unknown", 0.0
    if lp == rp:
        return "exact", (0.08 if lp == "GK" else 0.05)
    # Hard role distinction: GK vs outfield player
    if lp == "GK" or rp == "GK":
        return "gk_mismatch", -0.22
    # Adjacent outfield positions (DEF<->MID, MID<->FWD) happen often
    if {lp, rp} in ({"DEF", "MID"}, {"MID", "FWD"}):
        return "adjacent", 0.0
    return "distant_mismatch", -0.05


# ---------------------------------------------------------------------------
# Person name parsing, nicknames, mononyms, and brother/namesake guard
# ---------------------------------------------------------------------------

@lru_cache(maxsize=1)
def _nickname_maps() -> tuple[dict[str, set[str]], set[tuple[str, str]], set[str]]:
    cfg = load_player_nicknames()
    adj: dict[str, set[str]] = defaultdict(set)
    for group in cfg.get("nickname_groups") or ():
        norm_group = [normalize_name(g, kind="person") for g in group if str(g).strip()]
        norm_group = [g for g in norm_group if g]
        for a in norm_group:
            adj[a].add(a)
            for b in norm_group:
                if a != b:
                    adj[a].add(b)
    # Transitive closure over small nickname cliques
    equiv: dict[str, set[str]] = {}
    for tok in list(adj):
        if tok in equiv:
            continue
        comp: set[str] = set()
        stack = [tok]
        while stack:
            cur = stack.pop()
            if cur in comp:
                continue
            comp.add(cur)
            stack.extend(adj[cur] - comp)
        for member in comp:
            equiv[member] = comp

    distinct_pairs: set[tuple[str, str]] = set()
    for pair in cfg.get("non_equivalent_given_names") or ():
        if len(pair) != 2:
            continue
        a = normalize_name(pair[0], kind="person")
        b = normalize_name(pair[1], kind="person")
        if a and b and a != b:
            distinct_pairs.add((a, b) if a < b else (b, a))

    particles = {
        str(p).strip().lower()
        for p in (load_transliteration().get("person_particles") or ())
    }
    return equiv, distinct_pairs, particles


@dataclass(frozen=True, slots=True)
class ParsedPersonName:
    raw: str
    normalized: str
    tokens: tuple[str, ...]
    core_tokens: tuple[str, ...]  # particles removed
    collapsed: str


@lru_cache(maxsize=131072)
def parse_person_name(name: str | None) -> ParsedPersonName:
    """Normalize a player name preserving mononyms and removing particles in core_tokens."""
    raw = str(name or "")
    norm = normalize_name(raw, kind="person")
    tokens = tuple(norm.split())
    _, _, particles = _nickname_maps()
    core = tuple(t for t in tokens if t not in particles) or tokens
    collapsed = "".join(tokens)
    return ParsedPersonName(
        raw=raw,
        normalized=norm,
        tokens=tokens,
        core_tokens=core,
        collapsed=collapsed,
    )


def _are_tokens_nickname_equiv(a: str, b: str) -> bool:
    if a == b:
        return True
    equiv, distinct_pairs, _ = _nickname_maps()
    pair = (a, b) if a < b else (b, a)
    if pair in distinct_pairs:
        return False
    group_a = equiv.get(a)
    if group_a is not None and b in group_a:
        return True
    return False


def _token_match_score(a: str, b: str) -> float:
    if a == b:
        return 1.0
    if _are_tokens_nickname_equiv(a, b):
        return 0.94
    # Single-letter initial match ("j" vs "jude")
    if (len(a) == 1 and b.startswith(a)) or (len(b) == 1 and a.startswith(b)):
        return 0.80
    # Common spelling variants (mohamed/mohammed, elliot/elliott, eric/erik)
    if len(a) >= 4 and len(b) >= 4:
        r = fuzz.ratio(a, b) / 100.0
        if r >= 0.82:
            return r
    return 0.0


@lru_cache(maxsize=262144)
def score_person_names(
    left_name: str | None,
    right_name: str | None,
) -> tuple[float, bool, bool]:
    """Return (similarity [0..1], first_name_conflict, is_mononym_match)."""
    p1 = parse_person_name(left_name)
    p2 = parse_person_name(right_name)
    if not p1.normalized or not p2.normalized:
        return 0.0, False, False
    if p1.normalized == p2.normalized or (p1.collapsed and p1.collapsed == p2.collapsed):
        return 1.0, False, (len(p1.core_tokens) == 1 or len(p2.core_tokens) == 1)

    equiv, distinct_pairs, _ = _nickname_maps()

    # Exact full-phrase nickname equivalence (e.g., "sonny" <-> "heung min", "vini" <-> "vinicius")
    if p1.normalized in equiv and p2.normalized in equiv.get(p1.normalized, ()):
        return 0.95, False, (len(p1.core_tokens) == 1 or len(p2.core_tokens) == 1)

    c1, c2 = p1.core_tokens, p2.core_tokens

    # Check East-Asian reversed order ("Son Heung Min" <-> "Heung Min Son")
    if len(c1) >= 2 and len(c2) >= 2:
        if sorted(c1) == sorted(c2) or "".join(sorted(c1)) == "".join(sorted(c2)):
            return 0.97, False, False
        # Collapsed hyphen/space match ("heungmin son" vs "heung min son")
        if "".join(c1) == "".join(c2):
            return 0.97, False, False

    # Mononym handling: single core token vs multi-token name
    if len(c1) == 1 or len(c2) == 1:
        mono = c1[0] if len(c1) == 1 else c2[0]
        full_tokens = c2 if len(c1) == 1 else c1
        full_norm = p2.normalized if len(c1) == 1 else p1.normalized
        # Check phrase equivalence against full name or individual tokens
        if mono in equiv and (full_norm in equiv[mono] or any(t in equiv[mono] for t in full_tokens)):
            return 0.90, False, True
        best_tok = max((_token_match_score(mono, t) for t in full_tokens), default=0.0)
        if best_tok >= 0.85:
            return min(0.90, best_tok * 0.93), False, True
        # Also allow prefix match for Brazilian/Iberian diminutive ("raphinha"~"raph", "vini"~"vinicius")
        if len(mono) >= 4 and any(t.startswith(mono) or mono.startswith(t) for t in full_tokens if len(t) >= 4):
            return 0.78, False, True
        # Fuzzy fallback for mononyms (e.g., spelling variation)
        best_fuzz = max((fuzz.ratio(mono, t) / 100.0 for t in full_tokens), default=0.0)
        return best_fuzz * 0.75, False, True

    # Both names have >= 2 core tokens: check brother / namesake guard FIRST!
    # Share a surname (or last token) while having clearly distinct first names.
    shared_surname = False
    if _token_match_score(c1[-1], c2[-1]) >= 0.84:
        shared_surname = True
    elif len(c1) >= 2 and len(c2) >= 2 and _token_match_score(c1[0], c2[0]) >= 0.84:
        # Check reversed East Asian case: surnames might be at index 0
        # Only treat as shared surname if the OTHER tokens don't conflict
        if _token_match_score("".join(c1[1:]), "".join(c2[1:])) >= 0.84:
            return 0.95, False, False

    if shared_surname:
        f1, f2 = c1[0], c2[0]
        # Ignore cases where one first name is simply an initial of the other ("j" vs "jude")
        is_initial = (len(f1) == 1 and f2.startswith(f1)) or (len(f2) == 1 and f1.startswith(f2))
        if not is_initial and f1 != f2:
            # Check if f1 appears as a middle/given token in the other name (e.g. "Pedro Neto" vs "Pedro Lomba Neto",
            # "Alejandro Grimaldo" vs "Alex Grimaldo", "Gabriel Martinelli" vs "Gabriel Teodoro Martinelli")
            other_non_last_1 = set(c1[:-1])
            other_non_last_2 = set(c2[:-1])
            has_given_overlap = any(
                _token_match_score(t1, t2) >= 0.84
                for t1 in other_non_last_1
                for t2 in other_non_last_2
            )
            pair = (f1, f2) if f1 < f2 else (f2, f1)
            explicit_distinct = pair in distinct_pairs
            if explicit_distinct or (not has_given_overlap and _token_match_score(f1, f2) < 0.72):
                # Brother / namesake collision! Cap similarity low & flag explicitly.
                raw_ratio = fuzz.ratio(p1.normalized, p2.normalized) / 100.0
                return min(0.30, raw_ratio * 0.40), True, False

    # Check if subset of core tokens matches (e.g. "Trent Alexander Arnold" vs "Trent Arnold",
    # "Vinicius Junior" vs "Vinicius Jose Paixao de Oliveira Junior")
    s1, s2 = set(c1), set(c2)
    short, long_ = (c1, c2) if len(c1) <= len(c2) else (c2, c1)
    matched_short = 0.0
    used_long: set[int] = set()
    for st in short:
        best_j = -1
        best_s = 0.0
        for j, lt in enumerate(long_):
            if j in used_long:
                continue
            sc = _token_match_score(st, lt)
            if sc > best_s:
                best_s = sc
                best_j = j
        if best_j >= 0 and best_s >= 0.80:
            used_long.add(best_j)
            matched_short += best_s

    subset_coverage = matched_short / len(short) if short else 0.0
    if subset_coverage >= 0.90:
        # Both tokens of shorter name matched in longer name
        return min(0.98, 0.88 + 0.10 * (len(short) / len(long_))), False, False

    # Standard fuzzy blend (token_sort + token_set + collapsed ratio)
    t_sort = fuzz.token_sort_ratio(p1.normalized, p2.normalized) / 100.0
    t_set = fuzz.token_set_ratio(p1.normalized, p2.normalized) / 100.0
    t_col = fuzz.ratio("".join(c1), "".join(c2)) / 100.0
    # Guard against token_set inflating one-shared-surname brothers
    blended = max(0.55 * t_sort + 0.30 * t_set + 0.15 * t_col, 0.85 * t_col)
    if subset_coverage >= 0.50:
        blended = max(blended, 0.65 * subset_coverage + 0.25 * t_sort)
    return min(1.0, round(blended, 4)), False, False


# ---------------------------------------------------------------------------
# DOB & nationality comparison (exempts fbref.birth_year & Jan-1 placeholder)
# ---------------------------------------------------------------------------

def _is_jan1_placeholder(dob_str: str) -> bool:
    return len(dob_str) == 10 and dob_str.endswith("-01-01")


def _extract_year(val: str | int | None) -> int | None:
    if val is None:
        return None
    s = str(val).strip()
    if len(s) >= 4 and s[:4].isdigit():
        y = int(s[:4])
        if 1930 <= y <= 2020:
            return y
    return None


def compare_dobs(
    left_dob: date | str | None,
    left_field: str | None,
    right_dob: date | str | None,
    right_field: str | None,
    *,
    left_birth_year: int | None = None,
    right_birth_year: int | None = None,
) -> tuple[str, float]:
    """Compare two DOB observations.

    Returns (relation, score_delta) where relation is one of:
    - "exact_match"
    - "placeholder_jan1"
    - "sofascore_1day_shift"      (UTC +-1d shift involving SofaScore; corroborated in P2, review in TM)
    - "day_month_transposition"   (routes to review_item, NOT hard veto)
    - "confirmed_conflict"        (HARD VETO confirmed_dob_conflict)
    - "soft_birth_year_match"     (fbref.birth_year or year-only)
    - "soft_birth_year_mismatch"  (fbref.birth_year or year-only; never hard veto)
    - "missing"
    """
    lf = (left_field or "").strip().lower()
    rf = (right_field or "").strip().lower()
    l_soft = lf == "fbref.birth_year" or (not left_dob and left_birth_year is not None)
    r_soft = rf == "fbref.birth_year" or (not right_dob and right_birth_year is not None)

    ld = parse_iso_date(left_dob) if not l_soft else None
    rd = parse_iso_date(right_dob) if not r_soft else None

    if ld is not None and rd is not None:
        ls = ld.isoformat()
        rs = rd.isoformat()
        if ls == rs:
            if _is_jan1_placeholder(ls):
                return "placeholder_jan1", 0.02
            return "exact_match", 0.15
        if _is_jan1_placeholder(ls) or _is_jan1_placeholder(rs):
            if ld.year == rd.year:
                return "placeholder_jan1", 0.01
            return "placeholder_jan1", 0.0
        if abs((ld - rd).days) == 1 and ("sofascore" in lf or "sofascore" in rf):
            return "sofascore_1day_shift", 0.08
        if ld.year == rd.year and ld.month == rd.day and ld.day == rd.month and ld.day != ld.month:
            return "day_month_transposition", 0.0
        return "confirmed_conflict", -1.0

    # Fall back to soft birth_year comparison (FBref birth_year is explicitly soft-only!)
    ly = left_birth_year if left_birth_year is not None else (ld.year if ld is not None else _extract_year(left_dob))
    ry = right_birth_year if right_birth_year is not None else (rd.year if rd is not None else _extract_year(right_dob))
    if ly is not None and ry is not None:
        diff = abs(ly - ry)
        if diff == 0:
            return "soft_birth_year_match", 0.04
        if diff == 1:
            # FBref age/birth_year can shift by +-1 due to season midpoint calculation
            return "soft_birth_year_match", 0.01
        if diff >= 3:
            return "soft_birth_year_mismatch", -0.12
        return "soft_birth_year_mismatch", -0.05
    return "missing", 0.0


@lru_cache(maxsize=4096)
def compare_nationalities(left_nat: str | None, right_nat: str | None) -> tuple[str, float]:
    """Compare normalized ISO/FIFA country codes."""
    c1 = normalize_country_code(left_nat)
    c2 = normalize_country_code(right_nat)
    if not c1 or not c2:
        return "missing", 0.0
    if c1 == c2:
        return "match", 0.04
    return "mismatch", -0.05


def load_reep_player_bridge_index(
    con: duckdb.DuckDBPyConnection,
    *,
    release_id: str,
    allowed_refs: Iterable[tuple[str, str]] | None = None,
) -> ReepPlayerBridgeIndex:
    """Load scoped player bridges from ref_reep_bridge (evidence-only, never canonical ID)."""
    idx = ReepPlayerBridgeIndex(release_id=release_id)
    allowed_set = (
        {(str(s).lower(), str(pid)) for s, pid in allowed_refs}
        if allowed_refs is not None
        else None
    )
    rows = con.execute(
        """
        SELECT provider, external_id, reep_id
        FROM ref_reep_bridge
        WHERE release_id = ?
          AND entity_type = 'player'
          AND provider IN ('sofascore', 'fotmob', 'whoscored', 'fbref', 'transfermarkt')
        """,
        [release_id],
    ).fetchall()
    for prov, ext_id, reep_id in rows:
        src = REEP_PLAYER_PROVIDER_MAP.get(str(prov).lower())
        if not src:
            continue
        key = (src, str(ext_id))
        if allowed_set is not None and key not in allowed_set:
            continue
        idx.reep_ids_by_ref.setdefault(key, set()).add(str(reep_id))
    return idx


def _parse_optional_int(val: Any) -> int | None:
    if val is None or str(val).strip() == "":
        return None
    try:
        return int(float(str(val).strip()))
    except ValueError:
        return None


def _utcnow_naive_str() -> str:
    return datetime.utcnow().isoformat()
