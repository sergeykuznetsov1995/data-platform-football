"""Loaders and deterministic normalizers backed by configs/identity/."""

from __future__ import annotations

import re
import unicodedata
from functools import lru_cache
from pathlib import Path
from typing import Any

import yaml
from unidecode import unidecode

REPO_ROOT = Path(__file__).resolve().parents[1]
CONFIG_DIR = REPO_ROOT / "configs" / "identity"
DICT_DIR = CONFIG_DIR / "dictionaries"


def _load_yaml(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as fh:
        data = yaml.safe_load(fh)
    if not isinstance(data, dict):
        raise ValueError(f"Expected mapping in {path}, got {type(data).__name__}")
    return data


@lru_cache(maxsize=1)
def load_policy() -> dict[str, Any]:
    return _load_yaml(CONFIG_DIR / "policy.yaml")


@lru_cache(maxsize=1)
def load_source_key_inventory() -> dict[str, Any]:
    return _load_yaml(CONFIG_DIR / "source_key_inventory.yaml")


@lru_cache(maxsize=1)
def load_countries() -> dict[str, Any]:
    return _load_yaml(DICT_DIR / "countries.yaml")


@lru_cache(maxsize=1)
def load_competition_tiers() -> dict[str, Any]:
    return _load_yaml(DICT_DIR / "competition_tiers.yaml")


@lru_cache(maxsize=1)
def load_season_semantics() -> dict[str, Any]:
    return _load_yaml(DICT_DIR / "season_semantics.yaml")


@lru_cache(maxsize=1)
def load_transliteration() -> dict[str, Any]:
    return _load_yaml(DICT_DIR / "transliteration.yaml")


@lru_cache(maxsize=1)
def load_player_nicknames() -> dict[str, Any]:
    return _load_yaml(DICT_DIR / "player_nicknames.yaml")


@lru_cache(maxsize=1)
def _country_lookup() -> dict[str, dict[str, Any]]:
    lookup: dict[str, dict[str, Any]] = {}
    for entry in load_countries()["countries"]:
        for key in (
            entry["fifa_code"],
            entry["iso2"],
            entry["iso3"],
            entry["name"],
            *(entry.get("aliases") or ()),
        ):
            norm = str(key).strip().lower()
            if norm and norm not in lookup:
                lookup[norm] = entry
    return lookup


def normalize_country(value: str | None) -> dict[str, Any] | None:
    """Resolve ISO2, ISO3, FIFA/IOC code, UK home nation, or name alias."""
    if value is None:
        return None
    raw = str(value).strip()
    if not raw:
        return None
    lookup = _country_lookup()
    # Handle FBref composite values like "eng ENG"
    lowered = raw.lower()
    if lowered in lookup:
        return lookup[lowered]
    tokens = raw.split()
    if len(tokens) == 2 and tokens[1].isupper() and len(tokens[1]) == 3:
        hit = lookup.get(tokens[1].lower())
        if hit is not None:
            return hit
    return None


def normalize_name(text: str | None, *, kind: str = "person") -> str:
    """Normalize a person or club name deterministically using transliteration rules."""
    if text is None:
        return ""
    rules = load_transliteration()
    s = str(text).strip()
    if not s:
        return ""
    # Strip ClubElo provisional prefix markers only if explicitly NOT used for matching.
    # For safety, callers must quarantine ~CC:Name separately before invoking normalize_name.
    for src_ch, dst_ch in rules["special_folding"].items():
        if src_ch in s:
            s = s.replace(src_ch, dst_ch)
    s = s.lower()
    for src_ch, dst_ch in rules["cyrillic_map"].items():
        if src_ch in s:
            s = s.replace(src_ch, dst_ch)
    for src_ch, dst_ch in rules["greek_map"].items():
        if src_ch in s:
            s = s.replace(src_ch, dst_ch)
    s = unicodedata.normalize("NFKD", s)
    s = "".join(ch for ch in s if not unicodedata.combining(ch))
    s = unidecode(s).lower()
    s = re.sub(r"[^a-z0-9\s]", " ", s)
    tokens = [tok for tok in s.split() if tok]
    if not tokens:
        return ""
    if kind == "person":
        suffixes = set(rules["person_suffixes_to_strip"])
        while len(tokens) > 1 and tokens[-1] in suffixes:
            tokens.pop()
    elif kind == "club":
        legal = set(rules["club_legal_tokens"])
        filtered = [tok for tok in tokens if tok not in legal]
        if filtered:
            tokens = filtered
    else:
        raise ValueError(f"Unsupported name kind: {kind!r}")
    return " ".join(tokens)


def normalize_season(
    raw: str | int | None,
    *,
    parent_season_key: str | None = None,
    source_system: str | None = None,
) -> tuple[str, str, str]:
    """Return (canonical_season_key, phase_name, season_format).

    Examples:
        "2023/24" -> ("2023-24", "full", "split_year")
        "2324"    -> ("2023-24", "full", "split_year")
        "2024"    -> ("2024", "full", "calendar_year")
        "2026 - Apertura" (parent="2026") -> ("2026", "Apertura", "calendar_year")
    """
    if raw is None:
        raise ValueError("Season value cannot be None")
    sem = load_season_semantics()
    phase_map: dict[str, str] = sem["split_season_phases"]
    text = str(raw).strip()
    if not text:
        raise ValueError("Season value cannot be empty")

    phase_name = "full"
    base_text = text

    if " - " in text:
        left, right = text.split(" - ", 1)
        phase_key = right.strip().lower()
        phase_name = phase_map.get(phase_key, right.strip())
        base_text = (parent_season_key or left).strip()
    elif parent_season_key and text != parent_season_key:
        lowered = text.lower()
        if lowered in phase_map:
            phase_name = phase_map[lowered]
            base_text = parent_season_key.strip()

    # Format: 2023/24, 2023-24, 2023/2024, 2023-2024
    m = re.match(r"^(\d{4})\s*[/\-]\s*(\d{2}|\d{4})$", base_text)
    if m:
        y1 = int(m.group(1))
        y2_str = m.group(2)
        y2_short = int(y2_str[-2:])
        if y2_short == (y1 + 1) % 100:
            return f"{y1}-{y2_short:02d}", phase_name, "split_year"
        if y2_short == y1 % 100:
            return f"{y1}", phase_name, "calendar_year"

    # Format: 4-digit slug ('2425' vs '2024')
    if re.match(r"^\d{4}$", base_text):
        hi = int(base_text[:2])
        lo = int(base_text[2:])
        if hi in (19, 20) and source_system != "slug_split":
            # Calendar year 1900..2099
            if not (hi == 20 and lo == 21 and base_text == "2021"):
                return base_text, phase_name, "calendar_year"
            # Note: '2021' is ambiguous between 2020-21 and calendar year 2021;
            # default to calendar_year unless split context is known.
            return base_text, phase_name, "calendar_year"
        if lo == (hi + 1) % 100:
            century = 1900 if hi >= 70 else 2000
            return f"{century + hi}-{lo:02d}", phase_name, "split_year"
        return base_text, phase_name, "calendar_year"

    # Fallback: 2-digit split like '24/25'
    m2 = re.match(r"^(\d{2})\s*[/\-]\s*(\d{2})$", base_text)
    if m2:
        hi, lo = int(m2.group(1)), int(m2.group(2))
        if lo == (hi + 1) % 100:
            century = 1900 if hi >= 70 else 2000
            return f"{century + hi}-{lo:02d}", phase_name, "split_year"

    raise ValueError(f"Unrecognized season format: {raw!r}")


def classify_stratum(
    *,
    tier: int | None = None,
    gender: str | None = None,
    age_group: str | None = None,
    competition_type: str | None = None,
    competition_name: str | None = None,
    is_neutral_venue: bool = False,
    match_status: str | None = None,
) -> tuple[str, list[str]]:
    """Route an entity/match into one of the 4 audit strata plus edge-case tags."""
    cfg = load_competition_tiers()
    name_l = (competition_name or "").strip().lower()

    resolved_gender = (gender or "").strip().lower()
    if resolved_gender not in ("male", "female"):
        if any(p in name_l for p in cfg["women_patterns"]):
            resolved_gender = "female"
        else:
            resolved_gender = "male"

    resolved_age = (age_group or "").strip().lower()
    if resolved_age not in cfg["known_age_groups"] or resolved_age == "unknown":
        resolved_age = "senior"
        for ag, patterns in cfg["age_group_patterns"].items():
            if any(p in name_l for p in patterns):
                resolved_age = ag
                break

    comp_type = (competition_type or "league").strip().lower()
    tags: list[str] = []
    if comp_type == "national_team":
        tags.append("national_team")
    elif comp_type == "international_club":
        tags.append("international_club")
    elif comp_type in ("cup", "super_cup"):
        tags.append("cup")
    elif comp_type == "friendly":
        tags.append("friendly")
    if is_neutral_venue:
        tags.append("neutral_venue")
    if match_status in ("forfeit", "abandoned", "postponed"):
        tags.append(match_status)

    if resolved_gender == "female":
        primary = "women"
    elif resolved_age != "senior":
        primary = "youth_reserves"
    elif tier == 1 or tier is None:
        primary = "top_leagues" if tier == 1 else "lower_leagues"
    else:
        primary = "lower_leagues"

    return primary, sorted(set(tags))
