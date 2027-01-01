"""Container-native read-only Silver slice extractor over Trino HTTPS 8443 (P4b Stage 3, #2888).

Replaces host-only ``/root/.claude/bin/trino-ro.sh`` subprocess calls with
``identity.trino_client.TrinoQueryClient``. Uses flat read-only SELECTs only;
all joins, matching, and clustering run locally in Python + DuckDB.
"""

from __future__ import annotations

import gc
import json
import logging
import math
import os
import re
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterator, Mapping, Sequence
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq

from identity.backbone_extract import _to_bool, _to_int
from identity.backbone_models import (
    _WOMEN_WORD_RE,
    normalize_espn_scores,
    normalize_sofascore_scores,
    parse_iso_date,
)
from identity.contracts import normalize_season
from identity.player_extract import _build_event_bucket, _norm_side, _safe_int, _slot_stratum
from identity.player_models import normalize_position_group, parse_person_name
from identity.snapshot import InputSliceManifest, TableSliceEntry, build_table_slice_entry, save_manifest_json
from identity.staff_models import load_p4a_scope_from_store
from identity.store import IdentityStore
from identity.trino_client import TrinoQueryClient
from scrapers.base.atomic_state import atomic_write_json

MSK = ZoneInfo("Europe/Moscow")
_LOG = logging.getLogger(__name__)

# Curated competition scopes aligned with identity/backbone_extract.py.
SOFASCORE_COMP_IDS: tuple[str, ...] = (
    "17", "8", "35", "23", "34", "37", "238", "18",
    "24", "25", "44", "491", "53", "54", "182", "131",
    "7", "679", "17015", "19", "21", "16", "20058", "20367",
    "203", "204", "91", "397", "10783", "11402", "135", "170",
    "172", "173", "183", "185", "186", "20", "202", "205",
    "206", "207", "209", "210", "213", "215", "216", "217",
    "22", "229", "239", "281", "282", "29", "307", "314",
    "326", "327", "328", "329", "330", "331", "335", "336",
    "338", "339", "340", "341", "345", "346", "347", "36",
    "375", "38", "39", "399", "40", "445", "45", "46",
    "465", "47", "505", "511", "515", "52", "65", "76",
    "799", "80", "9", "96", "98", "101", "1024", "10756",
    "11454", "11536", "11539", "11611", "11612", "11620", "11621", "11705",
    "1238", "1281", "1335", "13362", "13363", "1347", "13783", "14602",
    "155", "1596", "1618", "18436", "18641", "18877", "1908", "196",
    "19841", "2058", "2103", "2120", "22382", "2293", "23674", "242",
    "278", "323", "325", "357", "372", "373", "377", "379",
    "384", "390", "402", "463", "480", "490", "495", "498",
    "668", "703", "92", "955",
)
FOTMOB_COMP_IDS: tuple[str, ...] = (
    "47", "87", "54", "55", "53", "57", "61", "48",
    "108", "109", "146", "208", "86", "140", "110", "111",
    "42", "73", "10216", "132", "133", "489", "114", "288",
    "112", "10282", "63", "9333", "338", "193", "195", "10195",
    "10215", "10611", "10613", "10615", "117", "119", "122", "123",
    "124", "125", "134", "135", "137", "138", "139", "141",
    "145", "149", "151", "163", "164", "165", "166", "168",
    "171", "179", "180", "181", "182", "183", "185", "186",
    "187", "188", "196", "197", "198", "200", "203", "206",
    "207", "209", "222", "235", "237", "239", "242", "252",
    "253", "254", "264", "266", "275", "278", "38", "40",
    "41", "46", "58", "59", "60", "64", "67", "68",
    "69", "71", "74", "85", "8815", "8924", "8935", "8970",
    "9081", "9195", "9666", "9734", "10043", "10053", "10077", "10244",
    "10272", "10273", "10274", "10342", "10343", "10654", "10703", "10721",
    "10832", "11039", "11536", "130", "161", "223", "224", "230",
    "268", "274", "297", "299", "45", "491", "525", "536",
    "78", "8814", "8965", "8971", "8972", "8974", "8976", "9011",
    "9067", "9122", "9125", "9136", "9296", "9305", "9381", "9429",
    "9441", "9469", "9490", "9875", "9942",
)
WHOSCORED_COMP_IDS: tuple[str, ...] = (
    "ENG-Premier League", "FRA-Ligue 1", "WS-252-7",
)
ESPN_COMP_SLUGS: tuple[str, ...] = (
    "eng.1", "esp.1", "ger.1", "ita.1", "fra.1", "ned.1", "por.1", "eng.2",
    "eng.3", "eng.4", "ger.2", "ita.2", "esp.2", "fra.2", "uefa.champions", "uefa.europa",
    "uefa.europa.conf", "eng.fa", "eng.league_cup", "esp.copa_del_rey", "ger.dfb_pokal", "ita.coppa_italia", "fra.coupe_de_france", "fifa.worldq.uefa",
    "uefa.nations", "rus.1", "rus.1.promotion.relegation", "aut.1", "bel.1", "bel.promotion.relegation", "den.1", "eng.5",
    "eng.charity", "esp.super_cup", "fra.1.promotion.relegation", "fra.super_cup", "ger.2.promotion.relegation", "ger.playoff.relegation", "ger.super_cup", "gre.1",
    "ita.super_cup", "ned.cup", "ned.playoff.relegation", "ned.supercup", "nor.1", "nor.1.promotion.relegation", "por.1.promotion.relegation", "por.taca.portugal",
    "sco.1", "sco.1.promotion.relegation", "sco.2", "sco.challenge", "sco.cis", "sco.tennents", "swe.1", "swe.1.promotion.relegation",
    "tur.1", "uefa.champions_qual", "uefa.europa.conf_qual", "uefa.europa_qual", "uefa.super_cup", "afc.champions", "afc.cup", "arg.1",
    "arg.2", "arg.3", "arg.copa", "arg.supercopa", "arg.supercopa.internacional", "arg.trofeo_de_la_campeones", "bra.1", "bra.2",
    "bra.camp.carioca", "bra.camp.gaucho", "bra.camp.mineiro", "bra.camp.paulista", "bra.copa_do_brazil", "bra.supercopa_do_brazil", "campeones.cup", "col.1",
    "col.copa", "col.superliga", "concacaf.champions", "concacaf.leagues.cup", "conmebol.libertadores", "conmebol.recopa", "conmebol.sudamericana", "fifa.cwc",
    "fifa.intercontinental_cup", "jpn.1", "ksa.1", "ksa.kings.cup", "mex.1", "mex.2", "mex.campeon", "uru.1",
    "usa.1", "usa.open", "usa.usl.1", "usa.usl.l1", "usa.usl.l1.cup",
)
FBREF_COMP_IDS: tuple[str, ...] = (
    "9", "12", "20", "11", "13", "23", "32", "10",
    "15", "16", "33", "18", "17", "60", "51", "8",
    "19", "882", "514", "852", "850", "851", "1", "6",
    "Big5", "30", "122", "26", "27", "28", "29", "34",
    "36", "37", "40", "48", "50", "518", "521", "529",
    "54", "56", "569", "57", "59", "602", "604", "606",
    "612", "63", "646", "66", "677", "69", "690", "72",
    "133", "137", "14", "205", "21", "22", "24", "25",
    "31", "38", "41", "45", "49", "577", "70", "719",
    "73", "939",
)
TM_COMP_IDS: tuple[str, ...] = (
    "GB1", "ES1", "L1", "IT1", "FR1", "NL1", "PO1", "GB2",
    "GB3", "GB4", "L2", "L3", "IT2", "ES2", "FR2", "NL2",
    "CL", "EL", "UCOL", "FAC", "CGB", "GB21", "WM26", "RU1",
    "RUSR", "RU2", "RUP", "RUSS", "A1", "A2", "BE1", "BE2",
    "BESC", "BPO4", "C1", "C2", "CCB", "CDR", "CIT", "CLQ",
    "CNAT", "DFB", "DFL", "DK1", "DK2", "DK3O", "DKP", "ECLQ",
    "ELQ", "FR3", "FRC", "FRCH", "FRR1", "GBCS", "GR1", "GRP",
    "GRS2", "KR1", "KRC", "L1PO", "L2PO", "NLP", "NLSC", "NO1",
    "NO2", "NOPO", "NTD", "OFB", "PL1", "PL2", "PL2L", "PLSC",
    "PO2", "POCP", "PON2", "POPO", "POPU", "POSU", "PTRL", "RESE",
    "RTIP", "SC1", "SC2", "SC3", "SC4", "SCC", "SCI", "SCP",
    "SCPA", "SE1", "SE2", "SEC", "SER1", "SERP", "SFA", "SSC",
    "TR1", "TR2", "TRP", "TRS", "TS1", "TS2", "TSP", "UNLA",
    "USC", "ACL2", "ACLE", "ARCA", "ARG1", "ARG2", "BCP1", "BRA1",
    "BRA2", "BRA3", "BRC", "BRCG", "BRCM", "BRNE", "BRRS", "CAMC",
    "CCL", "CLI", "CO2T", "COL1", "COLP", "COPO", "COSP", "CS",
    "JAP1", "JAP2", "JAP3", "JAPC", "JEMP", "MEX1", "MEX2", "MEXA",
    "MEXB", "MLS1", "MLSP", "MNP3", "MXSC", "RECO", "SA1", "SA2L",
    "SAKC", "SCBR", "TDCS", "URL3", "URP1", "URSC", "URU1", "URU2",
    "USC3", "USL", "USLC", "USMX",
)


def _infer_espn_season_format_hint(slug: str, season_slug: Any) -> str:
    """Infer calendar_year vs split_year strictly from ESPN season_slug, then league prefix."""
    s = str(season_slug or "").strip()
    if re.fullmatch(r"\d{4}", s):
        return "calendar_year" if s[:2] in ("19", "20") else "split_year"
    if slug.startswith((
        "fifa.", "uefa.nations", "bra.", "arg.", "col.", "uru.",
        "usa.", "conmebol.", "concacaf.", "campeones.", "nor.", "swe.",
    )):
        return "calendar_year"
    return "split_year"


def _is_female_row(gender_raw: Any, *names: Any) -> bool:
    if str(gender_raw or "").strip().lower() in ("female", "f", "w", "women", "woman"):
        return True
    for n in names:
        if n is not None and str(n).strip() and _WOMEN_WORD_RE.search(str(n)):
            return True
    return False

_SAFE_TOKEN_RE = re.compile(r"^[a-zA-Z0-9_.\-]+$")

# Explicit Arrow schemas so empty incremental batches remain readable by DuckDB read_parquet.
_EMPTY_SCHEMAS: dict[str, pa.Schema] = {
    "competitions": pa.schema([
        ("source_system", pa.string()), ("source_competition_id", pa.string()),
        ("competition_name", pa.string()), ("country_raw", pa.string()),
        ("gender_raw", pa.string()), ("age_group_raw", pa.string()),
        ("competition_type_raw", pa.string()), ("tier_raw", pa.int64()),
        ("canonical_competition_id_hint", pa.string()), ("is_youth_by_name", pa.bool_()),
    ]),
    "seasons": pa.schema([
        ("source_system", pa.string()), ("source_competition_id", pa.string()),
        ("source_season_id", pa.string()), ("raw_season", pa.string()),
        ("parent_season_key", pa.string()), ("season_part", pa.string()),
        ("season_format_hint", pa.string()), ("season_year", pa.int64()),
        ("start_date", pa.string()), ("end_date", pa.string()),
        ("is_duplicate_edition", pa.bool_()), ("duplicate_of", pa.string()),
    ]),
    "teams": pa.schema([
        ("source_system", pa.string()), ("source_team_id", pa.string()),
        ("team_name", pa.string()), ("country_raw", pa.string()),
        ("gender_raw", pa.string()), ("team_type_raw", pa.string()),
        ("is_national_team", pa.bool_()), ("parent_team_id", pa.string()),
        ("parent_team_name", pa.string()),
        ("competition_ids_json", pa.string()), ("season_refs_json", pa.string()),
    ]),
    "matches": pa.schema([
        ("source_system", pa.string()), ("source_match_id", pa.string()),
        ("source_competition_id", pa.string()), ("source_season_id", pa.string()),
        ("home_team_id", pa.string()), ("home_team_name", pa.string()),
        ("away_team_id", pa.string()), ("away_team_name", pa.string()),
        ("match_date_utc", pa.string()), ("kickoff_utc", pa.string()),
        ("home_score_regular", pa.int64()), ("away_score_regular", pa.int64()),
        ("home_score_extra_time", pa.int64()), ("away_score_extra_time", pa.int64()),
        ("home_score_penalties", pa.int64()), ("away_score_penalties", pa.int64()),
        ("raw_status", pa.string()), ("raw_status_detail", pa.string()),
        ("score_raw", pa.string()), ("is_postponed_flag", pa.bool_()),
        ("is_completed_flag", pa.bool_()), ("is_neutral_venue", pa.bool_()),
        ("is_duplicate_edition", pa.bool_()), ("duplicate_of", pa.string()),
        ("season_year", pa.int64()), ("season_slug", pa.string()),
        ("parent_season_key", pa.string()), ("gender_raw", pa.string()),
        ("age_group_raw", pa.string()), ("competition_type_raw", pa.string()),
        ("competition_name", pa.string()), ("tier_raw", pa.int64()),
        ("venue_name", pa.string()),
    ]),
    "lineups": pa.schema([
        ("source_system", pa.string()), ("source_match_id", pa.string()),
        ("canonical_match_id", pa.string()), ("season_key", pa.string()),
        ("source_team_id", pa.string()), ("canonical_team_id", pa.string()),
        ("team_side", pa.string()), ("source_player_id", pa.string()),
        ("local_player_key", pa.string()), ("player_name", pa.string()),
        ("opta_id", pa.string()), ("shirt_number", pa.int64()),
        ("position_raw", pa.string()), ("position_group", pa.string()),
        ("is_starter", pa.bool_()), ("is_unused_sub", pa.bool_()),
        ("sub_in_minute", pa.int64()), ("sub_out_minute", pa.int64()),
        ("minutes_played", pa.int64()), ("goals", pa.int64()),
        ("assists", pa.int64()), ("own_goals", pa.int64()),
        ("yellow_cards", pa.int64()), ("red_cards", pa.int64()),
        ("goal_minutes_json", pa.string()), ("card_minutes_json", pa.string()),
        ("assist_minutes_json", pa.string()), ("dob", pa.string()),
        ("dob_source_field", pa.string()), ("birth_year", pa.int64()),
        ("age", pa.int64()), ("nationality_raw", pa.string()),
        ("gender", pa.string()), ("age_group", pa.string()),
        ("stratum", pa.string()), ("edge_case_tags_json", pa.string()),
        ("match_date_utc", pa.string()),
    ]),
    "player_profiles": pa.schema([
        ("source_system", pa.string()), ("source_player_id", pa.string()),
        ("player_name", pa.string()), ("dob", pa.string()),
        ("dob_source_field", pa.string()), ("birth_year", pa.int64()),
        ("nationality_raw", pa.string()), ("gender", pa.string()),
        ("age_group", pa.string()), ("position_group", pa.string()),
        ("opta_id", pa.string()),
    ]),
    "clubelo_clubs": pa.schema([
        ("club_key", pa.string()), ("slug", pa.string()), ("name", pa.string()),
        ("manifest_club_name", pa.string()), ("country", pa.string()),
        ("level", pa.int64()), ("level_group", pa.string()),
        ("level_section", pa.string()), ("is_provisional", pa.bool_()),
        ("has_history", pa.bool_()), ("first_rating_date", pa.string()),
        ("last_rating_date", pa.string()), ("rating_days_count", pa.int64()),
    ]),
    "clubelo_club_matches": pa.schema([
        ("slug", pa.string()), ("row_seq", pa.int64()), ("match_date", pa.string()),
        ("venue", pa.string()), ("opp_slug", pa.string()), ("opp_name", pa.string()),
        ("opp_country", pa.string()), ("ft", pa.string()), ("et", pa.string()),
        ("pen", pa.string()), ("has_result", pa.bool_()),
    ]),
    "clubelo_results": pa.schema([
        ("match_date", pa.string()), ("home_key", pa.string()), ("away_key", pa.string()),
        ("home_slug", pa.string()), ("away_slug", pa.string()),
        ("home_name", pa.string()), ("away_name", pa.string()),
        ("home_country", pa.string()), ("away_country", pa.string()),
        ("ft", pa.string()), ("et", pa.string()), ("pen", pa.string()),
        ("is_final", pa.bool_()),
    ]),
    "tm_editions": pa.schema([
        ("competition_id", pa.string()), ("edition_id", pa.string()),
        ("edition_label", pa.string()), ("season_slug", pa.string()),
        ("season_format", pa.string()), ("start_date", pa.string()),
        ("end_date", pa.string()), ("edition_end_date", pa.string()),
    ]),
    "tm_players": pa.schema([
        ("player_id", pa.int64()), ("player_slug", pa.string()),
        ("player_name", pa.string()), ("position", pa.string()),
        ("dob", pa.string()), ("age", pa.int64()), ("height_cm", pa.int64()),
        ("nationality", pa.string()), ("latest_competition_id", pa.string()),
        ("latest_edition_id", pa.string()), ("latest_season_slug", pa.string()),
        ("latest_club_id", pa.int64()), ("latest_club_name", pa.string()),
    ]),
    "tm_squad_memberships": pa.schema([
        ("competition_id", pa.string()), ("edition_id", pa.string()),
        ("club_id", pa.int64()), ("player_id", pa.int64()),
        ("season_slug", pa.string()), ("club_name", pa.string()),
        ("player_name", pa.string()), ("shirt_number", pa.int64()),
        ("joined_at", pa.string()), ("signed_from_club_id", pa.int64()),
        ("is_on_loan", pa.bool_()), ("loan_from_club_id", pa.int64()),
        ("loan_from_club_name", pa.string()), ("loan_until", pa.string()),
        ("nationality_secondary", pa.string()),
    ]),
    "tm_transfer_events": pa.schema([
        ("transfer_id", pa.string()), ("player_id", pa.int64()),
        ("transfer_date", pa.string()), ("event_season", pa.string()),
        ("from_club_id", pa.int64()), ("from_club_name", pa.string()),
        ("from_is_special", pa.bool_()), ("to_club_id", pa.int64()),
        ("to_club_name", pa.string()), ("to_is_special", pa.bool_()),
        ("fee_kind", pa.string()), ("is_loan_end", pa.bool_()),
        ("is_upcoming", pa.bool_()),
    ]),
    "p2_player_heights": pa.schema([
        ("source_system", pa.string()), ("source_player_id", pa.string()),
        ("height_cm", pa.int64()),
    ]),
    "match_referees": pa.schema([
        ("source_system", pa.string()), ("source_match_id", pa.string()),
        ("canonical_match_id", pa.string()), ("referee_id", pa.string()),
        ("referee_name", pa.string()), ("country_code", pa.string()),
        ("dob", pa.string()), ("dob_source_field", pa.string()),
        ("competition_entity_id", pa.string()), ("season_entity_id", pa.string()),
        ("stratum", pa.string()), ("edge_case_tags_json", pa.string()),
        ("match_date_utc", pa.string()),
    ]),
    "sofascore_referee_profiles": pa.schema([
        ("source_system", pa.string()), ("referee_id", pa.string()),
        ("requested_referee_id", pa.string()), ("name", pa.string()),
        ("country_code", pa.string()), ("dob", pa.string()),
        ("dob_source_field", pa.string()),
    ]),
    "tm_referee_aggregates": pa.schema([
        ("referee_id", pa.int64()), ("competition_id", pa.string()),
        ("edition_id", pa.string()), ("canonical_competition_id", pa.string()),
        ("canonical_season_key", pa.string()), ("matches_officiated", pa.int64()),
        ("yellow_cards", pa.int64()), ("direct_red_cards", pa.int64()),
        ("second_yellow_cards", pa.int64()), ("penalties_awarded", pa.int64()),
    ]),
    "match_managers": pa.schema([
        ("source_system", pa.string()), ("source_match_id", pa.string()),
        ("canonical_match_id", pa.string()), ("canonical_team_id", pa.string()),
        ("canonical_club_id", pa.string()), ("team_side", pa.string()),
        ("is_neutral_venue", pa.bool_()), ("manager_id", pa.string()),
        ("manager_name", pa.string()), ("country_code", pa.string()),
        ("dob", pa.string()), ("dob_source_field", pa.string()),
        ("gender", pa.string()), ("age_group", pa.string()),
        ("stratum", pa.string()), ("edge_case_tags_json", pa.string()),
        ("match_date_utc", pa.string()),
    ]),
    "manager_player_dob_hints": pa.schema([
        ("source_system", pa.string()), ("source_player_id", pa.string()),
        ("source_manager_id", pa.string()), ("person_name", pa.string()),
        ("dob", pa.string()), ("dob_source_field", pa.string()),
        ("gender", pa.string()), ("country_code", pa.string()),
    ]),
    "tm_coach_stints": pa.schema([
        ("stint_id", pa.string()), ("coach_id", pa.int64()),
        ("club_id", pa.int64()), ("canonical_club_id", pa.string()),
        ("canonical_team_ids_json", pa.string()), ("coach_name", pa.string()),
        ("coach_slug", pa.string()), ("role", pa.string()),
        ("appointed_date", pa.string()), ("left_date", pa.string()),
    ]),
    "match_venues": pa.schema([
        ("source_system", pa.string()), ("source_match_id", pa.string()),
        ("canonical_match_id", pa.string()), ("home_team_entity_id", pa.string()),
        ("is_neutral_venue", pa.bool_()), ("venue_id", pa.string()),
        ("venue_name", pa.string()), ("stadium_name", pa.string()),
        ("city_name", pa.string()), ("country_code", pa.string()),
        ("latitude", pa.float64()), ("longitude", pa.float64()),
        ("capacity", pa.int64()), ("surface_type", pa.string()),
        ("stratum", pa.string()), ("edge_case_tags_json", pa.string()),
        ("match_date_utc", pa.string()),
    ]),
    "team_home_venues": pa.schema([
        ("source_system", pa.string()), ("canonical_team_id", pa.string()),
        ("venue_id", pa.string()), ("venue_name", pa.string()),
        ("city_name", pa.string()), ("country_code", pa.string()),
        ("latitude", pa.float64()), ("longitude", pa.float64()),
        ("capacity", pa.int64()),
    ]),
}


@dataclass(frozen=True)
class DailySliceConfig:
    """Bounded extraction & resolution configuration for daily identity runs."""

    since_date: str = "2025-03-01"
    date_cutoff: str | None = None
    sofascore_seasons: tuple[str, ...] = ("2025", "2026", "2526", "2627")
    espn_season_years: tuple[int, ...] = (2025, 2026)
    fbref_seasons: tuple[str, ...] = ("2025", "2026", "2526", "2627")
    tm_editions: tuple[str, ...] = ("2025", "2026")
    incremental_lookback_days: int = 14
    full_window: bool = False
    only_multi_source_matches: bool = True
    include_clubelo: bool = True
    include_tm_players: bool = True
    include_p4a: bool = True
    enable_splink_tail: bool = True
    use_reep_evidence: bool = False
    reep_release_id: str = "2026-12-18.1"
    exclude_female_scope: bool = True


@dataclass(frozen=True)
class LiveManifestBundle:
    manifest: InputSliceManifest
    covered_namespaces_keys: dict[tuple[str, str, str], set[str]]
    fotmob_reader_state: dict[str, Any]
    slice_dir: Path


def _validate_iso_date(val: str) -> str:
    s = str(val).strip()
    date.fromisoformat(s)
    return s


def _validate_tokens(values: Sequence[str], label: str) -> tuple[str, ...]:
    out: list[str] = []
    for v in values:
        s = str(v).strip()
        if not s or not _SAFE_TOKEN_RE.fullmatch(s):
            raise ValueError(f"Invalid {label} token: {v!r}")
        out.append(s)
    if not out:
        raise ValueError(f"{label} must be non-empty")
    return tuple(out)


def _sql_str_tuple(values: Sequence[str]) -> str:
    return "(" + ",".join("'" + str(v).replace("'", "''") + "'" for v in values) + ")"


def _sql_int_tuple(values: Sequence[int]) -> str:
    ints = [int(v) for v in values]
    if not ints:
        raise ValueError("Integer IN tuple must be non-empty")
    return "(" + ",".join(str(v) for v in ints) + ")"


def _to_float(val: Any) -> float | None:
    if val is None or str(val).strip() == "":
        return None
    try:
        return float(str(val))
    except ValueError:
        return None


def _coerce_arrow_value(val: Any, target_type: pa.DataType) -> Any:
    """Coerce a raw DBAPI/Python scalar to match the target Arrow column type."""
    if val is None:
        return None
    if pa.types.is_string(target_type) or pa.types.is_large_string(target_type):
        return val.isoformat() if isinstance(val, (datetime, date)) else str(val)
    if pa.types.is_boolean(target_type):
        if isinstance(val, bool):
            return val
        s = str(val).strip()
        return None if not s else _to_bool(s)
    if pa.types.is_integer(target_type):
        if isinstance(val, bool):
            return int(val)
        if isinstance(val, float) and not math.isfinite(val):
            return None
        try:
            return _to_int(val)
        except (ValueError, TypeError, OverflowError):
            return None
    if pa.types.is_floating(target_type):
        if isinstance(val, bool):
            return float(int(val))
        f = _to_float(val)
        return f if (f is not None and math.isfinite(f)) else None
    return val


def _iter_id_chunks(ids: Sequence[Any], chunk_size: int = 2400) -> Iterator[list[str]]:
    """Yield sorted unique non-empty string IDs in bounded chunks."""
    if chunk_size <= 0:
        raise ValueError(f"chunk_size must be positive, got {chunk_size}")
    clean = sorted({str(x).strip() for x in ids if x is not None and str(x).strip()})
    for i in range(0, len(clean), chunk_size):
        yield clean[i : i + chunk_size]


def _rows_to_arrow_table(rows: list[dict[str, Any]], schema: pa.Schema) -> pa.Table:
    arrays = [
        pa.array([_coerce_arrow_value(r.get(f.name), f.type) for r in rows], type=f.type)
        for f in schema
    ]
    return pa.Table.from_arrays(arrays, schema=schema)


class _StreamingTypedParquetWriter:
    """Atomic batched Parquet writer keeping Python row heap strictly bounded."""

    def __init__(self, path: Path, schema_key: str, *, batch_size: int = 25_000) -> None:
        if batch_size <= 0:
            raise ValueError(f"batch_size must be positive, got {batch_size}")
        self.path = path
        self.schema_key = schema_key
        self.schema = _EMPTY_SCHEMAS[schema_key]
        self.batch_size = batch_size
        self.total_rows = 0
        self._buf: list[dict[str, Any]] = []
        self._tmp_path = path.with_name(f".{path.name}.tmp.{os.getpid()}")
        self._writer: pq.ParquetWriter | None = None

    def __enter__(self) -> "_StreamingTypedParquetWriter":
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if self._tmp_path.exists():
            self._tmp_path.unlink()
        return self

    def append(self, row: dict[str, Any]) -> None:
        self._buf.append(row)
        self.total_rows += 1
        if len(self._buf) >= self.batch_size:
            self.flush()

    def flush(self) -> None:
        if not self._buf:
            return
        table = _rows_to_arrow_table(self._buf, self.schema)
        if self._writer is None:
            self._writer = pq.ParquetWriter(self._tmp_path, self.schema)
        self._writer.write_table(table)
        self._buf.clear()

    def __exit__(self, exc_type, exc, tb) -> None:
        if exc_type is not None:
            try:
                if self._writer is not None:
                    self._writer.close()
                    self._writer = None
            finally:
                if self._tmp_path.exists():
                    self._tmp_path.unlink()
            return
        try:
            self.flush()
            if self._writer is not None:
                self._writer.close()
                self._writer = None
                os.replace(self._tmp_path, self.path)
            else:
                _write_typed_parquet([], self.path, self.schema_key)
        except Exception:
            if self._writer is not None:
                self._writer.close()
                self._writer = None
            if self._tmp_path.exists():
                self._tmp_path.unlink()
            raise


def _write_typed_parquet(rows: list[dict[str, Any]], path: Path, schema_key: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    schema = _EMPTY_SCHEMAS.get(schema_key)
    if schema is not None:
        if not rows:
            arrays = [pa.nulls(0, type=f.type) for f in schema]
            pq.write_table(pa.Table.from_arrays(arrays, schema=schema), path)
        else:
            pq.write_table(_rows_to_arrow_table(rows, schema), path)
        return
    if not rows:
        pq.write_table(pa.table({}), path)
        return
    pq.write_table(pa.Table.from_pylist(rows), path)


def _resolve_iceberg_snapshot_id(
    client: TrinoQueryClient,
    physical_table: str,
    fallback_key_hash: str,
) -> str:
    """Return latest Iceberg snapshot ID for physical tables, or deterministic hash fallback."""
    if not re.fullmatch(r"[a-zA-Z_][a-zA-Z0-9_]*", physical_table):
        raise ValueError(f"Invalid table name: {physical_table!r}")
    try:
        snap = client.query_scalar(
            f'SELECT CAST(snapshot_id AS VARCHAR) '
            f'FROM iceberg.silver."{physical_table}$snapshots" '
            f'ORDER BY committed_at DESC LIMIT 1'
        )
        if snap is not None and str(snap).strip():
            return str(snap).strip()
    except Exception as exc:
        _LOG.warning(
            "Falling back to deterministic key_hash snapshot_id for silver.%s: %s",
            physical_table,
            exc,
        )
    return f"sha256:{fallback_key_hash[:16]}"


def capture_live_input_manifest(
    client: TrinoQueryClient,
    *,
    slice_dir: Path,
    run_id: str,
    identity_version: str,
    config: DailySliceConfig | None = None,
    policy_version: str = "2026-12-26.1",
    algorithm_version: str = "identity-p4b-0.4.0",
) -> LiveManifestBundle:
    """Capture the 9-table Stage 2-compatible Silver completeness manifest via Trino HTTPS 8443."""
    cfg = config or DailySliceConfig()
    ss_seasons = _sql_str_tuple(_validate_tokens(cfg.sofascore_seasons, "sofascore_seasons"))
    es_years = _sql_int_tuple(cfg.espn_season_years)
    fb_seasons = _sql_str_tuple(_validate_tokens(cfg.fbref_seasons, "fbref_seasons"))

    slice_dir.mkdir(parents=True, exist_ok=True)
    now_utc = datetime.now(timezone.utc)
    now_msk = datetime.now(MSK)

    fm_rows = client.query_dicts(
        "SELECT active_slot, revision, CAST(updated_at AS VARCHAR) "
        "FROM iceberg.ops.fotmob_reader_state",
        ("active_slot", "revision", "updated_at"),
    )
    if not fm_rows or not str(fm_rows[0].get("active_slot") or "").strip():
        raise RuntimeError("Missing or empty iceberg.ops.fotmob_reader_state active_slot")
    active_slot = str(fm_rows[0]["active_slot"]).strip().lower()
    revision = str(fm_rows[0].get("revision") or "0").strip()
    fm_updated_at = str(fm_rows[0].get("updated_at") or "")

    # Exact 9 Silver table keys matching live Stage 2 identity_manifest.
    probes: tuple[tuple[str, str, str | None], ...] = (
        ("fotmob_matches", "SELECT CAST(match_id AS VARCHAR) FROM iceberg.silver.fotmob_matches", None),
        ("fotmob_competitions", "SELECT CAST(competition_id AS VARCHAR) FROM iceberg.silver.fotmob_competitions", None),
        ("fotmob_players", "SELECT CAST(player_id AS VARCHAR) FROM iceberg.silver.fotmob_players", None),
        (
            "sofascore_matches_2526_2627",
            f"SELECT CAST(match_id AS VARCHAR) FROM iceberg.silver.sofascore_matches WHERE bronze_season IN {ss_seasons}",
            "sofascore_matches",
        ),
        ("whoscored_matches", "SELECT CAST(game_id AS VARCHAR) FROM iceberg.silver.whoscored_matches", "whoscored_matches"),
        (
            "espn_matches_2025_2026",
            f"SELECT CAST(event_id AS VARCHAR) FROM iceberg.silver.espn_matches WHERE season_year IN {es_years}",
            "espn_matches",
        ),
        (
            "fbref_matches_2526_2627",
            f"SELECT CAST(match_id AS VARCHAR) FROM iceberg.silver.fbref_matches WHERE season IN {fb_seasons}",
            "fbref_matches",
        ),
        ("clubelo_club", "SELECT CAST(club_key AS VARCHAR) FROM iceberg.silver.clubelo_club", "clubelo_club"),
        ("transfermarkt_clubs", "SELECT CAST(club_id AS VARCHAR) FROM iceberg.silver.transfermarkt_clubs", "transfermarkt_clubs"),
    )

    entries: dict[str, TableSliceEntry] = {}
    counts: dict[str, int] = {}
    covered_namespaces: dict[tuple[str, str, str], set[str]] = {}

    for logical_name, sql, physical_table in probes:
        keys = client.query_column(sql)
        base_entry = build_table_slice_entry(logical_name, keys)
        if physical_table is None:
            # Deterministic snapshot_id for FotMob views (never embeds wall-clock time).
            snap_id = f"fotmob-{active_slot}-r{revision}-{base_entry.key_hash[:12]}"
        else:
            snap_id = _resolve_iceberg_snapshot_id(client, physical_table, base_entry.key_hash)
        entries[logical_name] = TableSliceEntry(
            table_name=logical_name,
            snapshot_id=snap_id,
            row_count=base_entry.row_count,
            key_hash=base_entry.key_hash,
            parquet_path=None,
        )
        counts[logical_name] = base_entry.row_count

        # Only unfiltered authoritative primary global tables enter covered_namespaces_keys
        # to avoid false-positive stale marks from profile lag or provisional ~CC:Name opponents.
        if logical_name == "fotmob_matches":
            covered_namespaces[("fotmob", "match_id", "global")] = set(keys)
        elif logical_name == "fotmob_competitions":
            covered_namespaces[("fotmob", "competition_id", "global")] = set(keys)
        elif logical_name == "whoscored_matches":
            covered_namespaces[("whoscored", "game_id", "global")] = set(keys)

    manifest = InputSliceManifest(
        identity_version=identity_version,
        run_id=run_id,
        policy_version=policy_version,
        algorithm_version=algorithm_version,
        created_at=now_utc.isoformat(),
        tables=entries,
    )
    save_manifest_json(manifest, slice_dir / "input_manifest.json")

    meta = {
        "captured_at_utc": now_utc.isoformat(),
        "captured_at_msk": now_msk.isoformat(),
        "fotmob_reader_state": {
            "active_slot": active_slot,
            "revision": revision,
            "updated_at": fm_updated_at,
        },
        "table_counts": counts,
    }
    atomic_write_json(slice_dir / "slice_meta.json", meta)

    return LiveManifestBundle(
        manifest=manifest,
        covered_namespaces_keys=covered_namespaces,
        fotmob_reader_state=meta["fotmob_reader_state"],
        slice_dir=slice_dir,
    )


def extract_p1_backbone_live(
    client: TrinoQueryClient,
    out_dir: Path,
    config: DailySliceConfig,
) -> dict[str, int]:
    """Extract bounded P1 backbone slice via flat read-only Trino SELECTs."""
    out_dir.mkdir(parents=True, exist_ok=True)
    since_dt = _validate_iso_date(config.since_date)
    cutoff_dt = _validate_iso_date(config.date_cutoff) if config.date_cutoff else None

    ss_seasons = _sql_str_tuple(_validate_tokens(config.sofascore_seasons, "sofascore_seasons"))
    es_years = _sql_int_tuple(config.espn_season_years)
    fb_seasons = _sql_str_tuple(_validate_tokens(config.fbref_seasons, "fbref_seasons"))
    tm_editions = _sql_str_tuple(_validate_tokens(config.tm_editions, "tm_editions"))

    date_cond_ss = f"AND CAST(match_date AS DATE) <= DATE '{cutoff_dt}'" if cutoff_dt else ""
    date_cond_fm = f"AND CAST(kickoff_utc AS DATE) <= DATE '{cutoff_dt}'" if cutoff_dt else ""
    date_cond_es = f"AND CAST(match_date AS DATE) <= DATE '{cutoff_dt}'" if cutoff_dt else ""
    date_cond_fb = f"AND CAST(match_date AS DATE) <= DATE '{cutoff_dt}'" if cutoff_dt else ""

    comps: list[dict[str, Any]] = []
    seasons: list[dict[str, Any]] = []
    teams_map: dict[tuple[str, str], dict[str, Any]] = {}
    matches: list[dict[str, Any]] = []

    def _add_team(src: str, tid: Any, name: Any, **kw: Any) -> None:
        if tid is None or str(tid).strip() == "":
            return
        tid_s = str(tid)
        name_s = str(name or tid_s)
        key = (src, tid_s)
        rec = teams_map.get(key)
        if rec is None:
            rec = {
                "source_system": src,
                "source_team_id": tid_s,
                "team_name": name_s,
                "country_raw": kw.get("country_raw"),
                "gender_raw": kw.get("gender_raw"),
                "team_type_raw": kw.get("team_type_raw"),
                "is_national_team": bool(kw.get("is_national_team") or False),
                "parent_team_id": kw.get("parent_team_id"),
                "parent_team_name": kw.get("parent_team_name"),
                "competition_ids": set(),
                "season_refs": set(),
            }
            teams_map[key] = rec
        else:
            if not rec["team_name"] and name:
                rec["team_name"] = name_s
            for f in ("country_raw", "gender_raw", "team_type_raw", "parent_team_id", "parent_team_name"):
                if not rec.get(f) and kw.get(f):
                    rec[f] = kw[f]
            if kw.get("is_national_team"):
                rec["is_national_team"] = True
        if kw.get("comp_id"):
            rec["competition_ids"].add(str(kw["comp_id"]))
        if kw.get("comp_id") and kw.get("season_id"):
            rec["season_refs"].add((str(kw["comp_id"]), str(kw["season_id"])))

    # 1. SofaScore
    ss_tids = _sql_str_tuple(SOFASCORE_COMP_IDS)
    ss_rows = client.query_dicts(
        f"""
        SELECT match_id, source_tournament_id, source_season_id, season_slug, season_name,
               tournament_name, category_country_alpha2, match_date, kickoff_at_utc,
               home_team_id, home_team_name, home_team_gender,
               away_team_id, away_team_name,
               home_score_normaltime, away_score_normaltime,
               home_score_current, away_score_current,
               home_score_overtime, away_score_overtime,
               home_score_penalties, away_score_penalties,
               status_type, status_description, venue_name
        FROM iceberg.silver.sofascore_matches
        WHERE bronze_season IN {ss_seasons}
          AND source_tournament_id IN {ss_tids}
          AND CAST(match_date AS DATE) >= DATE '{since_dt}'
          {date_cond_ss}
        """,
        [
            "match_id", "tid", "sid", "season_slug", "season_name",
            "tname", "cc", "match_date", "kickoff",
            "hid", "hname", "hgender", "aid", "aname",
            "hs_nt", "as_nt", "hs_cur", "as_cur",
            "hs_et", "as_et", "hs_pen", "as_pen",
            "stype", "sdesc", "venue",
        ],
    )
    ss_seen_c, ss_seen_s = set(), set()
    for r in ss_rows:
        if config.exclude_female_scope and _is_female_row(r["hgender"], r["tname"], r["hname"], r["aname"]):
            continue
        tid = str(r["tid"])
        sid = str(r["sid"] or r["season_slug"] or "")
        if tid not in ss_seen_c:
            ss_seen_c.add(tid)
            comps.append({
                "source_system": "sofascore", "source_competition_id": tid,
                "competition_name": r["tname"] or tid, "country_raw": r["cc"],
                "gender_raw": r["hgender"], "age_group_raw": None,
                "competition_type_raw": None, "tier_raw": None,
                "canonical_competition_id_hint": None, "is_youth_by_name": False,
            })
        if (tid, sid) not in ss_seen_s:
            ss_seen_s.add((tid, sid))
            seasons.append({
                "source_system": "sofascore", "source_competition_id": tid,
                "source_season_id": sid, "raw_season": str(r["season_slug"] or r["season_name"] or sid),
                "parent_season_key": None, "season_part": None,
                "season_format_hint": None, "season_year": None,
                "start_date": None, "end_date": None,
                "is_duplicate_edition": False, "duplicate_of": None,
            })
        hs_reg, as_reg, hs_et_cum, as_et_cum = normalize_sofascore_scores(
            r["hs_nt"], r["as_nt"], r["hs_cur"], r["as_cur"], r["hs_et"], r["as_et"], r["sdesc"]
        )
        _add_team("sofascore", r["hid"], r["hname"], comp_id=tid, season_id=sid, gender_raw=r["hgender"])
        _add_team("sofascore", r["aid"], r["aname"], comp_id=tid, season_id=sid, gender_raw=r["hgender"])
        matches.append({
            "source_system": "sofascore", "source_match_id": str(r["match_id"]),
            "source_competition_id": tid, "source_season_id": sid,
            "home_team_id": str(r["hid"]), "home_team_name": str(r["hname"] or ""),
            "away_team_id": str(r["aid"]), "away_team_name": str(r["aname"] or ""),
            "match_date_utc": str(r["match_date"])[:10], "kickoff_utc": r["kickoff"],
            "home_score_regular": hs_reg, "away_score_regular": as_reg,
            "home_score_extra_time": hs_et_cum, "away_score_extra_time": as_et_cum,
            "home_score_penalties": _to_int(r["hs_pen"]), "away_score_penalties": _to_int(r["as_pen"]),
            "raw_status": r["stype"], "raw_status_detail": r["sdesc"], "score_raw": None,
            "is_postponed_flag": False, "is_completed_flag": None, "is_neutral_venue": False,
            "is_duplicate_edition": False, "duplicate_of": None,
            "season_year": None, "season_slug": r["season_slug"], "parent_season_key": None,
            "gender_raw": r["hgender"], "age_group_raw": None, "competition_type_raw": None,
            "competition_name": r["tname"], "tier_raw": None, "venue_name": r["venue"],
        })

    ss_parent_rows = client.query_dicts(
        """
        SELECT DISTINCT team_id, parent_team_id, parent_team_name, national, country_alpha3
        FROM iceberg.silver.sofascore_match_teams
        WHERE parent_team_id IS NOT NULL OR national = true
        """,
        ["tid", "ptid", "ptname", "nat", "cc3"],
    )
    for r in ss_parent_rows:
        key = ("sofascore", str(r["tid"]))
        if key in teams_map:
            if r["ptid"] is not None:
                teams_map[key]["parent_team_id"] = str(r["ptid"])
                teams_map[key]["parent_team_name"] = r["ptname"]
            if _to_bool(r["nat"]):
                teams_map[key]["is_national_team"] = True
            if r["cc3"] and not teams_map[key]["country_raw"]:
                teams_map[key]["country_raw"] = r["cc3"]

    # 2. FotMob (strictly bounded by since_date so full slot-b history does not blow RSS/breaker)
    fm_cids = _sql_str_tuple(FOTMOB_COMP_IDS)
    fm_comp_rows = client.query_dicts(
        f"""
        SELECT competition_id, competition_name, country_code, gender, competition_type, age_group
        FROM iceberg.silver.fotmob_competitions
        WHERE CAST(competition_id AS VARCHAR) IN {fm_cids}
        """,
        ["cid", "cname", "cc", "gender", "ctype", "age"],
    )
    fm_skipped_cids: set[str] = set()
    for r in fm_comp_rows:
        cid = str(r["cid"])
        if config.exclude_female_scope and _is_female_row(r["gender"], r["cname"]):
            fm_skipped_cids.add(cid)
            continue
        comps.append({
            "source_system": "fotmob", "source_competition_id": cid,
            "competition_name": r["cname"] or cid, "country_raw": r["cc"],
            "gender_raw": r["gender"], "age_group_raw": r["age"],
            "competition_type_raw": r["ctype"], "tier_raw": None,
            "canonical_competition_id_hint": None, "is_youth_by_name": False,
        })
    fm_sea_rows = client.query_dicts(
        f"""
        SELECT competition_id, source_season_key, parent_season_key, season_part
        FROM iceberg.silver.fotmob_competition_seasons
        WHERE CAST(competition_id AS VARCHAR) IN {fm_cids}
        """,
        ["cid", "skey", "pkey", "part"],
    )
    fm_seen_s = set()
    for r in fm_sea_rows:
        cid, skey = str(r["cid"]), str(r["skey"])
        if cid in fm_skipped_cids:
            continue
        if (cid, skey) not in fm_seen_s:
            fm_seen_s.add((cid, skey))
            seasons.append({
                "source_system": "fotmob", "source_competition_id": cid,
                "source_season_id": skey, "raw_season": skey,
                "parent_season_key": r["pkey"], "season_part": r["part"],
                "season_format_hint": None, "season_year": None,
                "start_date": None, "end_date": None,
                "is_duplicate_edition": False, "duplicate_of": None,
            })
    fm_m_rows = client.query_dicts(
        f"""
        SELECT match_id, competition_id, source_season_key, parent_season_key,
               kickoff_utc, country_code, gender,
               home_team_id, home_team_name, away_team_id, away_team_name,
               home_score, away_score, home_penalty_score, away_penalty_score,
               postponed, status_short_key, venue_name
        FROM iceberg.silver.fotmob_matches
        WHERE CAST(competition_id AS VARCHAR) IN {fm_cids}
          AND CAST(kickoff_utc AS DATE) >= DATE '{since_dt}'
          {date_cond_fm}
        """,
        [
            "mid", "cid", "skey", "pkey", "kickoff", "cc", "gender",
            "hid", "hname", "aid", "aname", "hs", "as", "hp", "ap",
            "postponed", "status_short", "venue",
        ],
    )
    for r in fm_m_rows:
        if not r["kickoff"]:
            continue
        cid, skey = str(r["cid"]), str(r["skey"])
        if cid in fm_skipped_cids:
            continue
        if config.exclude_female_scope and _is_female_row(r["gender"], r["hname"], r["aname"]):
            continue
        if (cid, skey) not in fm_seen_s:
            fm_seen_s.add((cid, skey))
            seasons.append({
                "source_system": "fotmob", "source_competition_id": cid,
                "source_season_id": skey, "raw_season": skey,
                "parent_season_key": r["pkey"], "season_part": None,
                "season_format_hint": None, "season_year": None,
                "start_date": None, "end_date": None,
                "is_duplicate_edition": False, "duplicate_of": None,
            })
        _add_team("fotmob", r["hid"], r["hname"], comp_id=cid, season_id=skey, gender_raw=r["gender"])
        _add_team("fotmob", r["aid"], r["aname"], comp_id=cid, season_id=skey, gender_raw=r["gender"])
        matches.append({
            "source_system": "fotmob", "source_match_id": str(r["mid"]),
            "source_competition_id": cid, "source_season_id": skey,
            "home_team_id": str(r["hid"]), "home_team_name": str(r["hname"] or ""),
            "away_team_id": str(r["aid"]), "away_team_name": str(r["aname"] or ""),
            "match_date_utc": str(r["kickoff"])[:10], "kickoff_utc": r["kickoff"],
            "home_score_regular": _to_int(r["hs"]), "away_score_regular": _to_int(r["as"]),
            "home_score_extra_time": None, "away_score_extra_time": None,
            "home_score_penalties": _to_int(r["hp"]), "away_score_penalties": _to_int(r["ap"]),
            "raw_status": r["status_short"], "raw_status_detail": None, "score_raw": None,
            "is_postponed_flag": _to_bool(r["postponed"]), "is_completed_flag": None,
            "is_neutral_venue": False, "is_duplicate_edition": False, "duplicate_of": None,
            "season_year": None, "season_slug": None, "parent_season_key": r["pkey"],
            "gender_raw": r["gender"], "age_group_raw": None, "competition_type_raw": None,
            "competition_name": None, "tier_raw": None, "venue_name": r["venue"],
        })

    # 3. WhoScored
    ws_cids = _sql_str_tuple(WHOSCORED_COMP_IDS)
    ws_comp_rows = client.query_dicts(
        f"""
        SELECT competition_id, region_code, tournament_name
        FROM iceberg.silver.whoscored_competitions
        WHERE competition_id IN {ws_cids}
        """,
        ["cid", "rc", "tname"],
    )
    for r in ws_comp_rows:
        cid = str(r["cid"])
        comps.append({
            "source_system": "whoscored", "source_competition_id": cid,
            "competition_name": r["tname"] or cid, "country_raw": r["rc"],
            "gender_raw": "male", "age_group_raw": "senior",
            "competition_type_raw": "league", "tier_raw": None,
            "canonical_competition_id_hint": cid, "is_youth_by_name": False,
        })
    ws_sched_rows = client.query_dicts(
        "SELECT game_id, match_date, kickoff_at_utc FROM iceberg.silver.whoscored_schedule",
        ["gid", "mdate", "kickoff"],
    )
    ws_dates = {str(r["gid"]): (r["mdate"], r["kickoff"]) for r in ws_sched_rows}
    ws_m_rows = client.query_dicts(
        f"""
        SELECT game_id, league, season, source_season_id,
               home_team_id, home_team_name, away_team_id, away_team_name,
               home_score, away_score, match_status, status_code, venue_name
        FROM iceberg.silver.whoscored_matches
        WHERE league IN {ws_cids}
        """,
        ["gid", "league", "season", "sid", "hid", "hname", "aid", "aname", "hs", "as", "mstat", "scode", "venue"],
    )
    ws_seen_s = set()
    for r in ws_m_rows:
        gid = str(r["gid"])
        mdate, ko = ws_dates.get(gid, (None, None))
        if not mdate:
            continue
        md = str(mdate)[:10]
        if md < since_dt:
            continue
        if cutoff_dt and md > cutoff_dt:
            continue
        cid = str(r["league"] or "ENG-Premier League")
        sid = str(r["sid"] or r["season"] or "")
        if (cid, sid) not in ws_seen_s:
            ws_seen_s.add((cid, sid))
            seasons.append({
                "source_system": "whoscored", "source_competition_id": cid,
                "source_season_id": sid, "raw_season": str(r["season"] or sid),
                "parent_season_key": None, "season_part": None,
                "season_format_hint": None, "season_year": None,
                "start_date": None, "end_date": None,
                "is_duplicate_edition": False, "duplicate_of": None,
            })
        _add_team("whoscored", r["hid"], r["hname"], comp_id=cid, season_id=sid, gender_raw="male")
        _add_team("whoscored", r["aid"], r["aname"], comp_id=cid, season_id=sid, gender_raw="male")
        matches.append({
            "source_system": "whoscored", "source_match_id": gid,
            "source_competition_id": cid, "source_season_id": sid,
            "home_team_id": str(r["hid"]), "home_team_name": str(r["hname"] or ""),
            "away_team_id": str(r["aid"]), "away_team_name": str(r["aname"] or ""),
            "match_date_utc": md, "kickoff_utc": ko,
            "home_score_regular": _to_int(r["hs"]), "away_score_regular": _to_int(r["as"]),
            "home_score_extra_time": None, "away_score_extra_time": None,
            "home_score_penalties": None, "away_score_penalties": None,
            "raw_status": r["mstat"], "raw_status_detail": r["scode"], "score_raw": None,
            "is_postponed_flag": False, "is_completed_flag": None, "is_neutral_venue": False,
            "is_duplicate_edition": False, "duplicate_of": None,
            "season_year": None, "season_slug": r["season"], "parent_season_key": None,
            "gender_raw": "male", "age_group_raw": "senior", "competition_type_raw": "league",
            "competition_name": cid, "tier_raw": None, "venue_name": r["venue"],
        })

    # 4. ESPN
    espn_slugs = _sql_str_tuple(ESPN_COMP_SLUGS)
    espn_rows = client.query_dicts(
        f"""
        SELECT event_id, competition_slug, season_year, season_slug,
               match_date, kickoff_utc, home_team_id, home_team_name,
               away_team_id, away_team_name, status, home_score, away_score,
               home_score_et, away_score_et, is_duplicate_edition, duplicate_of, venue_name
        FROM iceberg.silver.espn_matches
        WHERE season_year IN {es_years}
          AND competition_slug IN {espn_slugs}
          AND CAST(match_date AS DATE) >= DATE '{since_dt}'
          {date_cond_es}
        """,
        [
            "eid", "slug", "syear", "sslug", "mdate", "kickoff",
            "hid", "hname", "aid", "aname", "status", "hs", "as",
            "hset", "aset", "is_dup", "dup_of", "venue",
        ],
    )
    espn_seen_c, espn_seen_s = set(), set()
    for r in espn_rows:
        slug = str(r["slug"])
        if config.exclude_female_scope and _is_female_row(None, slug, r["hname"], r["aname"]):
            continue
        if slug not in espn_seen_c:
            espn_seen_c.add(slug)
            comps.append({
                "source_system": "espn", "source_competition_id": slug,
                "competition_name": slug, "country_raw": None,
                "gender_raw": None, "age_group_raw": None,
                "competition_type_raw": None, "tier_raw": None,
                "canonical_competition_id_hint": None, "is_youth_by_name": False,
            })
        sid = f"{r['syear']}:{r['sslug'] or r['syear']}"
        is_dup = _to_bool(r["is_dup"])
        if (slug, sid) not in espn_seen_s:
            espn_seen_s.add((slug, sid))
            seasons.append({
                "source_system": "espn", "source_competition_id": slug,
                "source_season_id": sid, "raw_season": str(r["sslug"] or r["syear"]),
                "parent_season_key": None, "season_part": None,
                "season_format_hint": _infer_espn_season_format_hint(slug, r["sslug"]),
                "season_year": _to_int(r["syear"]),
                "start_date": None, "end_date": None,
                "is_duplicate_edition": is_dup, "duplicate_of": r["dup_of"],
            })
        _add_team("espn", r["hid"], r["hname"], comp_id=slug, season_id=sid)
        _add_team("espn", r["aid"], r["aname"], comp_id=slug, season_id=sid)
        es_hs_reg, es_as_reg, es_hs_et, es_as_et = normalize_espn_scores(
            r["hs"], r["as"], r["hset"], r["aset"], r["status"]
        )
        matches.append({
            "source_system": "espn", "source_match_id": str(r["eid"]),
            "source_competition_id": slug, "source_season_id": sid,
            "home_team_id": str(r["hid"]), "home_team_name": str(r["hname"] or ""),
            "away_team_id": str(r["aid"]), "away_team_name": str(r["aname"] or ""),
            "match_date_utc": str(r["mdate"])[:10], "kickoff_utc": r["kickoff"],
            "home_score_regular": es_hs_reg, "away_score_regular": es_as_reg,
            "home_score_extra_time": es_hs_et, "away_score_extra_time": es_as_et,
            "home_score_penalties": None, "away_score_penalties": None,
            "raw_status": r["status"], "raw_status_detail": None, "score_raw": None,
            "is_postponed_flag": False, "is_completed_flag": None, "is_neutral_venue": False,
            "is_duplicate_edition": is_dup, "duplicate_of": r["dup_of"],
            "season_year": _to_int(r["syear"]), "season_slug": r["sslug"], "parent_season_key": None,
            "gender_raw": None, "age_group_raw": None, "competition_type_raw": None,
            "competition_name": slug, "tier_raw": None, "venue_name": r["venue"],
        })

    # 5. FBref
    fb_cids = _sql_str_tuple(FBREF_COMP_IDS)
    fb_comp_rows = client.query_dicts(
        f"""
        SELECT DISTINCT source_competition_id, league, competition_name, is_youth_by_name
        FROM iceberg.silver.fbref_competition_seasons
        WHERE source_competition_id IN {fb_cids}
        """,
        ["cid", "league", "cname", "youth"],
    )
    fb_skipped_cids: set[str] = set()
    for r in fb_comp_rows:
        cid = str(r["cid"])
        if config.exclude_female_scope and _is_female_row(None, r["cname"], r["league"]):
            fb_skipped_cids.add(cid)
            continue
        comps.append({
            "source_system": "fbref", "source_competition_id": cid,
            "competition_name": r["cname"] or r["league"] or cid, "country_raw": None,
            "gender_raw": None, "age_group_raw": None,
            "competition_type_raw": None, "tier_raw": None,
            "canonical_competition_id_hint": None, "is_youth_by_name": _to_bool(r["youth"]),
        })
    fb_m_rows = client.query_dicts(
        f"""
        SELECT match_id, source_competition_id, source_season_id, league, season,
               match_date, home_team_id, home_team, away_team_id, away_team,
               home_goals, away_goals, score_raw, is_completed, is_youth_by_name, venue
        FROM iceberg.silver.fbref_matches
        WHERE season IN {fb_seasons}
          AND source_competition_id IN {fb_cids}
          AND CAST(match_date AS DATE) >= DATE '{since_dt}'
          {date_cond_fb}
        """,
        [
            "mid", "cid", "sid", "league", "season", "mdate",
            "hid", "hname", "aid", "aname", "hg", "ag",
            "sraw", "completed", "youth", "venue",
        ],
    )
    fb_seen_s = set()
    for r in fb_m_rows:
        if not r["hid"] or not r["aid"] or not r["mdate"]:
            continue
        cid = str(r["cid"])
        if cid in fb_skipped_cids:
            continue
        if config.exclude_female_scope and _is_female_row(None, r["league"], r["hname"], r["aname"]):
            continue
        sid = str(r["sid"] or r["season"] or "")
        if (cid, sid) not in fb_seen_s:
            fb_seen_s.add((cid, sid))
            seasons.append({
                "source_system": "fbref", "source_competition_id": cid,
                "source_season_id": sid, "raw_season": str(r["season"] or sid),
                "parent_season_key": None, "season_part": None,
                "season_format_hint": None, "season_year": None,
                "start_date": None, "end_date": None,
                "is_duplicate_edition": False, "duplicate_of": None,
            })
        _add_team("fbref", r["hid"], r["hname"], comp_id=cid, season_id=sid)
        _add_team("fbref", r["aid"], r["aname"], comp_id=cid, season_id=sid)
        matches.append({
            "source_system": "fbref", "source_match_id": str(r["mid"]),
            "source_competition_id": cid, "source_season_id": sid,
            "home_team_id": str(r["hid"]), "home_team_name": str(r["hname"] or ""),
            "away_team_id": str(r["aid"]), "away_team_name": str(r["aname"] or ""),
            "match_date_utc": str(r["mdate"])[:10], "kickoff_utc": None,
            "home_score_regular": _to_int(r["hg"]), "away_score_regular": _to_int(r["ag"]),
            "home_score_extra_time": None, "away_score_extra_time": None,
            "home_score_penalties": None, "away_score_penalties": None,
            "raw_status": None, "raw_status_detail": None, "score_raw": r["sraw"],
            "is_postponed_flag": False, "is_completed_flag": _to_bool(r["completed"]),
            "is_neutral_venue": False, "is_duplicate_edition": False, "duplicate_of": None,
            "season_year": None, "season_slug": r["season"], "parent_season_key": None,
            "gender_raw": None, "age_group_raw": None, "competition_type_raw": None,
            "competition_name": r["league"], "tier_raw": None, "venue_name": r["venue"],
        })

    # 6. Transfermarkt competitions, editions, clubs (NO TM players here)
    tm_cids = _sql_str_tuple(TM_COMP_IDS)
    tm_comp_rows = client.query_dicts(
        f"""
        SELECT competition_id, name, country, competition_type, gender, team_type, age_category, canonical_competition_id
        FROM iceberg.silver.transfermarkt_competitions
        WHERE competition_id IN {tm_cids}
        """,
        ["cid", "name", "country", "ctype", "gender", "ttype", "age", "canon"],
    )
    tm_skipped_cids: set[str] = set()
    for r in tm_comp_rows:
        cid = str(r["cid"])
        if config.exclude_female_scope and _is_female_row(r["gender"], r["name"]):
            tm_skipped_cids.add(cid)
            continue
        comps.append({
            "source_system": "transfermarkt", "source_competition_id": cid,
            "competition_name": r["name"] or cid, "country_raw": r["country"],
            "gender_raw": r["gender"], "age_group_raw": r["age"],
            "competition_type_raw": r["ctype"], "tier_raw": None,
            "canonical_competition_id_hint": r["canon"], "is_youth_by_name": False,
        })
    tm_ed_rows = client.query_dicts(
        f"""
        SELECT competition_id, edition_id, season_slug, season_format, start_date, end_date
        FROM iceberg.silver.transfermarkt_competition_editions
        WHERE competition_id IN {tm_cids}
          AND CAST(edition_id AS VARCHAR) IN {tm_editions}
        """,
        ["cid", "eid", "slug", "fmt", "sdate", "edate"],
    )
    for r in tm_ed_rows:
        if str(r["cid"]) in tm_skipped_cids:
            continue
        seasons.append({
            "source_system": "transfermarkt", "source_competition_id": str(r["cid"]),
            "source_season_id": str(r["eid"]), "raw_season": str(r["slug"] or r["eid"]),
            "parent_season_key": None, "season_part": None,
            "season_format_hint": r["fmt"], "season_year": None,
            "start_date": r["sdate"], "end_date": r["edate"],
            "is_duplicate_edition": False, "duplicate_of": None,
        })
    tm_sq_rows = client.query_dicts(
        f"""
        SELECT DISTINCT competition_id, edition_id, club_id, club_name
        FROM iceberg.silver.transfermarkt_squad_memberships
        WHERE competition_id IN {tm_cids}
          AND CAST(edition_id AS VARCHAR) IN {tm_editions}
        """,
        ["cid", "eid", "club_id", "club_name"],
    )
    tm_club_rows = client.query_dicts(
        "SELECT club_id, name, country_id, is_national_team FROM iceberg.silver.transfermarkt_clubs",
        ["club_id", "name", "cc", "is_nat"],
    )
    tm_club_meta = {str(r["club_id"]): r for r in tm_club_rows}
    for r in tm_sq_rows:
        if str(r["cid"]) in tm_skipped_cids:
            continue
        club_id = str(r["club_id"])
        cm = tm_club_meta.get(club_id, {})
        _add_team(
            "transfermarkt",
            club_id,
            cm.get("name") or r["club_name"] or club_id,
            country_raw=str(cm["cc"]) if cm.get("cc") is not None else None,
            is_national_team=_to_bool(cm.get("is_nat")),
            comp_id=str(r["cid"]),
            season_id=str(r["eid"]),
        )

    teams_out = [
        {
            "source_system": rec["source_system"],
            "source_team_id": rec["source_team_id"],
            "team_name": rec["team_name"],
            "country_raw": rec["country_raw"],
            "gender_raw": rec["gender_raw"],
            "team_type_raw": rec["team_type_raw"],
            "is_national_team": rec["is_national_team"],
            "parent_team_id": rec["parent_team_id"],
            "parent_team_name": rec["parent_team_name"],
            "competition_ids_json": json.dumps(sorted(rec["competition_ids"])),
            "season_refs_json": json.dumps(sorted(list(x) for x in rec["season_refs"])),
        }
        for rec in sorted(teams_map.values(), key=lambda x: (x["source_system"], x["source_team_id"]))
    ]

    _write_typed_parquet(comps, out_dir / "competitions.parquet", "competitions")
    _write_typed_parquet(seasons, out_dir / "seasons.parquet", "seasons")
    _write_typed_parquet(teams_out, out_dir / "teams.parquet", "teams")
    _write_typed_parquet(matches, out_dir / "matches.parquet", "matches")

    return {
        "competitions": len(comps),
        "seasons": len(seasons),
        "teams": len(teams_out),
        "matches": len(matches),
    }


def _load_match_context_from_store(
    store: IdentityStore,
) -> tuple[dict[tuple[str, str], dict[str, Any]], dict[tuple[str, str], str], list[str], dict[str, str]]:
    """Read P1 canonical match & team mappings directly from the already-open IdentityStore."""
    con = store.con
    m_rows = con.execute(
        """
        SELECT
            r.source_system,
            r.source_id,
            cm.match_entity_id,
            cm.season_entity_id,
            CAST(cm.match_date_utc AS VARCHAR) AS match_date_utc,
            cm.home_team_entity_id,
            cm.away_team_entity_id,
            COALESCE(cm.stratum, 'unknown') AS stratum,
            COALESCE(cm.edge_case_tags_json, '[]') AS tags_json,
            COALESCE(ht.gender, at_.gender, 'unknown') AS gender,
            COALESCE(ht.age_group, at_.age_group, 'unknown') AS age_group
        FROM source_ref_current r
        JOIN canonical_match cm ON cm.match_entity_id = r.entity_id
        LEFT JOIN club_team ht ON ht.team_entity_id = cm.home_team_entity_id
        LEFT JOIN club_team at_ ON at_.team_entity_id = cm.away_team_entity_id
        WHERE r.entity_type = 'match'
        """
    ).fetchall()
    match_ctx: dict[tuple[str, str], dict[str, Any]] = {}
    multi_match_eids: set[str] = set()
    srcs_by_eid: dict[str, set[str]] = defaultdict(set)
    for src, sid, meid, seid, mdate, htid, atid, stratum, tags_json, gender, age_group in m_rows:
        src_l = str(src).lower()
        srcs_by_eid[str(meid)].add(src_l)
        try:
            tags = tuple(json.loads(tags_json)) if tags_json else ()
        except (ValueError, TypeError):
            tags = ()
        match_ctx[(src_l, str(sid))] = {
            "canonical_match_id": str(meid),
            "season_key": str(seid or str(mdate)[:4]),
            "match_date_utc": str(mdate)[:10],
            "home_team_entity_id": str(htid) if htid else None,
            "away_team_entity_id": str(atid) if atid else None,
            "stratum": str(stratum),
            "edge_case_tags": tags,
            "gender": str(gender) if gender and str(gender) != "unknown" else None,
            "age_group": str(age_group) if age_group and str(age_group) != "unknown" else None,
        }
    for meid, srcs in srcs_by_eid.items():
        if len(srcs) >= 2:
            multi_match_eids.add(meid)

    t_rows = con.execute(
        "SELECT source_system, source_id, entity_id FROM source_ref_current WHERE entity_type = 'team'"
    ).fetchall()
    team_eid_map = {(str(s).lower(), str(tid)): str(eid) for s, tid, eid in t_rows}
    tk_rows = con.execute(
        "SELECT team_entity_id, COALESCE(team_kind, '') FROM club_team"
    ).fetchall()
    team_kind_map = {str(eid): str(tk).lower() for eid, tk in tk_rows}
    return match_ctx, team_eid_map, sorted(multi_match_eids), team_kind_map


def extract_p2_players_live(
    client: TrinoQueryClient,
    store: IdentityStore,
    out_dir: Path,
    config: DailySliceConfig,
    *,
    target_canonical_match_ids: set[str] | None = None,
) -> dict[str, int]:
    """Extract lineups, events, and player profiles for selected canonical matches via Trino DBAPI."""
    out_dir.mkdir(parents=True, exist_ok=True)
    match_ctx, team_eid_map, multi_match_eids, team_kind_map = _load_match_context_from_store(store)
    multi_set = set(multi_match_eids)

    mids_by_src: dict[str, list[str]] = defaultdict(list)
    for (src, mid), ctx in match_ctx.items():
        cm_id = ctx["canonical_match_id"]
        if config.only_multi_source_matches and cm_id not in multi_set:
            continue
        if target_canonical_match_ids is not None and cm_id not in target_canonical_match_ids:
            continue
        mids_by_src[src].append(mid)

    if not any(mids_by_src.values()):
        _write_typed_parquet([], out_dir / "lineups.parquet", "lineups")
        _write_typed_parquet([], out_dir / "player_profiles.parquet", "player_profiles")
        return {"lineup_slots": 0, "player_profiles": 0}

    all_profiles: dict[tuple[str, str], dict[str, Any]] = {}

    def _register_profile(src: str, pid: str, name: str, **kw: Any) -> None:
        if not pid or pid == "0":
            return
        k = (src, str(pid))
        cur = all_profiles.get(k)
        if cur is None:
            all_profiles[k] = {
                "source_system": src,
                "source_player_id": str(pid),
                "player_name": name or str(pid),
                "dob": kw.get("dob"),
                "dob_source_field": kw.get("dob_source_field"),
                "birth_year": _safe_int(kw.get("birth_year")),
                "nationality_raw": kw.get("nationality_raw"),
                "gender": kw.get("gender"),
                "age_group": kw.get("age_group"),
                "position_group": kw.get("position_group"),
                "opta_id": kw.get("opta_id"),
            }
        else:
            if (not cur["player_name"] or cur["player_name"] == str(pid)) and name and name != str(pid):
                cur["player_name"] = name
            if not cur["dob"] and kw.get("dob"):
                cur["dob"] = kw["dob"]
                cur["dob_source_field"] = kw.get("dob_source_field")
            if cur["birth_year"] is None and kw.get("birth_year") is not None:
                cur["birth_year"] = _safe_int(kw.get("birth_year"))
            for f in ("nationality_raw", "gender", "age_group", "position_group", "opta_id"):
                if not cur.get(f) and kw.get(f):
                    cur[f] = kw[f]

    def _canon_team_for_slot(src: str, raw_tid: str, side: str, mctx: dict[str, Any]) -> str | None:
        if side == "home" and mctx.get("home_team_entity_id"):
            return mctx["home_team_entity_id"]
        if side == "away" and mctx.get("away_team_entity_id"):
            return mctx["away_team_entity_id"]
        return team_eid_map.get((src, str(raw_tid)))

    with _StreamingTypedParquetWriter(out_dir / "lineups.parquet", "lineups", batch_size=25_000) as lineup_writer:
        # 1. SofaScore
        ss_seasons = _sql_str_tuple(_validate_tokens(config.sofascore_seasons, "sofascore_seasons"))
        ss_mids = mids_by_src.get("sofascore", [])
        if ss_mids:
            ss_prof_map: dict[str, dict[str, Any]] = {}
            ss_queried_pids: set[str] = set()
            for mid_chunk in _iter_id_chunks(ss_mids, 2400):
                ss_l_rows = client.query_batched(
                    f"""
                    SELECT match_id, team_id, team_side, player_id, player_name, position,
                           shirt_number, jersey_number, is_starter, is_unused_substitute,
                           is_substitute, participation_status
                    FROM iceberg.silver.sofascore_match_lineups
                    WHERE bronze_season IN {ss_seasons}
                      AND match_id IN {{in_list}}
                    """,
                    mid_chunk,
                    ["mid", "tid", "side", "pid", "pname", "pos", "shirt", "jersey", "starter", "unused", "issub", "pstatus"],
                    is_int=True,
                )
                ss_s_rows = client.query_batched(
                    f"""
                    SELECT match_id, player_id, minutes_played, goals, goal_assist, own_goals
                    FROM iceberg.silver.sofascore_match_player_stats
                    WHERE bronze_season IN {ss_seasons}
                      AND match_id IN {{in_list}}
                    """,
                    mid_chunk,
                    ["mid", "pid", "mins", "goals", "assists", "og"],
                    is_int=True,
                )
                ss_i_rows = client.query_batched(
                    f"""
                    SELECT match_id, incident_type, minute, player_id, player_in_id, player_out_id, assist1_id
                    FROM iceberg.silver.sofascore_match_incidents
                    WHERE bronze_season IN {ss_seasons}
                      AND match_id IN {{in_list}}
                    """,
                    mid_chunk,
                    ["mid", "itype", "min", "pid", "pin", "pout", "aid"],
                    is_int=True,
                )
                ss_ev: dict[tuple[str, str], dict[str, Any]] = defaultdict(_build_event_bucket)
                for r in ss_s_rows:
                    b = ss_ev[(str(r["mid"]), str(r["pid"]))]
                    b["minutes_played"] = _safe_int(r["mins"])
                    b["goals"] = _safe_int(r["goals"]) or 0
                    b["assists"] = _safe_int(r["assists"]) or 0
                    b["own_goals"] = _safe_int(r["og"]) or 0
                for r in ss_i_rows:
                    it = str(r["itype"] or "").lower()
                    mn = _safe_int(r["min"])
                    if it == "substitution":
                        if r["pin"]:
                            ss_ev[(str(r["mid"]), str(r["pin"]))]["sub_in_minute"] = mn
                        if r["pout"]:
                            ss_ev[(str(r["mid"]), str(r["pout"]))]["sub_out_minute"] = mn
                    elif it == "goal":
                        if r["pid"] and mn is not None:
                            ss_ev[(str(r["mid"]), str(r["pid"]))]["goal_minutes"].append(mn)
                        if r["aid"] and mn is not None:
                            ss_ev[(str(r["mid"]), str(r["aid"]))]["assist_minutes"].append(mn)
                    elif it == "card":
                        if r["pid"] and mn is not None:
                            ss_ev[(str(r["mid"]), str(r["pid"]))]["card_minutes"].append(mn)
                del ss_s_rows, ss_i_rows

                ss_new_pids = sorted(
                    {str(r["pid"]) for r in ss_l_rows if r["pid"] and str(r["pid"]) != "0"} - ss_queried_pids
                )
                if ss_new_pids:
                    ss_queried_pids.update(ss_new_pids)
                    ss_p_rows = client.query_batched(
                        """
                        SELECT player_id, player_name, date_of_birth, gender, country_alpha3, country_alpha2
                        FROM iceberg.silver.sofascore_player_profiles
                        WHERE player_id IN {in_list}
                        """,
                        ss_new_pids,
                        ["pid", "pname", "dob", "gender", "c3", "c2"],
                        is_int=True,
                        batch_size=1500,
                    )
                    for r in ss_p_rows:
                        pid = str(r["pid"])
                        prev = ss_prof_map.get(pid)
                        dob = str(r["dob"])[:10] if r["dob"] else None
                        gender = "male" if str(r["gender"] or "").upper() == "M" else ("female" if str(r["gender"] or "").upper() == "F" else None)
                        cc = r["c3"] or r["c2"]
                        if prev is None or (not prev["dob"] and dob):
                            ss_prof_map[pid] = {"name": r["pname"], "dob": dob, "gender": gender, "nat": cc}
                        _register_profile(
                            "sofascore", pid, str(r["pname"] or ""),
                            dob=dob, dob_source_field=("sofascore.date_of_birth" if dob else None),
                            nationality_raw=cc, gender=gender,
                        )
                    del ss_p_rows

                for r in ss_l_rows:
                    mid = str(r["mid"])
                    mctx = match_ctx.get(("sofascore", mid))
                    if not mctx:
                        continue
                    pid = str(r["pid"]) if r["pid"] and str(r["pid"]) != "0" else None
                    side = _norm_side(r["side"])
                    ev = ss_ev.get((mid, pid or ""), _build_event_bucket())
                    pr = ss_prof_map.get(pid or "", {})
                    ctid = _canon_team_for_slot("sofascore", str(r["tid"] or ""), side, mctx)
                    lineup_writer.append({
                        "source_system": "sofascore", "source_match_id": mid,
                        "canonical_match_id": mctx["canonical_match_id"], "season_key": mctx["season_key"],
                        "source_team_id": str(r["tid"] or ""), "canonical_team_id": ctid, "team_side": side,
                        "source_player_id": pid, "local_player_key": None,
                        "player_name": str(r["pname"] or pr.get("name") or ""), "opta_id": None,
                        "shirt_number": _safe_int(r["shirt"]) or _safe_int(r["jersey"]),
                        "position_raw": r["pos"], "position_group": normalize_position_group("sofascore", r["pos"]),
                        "is_starter": _to_bool(r["starter"]) if r["starter"] is not None else None,
                        "is_unused_sub": _to_bool(r["unused"]) if r["unused"] is not None else None,
                        "sub_in_minute": ev["sub_in_minute"], "sub_out_minute": ev["sub_out_minute"],
                        "minutes_played": ev["minutes_played"], "goals": ev["goals"], "assists": ev["assists"],
                        "own_goals": ev["own_goals"], "yellow_cards": 0, "red_cards": 0,
                        "goal_minutes_json": json.dumps(sorted(ev["goal_minutes"])),
                        "card_minutes_json": json.dumps(sorted(ev["card_minutes"])),
                        "assist_minutes_json": json.dumps(sorted(ev["assist_minutes"])),
                        "dob": pr.get("dob"), "dob_source_field": ("sofascore.date_of_birth" if pr.get("dob") else None),
                        "birth_year": None, "age": None, "nationality_raw": pr.get("nat"),
                        "gender": pr.get("gender") or mctx["gender"], "age_group": None,
                        "stratum": _slot_stratum(mctx["stratum"], ctid, team_kind_map),
                        "edge_case_tags_json": json.dumps(list(mctx["edge_case_tags"])),
                        "match_date_utc": mctx["match_date_utc"],
                    })
                del ss_l_rows, ss_ev
            del ss_prof_map, ss_queried_pids
            gc.collect()

        # 2. FotMob
        fm_mids = mids_by_src.get("fotmob", [])
        if fm_mids:
            fm_prof_map: dict[str, dict[str, Any]] = {}
            fm_queried_pids: set[str] = set()
            for mid_chunk in _iter_id_chunks(fm_mids, 2400):
                fm_l_rows = client.query_batched(
                    """
                    SELECT match_id, team_id, side, player_id, local_player_key, opta_id,
                           player_name, shirt_number, position_id, usual_playing_position_id,
                           lineup_role, age, country_code, sub_in_minute, sub_out_minute
                    FROM iceberg.silver.fotmob_match_lineups
                    WHERE match_id IN {in_list}
                    """,
                    mid_chunk,
                    ["mid", "tid", "side", "pid", "lkey", "opta", "pname", "shirt", "posid", "uposid", "role", "age", "cc", "subin", "subout"],
                    is_int=True,
                )
                fm_e_rows = client.query_batched(
                    """
                    SELECT match_id, event_type, minute, player_id, assist_player_id, card
                    FROM iceberg.silver.fotmob_match_events
                    WHERE match_id IN {in_list}
                    """,
                    mid_chunk,
                    ["mid", "etype", "min", "pid", "aid", "card"],
                    is_int=True,
                )
                fm_ev: dict[tuple[str, str], dict[str, Any]] = defaultdict(_build_event_bucket)
                for r in fm_e_rows:
                    et = str(r["etype"] or "").lower()
                    mn = _safe_int(r["min"])
                    pid = str(r["pid"]) if r["pid"] else ""
                    if "goal" in et and pid and mn is not None:
                        b = fm_ev[(str(r["mid"]), pid)]
                        b["goals"] += 1
                        b["goal_minutes"].append(mn)
                        if r["aid"] and mn is not None:
                            ba = fm_ev[(str(r["mid"]), str(r["aid"]))]
                            ba["assists"] += 1
                            ba["assist_minutes"].append(mn)
                    elif ("card" in et or r["card"]) and pid and mn is not None:
                        fm_ev[(str(r["mid"]), pid)]["card_minutes"].append(mn)
                del fm_e_rows

                fm_new_pids = sorted(
                    {str(r["pid"]) for r in fm_l_rows if r["pid"] and str(r["pid"]) not in ("", "0")} - fm_queried_pids
                )
                if fm_new_pids:
                    fm_queried_pids.update(fm_new_pids)
                    fm_p_rows = client.query_batched(
                        """
                        SELECT player_id, player_name, birth_date, gender, country_code
                        FROM iceberg.silver.fotmob_players
                        WHERE player_id IN {in_list}
                        """,
                        fm_new_pids,
                        ["pid", "pname", "dob", "gender", "cc"],
                        is_int=True,
                        batch_size=1500,
                    )
                    for r in fm_p_rows:
                        pid = str(r["pid"])
                        dob = str(r["dob"])[:10] if r["dob"] else None
                        gender = str(r["gender"] or "").lower() or None
                        if gender not in ("male", "female"):
                            gender = None
                        fm_prof_map[pid] = {"name": r["pname"], "dob": dob, "gender": gender, "nat": r["cc"]}
                        _register_profile(
                            "fotmob", pid, str(r["pname"] or ""),
                            dob=dob, dob_source_field=("fotmob.birth_date" if dob else None),
                            nationality_raw=r["cc"], gender=gender,
                        )
                    del fm_p_rows

                for r in fm_l_rows:
                    mid = str(r["mid"])
                    mctx = match_ctx.get(("fotmob", mid))
                    if not mctx:
                        continue
                    raw_pid = str(r["pid"] or "").strip()
                    pid = raw_pid if (raw_pid and raw_pid != "0") else None
                    side = _norm_side(r["side"])
                    ev = fm_ev.get((mid, pid or ""), _build_event_bucket())
                    pr = fm_prof_map.get(pid or "", {})
                    role_l = str(r["role"] or "").lower()
                    is_starter = True if "starter" in role_l else (False if role_l else None)
                    pos_g = normalize_position_group("fotmob", r["posid"], usual_position_id=_safe_int(r["uposid"]))
                    opta = str(r["opta"]).strip() if r["opta"] else None
                    if pid and opta:
                        _register_profile("fotmob", pid, str(r["pname"] or ""), opta_id=opta)
                    ctid = _canon_team_for_slot("fotmob", str(r["tid"] or ""), side, mctx)
                    lineup_writer.append({
                        "source_system": "fotmob", "source_match_id": mid,
                        "canonical_match_id": mctx["canonical_match_id"], "season_key": mctx["season_key"],
                        "source_team_id": str(r["tid"] or ""), "canonical_team_id": ctid, "team_side": side,
                        "source_player_id": pid, "local_player_key": str(r["lkey"] or "") or None,
                        "player_name": str(r["pname"] or pr.get("name") or ""), "opta_id": opta,
                        "shirt_number": _safe_int(r["shirt"]), "position_raw": str(r["posid"] or ""),
                        "position_group": pos_g, "is_starter": is_starter, "is_unused_sub": None,
                        "sub_in_minute": _safe_int(r["subin"]), "sub_out_minute": _safe_int(r["subout"]),
                        "minutes_played": None, "goals": ev["goals"], "assists": ev["assists"],
                        "own_goals": ev["own_goals"], "yellow_cards": 0, "red_cards": 0,
                        "goal_minutes_json": json.dumps(sorted(ev["goal_minutes"])),
                        "card_minutes_json": json.dumps(sorted(ev["card_minutes"])),
                        "assist_minutes_json": json.dumps(sorted(ev["assist_minutes"])),
                        "dob": pr.get("dob"), "dob_source_field": ("fotmob.birth_date" if pr.get("dob") else None),
                        "birth_year": None, "age": _safe_int(r["age"]),
                        "nationality_raw": r["cc"] or pr.get("nat"),
                        "gender": pr.get("gender") or mctx["gender"], "age_group": None,
                        "stratum": _slot_stratum(mctx["stratum"], ctid, team_kind_map),
                        "edge_case_tags_json": json.dumps(list(mctx["edge_case_tags"])),
                        "match_date_utc": mctx["match_date_utc"],
                    })
                del fm_l_rows, fm_ev
            del fm_prof_map, fm_queried_pids
            gc.collect()

        # 3. WhoScored
        ws_mids = mids_by_src.get("whoscored", [])
        if ws_mids:
            ws_prof_map: dict[str, dict[str, Any]] = {}
            ws_queried_pids: set[str] = set()
            for mid_chunk in _iter_id_chunks(ws_mids, 2400):
                ws_l_rows = client.query_batched(
                    """
                    SELECT game_id, team_id, side, player_id, player_name, player_position,
                           shirt_no, is_starter, subbed_in_expanded_minute, subbed_out_expanded_minute,
                           minutes_played, age
                    FROM iceberg.silver.whoscored_match_lineups
                    WHERE game_id IN {in_list}
                    """,
                    mid_chunk,
                    ["mid", "tid", "side", "pid", "pname", "pos", "shirt", "starter", "subin", "subout", "mins", "age"],
                    is_int=True,
                )
                ws_i_rows = client.query_batched(
                    """
                    SELECT game_id, incident_type, incident_minute, expanded_minute, player_id
                    FROM iceberg.silver.whoscored_match_incidents
                    WHERE game_id IN {in_list}
                    """,
                    mid_chunk,
                    ["mid", "itype", "imin", "emin", "pid"],
                    is_int=True,
                )
                ws_ev: dict[tuple[str, str], dict[str, Any]] = defaultdict(_build_event_bucket)
                for r in ws_i_rows:
                    it = str(r["itype"] or "").lower()
                    mn = _safe_int(r["imin"]) if r["imin"] is not None else _safe_int(r["emin"])
                    pid = str(r["pid"]) if r["pid"] else ""
                    if not pid or mn is None:
                        continue
                    if "goal" in it:
                        ws_ev[(str(r["mid"]), pid)]["goals"] += 1
                        ws_ev[(str(r["mid"]), pid)]["goal_minutes"].append(mn)
                    elif "card" in it:
                        ws_ev[(str(r["mid"]), pid)]["card_minutes"].append(mn)
                del ws_i_rows

                ws_new_pids = sorted(
                    {str(r["pid"]) for r in ws_l_rows if r["pid"] and str(r["pid"]) != "0"} - ws_queried_pids
                )
                if ws_new_pids:
                    ws_queried_pids.update(ws_new_pids)
                    ws_p_rows = client.query_batched(
                        """
                        SELECT player_id, player_name, date_of_birth, country_code, nationality
                        FROM iceberg.silver.whoscored_player_profiles
                        WHERE player_id IN {in_list}
                        """,
                        ws_new_pids,
                        ["pid", "pname", "dob", "cc", "nat"],
                        is_int=True,
                        batch_size=1500,
                    )
                    for r in ws_p_rows:
                        pid = str(r["pid"])
                        dob = str(r["dob"])[:10] if r["dob"] else None
                        cc = r["cc"] or r["nat"]
                        ws_prof_map[pid] = {"name": r["pname"], "dob": dob, "nat": cc}
                        _register_profile(
                            "whoscored", pid, str(r["pname"] or ""),
                            dob=dob, dob_source_field=("whoscored.date_of_birth" if dob else None),
                            nationality_raw=cc,
                        )
                    del ws_p_rows

                for r in ws_l_rows:
                    mid = str(r["mid"])
                    mctx = match_ctx.get(("whoscored", mid))
                    if not mctx:
                        continue
                    pid = str(r["pid"]) if r["pid"] and str(r["pid"]) != "0" else None
                    side = _norm_side(r["side"])
                    ev = ws_ev.get((mid, pid or ""), _build_event_bucket())
                    pr = ws_prof_map.get(pid or "", {})
                    ctid = _canon_team_for_slot("whoscored", str(r["tid"] or ""), side, mctx)
                    lineup_writer.append({
                        "source_system": "whoscored", "source_match_id": mid,
                        "canonical_match_id": mctx["canonical_match_id"], "season_key": mctx["season_key"],
                        "source_team_id": str(r["tid"] or ""), "canonical_team_id": ctid, "team_side": side,
                        "source_player_id": pid, "local_player_key": None,
                        "player_name": str(r["pname"] or pr.get("name") or ""), "opta_id": None,
                        "shirt_number": _safe_int(r["shirt"]), "position_raw": r["pos"],
                        "position_group": normalize_position_group("whoscored", r["pos"]),
                        "is_starter": _to_bool(r["starter"]) if r["starter"] is not None else None,
                        "is_unused_sub": None,
                        "sub_in_minute": _safe_int(r["subin"]), "sub_out_minute": _safe_int(r["subout"]),
                        "minutes_played": _safe_int(r["mins"]), "goals": ev["goals"],
                        "assists": 0, "own_goals": 0, "yellow_cards": 0, "red_cards": 0,
                        "goal_minutes_json": json.dumps(sorted(ev["goal_minutes"])),
                        "card_minutes_json": json.dumps(sorted(ev["card_minutes"])),
                        "assist_minutes_json": json.dumps([]),
                        "dob": pr.get("dob"), "dob_source_field": ("whoscored.date_of_birth" if pr.get("dob") else None),
                        "birth_year": None, "age": _safe_int(r["age"]),
                        "nationality_raw": pr.get("nat"), "gender": mctx["gender"], "age_group": None,
                        "stratum": _slot_stratum(mctx["stratum"], ctid, team_kind_map),
                        "edge_case_tags_json": json.dumps(list(mctx["edge_case_tags"])),
                        "match_date_utc": mctx["match_date_utc"],
                    })
                del ws_l_rows, ws_ev
            del ws_prof_map, ws_queried_pids
            gc.collect()

        # 4. ESPN
        es_years = _sql_int_tuple(config.espn_season_years)
        es_mids = mids_by_src.get("espn", [])
        if es_mids:
            for mid_chunk in _iter_id_chunks(es_mids, 2400):
                es_l_rows = client.query_batched(
                    f"""
                    SELECT event_id, team_id, side, athlete_id, player_name, jersey_number,
                           position, starter, subbed_in, subbed_out, sub_in_minute, sub_out_minute,
                           total_goals, goal_assists, own_goals, yellow_cards, red_cards
                    FROM iceberg.silver.espn_match_lineups
                    WHERE season_year IN {es_years}
                      AND event_id IN {{in_list}}
                    """,
                    mid_chunk,
                    ["mid", "tid", "side", "pid", "pname", "shirt", "pos", "starter", "subin_f", "subout_f", "subin", "subout", "goals", "assists", "og", "yc", "rc"],
                    is_int=True,
                )
                es_e_rows = client.query_batched(
                    f"""
                    SELECT event_id, minute, primary_athlete_id, secondary_athlete_id,
                           scoring_play, red_card, yellow_card
                    FROM iceberg.silver.espn_match_events
                    WHERE season_year IN {es_years}
                      AND event_id IN {{in_list}}
                      AND (scoring_play = true OR red_card = true OR yellow_card = true)
                    """,
                    mid_chunk,
                    ["mid", "min", "pid", "aid", "goal", "rc", "yc"],
                    is_int=True,
                )
                es_ev: dict[tuple[str, str], dict[str, Any]] = defaultdict(_build_event_bucket)
                for r in es_e_rows:
                    mn = _safe_int(r["min"])
                    pid = str(r["pid"]) if r["pid"] else ""
                    if not pid or mn is None:
                        continue
                    if _to_bool(r["goal"]):
                        es_ev[(str(r["mid"]), pid)]["goal_minutes"].append(mn)
                        if r["aid"]:
                            es_ev[(str(r["mid"]), str(r["aid"]))]["assist_minutes"].append(mn)
                    if _to_bool(r["yc"]) or _to_bool(r["rc"]):
                        es_ev[(str(r["mid"]), pid)]["card_minutes"].append(mn)
                del es_e_rows

                for r in es_l_rows:
                    mid = str(r["mid"])
                    mctx = match_ctx.get(("espn", mid))
                    if not mctx:
                        continue
                    pid = str(r["pid"]) if r["pid"] and str(r["pid"]) != "0" else None
                    side = _norm_side(r["side"])
                    ev = es_ev.get((mid, pid or ""), _build_event_bucket())
                    if pid:
                        _register_profile("espn", pid, str(r["pname"] or ""))
                    ctid = _canon_team_for_slot("espn", str(r["tid"] or ""), side, mctx)
                    lineup_writer.append({
                        "source_system": "espn", "source_match_id": mid,
                        "canonical_match_id": mctx["canonical_match_id"], "season_key": mctx["season_key"],
                        "source_team_id": str(r["tid"] or ""), "canonical_team_id": ctid, "team_side": side,
                        "source_player_id": pid, "local_player_key": None,
                        "player_name": str(r["pname"] or ""), "opta_id": None,
                        "shirt_number": _safe_int(r["shirt"]), "position_raw": r["pos"],
                        "position_group": normalize_position_group("espn", r["pos"]),
                        "is_starter": _to_bool(r["starter"]) if r["starter"] is not None else None,
                        "is_unused_sub": None,
                        "sub_in_minute": _safe_int(r["subin"]), "sub_out_minute": _safe_int(r["subout"]),
                        "minutes_played": None,
                        "goals": _safe_int(r["goals"]) or 0, "assists": _safe_int(r["assists"]) or 0,
                        "own_goals": _safe_int(r["og"]) or 0,
                        "yellow_cards": _safe_int(r["yc"]) or 0, "red_cards": _safe_int(r["rc"]) or 0,
                        "goal_minutes_json": json.dumps(sorted(ev["goal_minutes"])),
                        "card_minutes_json": json.dumps(sorted(ev["card_minutes"])),
                        "assist_minutes_json": json.dumps(sorted(ev["assist_minutes"])),
                        "dob": None, "dob_source_field": None, "birth_year": None, "age": None,
                        "nationality_raw": None, "gender": mctx["gender"], "age_group": None,
                        "stratum": _slot_stratum(mctx["stratum"], ctid, team_kind_map),
                        "edge_case_tags_json": json.dumps(list(mctx["edge_case_tags"])),
                        "match_date_utc": mctx["match_date_utc"],
                    })
                del es_l_rows, es_ev
            gc.collect()

        # 5. FBref
        fb_mids = mids_by_src.get("fbref", [])
        if fb_mids:
            fb_by_map: dict[str, dict[str, Any]] = {}
            fb_queried_pids: set[str] = set()
            for mid_chunk in _iter_id_chunks(fb_mids, 2400):
                fb_l_rows = client.query_batched(
                    """
                    SELECT match_id, team, player_key, player_id, player_name, is_starter, position, shirt_number
                    FROM iceberg.silver.fbref_match_lineups
                    WHERE match_id IN {in_list}
                    """,
                    mid_chunk,
                    ["mid", "team", "pkey", "pid", "pname", "starter", "pos", "shirt"],
                    is_int=False,
                )
                fb_s_rows = client.query_batched(
                    """
                    SELECT match_id, team_side, player_id, player_key, nation_code, minutes, goals, assists, yellow_cards, red_cards, own_goals
                    FROM iceberg.silver.fbref_match_player_stats
                    WHERE match_id IN {in_list}
                    """,
                    mid_chunk,
                    ["mid", "side", "pid", "pkey", "nat", "mins", "goals", "assists", "yc", "rc", "og"],
                    is_int=False,
                )
                fb_e_rows = client.query_batched(
                    """
                    SELECT match_id, minute, event_type, player_id, secondary_player_id
                    FROM iceberg.silver.fbref_match_events
                    WHERE match_id IN {in_list}
                    """,
                    mid_chunk,
                    ["mid", "min", "etype", "pid", "sid"],
                    is_int=False,
                )
                fb_stats_map: dict[tuple[str, str], dict[str, Any]] = {}
                fb_team_side_map: dict[tuple[str, str], str] = {}
                for r in fb_s_rows:
                    mid = str(r["mid"])
                    key = str(r["pid"] or r["pkey"] or "")
                    side = _norm_side(r["side"])
                    if key:
                        fb_stats_map[(mid, key)] = r
                        if side:
                            fb_team_side_map[(mid, key)] = side
                fb_ev: dict[tuple[str, str], dict[str, Any]] = defaultdict(_build_event_bucket)
                for r in fb_e_rows:
                    et = str(r["etype"] or "").lower()
                    mn = _safe_int(r["min"])
                    pid = str(r["pid"] or "")
                    if not pid or mn is None:
                        continue
                    if "sub" in et:
                        fb_ev[(str(r["mid"]), pid)]["sub_in_minute"] = mn
                        if r["sid"]:
                            fb_ev[(str(r["mid"]), str(r["sid"]))]["sub_out_minute"] = mn
                    elif "goal" in et:
                        fb_ev[(str(r["mid"]), pid)]["goal_minutes"].append(mn)
                        if r["sid"]:
                            fb_ev[(str(r["mid"]), str(r["sid"]))]["assist_minutes"].append(mn)
                    elif "card" in et:
                        fb_ev[(str(r["mid"]), pid)]["card_minutes"].append(mn)
                del fb_s_rows, fb_e_rows

                fb_new_pids = sorted(
                    {str(r["pid"]) for r in fb_l_rows if r["pid"] and str(r["pid"]).strip()} - fb_queried_pids
                )
                if fb_new_pids:
                    fb_queried_pids.update(fb_new_pids)
                    fb_by_rows = client.query_batched(
                        """
                        SELECT DISTINCT player_id, birth_year, nation_code
                        FROM iceberg.silver.fbref_player_season_stats
                        WHERE player_id IN {in_list}
                          AND birth_year IS NOT NULL
                        """,
                        fb_new_pids,
                        ["pid", "byear", "nat"],
                        is_int=False,
                        batch_size=1200,
                    )
                    for r in fb_by_rows:
                        pid = str(r["pid"])
                        if pid not in fb_by_map:
                            fb_by_map[pid] = {"birth_year": _safe_int(r["byear"]), "nat": r["nat"]}
                        _register_profile(
                            "fbref", pid, "",
                            birth_year=_safe_int(r["byear"]),
                            dob_source_field="fbref.birth_year",
                            nationality_raw=r["nat"],
                        )
                    del fb_by_rows

                fb_match_names = client.query_batched(
                    """
                    SELECT match_id, home_team, away_team, home_team_id, away_team_id
                    FROM iceberg.silver.fbref_matches
                    WHERE match_id IN {in_list}
                    """,
                    mid_chunk,
                    ["mid", "hteam", "ateam", "htid", "atid"],
                    is_int=False,
                )
                fb_m_meta = {str(r["mid"]): r for r in fb_match_names}
                del fb_match_names

                for r in fb_l_rows:
                    mid = str(r["mid"])
                    mctx = match_ctx.get(("fbref", mid))
                    if not mctx:
                        continue
                    pid = str(r["pid"]).strip() if r["pid"] and str(r["pid"]).strip() else None
                    pkey = str(r["pkey"] or "").strip() or None
                    stat_key = (mid, pid or pkey or "")
                    st = fb_stats_map.get(stat_key, {})
                    ev = fb_ev.get((mid, pid or ""), _build_event_bucket())
                    mm = fb_m_meta.get(mid, {})
                    team_name = str(r["team"] or "")
                    side = fb_team_side_map.get(stat_key, "")
                    raw_tid = ""
                    if not side:
                        if team_name and team_name == str(mm.get("hteam") or ""):
                            side = "home"
                            raw_tid = str(mm.get("htid") or "")
                        elif team_name and team_name == str(mm.get("ateam") or ""):
                            side = "away"
                            raw_tid = str(mm.get("atid") or "")
                    else:
                        raw_tid = str(mm.get("htid") if side == "home" else mm.get("atid") or "")
                    bpm = fb_by_map.get(pid or "", {})
                    byear = bpm.get("birth_year")
                    nat = st.get("nat") or bpm.get("nat")
                    if pid:
                        _register_profile(
                            "fbref", pid, str(r["pname"] or ""),
                            birth_year=byear,
                            dob_source_field=("fbref.birth_year" if byear else None),
                            nationality_raw=nat,
                        )
                    ctid = _canon_team_for_slot("fbref", raw_tid, side, mctx)
                    lineup_writer.append({
                        "source_system": "fbref", "source_match_id": mid,
                        "canonical_match_id": mctx["canonical_match_id"], "season_key": mctx["season_key"],
                        "source_team_id": raw_tid or team_name, "canonical_team_id": ctid, "team_side": side,
                        "source_player_id": pid, "local_player_key": pkey if not pid else None,
                        "player_name": str(r["pname"] or ""), "opta_id": None,
                        "shirt_number": _safe_int(r["shirt"]), "position_raw": r["pos"],
                        "position_group": normalize_position_group("fbref", r["pos"]),
                        "is_starter": _to_bool(r["starter"]) if r["starter"] is not None else None,
                        "is_unused_sub": None,
                        "sub_in_minute": ev["sub_in_minute"], "sub_out_minute": ev["sub_out_minute"],
                        "minutes_played": _safe_int(st.get("mins")),
                        "goals": _safe_int(st.get("goals")) or 0, "assists": _safe_int(st.get("assists")) or 0,
                        "own_goals": _safe_int(st.get("og")) or 0,
                        "yellow_cards": _safe_int(st.get("yc")) or 0, "red_cards": _safe_int(st.get("rc")) or 0,
                        "goal_minutes_json": json.dumps(sorted(ev["goal_minutes"])),
                        "card_minutes_json": json.dumps(sorted(ev["card_minutes"])),
                        "assist_minutes_json": json.dumps(sorted(ev["assist_minutes"])),
                        "dob": None, "dob_source_field": ("fbref.birth_year" if byear else None),
                        "birth_year": byear, "age": None, "nationality_raw": nat,
                        "gender": mctx["gender"], "age_group": None,
                        "stratum": _slot_stratum(mctx["stratum"], ctid, team_kind_map),
                        "edge_case_tags_json": json.dumps(list(mctx["edge_case_tags"])),
                        "match_date_utc": mctx["match_date_utc"],
                    })
                del fb_l_rows, fb_stats_map, fb_team_side_map, fb_ev, fb_m_meta
            del fb_by_map, fb_queried_pids
            gc.collect()

    num_lineups = lineup_writer.total_rows
    del match_ctx, team_eid_map, multi_match_eids, multi_set, team_kind_map
    profiles_out = [all_profiles[k] for k in sorted(all_profiles)]
    num_profiles = len(profiles_out)
    _write_typed_parquet(profiles_out, out_dir / "player_profiles.parquet", "player_profiles")
    del all_profiles, profiles_out
    gc.collect()
    return {"lineup_slots": num_lineups, "player_profiles": num_profiles}


def extract_p3_asymmetric_live(
    client: TrinoQueryClient,
    store: IdentityStore,
    p2_slice_dir: Path,
    out_dir: Path,
    config: DailySliceConfig,
) -> dict[str, int]:
    """Extract ClubElo + Transfermarkt + P2 heights slice via bounded streaming Trino DBAPI."""
    out_dir.mkdir(parents=True, exist_ok=True)
    con = store.con

    min_date_row = con.execute(
        """
        SELECT MIN(cm.match_date_utc)
        FROM canonical_match cm
        JOIN entity e ON e.entity_id = cm.match_entity_id
        WHERE e.status IN ('active', 'provisional')
        """
    ).fetchone()
    min_dt = parse_iso_date(min_date_row[0]) if min_date_row and min_date_row[0] else None
    clubelo_since = (min_dt - timedelta(days=7)).isoformat() if min_dt else "2025-03-01"

    tm_club_ids = sorted(
        {
            int(r[0])
            for r in con.execute(
                """
                SELECT DISTINCT source_id FROM source_ref_current
                WHERE source_system = 'transfermarkt' AND entity_type IN ('team', 'club')
                """
            ).fetchall()
            if str(r[0]).isdigit()
        }
    )

    p2_ids_by_src: dict[str, set[str]] = defaultdict(set)
    for ss, sid in con.execute(
        """
        SELECT DISTINCT source_system, source_id
        FROM source_ref_current
        WHERE entity_type = 'player' AND source_system IN ('sofascore', 'fotmob', 'whoscored')
        """
    ).fetchall():
        p2_ids_by_src[str(ss).lower()].add(str(sid))

    counts: dict[str, int] = {}

    if config.include_clubelo:
        ce_clubs = client.query_dicts(
            """
            SELECT club_key, slug, name, manifest_club_name, country, level, level_group,
                   level_section, is_provisional, has_history, first_rating_date,
                   last_rating_date, rating_days_count
            FROM iceberg.silver.clubelo_club
            ORDER BY club_key
            """,
            [
                "club_key", "slug", "name", "manifest_club_name", "country", "level",
                "level_group", "level_section", "is_provisional", "has_history",
                "first_rating_date", "last_rating_date", "rating_days_count",
            ],
        )
        ce_club_matches = client.query_dicts(
            f"""
            SELECT slug, row_seq, match_date, venue, opp_slug, opp_name, opp_country,
                   ft, et, pen, has_result
            FROM iceberg.silver.clubelo_club_match
            WHERE has_result = true AND match_date >= DATE '{clubelo_since}'
            ORDER BY match_date, slug, row_seq
            """,
            [
                "slug", "row_seq", "match_date", "venue", "opp_slug", "opp_name",
                "opp_country", "ft", "et", "pen", "has_result",
            ],
        )
        ce_results = client.query_dicts(
            f"""
            SELECT match_date, home_key, away_key, home_slug, away_slug, home_name,
                   away_name, home_country, away_country, ft, et, pen, is_final
            FROM iceberg.silver.clubelo_result
            WHERE is_final = true AND match_date >= DATE '{clubelo_since}'
            ORDER BY match_date, home_key, away_key
            """,
            [
                "match_date", "home_key", "away_key", "home_slug", "away_slug",
                "home_name", "away_name", "home_country", "away_country",
                "ft", "et", "pen", "is_final",
            ],
        )
    else:
        ce_clubs, ce_club_matches, ce_results = [], [], []

    _write_typed_parquet(ce_clubs, out_dir / "clubelo_clubs.parquet", "clubelo_clubs")
    _write_typed_parquet(ce_club_matches, out_dir / "clubelo_club_matches.parquet", "clubelo_club_matches")
    _write_typed_parquet(ce_results, out_dir / "clubelo_results.parquet", "clubelo_results")
    counts["clubelo_clubs"] = len(ce_clubs)
    counts["clubelo_club_matches"] = len(ce_club_matches)
    counts["clubelo_results"] = len(ce_results)

    if config.include_tm_players:
        tm_editions = client.query_dicts(
            """
            SELECT competition_id, edition_id, edition_label, season_slug, season_format,
                   start_date, end_date, edition_end_date
            FROM iceberg.silver.transfermarkt_competition_editions
            ORDER BY competition_id, edition_id
            """,
            [
                "competition_id", "edition_id", "edition_label", "season_slug",
                "season_format", "start_date", "end_date", "edition_end_date",
            ],
        )

        # Scope squads/transfers in Trino by active P1 TM clubs to stay well inside 6 GB RAM.
        tm_club_id_strs = [str(cid) for cid in tm_club_ids]
        squad_cols = [
            "competition_id", "edition_id", "club_id", "player_id", "season_slug",
            "club_name", "player_name", "shirt_number", "joined_at",
            "signed_from_club_id", "is_on_loan", "loan_from_club_id",
            "loan_from_club_name", "loan_until", "nationality_secondary",
        ]
        transfer_cols = [
            "transfer_id", "player_id", "transfer_date", "event_season", "from_club_id",
            "from_club_name", "from_is_special", "to_club_id", "to_club_name",
            "to_is_special", "fee_kind", "is_loan_end", "is_upcoming",
        ]
        tm_player_cols = [
            "player_id", "player_slug", "player_name", "position", "dob", "age",
            "height_cm", "nationality", "latest_competition_id", "latest_edition_id",
            "latest_season_slug", "latest_club_id", "latest_club_name",
        ]

        scoped_club_set = set(tm_club_ids)
        scoped_tm_pids: set[int] = set()
        tm_squads: list[dict[str, Any]] = []
        tm_transfers: list[dict[str, Any]] = []
        seen_tr: set[str] = set()
        if tm_club_id_strs:
            tm_squads = client.query_batched(
                """
                SELECT competition_id, edition_id, club_id, player_id, season_slug, club_name,
                       player_name, shirt_number, joined_at, signed_from_club_id, is_on_loan,
                       loan_from_club_id, loan_from_club_name, loan_until, nationality_secondary
                FROM iceberg.silver.transfermarkt_squad_memberships
                WHERE club_id IN {in_list}
                """,
                tm_club_id_strs,
                squad_cols,
                is_int=True,
                batch_size=500,
            )
            for r in tm_squads:
                pid = _to_int(r.get("player_id"))
                if pid is not None and _to_int(r.get("club_id")) in scoped_club_set:
                    scoped_tm_pids.add(pid)

            raw_transfers = client.query_batched(
                """
                SELECT transfer_id, player_id, transfer_date, event_season, from_club_id,
                       from_club_name, from_is_special, to_club_id, to_club_name,
                       to_is_special, fee_kind, is_loan_end, is_upcoming
                FROM iceberg.silver.transfermarkt_transfer_events
                WHERE from_club_id IN {in_list} OR to_club_id IN {in_list}
                """,
                tm_club_id_strs,
                transfer_cols,
                is_int=True,
                batch_size=400,
            )
            # Deduplicate across chunks when a transfer connects clubs in different 400-club batches.
            for r in raw_transfers:
                tid = str(r.get("transfer_id"))
                if tid in seen_tr:
                    continue
                seen_tr.add(tid)
                tm_transfers.append(r)
                pid = _to_int(r.get("player_id"))
                fc = _to_int(r.get("from_club_id"))
                tc = _to_int(r.get("to_club_id"))
                if pid is not None and (fc in scoped_club_set or tc in scoped_club_set):
                    scoped_tm_pids.add(pid)
            del raw_transfers

        p2_dob_surnames: set[tuple[str, str]] = set()
        prof_path = p2_slice_dir / "player_profiles.parquet"
        if prof_path.is_file():
            import duckdb

            con_tmp = duckdb.connect(":memory:")
            try:
                for dob_v, pname_v in con_tmp.execute(
                    """
                    SELECT DISTINCT substring(dob, 1, 10), player_name
                    FROM read_parquet(?)
                    WHERE dob IS NOT NULL AND length(dob) >= 10 AND substring(dob, 6, 5) <> '01-01'
                      AND COALESCE(dob_source_field, '') <> 'fbref.birth_year' AND player_name IS NOT NULL
                    """,
                    [str(prof_path)],
                ).fetchall():
                    toks = parse_person_name(str(pname_v)).core_tokens
                    if toks:
                        p2_dob_surnames.add((str(dob_v), toks[-1]))
            finally:
                con_tmp.close()

        # Stream transfermarkt_players in bounded chunks instead of buffering the whole table.
        extra_tm_pids: set[int] = set()
        tm_dup_groups: dict[tuple[str, str], list[int]] = defaultdict(list)
        tm_players_by_id: dict[int, dict[str, Any]] = {}
        tm_player_sql = """
            SELECT player_id, player_slug, player_name, position, dob, age, height_cm,
                   nationality, latest_competition_id, latest_edition_id, latest_season_slug,
                   latest_club_id, latest_club_name
            FROM iceberg.silver.transfermarkt_players
        """
        for batch in client.iter_dicts(tm_player_sql, tm_player_cols, batch_size=25_000):
            for r in batch:
                pid = _to_int(r.get("player_id"))
                if pid is None:
                    continue
                keep = pid in scoped_tm_pids
                dob_s = str(r.get("dob") or "")[:10]
                nm_s = str(r.get("player_name") or "").strip().lower()
                if len(dob_s) >= 10 and not dob_s.endswith("-01-01") and nm_s:
                    tm_dup_groups[(nm_s, dob_s)].append(pid)
                    toks = parse_person_name(nm_s).core_tokens
                    if toks and (dob_s, toks[-1]) in p2_dob_surnames:
                        extra_tm_pids.add(pid)
                        keep = True
                if keep:
                    tm_players_by_id[pid] = r

        for pids_g in tm_dup_groups.values():
            if len(pids_g) > 1:
                extra_tm_pids.update(pids_g)
        del tm_dup_groups

        missing_extra = sorted(extra_tm_pids - set(tm_players_by_id.keys()))
        if missing_extra:
            for r in client.query_batched(
                """
                SELECT player_id, player_slug, player_name, position, dob, age, height_cm,
                       nationality, latest_competition_id, latest_edition_id, latest_season_slug,
                       latest_club_id, latest_club_name
                FROM iceberg.silver.transfermarkt_players
                WHERE player_id IN {in_list}
                """,
                [str(p) for p in missing_extra],
                tm_player_cols,
                is_int=True,
                batch_size=800,
            ):
                pid = _to_int(r.get("player_id"))
                if pid is not None:
                    tm_players_by_id[pid] = r

        # Fetch squads/transfers for DOB-matched or within-source-duplicate players not on club filter.
        extra_only_ids = sorted(extra_tm_pids - scoped_tm_pids)
        if extra_only_ids:
            seen_sq = {
                (str(r.get("competition_id")), str(r.get("edition_id")), str(r.get("club_id")), str(r.get("player_id")))
                for r in tm_squads
            }
            for r in client.query_batched(
                """
                SELECT competition_id, edition_id, club_id, player_id, season_slug, club_name,
                       player_name, shirt_number, joined_at, signed_from_club_id, is_on_loan,
                       loan_from_club_id, loan_from_club_name, loan_until, nationality_secondary
                FROM iceberg.silver.transfermarkt_squad_memberships
                WHERE player_id IN {in_list}
                """,
                [str(p) for p in extra_only_ids],
                squad_cols,
                is_int=True,
                batch_size=800,
            ):
                dk = (str(r.get("competition_id")), str(r.get("edition_id")), str(r.get("club_id")), str(r.get("player_id")))
                if dk not in seen_sq:
                    seen_sq.add(dk)
                    tm_squads.append(r)

            for r in client.query_batched(
                """
                SELECT transfer_id, player_id, transfer_date, event_season, from_club_id,
                       from_club_name, from_is_special, to_club_id, to_club_name,
                       to_is_special, fee_kind, is_loan_end, is_upcoming
                FROM iceberg.silver.transfermarkt_transfer_events
                WHERE player_id IN {in_list}
                """,
                [str(p) for p in extra_only_ids],
                transfer_cols,
                is_int=True,
                batch_size=800,
            ):
                tid = str(r.get("transfer_id"))
                if tid not in seen_tr:
                    seen_tr.add(tid)
                    tm_transfers.append(r)

        tm_players = [tm_players_by_id[pid] for pid in sorted(tm_players_by_id)]
        del tm_players_by_id, scoped_tm_pids, extra_tm_pids

        heights: list[dict[str, Any]] = []
        for src, sql in (
            ("sofascore", "SELECT player_id, height_cm FROM iceberg.silver.sofascore_player_profiles WHERE height_cm IS NOT NULL"),
            ("fotmob", "SELECT player_id, height_cm FROM iceberg.silver.fotmob_players WHERE height_cm IS NOT NULL"),
            ("whoscored", "SELECT player_id, height_cm FROM iceberg.silver.whoscored_player_profiles WHERE height_cm IS NOT NULL"),
        ):
            src_set = p2_ids_by_src.get(src, set())
            if not src_set:
                continue
            for batch in client.iter_dicts(sql, ["player_id", "height_cm"], batch_size=25_000):
                for r in batch:
                    sid = str(r["player_id"])
                    if sid in src_set:
                        heights.append({
                            "source_system": src,
                            "source_player_id": sid,
                            "height_cm": _to_int(r["height_cm"]),
                        })
    else:
        tm_editions, tm_players, tm_squads, tm_transfers, heights = [], [], [], [], []

    _write_typed_parquet(tm_editions, out_dir / "tm_editions.parquet", "tm_editions")
    _write_typed_parquet(tm_players, out_dir / "tm_players.parquet", "tm_players")
    _write_typed_parquet(tm_squads, out_dir / "tm_squad_memberships.parquet", "tm_squad_memberships")
    _write_typed_parquet(tm_transfers, out_dir / "tm_transfer_events.parquet", "tm_transfer_events")
    _write_typed_parquet(heights, out_dir / "p2_player_heights.parquet", "p2_player_heights")
    counts.update({
        "tm_editions": len(tm_editions),
        "tm_players": len(tm_players),
        "tm_squad_memberships": len(tm_squads),
        "tm_transfer_events": len(tm_transfers),
        "p2_player_heights": len(heights),
    })
    return counts


def extract_p4a_staff_venues_live(
    client: TrinoQueryClient,
    store: IdentityStore,
    out_dir: Path,
    config: DailySliceConfig,
    *,
    target_canonical_match_ids: set[str] | None = None,
) -> dict[str, int]:
    """Extract P4a referees, managers, and venues via Trino DBAPI directly from open store."""
    out_dir.mkdir(parents=True, exist_ok=True)
    if not config.include_p4a:
        for key in (
            "match_referees", "sofascore_referee_profiles", "tm_referee_aggregates",
            "match_managers", "manager_player_dob_hints", "tm_coach_stints",
            "match_venues", "team_home_venues",
        ):
            _write_typed_parquet([], out_dir / f"{key}.parquet", key)
        return {}

    scope = load_p4a_scope_from_store(store)
    match_map: dict[tuple[str, str], str] = scope["match_map"]
    match_meta: dict[str, dict[str, Any]] = scope["match_meta"]
    team_meta: dict[str, dict[str, Any]] = scope["team_meta"]
    tm_club_to_canon_club: dict[int, str] = scope["tm_club_to_canon_club"]
    tm_club_to_canon_teams: dict[int, set[str]] = scope["tm_club_to_canon_teams"]

    tm_comp_map: dict[str, str] = {
        str(sid).upper().strip(): str(eid)
        for sid, eid in store.con.execute(
            """
            SELECT source_id, entity_id FROM source_ref_current
            WHERE source_system = 'transfermarkt' AND entity_type = 'competition'
            """
        ).fetchall()
    }

    match_ids: dict[str, list[str]] = defaultdict(list)
    for (ss, sid), cm_id in match_map.items():
        if target_canonical_match_ids is not None and cm_id not in target_canonical_match_ids:
            continue
        match_ids[ss].append(sid)
    match_ids = {k: sorted(set(v)) for k, v in match_ids.items()}

    def _m_ctx(ss: str, smid: str) -> tuple[str | None, dict[str, Any]]:
        cm_id = match_map.get((ss, str(smid)))
        if not cm_id:
            return None, {}
        return cm_id, match_meta.get(cm_id, {})

    ref_rows: list[dict[str, Any]] = []
    mgr_rows: list[dict[str, Any]] = []
    ven_rows: list[dict[str, Any]] = []
    team_home_ven_rows: list[dict[str, Any]] = []
    seen_fm_coach_ids: set[str] = set()

    # 1. SofaScore
    ss_ids = match_ids.get("sofascore", [])
    if ss_ids:
        ss_match_rows = client.query_batched(
            """
            SELECT match_id, referee_id, referee_name, referee_country_alpha2,
                   home_manager_id, home_manager_name, away_manager_id, away_manager_name,
                   venue_id, venue_name, venue_stadium_name, venue_city_name,
                   venue_country_alpha2, venue_latitude, venue_longitude, venue_stadium_capacity
            FROM iceberg.silver.sofascore_matches
            WHERE match_id IN {in_list}
            """,
            ss_ids,
            [
                "match_id", "referee_id", "referee_name", "referee_country_alpha2",
                "home_manager_id", "home_manager_name", "away_manager_id", "away_manager_name",
                "venue_id", "venue_name", "venue_stadium_name", "venue_city_name",
                "venue_country_alpha2", "venue_latitude", "venue_longitude", "venue_stadium_capacity",
            ],
            is_int=True,
        )
        ss_mt_rows = client.query_batched(
            """
            SELECT match_id, team_side, team_id, manager_id, manager_name, manager_country_alpha2,
                   home_venue_id, home_venue_name, home_venue_stadium_name, home_venue_city_name,
                   home_venue_country_alpha2, home_venue_latitude, home_venue_longitude, home_venue_capacity
            FROM iceberg.silver.sofascore_match_teams
            WHERE match_id IN {in_list}
            """,
            ss_ids,
            [
                "match_id", "team_side", "team_id", "manager_id", "manager_name", "manager_country_alpha2",
                "home_venue_id", "home_venue_name", "home_venue_stadium_name", "home_venue_city_name",
                "home_venue_country_alpha2", "home_venue_latitude", "home_venue_longitude", "home_venue_capacity",
            ],
            is_int=True,
        )
        ss_mv_rows = client.query_batched(
            """
            SELECT match_id, venue_id, venue_name, stadium_name, stadium_capacity, surface_type,
                   city_name, country_alpha2
            FROM iceberg.silver.sofascore_match_venues
            WHERE match_id IN {in_list}
            """,
            ss_ids,
            ["match_id", "venue_id", "venue_name", "stadium_name", "stadium_capacity", "surface_type", "city_name", "country_alpha2"],
            is_int=True,
        )
        ss_mt_by_ms = {(str(r["match_id"]), str(r.get("team_side") or "").lower()): r for r in ss_mt_rows}
        ss_mv_by_m = {str(r["match_id"]): r for r in ss_mv_rows}

        for r in ss_match_rows:
            smid = str(r["match_id"])
            cm_id, meta = _m_ctx("sofascore", smid)
            if not cm_id:
                continue
            stratum = meta.get("stratum", "lower_leagues")
            tags = json.dumps(list(meta.get("edge_case_tags", ())))
            mdate = meta.get("match_date_utc")
            is_neutral = bool(meta.get("is_neutral_venue", False))
            ht, at = meta.get("home_team_entity_id"), meta.get("away_team_entity_id")
            if r.get("referee_id") or r.get("referee_name"):
                ref_rows.append({
                    "source_system": "sofascore", "source_match_id": smid, "canonical_match_id": cm_id,
                    "referee_id": str(r["referee_id"]) if r.get("referee_id") else None,
                    "referee_name": r.get("referee_name"),
                    "country_code": r.get("referee_country_alpha2"),
                    "dob": None, "dob_source_field": None,
                    "competition_entity_id": meta.get("competition_entity_id"),
                    "season_entity_id": meta.get("season_entity_id"),
                    "stratum": stratum, "edge_case_tags_json": tags, "match_date_utc": mdate,
                })
            for side, tid, mid_col, mname_col in (
                ("home", ht, "home_manager_id", "home_manager_name"),
                ("away", at, "away_manager_id", "away_manager_name"),
            ):
                mt_r = ss_mt_by_ms.get((smid, side), {})
                mgr_id = r.get(mid_col) or mt_r.get("manager_id")
                mgr_name = r.get(mname_col) or mt_r.get("manager_name")
                if mgr_id or mgr_name:
                    t_info = team_meta.get(tid or "", {})
                    mgr_rows.append({
                        "source_system": "sofascore", "source_match_id": smid, "canonical_match_id": cm_id,
                        "canonical_team_id": tid, "canonical_club_id": t_info.get("club_entity_id"),
                        "team_side": side, "is_neutral_venue": is_neutral,
                        "manager_id": str(mgr_id) if mgr_id else None,
                        "manager_name": mgr_name, "country_code": mt_r.get("manager_country_alpha2"),
                        "dob": None, "dob_source_field": None,
                        "gender": t_info.get("gender", "male"), "age_group": t_info.get("age_group", "senior"),
                        "stratum": stratum, "edge_case_tags_json": tags, "match_date_utc": mdate,
                    })
            mv_r = ss_mv_by_m.get(smid, {})
            vid = r.get("venue_id") or mv_r.get("venue_id")
            vname = r.get("venue_name") or mv_r.get("venue_name")
            sname = r.get("venue_stadium_name") or mv_r.get("stadium_name")
            if vid or vname or sname:
                ven_rows.append({
                    "source_system": "sofascore", "source_match_id": smid, "canonical_match_id": cm_id,
                    "home_team_entity_id": ht, "is_neutral_venue": is_neutral,
                    "venue_id": str(vid) if vid else None, "venue_name": vname, "stadium_name": sname,
                    "city_name": r.get("venue_city_name") or mv_r.get("city_name"),
                    "country_code": r.get("venue_country_alpha2") or mv_r.get("country_alpha2"),
                    "latitude": _to_float(r.get("venue_latitude")),
                    "longitude": _to_float(r.get("venue_longitude")),
                    "capacity": _to_int(r.get("venue_stadium_capacity") or mv_r.get("stadium_capacity")),
                    "surface_type": mv_r.get("surface_type"),
                    "stratum": stratum, "edge_case_tags_json": tags, "match_date_utc": mdate,
                })

        seen_hv: set[tuple[str, str]] = set()
        for (smid, side), r in ss_mt_by_ms.items():
            cm_id, meta = _m_ctx("sofascore", smid)
            if not cm_id:
                continue
            tid = meta.get("home_team_entity_id") if side == "home" else meta.get("away_team_entity_id")
            hvid = r.get("home_venue_id")
            if not tid or not hvid or (tid, str(hvid)) in seen_hv:
                continue
            seen_hv.add((tid, str(hvid)))
            team_home_ven_rows.append({
                "source_system": "sofascore", "canonical_team_id": tid, "venue_id": str(hvid),
                "venue_name": r.get("home_venue_stadium_name") or r.get("home_venue_name"),
                "city_name": r.get("home_venue_city_name"), "country_code": r.get("home_venue_country_alpha2"),
                "latitude": _to_float(r.get("home_venue_latitude")),
                "longitude": _to_float(r.get("home_venue_longitude")),
                "capacity": _to_int(r.get("home_venue_capacity")),
            })

    ss_ref_prof_rows = client.query_dicts(
        "SELECT requested_referee_id, referee_id, name, country_alpha2, date_of_birth "
        "FROM iceberg.silver.sofascore_referee_profiles",
        ["requested_referee_id", "referee_id", "name", "country_alpha2", "date_of_birth"],
    )
    ref_prof_rows = [
        {
            "source_system": "sofascore",
            "referee_id": str(r.get("referee_id") or r.get("requested_referee_id")),
            "requested_referee_id": str(r.get("requested_referee_id")),
            "name": r.get("name"), "country_code": r.get("country_alpha2"),
            "dob": r.get("date_of_birth"), "dob_source_field": "sofascore.date_of_birth",
        }
        for r in ss_ref_prof_rows
        if r.get("referee_id") or r.get("requested_referee_id")
    ]

    # 2. FotMob
    fm_ids = match_ids.get("fotmob", [])
    if fm_ids:
        fm_match_rows = client.query_batched(
            """
            SELECT match_id, referee_id, referee_name, referee_country_code,
                   venue_name, venue_city, venue_country, venue_capacity,
                   venue_latitude, venue_longitude, venue_surface
            FROM iceberg.silver.fotmob_matches
            WHERE match_id IN {in_list}
            """,
            fm_ids,
            [
                "match_id", "referee_id", "referee_name", "referee_country_code",
                "venue_name", "venue_city", "venue_country", "venue_capacity",
                "venue_latitude", "venue_longitude", "venue_surface",
            ],
            is_int=True,
        )
        fm_mt_rows = client.query_batched(
            """
            SELECT match_id, side, team_id, coach_id, coach_name, coach_country_code
            FROM iceberg.silver.fotmob_match_teams
            WHERE match_id IN {in_list}
            """,
            fm_ids,
            ["match_id", "side", "team_id", "coach_id", "coach_name", "coach_country_code"],
            is_int=True,
        )
        for r in fm_match_rows:
            smid = str(r["match_id"])
            cm_id, meta = _m_ctx("fotmob", smid)
            if not cm_id:
                continue
            stratum = meta.get("stratum", "lower_leagues")
            tags = json.dumps(list(meta.get("edge_case_tags", ())))
            mdate = meta.get("match_date_utc")
            if r.get("referee_id") or r.get("referee_name"):
                ref_rows.append({
                    "source_system": "fotmob", "source_match_id": smid, "canonical_match_id": cm_id,
                    "referee_id": str(r["referee_id"]) if r.get("referee_id") else None,
                    "referee_name": r.get("referee_name"),
                    "country_code": r.get("referee_country_code"),
                    "dob": None, "dob_source_field": None,
                    "competition_entity_id": meta.get("competition_entity_id"),
                    "season_entity_id": meta.get("season_entity_id"),
                    "stratum": stratum, "edge_case_tags_json": tags, "match_date_utc": mdate,
                })
            if r.get("venue_name"):
                ven_rows.append({
                    "source_system": "fotmob", "source_match_id": smid, "canonical_match_id": cm_id,
                    "home_team_entity_id": meta.get("home_team_entity_id"),
                    "is_neutral_venue": bool(meta.get("is_neutral_venue", False)),
                    "venue_id": None, "venue_name": r.get("venue_name"),
                    "stadium_name": r.get("venue_name"), "city_name": r.get("venue_city"),
                    "country_code": r.get("venue_country"),
                    "latitude": _to_float(r.get("venue_latitude")),
                    "longitude": _to_float(r.get("venue_longitude")),
                    "capacity": _to_int(r.get("venue_capacity")),
                    "surface_type": r.get("venue_surface"),
                    "stratum": stratum, "edge_case_tags_json": tags, "match_date_utc": mdate,
                })
        for r in fm_mt_rows:
            smid = str(r["match_id"])
            cm_id, meta = _m_ctx("fotmob", smid)
            if not cm_id:
                continue
            cid, cname = r.get("coach_id"), r.get("coach_name")
            if not cid and not cname:
                continue
            if cid:
                seen_fm_coach_ids.add(str(cid))
            side = str(r.get("side") or "").lower()
            tid = meta.get("home_team_entity_id") if side == "home" else meta.get("away_team_entity_id")
            t_info = team_meta.get(tid or "", {})
            mgr_rows.append({
                "source_system": "fotmob", "source_match_id": smid, "canonical_match_id": cm_id,
                "canonical_team_id": tid, "canonical_club_id": t_info.get("club_entity_id"),
                "team_side": side, "is_neutral_venue": bool(meta.get("is_neutral_venue", False)),
                "manager_id": str(cid) if cid else None, "manager_name": cname,
                "country_code": r.get("coach_country_code"),
                "dob": None, "dob_source_field": None,
                "gender": t_info.get("gender", "male"), "age_group": t_info.get("age_group", "senior"),
                "stratum": meta.get("stratum", "lower_leagues"),
                "edge_case_tags_json": json.dumps(list(meta.get("edge_case_tags", ()))),
                "match_date_utc": meta.get("match_date_utc"),
            })

    # 3. WhoScored
    ws_ids = match_ids.get("whoscored", [])
    if ws_ids:
        ws_rows = client.query_batched(
            """
            SELECT game_id, referee_id, referee_name, home_manager, away_manager, venue_name
            FROM iceberg.silver.whoscored_matches
            WHERE game_id IN {in_list}
            """,
            ws_ids,
            ["game_id", "referee_id", "referee_name", "home_manager", "away_manager", "venue_name"],
            is_int=True,
        )
        for r in ws_rows:
            smid = str(r["game_id"])
            cm_id, meta = _m_ctx("whoscored", smid)
            if not cm_id:
                continue
            stratum = meta.get("stratum", "lower_leagues")
            tags = json.dumps(list(meta.get("edge_case_tags", ())))
            mdate = meta.get("match_date_utc")
            ht, at = meta.get("home_team_entity_id"), meta.get("away_team_entity_id")
            if r.get("referee_id") or r.get("referee_name"):
                ref_rows.append({
                    "source_system": "whoscored", "source_match_id": smid, "canonical_match_id": cm_id,
                    "referee_id": str(r["referee_id"]) if r.get("referee_id") else None,
                    "referee_name": r.get("referee_name"), "country_code": None,
                    "dob": None, "dob_source_field": None,
                    "competition_entity_id": meta.get("competition_entity_id"),
                    "season_entity_id": meta.get("season_entity_id"),
                    "stratum": stratum, "edge_case_tags_json": tags, "match_date_utc": mdate,
                })
            for side, tid, col in (("home", ht, "home_manager"), ("away", at, "away_manager")):
                if r.get(col):
                    t_info = team_meta.get(tid or "", {})
                    mgr_rows.append({
                        "source_system": "whoscored", "source_match_id": smid, "canonical_match_id": cm_id,
                        "canonical_team_id": tid, "canonical_club_id": t_info.get("club_entity_id"),
                        "team_side": side, "is_neutral_venue": bool(meta.get("is_neutral_venue", False)),
                        "manager_id": None, "manager_name": r.get(col), "country_code": None,
                        "dob": None, "dob_source_field": None,
                        "gender": t_info.get("gender", "male"), "age_group": t_info.get("age_group", "senior"),
                        "stratum": stratum, "edge_case_tags_json": tags, "match_date_utc": mdate,
                    })
            if r.get("venue_name"):
                ven_rows.append({
                    "source_system": "whoscored", "source_match_id": smid, "canonical_match_id": cm_id,
                    "home_team_entity_id": ht, "is_neutral_venue": bool(meta.get("is_neutral_venue", False)),
                    "venue_id": None, "venue_name": r.get("venue_name"), "stadium_name": r.get("venue_name"),
                    "city_name": None, "country_code": None,
                    "latitude": None, "longitude": None, "capacity": None, "surface_type": None,
                    "stratum": stratum, "edge_case_tags_json": tags, "match_date_utc": mdate,
                })

    # 4. ESPN
    es_ids = match_ids.get("espn", [])
    if es_ids:
        es_rows = client.query_batched(
            """
            SELECT event_id, referee_name, venue_id, venue_name
            FROM iceberg.silver.espn_matches
            WHERE event_id IN {in_list} AND is_duplicate_edition = false
            """,
            es_ids,
            ["event_id", "referee_name", "venue_id", "venue_name"],
            is_int=True,
        )
        for r in es_rows:
            smid = str(r["event_id"])
            cm_id, meta = _m_ctx("espn", smid)
            if not cm_id:
                continue
            stratum = meta.get("stratum", "lower_leagues")
            tags = json.dumps(list(meta.get("edge_case_tags", ())))
            mdate = meta.get("match_date_utc")
            if r.get("referee_name"):
                ref_rows.append({
                    "source_system": "espn", "source_match_id": smid, "canonical_match_id": cm_id,
                    "referee_id": None, "referee_name": r.get("referee_name"), "country_code": None,
                    "dob": None, "dob_source_field": None,
                    "competition_entity_id": meta.get("competition_entity_id"),
                    "season_entity_id": meta.get("season_entity_id"),
                    "stratum": stratum, "edge_case_tags_json": tags, "match_date_utc": mdate,
                })
            if r.get("venue_id") or r.get("venue_name"):
                ven_rows.append({
                    "source_system": "espn", "source_match_id": smid, "canonical_match_id": cm_id,
                    "home_team_entity_id": meta.get("home_team_entity_id"),
                    "is_neutral_venue": bool(meta.get("is_neutral_venue", False)),
                    "venue_id": str(r["venue_id"]) if r.get("venue_id") else None,
                    "venue_name": r.get("venue_name"), "stadium_name": r.get("venue_name"),
                    "city_name": None, "country_code": None,
                    "latitude": None, "longitude": None, "capacity": None, "surface_type": None,
                    "stratum": stratum, "edge_case_tags_json": tags, "match_date_utc": mdate,
                })

    # 5. FBref
    fb_ids = match_ids.get("fbref", [])
    if fb_ids:
        fb_rows = client.query_batched(
            "SELECT match_id, referee, venue FROM iceberg.silver.fbref_matches WHERE match_id IN {in_list}",
            fb_ids,
            ["match_id", "referee", "venue"],
            is_int=False,
        )
        fb_mt_rows = client.query_batched(
            """
            SELECT match_id, team_side, manager_name, manager_fbref_id
            FROM iceberg.silver.fbref_match_teams
            WHERE match_id IN {in_list}
            """,
            fb_ids,
            ["match_id", "team_side", "manager_name", "manager_fbref_id"],
            is_int=False,
        )
        for r in fb_rows:
            smid = str(r["match_id"])
            cm_id, meta = _m_ctx("fbref", smid)
            if not cm_id:
                continue
            stratum = meta.get("stratum", "lower_leagues")
            tags = json.dumps(list(meta.get("edge_case_tags", ())))
            mdate = meta.get("match_date_utc")
            if r.get("referee"):
                ref_rows.append({
                    "source_system": "fbref", "source_match_id": smid, "canonical_match_id": cm_id,
                    "referee_id": None, "referee_name": r.get("referee"), "country_code": None,
                    "dob": None, "dob_source_field": None,
                    "competition_entity_id": meta.get("competition_entity_id"),
                    "season_entity_id": meta.get("season_entity_id"),
                    "stratum": stratum, "edge_case_tags_json": tags, "match_date_utc": mdate,
                })
            if r.get("venue"):
                ven_rows.append({
                    "source_system": "fbref", "source_match_id": smid, "canonical_match_id": cm_id,
                    "home_team_entity_id": meta.get("home_team_entity_id"),
                    "is_neutral_venue": bool(meta.get("is_neutral_venue", False)),
                    "venue_id": None, "venue_name": r.get("venue"), "stadium_name": r.get("venue"),
                    "city_name": None, "country_code": None,
                    "latitude": None, "longitude": None, "capacity": None, "surface_type": None,
                    "stratum": stratum, "edge_case_tags_json": tags, "match_date_utc": mdate,
                })
        for r in fb_mt_rows:
            smid = str(r["match_id"])
            cm_id, meta = _m_ctx("fbref", smid)
            if not cm_id or (not r.get("manager_name") and not r.get("manager_fbref_id")):
                continue
            side = str(r.get("team_side") or "").lower()
            tid = meta.get("home_team_entity_id") if side == "home" else meta.get("away_team_entity_id")
            t_info = team_meta.get(tid or "", {})
            mgr_rows.append({
                "source_system": "fbref", "source_match_id": smid, "canonical_match_id": cm_id,
                "canonical_team_id": tid, "canonical_club_id": t_info.get("club_entity_id"),
                "team_side": side, "is_neutral_venue": bool(meta.get("is_neutral_venue", False)),
                "manager_id": r.get("manager_fbref_id"), "manager_name": r.get("manager_name"),
                "country_code": None, "dob": None, "dob_source_field": None,
                "gender": t_info.get("gender", "male"), "age_group": t_info.get("age_group", "senior"),
                "stratum": meta.get("stratum", "lower_leagues"),
                "edge_case_tags_json": json.dumps(list(meta.get("edge_case_tags", ()))),
                "match_date_utc": meta.get("match_date_utc"),
            })

    # 6. Player <-> manager DOB hints
    hint_rows: list[dict[str, Any]] = []
    ss_pm_rows = client.query_dicts(
        """
        SELECT DISTINCT player_id, manager_id, player_name, date_of_birth, gender, country_alpha2
        FROM iceberg.silver.sofascore_player_profiles
        WHERE manager_id IS NOT NULL
        """,
        ["player_id", "manager_id", "player_name", "date_of_birth", "gender", "country_alpha2"],
    )
    for r in ss_pm_rows:
        g = str(r.get("gender") or "male").lower()
        hint_rows.append({
            "source_system": "sofascore",
            "source_player_id": str(r["player_id"]),
            "source_manager_id": str(r["manager_id"]),
            "person_name": r.get("player_name"),
            "dob": r.get("date_of_birth"),
            "dob_source_field": "sofascore.date_of_birth",
            "gender": g if g in ("male", "female") else "male",
            "country_code": r.get("country_alpha2"),
        })
    if seen_fm_coach_ids:
        fm_pm_rows = client.query_batched(
            """
            SELECT DISTINCT player_id, player_name, birth_date, gender, country_code
            FROM iceberg.silver.fotmob_players
            WHERE player_id IN {in_list}
            """,
            sorted(seen_fm_coach_ids),
            ["player_id", "player_name", "birth_date", "gender", "country_code"],
            is_int=True,
        )
        for r in fm_pm_rows:
            g = str(r.get("gender") or "male").lower()
            hint_rows.append({
                "source_system": "fotmob",
                "source_player_id": str(r["player_id"]),
                "source_manager_id": str(r["player_id"]),
                "person_name": r.get("player_name"),
                "dob": r.get("birth_date"),
                "dob_source_field": "fotmob.birth_date",
                "gender": g if g in ("male", "female") else "male",
                "country_code": r.get("country_code"),
            })

    # 7. Transfermarkt coach stints & referee aggregates
    tm_club_set = set(tm_club_to_canon_club) | set(tm_club_to_canon_teams)
    all_tm_stints = client.query_dicts(
        """
        SELECT stint_id, coach_id, club_id, coach_slug, coach_name, role, appointed_date, left_date
        FROM iceberg.silver.transfermarkt_coach_stints
        """,
        ["stint_id", "coach_id", "club_id", "coach_slug", "coach_name", "role", "appointed_date", "left_date"],
    )
    tm_stint_rows: list[dict[str, Any]] = []
    for r in all_tm_stints:
        cid_int = _to_int(r.get("club_id"))
        if cid_int is None or cid_int not in tm_club_set:
            continue
        left_dt = parse_iso_date(r.get("left_date"))
        if left_dt is not None and left_dt.year < 2023:
            continue
        tm_stint_rows.append({
            "stint_id": str(r["stint_id"]),
            "coach_id": int(_to_int(r["coach_id"]) or 0),
            "club_id": cid_int,
            "canonical_club_id": tm_club_to_canon_club.get(cid_int),
            "canonical_team_ids_json": json.dumps(sorted(tm_club_to_canon_teams.get(cid_int, set()))),
            "coach_name": r.get("coach_name") or "",
            "coach_slug": r.get("coach_slug"),
            "role": r.get("role") or "Manager",
            "appointed_date": r.get("appointed_date"),
            "left_date": r.get("left_date"),
        })

    tm_ref_raw = client.query_dicts(
        """
        SELECT referee_id, competition_id, edition_id, metric, metric_value
        FROM iceberg.silver.transfermarkt_referee_aggregates
        """,
        ["referee_id", "competition_id", "edition_id", "metric", "metric_value"],
    )
    tm_ref_agg_map: dict[tuple[int, str, str], dict[str, Any]] = {}
    for r in tm_ref_raw:
        rid = _to_int(r.get("referee_id"))
        if rid is None:
            continue
        comp_id = str(r.get("competition_id") or "").upper().strip()
        ed_id = str(r.get("edition_id") or "").strip()
        key = (rid, comp_id, ed_id)
        entry = tm_ref_agg_map.get(key)
        if entry is None:
            try:
                canon_sea, _, _ = normalize_season(ed_id)
            except ValueError:
                canon_sea = ed_id
            entry = {
                "referee_id": rid, "competition_id": comp_id, "edition_id": ed_id,
                "canonical_competition_id": tm_comp_map.get(comp_id),
                "canonical_season_key": canon_sea,
                "matches_officiated": None, "yellow_cards": None,
                "direct_red_cards": None, "second_yellow_cards": None,
                "penalties_awarded": None,
            }
            tm_ref_agg_map[key] = entry
        metric = str(r.get("metric") or "")
        if metric in ("matches_officiated", "yellow_cards", "direct_red_cards", "second_yellow_cards", "penalties_awarded"):
            entry[metric] = _to_int(r.get("metric_value"))
    tm_ref_rows = [tm_ref_agg_map[k] for k in sorted(tm_ref_agg_map)]

    outputs: dict[str, list[dict[str, Any]]] = {
        "match_referees": ref_rows,
        "sofascore_referee_profiles": ref_prof_rows,
        "tm_referee_aggregates": tm_ref_rows,
        "match_managers": mgr_rows,
        "manager_player_dob_hints": hint_rows,
        "tm_coach_stints": tm_stint_rows,
        "match_venues": ven_rows,
        "team_home_venues": team_home_ven_rows,
    }
    for key, data in outputs.items():
        _write_typed_parquet(data, out_dir / f"{key}.parquet", key)
    return {k: len(v) for k, v in outputs.items()}
