"""Normalized domain models, composite keys, and pure parsers for P1 backbone (#2885)."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Any

import duckdb

from identity.contracts import (
    classify_stratum,
    load_competition_tiers,
    normalize_country,
    normalize_name,
    normalize_season,
)
from identity.ids import SourceRefKey

# ---------------------------------------------------------------------------
# Constants: known source quirks verified against live Silver (26.12.2026)
# ---------------------------------------------------------------------------

MATCH_SOURCES: tuple[str, ...] = ("sofascore", "fotmob", "whoscored", "espn", "fbref")
BACKBONE_SOURCES: tuple[str, ...] = (*MATCH_SOURCES, "transfermarkt")

# Explicit canonical competition hints keyed by (source_system, source_comp_id).
# Handles malformed source names (e.g., TM ES1="41.7 %", FAC="31.3 %") and
# missing FotMob competition flags.
KNOWN_COMPETITION_MAP: dict[tuple[str, str], dict[str, Any]] = {
    # Transfermarkt (handles malformed names + continental bogus host country)
    ("transfermarkt", "GB1"): {"canonical_key": "ENG-Premier League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ENG"},
    ("transfermarkt", "ES1"): {"canonical_key": "ESP-La Liga", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ESP"},
    ("transfermarkt", "L1"): {"canonical_key": "GER-Bundesliga", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "GER"},
    ("transfermarkt", "IT1"): {"canonical_key": "ITA-Serie A", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ITA"},
    ("transfermarkt", "FR1"): {"canonical_key": "FRA-Ligue 1", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "FRA"},
    ("transfermarkt", "NL1"): {"canonical_key": "NED-Eredivisie", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "NED"},
    ("transfermarkt", "PO1"): {"canonical_key": "POR-Primeira Liga", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "POR"},
    ("transfermarkt", "GB2"): {"canonical_key": "ENG-Championship", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ENG"},
    ("transfermarkt", "GB3"): {"canonical_key": "ENG-League One", "tier": 3, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ENG"},
    ("transfermarkt", "GB4"): {"canonical_key": "ENG-League Two", "tier": 4, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ENG"},
    ("transfermarkt", "L2"): {"canonical_key": "GER-2. Bundesliga", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "GER"},
    ("transfermarkt", "L3"): {"canonical_key": "GER-3. Liga", "tier": 3, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "GER"},
    ("transfermarkt", "IT2"): {"canonical_key": "ITA-Serie B", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ITA"},
    ("transfermarkt", "ES2"): {"canonical_key": "ESP-Segunda Division", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ESP"},
    ("transfermarkt", "FR2"): {"canonical_key": "FRA-Ligue 2", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "FRA"},
    ("transfermarkt", "NL2"): {"canonical_key": "NED-Eerste Divisie", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "NED"},
    ("transfermarkt", "CL"): {"canonical_key": "UEFA-Champions League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("transfermarkt", "EL"): {"canonical_key": "UEFA-Europa League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("transfermarkt", "UCOL"): {"canonical_key": "UEFA-Conference League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("transfermarkt", "FAC"): {"canonical_key": "ENG-FA Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "ENG"},
    ("transfermarkt", "CGB"): {"canonical_key": "ENG-EFL Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "ENG"},
    ("transfermarkt", "GB21"): {"canonical_key": "ENG-Premier League 2", "tier": 1, "gender": "male", "age_group": "u21", "competition_type": "league", "country_code": "ENG"},
    ("transfermarkt", "WM26"): {"canonical_key": "INT-World Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "national_team", "country_code": "INT"},
    ("transfermarkt", "RU1"): {"canonical_key": "RUS-Premier League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "RUS"},
    ("transfermarkt", "RUSR"): {"canonical_key": "RUS-Premier League Playoff", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "RUS"},
    ("transfermarkt", "RU2"): {"canonical_key": "RUS-First League", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "RUS"},
    ("transfermarkt", "RUP"): {"canonical_key": "RUS-Russian Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "RUS"},
    ("transfermarkt", "RUSS"): {"canonical_key": "RUS-Russian Super Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "RUS"},
    # SofaScore (source_tournament_id)
    ("sofascore", "17"): {"canonical_key": "ENG-Premier League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ENG"},
    ("sofascore", "8"): {"canonical_key": "ESP-La Liga", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ESP"},
    ("sofascore", "35"): {"canonical_key": "GER-Bundesliga", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "GER"},
    ("sofascore", "23"): {"canonical_key": "ITA-Serie A", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ITA"},
    ("sofascore", "34"): {"canonical_key": "FRA-Ligue 1", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "FRA"},
    ("sofascore", "37"): {"canonical_key": "NED-Eredivisie", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "NED"},
    ("sofascore", "238"): {"canonical_key": "POR-Primeira Liga", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "POR"},
    ("sofascore", "18"): {"canonical_key": "ENG-Championship", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ENG"},
    ("sofascore", "24"): {"canonical_key": "ENG-League One", "tier": 3, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ENG"},
    ("sofascore", "25"): {"canonical_key": "ENG-League Two", "tier": 4, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ENG"},
    ("sofascore", "44"): {"canonical_key": "GER-2. Bundesliga", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "GER"},
    ("sofascore", "491"): {"canonical_key": "GER-3. Liga", "tier": 3, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "GER"},
    ("sofascore", "53"): {"canonical_key": "ITA-Serie B", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ITA"},
    ("sofascore", "54"): {"canonical_key": "ESP-Segunda Division", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ESP"},
    ("sofascore", "182"): {"canonical_key": "FRA-Ligue 2", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "FRA"},
    ("sofascore", "131"): {"canonical_key": "NED-Eerste Divisie", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "NED"},
    ("sofascore", "7"): {"canonical_key": "UEFA-Champions League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("sofascore", "679"): {"canonical_key": "UEFA-Europa League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("sofascore", "17015"): {"canonical_key": "UEFA-Conference League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("sofascore", "19"): {"canonical_key": "ENG-FA Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "ENG"},
    ("sofascore", "21"): {"canonical_key": "ENG-EFL Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "ENG"},
    ("sofascore", "16"): {"canonical_key": "INT-World Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "national_team", "country_code": "INT"},
    ("sofascore", "203"): {"canonical_key": "RUS-Premier League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "RUS"},
    ("sofascore", "204"): {"canonical_key": "RUS-First League", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "RUS"},
    ("sofascore", "91"): {"canonical_key": "RUS-Russian Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "RUS"},
    ("sofascore", "397"): {"canonical_key": "RUS-Russian Super Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "RUS"},
    # FotMob
    ("fotmob", "47"): {"canonical_key": "ENG-Premier League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ENG"},
    ("fotmob", "87"): {"canonical_key": "ESP-La Liga", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ESP"},
    ("fotmob", "54"): {"canonical_key": "GER-Bundesliga", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "GER"},
    ("fotmob", "55"): {"canonical_key": "ITA-Serie A", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ITA"},
    ("fotmob", "53"): {"canonical_key": "FRA-Ligue 1", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "FRA"},
    ("fotmob", "57"): {"canonical_key": "NED-Eredivisie", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "NED"},
    ("fotmob", "61"): {"canonical_key": "POR-Primeira Liga", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "POR"},
    ("fotmob", "48"): {"canonical_key": "ENG-Championship", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ENG"},
    ("fotmob", "108"): {"canonical_key": "ENG-League One", "tier": 3, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ENG"},
    ("fotmob", "109"): {"canonical_key": "ENG-League Two", "tier": 4, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ENG"},
    ("fotmob", "146"): {"canonical_key": "GER-2. Bundesliga", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "GER"},
    ("fotmob", "208"): {"canonical_key": "GER-3. Liga", "tier": 3, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "GER"},
    ("fotmob", "86"): {"canonical_key": "ITA-Serie B", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ITA"},
    ("fotmob", "140"): {"canonical_key": "ESP-Segunda Division", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ESP"},
    ("fotmob", "110"): {"canonical_key": "FRA-Ligue 2", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "FRA"},
    ("fotmob", "111"): {"canonical_key": "NED-Eerste Divisie", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "NED"},
    ("fotmob", "42"): {"canonical_key": "UEFA-Champions League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("fotmob", "73"): {"canonical_key": "UEFA-Europa League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("fotmob", "10216"): {"canonical_key": "UEFA-Conference League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("fotmob", "132"): {"canonical_key": "ENG-FA Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "ENG"},
    ("fotmob", "133"): {"canonical_key": "ENG-EFL Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "ENG"},
    ("fotmob", "9227"): {"canonical_key": "ENG-WSL", "tier": 1, "gender": "female", "age_group": "senior", "competition_type": "league", "country_code": "ENG"},
    ("fotmob", "9294"): {"canonical_key": "ENG-WSL 2", "tier": 2, "gender": "female", "age_group": "senior", "competition_type": "league", "country_code": "ENG"},
    ("fotmob", "9907"): {"canonical_key": "ESP-Liga F", "tier": 1, "gender": "female", "age_group": "senior", "competition_type": "league", "country_code": "ESP"},
    ("fotmob", "9134"): {"canonical_key": "USA-NWSL", "tier": 1, "gender": "female", "age_group": "senior", "competition_type": "league", "country_code": "USA"},
    ("fotmob", "10178"): {"canonical_key": "ITA-Serie A Femminile", "tier": 1, "gender": "female", "age_group": "senior", "competition_type": "league", "country_code": "ITA"},
    ("fotmob", "9906"): {"canonical_key": "MEX-Liga MX Femenil", "tier": 1, "gender": "female", "age_group": "senior", "competition_type": "league", "country_code": "MEX"},
    ("fotmob", "489"): {"canonical_key": "INT-Club Friendlies", "tier": 1, "gender": "male", "age_group": "unknown", "competition_type": "friendly", "country_code": "INT"},
    ("fotmob", "114"): {"canonical_key": "INT-International Friendlies", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "friendly", "country_code": "INT"},
    ("fotmob", "288"): {"canonical_key": "UEFA-EURO U21", "tier": 1, "gender": "male", "age_group": "u21", "competition_type": "national_team", "country_code": "INT"},
    ("fotmob", "112"): {"canonical_key": "ARG-Liga Profesional", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ARG"},
    ("fotmob", "10282"): {"canonical_key": "USA-MLS Next Pro", "tier": 1, "gender": "male", "age_group": "reserve", "competition_type": "league", "country_code": "USA"},
    ("fotmob", "63"): {"canonical_key": "RUS-Premier League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "RUS"},
    ("fotmob", "9333"): {"canonical_key": "RUS-Premier League Playoff", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "RUS"},
    ("fotmob", "338"): {"canonical_key": "RUS-First League", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "RUS"},
    ("fotmob", "193"): {"canonical_key": "RUS-Russian Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "RUS"},
    ("fotmob", "195"): {"canonical_key": "RUS-Russian Super Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "RUS"},
    # ESPN
    ("espn", "eng.1"): {"canonical_key": "ENG-Premier League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ENG"},
    ("espn", "esp.1"): {"canonical_key": "ESP-La Liga", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ESP"},
    ("espn", "ger.1"): {"canonical_key": "GER-Bundesliga", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "GER"},
    ("espn", "ita.1"): {"canonical_key": "ITA-Serie A", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ITA"},
    ("espn", "fra.1"): {"canonical_key": "FRA-Ligue 1", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "FRA"},
    ("espn", "ned.1"): {"canonical_key": "NED-Eredivisie", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "NED"},
    ("espn", "por.1"): {"canonical_key": "POR-Primeira Liga", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "POR"},
    ("espn", "eng.2"): {"canonical_key": "ENG-Championship", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ENG"},
    ("espn", "eng.3"): {"canonical_key": "ENG-League One", "tier": 3, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ENG"},
    ("espn", "eng.4"): {"canonical_key": "ENG-League Two", "tier": 4, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ENG"},
    ("espn", "eng.5"): {"canonical_key": "ENG-National League", "tier": 5, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ENG"},
    ("espn", "ger.2"): {"canonical_key": "GER-2. Bundesliga", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "GER"},
    ("espn", "ita.2"): {"canonical_key": "ITA-Serie B", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ITA"},
    ("espn", "esp.2"): {"canonical_key": "ESP-Segunda Division", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ESP"},
    ("espn", "fra.2"): {"canonical_key": "FRA-Ligue 2", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "FRA"},
    ("espn", "uefa.champions"): {"canonical_key": "UEFA-Champions League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("espn", "uefa.europa"): {"canonical_key": "UEFA-Europa League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("espn", "uefa.europa.conf"): {"canonical_key": "UEFA-Conference League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("espn", "eng.fa"): {"canonical_key": "ENG-FA Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "ENG"},
    ("espn", "eng.league_cup"): {"canonical_key": "ENG-EFL Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "ENG"},
    ("espn", "esp.copa_del_rey"): {"canonical_key": "ESP-Copa del Rey", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "ESP"},
    ("espn", "ger.dfb_pokal"): {"canonical_key": "GER-DFB Pokal", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "GER"},
    ("espn", "ita.coppa_italia"): {"canonical_key": "ITA-Coppa Italia", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "ITA"},
    ("espn", "fra.coupe_de_france"): {"canonical_key": "FRA-Coupe de France", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "FRA"},
    ("espn", "eng.w.1"): {"canonical_key": "ENG-WSL", "tier": 1, "gender": "female", "age_group": "senior", "competition_type": "league", "country_code": "ENG"},
    ("espn", "usa.nwsl"): {"canonical_key": "USA-NWSL", "tier": 1, "gender": "female", "age_group": "senior", "competition_type": "league", "country_code": "USA"},
    ("espn", "fifa.world"): {"canonical_key": "INT-World Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "national_team", "country_code": "INT"},
    ("espn", "uefa.nations"): {"canonical_key": "UEFA-Nations League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "national_team", "country_code": "INT"},
    ("espn", "fifa.worldq.uefa"): {"canonical_key": "FIFA-WCQ UEFA", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "national_team", "country_code": "INT"},
    ("espn", "club.friendly"): {"canonical_key": "INT-Club Friendlies", "tier": 1, "gender": "male", "age_group": "unknown", "competition_type": "friendly", "country_code": "INT"},
    ("espn", "rus.1"): {"canonical_key": "RUS-Premier League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "RUS"},
    ("espn", "rus.1.promotion.relegation"): {"canonical_key": "RUS-Premier League Playoff", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "RUS"},
    # FBref
    ("fbref", "9"): {"canonical_key": "ENG-Premier League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ENG"},
    ("fbref", "12"): {"canonical_key": "ESP-La Liga", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ESP"},
    ("fbref", "20"): {"canonical_key": "GER-Bundesliga", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "GER"},
    ("fbref", "11"): {"canonical_key": "ITA-Serie A", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ITA"},
    ("fbref", "13"): {"canonical_key": "FRA-Ligue 1", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "FRA"},
    ("fbref", "23"): {"canonical_key": "NED-Eredivisie", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "NED"},
    ("fbref", "32"): {"canonical_key": "POR-Primeira Liga", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "POR"},
    ("fbref", "10"): {"canonical_key": "ENG-Championship", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ENG"},
    ("fbref", "15"): {"canonical_key": "ENG-League One", "tier": 3, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ENG"},
    ("fbref", "16"): {"canonical_key": "ENG-League Two", "tier": 4, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ENG"},
    ("fbref", "33"): {"canonical_key": "GER-2. Bundesliga", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "GER"},
    ("fbref", "18"): {"canonical_key": "ITA-Serie B", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ITA"},
    ("fbref", "17"): {"canonical_key": "ESP-Segunda Division", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ESP"},
    ("fbref", "60"): {"canonical_key": "FRA-Ligue 2", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "FRA"},
    ("fbref", "51"): {"canonical_key": "NED-Eerste Divisie", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "NED"},
    ("fbref", "8"): {"canonical_key": "UEFA-Champions League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("fbref", "19"): {"canonical_key": "UEFA-Europa League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("fbref", "882"): {"canonical_key": "UEFA-Conference League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("fbref", "514"): {"canonical_key": "ENG-FA Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "ENG"},
    ("fbref", "852"): {"canonical_key": "ENG-Premier League 2", "tier": 1, "gender": "male", "age_group": "u21", "competition_type": "league", "country_code": "ENG"},
    ("fbref", "850"): {"canonical_key": "GER-U19 DFB Youth League", "tier": 1, "gender": "male", "age_group": "u19", "competition_type": "league", "country_code": "GER"},
    ("fbref", "851"): {"canonical_key": "GER-U17 DFB Youth League", "tier": 1, "gender": "male", "age_group": "u17", "competition_type": "league", "country_code": "GER"},
    ("fbref", "1"): {"canonical_key": "INT-World Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "national_team", "country_code": "INT"},
    ("fbref", "6"): {"canonical_key": "FIFA-WCQ UEFA", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "national_team", "country_code": "INT"},
    ("fbref", "30"): {"canonical_key": "RUS-Premier League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "RUS"},
    ("fbref", "Big5"): {"canonical_key": "AGG-Big5", "is_aggregate": True, "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "INT"},
    # WhoScored
    ("whoscored", "ENG-Premier League"): {"canonical_key": "ENG-Premier League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ENG"},
    # Wave 1 expansion (smart-wide pro Europe >=3 Silver sources, qualifiers, playoffs, cups)
    # Wave 1: transfermarkt
    ("transfermarkt", "A2"): {"canonical_key": "AUT-2. Liga", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "AUT"},
    ("transfermarkt", "A1"): {"canonical_key": "AUT-Bundesliga", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "AUT"},
    ("transfermarkt", "OFB"): {"canonical_key": "AUT-OFB Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "AUT"},
    ("transfermarkt", "CCB"): {"canonical_key": "BEL-Belgian Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "BEL"},
    ("transfermarkt", "BESC"): {"canonical_key": "BEL-Belgian Super Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "BEL"},
    ("transfermarkt", "BE2"): {"canonical_key": "BEL-Challenger Pro League", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "BEL"},
    ("transfermarkt", "BE1"): {"canonical_key": "BEL-Pro League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "BEL"},
    ("transfermarkt", "BPO4"): {"canonical_key": "BEL-Pro League Playoff", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "BEL"},
    ("transfermarkt", "KRC"): {"canonical_key": "CRO-Croatian Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "CRO"},
    ("transfermarkt", "KR1"): {"canonical_key": "CRO-HNL", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "CRO"},
    ("transfermarkt", "TSP"): {"canonical_key": "CZE-Czech Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "CZE"},
    ("transfermarkt", "TS2"): {"canonical_key": "CZE-FNL", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "CZE"},
    ("transfermarkt", "TS1"): {"canonical_key": "CZE-First League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "CZE"},
    ("transfermarkt", "DK2"): {"canonical_key": "DEN-1. Division", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "DEN"},
    ("transfermarkt", "DK3O"): {"canonical_key": "DEN-2. Division", "tier": 3, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "DEN"},
    ("transfermarkt", "DKP"): {"canonical_key": "DEN-DBU Pokalen", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "DEN"},
    ("transfermarkt", "DK1"): {"canonical_key": "DEN-Superliga", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "DEN"},
    ("transfermarkt", "GBCS"): {"canonical_key": "ENG-Community Shield", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "ENG"},
    ("transfermarkt", "CNAT"): {"canonical_key": "ENG-National League", "tier": 5, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ENG"},
    ("transfermarkt", "CDR"): {"canonical_key": "ESP-Copa del Rey", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "ESP"},
    ("transfermarkt", "FRC"): {"canonical_key": "FRA-Coupe de France", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "FRA"},
    ("transfermarkt", "FRR1"): {"canonical_key": "FRA-Ligue 1 Playoff", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "FRA"},
    ("transfermarkt", "FR3"): {"canonical_key": "FRA-Ligue 3", "tier": 3, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "FRA"},
    ("transfermarkt", "FRCH"): {"canonical_key": "FRA-Trophee des Champions", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "FRA"},
    ("transfermarkt", "L2PO"): {"canonical_key": "GER-2. Bundesliga Playoff", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "GER"},
    ("transfermarkt", "L1PO"): {"canonical_key": "GER-Bundesliga Playoff", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "GER"},
    ("transfermarkt", "DFB"): {"canonical_key": "GER-DFB Pokal", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "GER"},
    ("transfermarkt", "DFL"): {"canonical_key": "GER-Supercup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "GER"},
    ("transfermarkt", "GRP"): {"canonical_key": "GRE-Greek Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "GRE"},
    ("transfermarkt", "GR1"): {"canonical_key": "GRE-Super League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "GRE"},
    ("transfermarkt", "GRS2"): {"canonical_key": "GRE-Super League 2", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "GRE"},
    ("transfermarkt", "CIT"): {"canonical_key": "ITA-Coppa Italia", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "ITA"},
    ("transfermarkt", "SCI"): {"canonical_key": "ITA-Supercoppa Italiana", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "ITA"},
    ("transfermarkt", "PON2"): {"canonical_key": "NED-Eredivisie Playoff", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "NED"},
    ("transfermarkt", "NLSC"): {"canonical_key": "NED-Johan Cruijff Schaal", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "NED"},
    ("transfermarkt", "NLP"): {"canonical_key": "NED-KNVB Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "NED"},
    ("transfermarkt", "NTD"): {"canonical_key": "NED-Tweede Divisie", "tier": 3, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "NED"},
    ("transfermarkt", "NO2"): {"canonical_key": "NOR-1. Division", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "NOR"},
    ("transfermarkt", "NO1"): {"canonical_key": "NOR-Eliteserien", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "NOR"},
    ("transfermarkt", "RTIP"): {"canonical_key": "NOR-Eliteserien Playoff", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "NOR"},
    ("transfermarkt", "NOPO"): {"canonical_key": "NOR-Norwegian Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "NOR"},
    ("transfermarkt", "PL2"): {"canonical_key": "POL-1. Liga", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "POL"},
    ("transfermarkt", "PL2L"): {"canonical_key": "POL-2. Liga", "tier": 3, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "POL"},
    ("transfermarkt", "PL1"): {"canonical_key": "POL-Ekstraklasa", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "POL"},
    ("transfermarkt", "POPU"): {"canonical_key": "POL-Polish Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "POL"},
    ("transfermarkt", "PLSC"): {"canonical_key": "POL-Polish Super Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "POL"},
    ("transfermarkt", "PO2"): {"canonical_key": "POR-Liga Portugal 2", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "POR"},
    ("transfermarkt", "PTRL"): {"canonical_key": "POR-Primeira Liga Playoff", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "POR"},
    ("transfermarkt", "POSU"): {"canonical_key": "POR-Super Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "POR"},
    ("transfermarkt", "POCP"): {"canonical_key": "POR-Taca da Liga", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "POR"},
    ("transfermarkt", "POPO"): {"canonical_key": "POR-Taca de Portugal", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "POR"},
    ("transfermarkt", "SSC"): {"canonical_key": "SCO-Challenge Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "SCO"},
    ("transfermarkt", "SC2"): {"canonical_key": "SCO-Championship", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SCO"},
    ("transfermarkt", "SC3"): {"canonical_key": "SCO-League One", "tier": 3, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SCO"},
    ("transfermarkt", "SC4"): {"canonical_key": "SCO-League Two", "tier": 4, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SCO"},
    ("transfermarkt", "SC1"): {"canonical_key": "SCO-Premiership", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SCO"},
    ("transfermarkt", "SCPA"): {"canonical_key": "SCO-Premiership Playoff", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SCO"},
    ("transfermarkt", "SFA"): {"canonical_key": "SCO-Scottish Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "SCO"},
    ("transfermarkt", "SCP"): {"canonical_key": "SCO-Scottish League Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "SCO"},
    ("transfermarkt", "SERP"): {"canonical_key": "SRB-Kup Srbije", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "SRB"},
    ("transfermarkt", "SER1"): {"canonical_key": "SRB-SuperLiga", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SRB"},
    ("transfermarkt", "C2"): {"canonical_key": "SUI-Challenge League", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SUI"},
    ("transfermarkt", "C1"): {"canonical_key": "SUI-Super League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SUI"},
    ("transfermarkt", "SCC"): {"canonical_key": "SUI-Swiss Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "SUI"},
    ("transfermarkt", "SE1"): {"canonical_key": "SWE-Allsvenskan", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SWE"},
    ("transfermarkt", "RESE"): {"canonical_key": "SWE-Allsvenskan Playoff", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SWE"},
    ("transfermarkt", "SE2"): {"canonical_key": "SWE-Superettan", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SWE"},
    ("transfermarkt", "SEC"): {"canonical_key": "SWE-Svenska Cupen", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "SWE"},
    ("transfermarkt", "TR2"): {"canonical_key": "TUR-1. Lig", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "TUR"},
    ("transfermarkt", "TR1"): {"canonical_key": "TUR-Super Lig", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "TUR"},
    ("transfermarkt", "TRP"): {"canonical_key": "TUR-Turkish Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "TUR"},
    ("transfermarkt", "TRS"): {"canonical_key": "TUR-Turkish Super Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "TUR"},
    ("transfermarkt", "CLQ"): {"canonical_key": "UEFA-Champions League Qualification", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("transfermarkt", "ECLQ"): {"canonical_key": "UEFA-Conference League Qualification", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("transfermarkt", "ELQ"): {"canonical_key": "UEFA-Europa League Qualification", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("transfermarkt", "UNLA"): {"canonical_key": "UEFA-Nations League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "national_team", "country_code": "INT"},
    ("transfermarkt", "USC"): {"canonical_key": "UEFA-Super Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    # Wave 1: sofascore
    ("sofascore", "135"): {"canonical_key": "AUT-2. Liga", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "AUT"},
    ("sofascore", "45"): {"canonical_key": "AUT-Bundesliga", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "AUT"},
    ("sofascore", "445"): {"canonical_key": "AUT-OFB Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "AUT"},
    ("sofascore", "326"): {"canonical_key": "BEL-Belgian Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "BEL"},
    ("sofascore", "338"): {"canonical_key": "BEL-Belgian Super Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "BEL"},
    ("sofascore", "9"): {"canonical_key": "BEL-Challenger Pro League", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "BEL"},
    ("sofascore", "38"): {"canonical_key": "BEL-Pro League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "BEL"},
    ("sofascore", "307"): {"canonical_key": "CRO-Croatian Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "CRO"},
    ("sofascore", "170"): {"canonical_key": "CRO-HNL", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "CRO"},
    ("sofascore", "282"): {"canonical_key": "CZE-Czech Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "CZE"},
    ("sofascore", "205"): {"canonical_key": "CZE-FNL", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "CZE"},
    ("sofascore", "172"): {"canonical_key": "CZE-First League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "CZE"},
    ("sofascore", "47"): {"canonical_key": "DEN-1. Division", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "DEN"},
    ("sofascore", "65"): {"canonical_key": "DEN-2. Division", "tier": 3, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "DEN"},
    ("sofascore", "76"): {"canonical_key": "DEN-DBU Pokalen", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "DEN"},
    ("sofascore", "39"): {"canonical_key": "DEN-Superliga", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "DEN"},
    ("sofascore", "346"): {"canonical_key": "ENG-Community Shield", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "ENG"},
    ("sofascore", "173"): {"canonical_key": "ENG-National League", "tier": 5, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ENG"},
    ("sofascore", "329"): {"canonical_key": "ESP-Copa del Rey", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "ESP"},
    ("sofascore", "213"): {"canonical_key": "ESP-Supercopa de Espana", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "ESP"},
    ("sofascore", "335"): {"canonical_key": "FRA-Coupe de France", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "FRA"},
    ("sofascore", "183"): {"canonical_key": "FRA-Ligue 3", "tier": 3, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "FRA"},
    ("sofascore", "339"): {"canonical_key": "FRA-Trophee des Champions", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "FRA"},
    ("sofascore", "217"): {"canonical_key": "GER-DFB Pokal", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "GER"},
    ("sofascore", "799"): {"canonical_key": "GER-Supercup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "GER"},
    ("sofascore", "375"): {"canonical_key": "GRE-Greek Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "GRE"},
    ("sofascore", "185"): {"canonical_key": "GRE-Super League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "GRE"},
    ("sofascore", "186"): {"canonical_key": "GRE-Super League 2", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "GRE"},
    ("sofascore", "328"): {"canonical_key": "ITA-Coppa Italia", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "ITA"},
    ("sofascore", "341"): {"canonical_key": "ITA-Supercoppa Italiana", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "ITA"},
    ("sofascore", "340"): {"canonical_key": "NED-Johan Cruijff Schaal", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "NED"},
    ("sofascore", "330"): {"canonical_key": "NED-KNVB Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "NED"},
    ("sofascore", "11402"): {"canonical_key": "NED-Tweede Divisie", "tier": 3, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "NED"},
    ("sofascore", "22"): {"canonical_key": "NOR-1. Division", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "NOR"},
    ("sofascore", "20"): {"canonical_key": "NOR-Eliteserien", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "NOR"},
    ("sofascore", "29"): {"canonical_key": "NOR-Norwegian Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "NOR"},
    ("sofascore", "229"): {"canonical_key": "POL-1. Liga", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "POL"},
    ("sofascore", "515"): {"canonical_key": "POL-2. Liga", "tier": 3, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "POL"},
    ("sofascore", "202"): {"canonical_key": "POL-Ekstraklasa", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "POL"},
    ("sofascore", "281"): {"canonical_key": "POL-Polish Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "POL"},
    ("sofascore", "511"): {"canonical_key": "POL-Polish Super Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "POL"},
    ("sofascore", "239"): {"canonical_key": "POR-Liga Portugal 2", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "POR"},
    ("sofascore", "345"): {"canonical_key": "POR-Super Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "POR"},
    ("sofascore", "327"): {"canonical_key": "POR-Taca da Liga", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "POR"},
    ("sofascore", "336"): {"canonical_key": "POR-Taca de Portugal", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "POR"},
    ("sofascore", "331"): {"canonical_key": "SCO-Challenge Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "SCO"},
    ("sofascore", "206"): {"canonical_key": "SCO-Championship", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SCO"},
    ("sofascore", "207"): {"canonical_key": "SCO-League One", "tier": 3, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SCO"},
    ("sofascore", "209"): {"canonical_key": "SCO-League Two", "tier": 4, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SCO"},
    ("sofascore", "36"): {"canonical_key": "SCO-Premiership", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SCO"},
    ("sofascore", "347"): {"canonical_key": "SCO-Scottish Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "SCO"},
    ("sofascore", "314"): {"canonical_key": "SRB-Kup Srbije", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "SRB"},
    ("sofascore", "210"): {"canonical_key": "SRB-SuperLiga", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SRB"},
    ("sofascore", "216"): {"canonical_key": "SUI-Challenge League", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SUI"},
    ("sofascore", "215"): {"canonical_key": "SUI-Super League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SUI"},
    ("sofascore", "399"): {"canonical_key": "SUI-Swiss Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "SUI"},
    ("sofascore", "40"): {"canonical_key": "SWE-Allsvenskan", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SWE"},
    ("sofascore", "46"): {"canonical_key": "SWE-Superettan", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SWE"},
    ("sofascore", "80"): {"canonical_key": "SWE-Svenska Cupen", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "SWE"},
    ("sofascore", "98"): {"canonical_key": "TUR-1. Lig", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "TUR"},
    ("sofascore", "52"): {"canonical_key": "TUR-Super Lig", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "TUR"},
    ("sofascore", "96"): {"canonical_key": "TUR-Turkish Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "TUR"},
    ("sofascore", "505"): {"canonical_key": "TUR-Turkish Super Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "TUR"},
    ("sofascore", "10783"): {"canonical_key": "UEFA-Nations League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "national_team", "country_code": "INT"},
    ("sofascore", "465"): {"canonical_key": "UEFA-Super Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    # Wave 1: fotmob
    ("fotmob", "119"): {"canonical_key": "AUT-2. Liga", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "AUT"},
    ("fotmob", "38"): {"canonical_key": "AUT-Bundesliga", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "AUT"},
    ("fotmob", "278"): {"canonical_key": "AUT-OFB Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "AUT"},
    ("fotmob", "149"): {"canonical_key": "BEL-Belgian Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "BEL"},
    ("fotmob", "266"): {"canonical_key": "BEL-Belgian Super Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "BEL"},
    ("fotmob", "264"): {"canonical_key": "BEL-Challenger Pro League", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "BEL"},
    ("fotmob", "40"): {"canonical_key": "BEL-Pro League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "BEL"},
    ("fotmob", "41"): {"canonical_key": "BEL-Pro League Playoff", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "BEL"},
    ("fotmob", "275"): {"canonical_key": "CRO-Croatian Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "CRO"},
    ("fotmob", "252"): {"canonical_key": "CRO-HNL", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "CRO"},
    ("fotmob", "254"): {"canonical_key": "CZE-Czech Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "CZE"},
    ("fotmob", "253"): {"canonical_key": "CZE-FNL", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "CZE"},
    ("fotmob", "122"): {"canonical_key": "CZE-First League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "CZE"},
    ("fotmob", "85"): {"canonical_key": "DEN-1. Division", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "DEN"},
    ("fotmob", "239"): {"canonical_key": "DEN-2. Division", "tier": 3, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "DEN"},
    ("fotmob", "242"): {"canonical_key": "DEN-DBU Pokalen", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "DEN"},
    ("fotmob", "46"): {"canonical_key": "DEN-Superliga", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "DEN"},
    ("fotmob", "117"): {"canonical_key": "ENG-National League", "tier": 5, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ENG"},
    ("fotmob", "138"): {"canonical_key": "ESP-Copa del Rey", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "ESP"},
    ("fotmob", "139"): {"canonical_key": "ESP-Supercopa de Espana", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "ESP"},
    ("fotmob", "10195"): {"canonical_key": "FIFA-WCQ UEFA", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "national_team", "country_code": "INT"},
    ("fotmob", "134"): {"canonical_key": "FRA-Coupe de France", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "FRA"},
    ("fotmob", "9666"): {"canonical_key": "FRA-Ligue 1 Playoff", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "FRA"},
    ("fotmob", "8970"): {"canonical_key": "FRA-Ligue 3", "tier": 3, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "FRA"},
    ("fotmob", "207"): {"canonical_key": "FRA-Trophee des Champions", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "FRA"},
    ("fotmob", "9734"): {"canonical_key": "GER-2. Bundesliga Playoff", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "GER"},
    ("fotmob", "9081"): {"canonical_key": "GER-Bundesliga Playoff", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "GER"},
    ("fotmob", "209"): {"canonical_key": "GER-DFB Pokal", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "GER"},
    ("fotmob", "8924"): {"canonical_key": "GER-Supercup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "GER"},
    ("fotmob", "145"): {"canonical_key": "GRE-Greek Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "GRE"},
    ("fotmob", "135"): {"canonical_key": "GRE-Super League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "GRE"},
    ("fotmob", "8815"): {"canonical_key": "GRE-Super League 2", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "GRE"},
    ("fotmob", "141"): {"canonical_key": "ITA-Coppa Italia", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "ITA"},
    ("fotmob", "222"): {"canonical_key": "ITA-Supercoppa Italiana", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "ITA"},
    ("fotmob", "58"): {"canonical_key": "NED-Eredivisie Playoff", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "NED"},
    ("fotmob", "237"): {"canonical_key": "NED-Johan Cruijff Schaal", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "NED"},
    ("fotmob", "235"): {"canonical_key": "NED-KNVB Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "NED"},
    ("fotmob", "9195"): {"canonical_key": "NED-Tweede Divisie", "tier": 3, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "NED"},
    ("fotmob", "203"): {"canonical_key": "NOR-1. Division", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "NOR"},
    ("fotmob", "59"): {"canonical_key": "NOR-Eliteserien", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "NOR"},
    ("fotmob", "60"): {"canonical_key": "NOR-Eliteserien Playoff", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "NOR"},
    ("fotmob", "206"): {"canonical_key": "NOR-Norwegian Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "NOR"},
    ("fotmob", "197"): {"canonical_key": "POL-1. Liga", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "POL"},
    ("fotmob", "8935"): {"canonical_key": "POL-2. Liga", "tier": 3, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "POL"},
    ("fotmob", "196"): {"canonical_key": "POL-Ekstraklasa", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "POL"},
    ("fotmob", "198"): {"canonical_key": "POL-Polish Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "POL"},
    ("fotmob", "200"): {"canonical_key": "POL-Polish Super Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "POL"},
    ("fotmob", "185"): {"canonical_key": "POR-Liga Portugal 2", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "POR"},
    ("fotmob", "10215"): {"canonical_key": "POR-Primeira Liga Playoff", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "POR"},
    ("fotmob", "188"): {"canonical_key": "POR-Super Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "POR"},
    ("fotmob", "187"): {"canonical_key": "POR-Taca da Liga", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "POR"},
    ("fotmob", "186"): {"canonical_key": "POR-Taca de Portugal", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "POR"},
    ("fotmob", "179"): {"canonical_key": "SCO-Challenge Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "SCO"},
    ("fotmob", "123"): {"canonical_key": "SCO-Championship", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SCO"},
    ("fotmob", "124"): {"canonical_key": "SCO-League One", "tier": 3, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SCO"},
    ("fotmob", "125"): {"canonical_key": "SCO-League Two", "tier": 4, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SCO"},
    ("fotmob", "64"): {"canonical_key": "SCO-Premiership", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SCO"},
    ("fotmob", "181"): {"canonical_key": "SCO-Premiership Playoff", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SCO"},
    ("fotmob", "137"): {"canonical_key": "SCO-Scottish Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "SCO"},
    ("fotmob", "180"): {"canonical_key": "SCO-Scottish League Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "SCO"},
    ("fotmob", "183"): {"canonical_key": "SRB-Kup Srbije", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "SRB"},
    ("fotmob", "182"): {"canonical_key": "SRB-SuperLiga", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SRB"},
    ("fotmob", "163"): {"canonical_key": "SUI-Challenge League", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SUI"},
    ("fotmob", "69"): {"canonical_key": "SUI-Super League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SUI"},
    ("fotmob", "164"): {"canonical_key": "SUI-Swiss Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "SUI"},
    ("fotmob", "67"): {"canonical_key": "SWE-Allsvenskan", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SWE"},
    ("fotmob", "68"): {"canonical_key": "SWE-Allsvenskan Playoff", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SWE"},
    ("fotmob", "168"): {"canonical_key": "SWE-Superettan", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SWE"},
    ("fotmob", "171"): {"canonical_key": "SWE-Svenska Cupen", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "SWE"},
    ("fotmob", "165"): {"canonical_key": "TUR-1. Lig", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "TUR"},
    ("fotmob", "71"): {"canonical_key": "TUR-Super Lig", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "TUR"},
    ("fotmob", "151"): {"canonical_key": "TUR-Turkish Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "TUR"},
    ("fotmob", "166"): {"canonical_key": "TUR-Turkish Super Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "TUR"},
    ("fotmob", "10611"): {"canonical_key": "UEFA-Champions League Qualification", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("fotmob", "10615"): {"canonical_key": "UEFA-Conference League Qualification", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("fotmob", "10613"): {"canonical_key": "UEFA-Europa League Qualification", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("fotmob", "74"): {"canonical_key": "UEFA-Super Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    # Wave 1: espn
    ("espn", "aut.1"): {"canonical_key": "AUT-Bundesliga", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "AUT"},
    ("espn", "bel.1"): {"canonical_key": "BEL-Pro League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "BEL"},
    ("espn", "bel.promotion.relegation"): {"canonical_key": "BEL-Pro League Playoff", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "BEL"},
    ("espn", "den.1"): {"canonical_key": "DEN-Superliga", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "DEN"},
    ("espn", "eng.charity"): {"canonical_key": "ENG-Community Shield", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "ENG"},
    ("espn", "esp.super_cup"): {"canonical_key": "ESP-Supercopa de Espana", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "ESP"},
    ("espn", "fra.1.promotion.relegation"): {"canonical_key": "FRA-Ligue 1 Playoff", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "FRA"},
    ("espn", "fra.super_cup"): {"canonical_key": "FRA-Trophee des Champions", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "FRA"},
    ("espn", "ger.2.promotion.relegation"): {"canonical_key": "GER-2. Bundesliga Playoff", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "GER"},
    ("espn", "ger.playoff.relegation"): {"canonical_key": "GER-Bundesliga Playoff", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "GER"},
    ("espn", "ger.super_cup"): {"canonical_key": "GER-Supercup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "GER"},
    ("espn", "gre.1"): {"canonical_key": "GRE-Super League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "GRE"},
    ("espn", "ita.super_cup"): {"canonical_key": "ITA-Supercoppa Italiana", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "ITA"},
    ("espn", "ned.playoff.relegation"): {"canonical_key": "NED-Eredivisie Playoff", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "NED"},
    ("espn", "ned.supercup"): {"canonical_key": "NED-Johan Cruijff Schaal", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "NED"},
    ("espn", "ned.cup"): {"canonical_key": "NED-KNVB Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "NED"},
    ("espn", "nor.1"): {"canonical_key": "NOR-Eliteserien", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "NOR"},
    ("espn", "nor.1.promotion.relegation"): {"canonical_key": "NOR-Eliteserien Playoff", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "NOR"},
    ("espn", "por.1.promotion.relegation"): {"canonical_key": "POR-Primeira Liga Playoff", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "POR"},
    ("espn", "por.taca.portugal"): {"canonical_key": "POR-Taca de Portugal", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "POR"},
    ("espn", "sco.challenge"): {"canonical_key": "SCO-Challenge Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "SCO"},
    ("espn", "sco.2"): {"canonical_key": "SCO-Championship", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SCO"},
    ("espn", "sco.1"): {"canonical_key": "SCO-Premiership", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SCO"},
    ("espn", "sco.1.promotion.relegation"): {"canonical_key": "SCO-Premiership Playoff", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SCO"},
    ("espn", "sco.tennents"): {"canonical_key": "SCO-Scottish Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "SCO"},
    ("espn", "sco.cis"): {"canonical_key": "SCO-Scottish League Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "SCO"},
    ("espn", "swe.1"): {"canonical_key": "SWE-Allsvenskan", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SWE"},
    ("espn", "swe.1.promotion.relegation"): {"canonical_key": "SWE-Allsvenskan Playoff", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SWE"},
    ("espn", "tur.1"): {"canonical_key": "TUR-Super Lig", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "TUR"},
    ("espn", "uefa.champions_qual"): {"canonical_key": "UEFA-Champions League Qualification", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("espn", "uefa.europa.conf_qual"): {"canonical_key": "UEFA-Conference League Qualification", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("espn", "uefa.europa_qual"): {"canonical_key": "UEFA-Europa League Qualification", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("espn", "uefa.super_cup"): {"canonical_key": "UEFA-Super Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    # Wave 1: fbref
    ("fbref", "56"): {"canonical_key": "AUT-Bundesliga", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "AUT"},
    ("fbref", "69"): {"canonical_key": "BEL-Challenger Pro League", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "BEL"},
    ("fbref", "37"): {"canonical_key": "BEL-Pro League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "BEL"},
    ("fbref", "63"): {"canonical_key": "CRO-HNL", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "CRO"},
    ("fbref", "66"): {"canonical_key": "CZE-First League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "CZE"},
    ("fbref", "50"): {"canonical_key": "DEN-Superliga", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "DEN"},
    ("fbref", "602"): {"canonical_key": "ENG-Community Shield", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "ENG"},
    ("fbref", "690"): {"canonical_key": "ENG-EFL Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "ENG"},
    ("fbref", "34"): {"canonical_key": "ENG-National League", "tier": 5, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ENG"},
    ("fbref", "569"): {"canonical_key": "ESP-Copa del Rey", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "ESP"},
    ("fbref", "646"): {"canonical_key": "ESP-Supercopa de Espana", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "ESP"},
    ("fbref", "518"): {"canonical_key": "FRA-Coupe de France", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "FRA"},
    ("fbref", "604"): {"canonical_key": "FRA-Trophee des Champions", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "FRA"},
    ("fbref", "59"): {"canonical_key": "GER-3. Liga", "tier": 3, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "GER"},
    ("fbref", "521"): {"canonical_key": "GER-DFB Pokal", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "GER"},
    ("fbref", "606"): {"canonical_key": "GER-Supercup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "GER"},
    ("fbref", "27"): {"canonical_key": "GRE-Super League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "GRE"},
    ("fbref", "529"): {"canonical_key": "ITA-Coppa Italia", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "ITA"},
    ("fbref", "612"): {"canonical_key": "ITA-Supercoppa Italiana", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "ITA"},
    ("fbref", "28"): {"canonical_key": "NOR-Eliteserien", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "NOR"},
    ("fbref", "36"): {"canonical_key": "POL-Ekstraklasa", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "POL"},
    ("fbref", "72"): {"canonical_key": "SCO-Championship", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SCO"},
    ("fbref", "40"): {"canonical_key": "SCO-Premiership", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SCO"},
    ("fbref", "54"): {"canonical_key": "SRB-SuperLiga", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SRB"},
    ("fbref", "57"): {"canonical_key": "SUI-Super League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SUI"},
    ("fbref", "29"): {"canonical_key": "SWE-Allsvenskan", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SWE"},
    ("fbref", "48"): {"canonical_key": "SWE-Superettan", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "SWE"},
    ("fbref", "26"): {"canonical_key": "TUR-Super Lig", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "TUR"},
    ("fbref", "677"): {"canonical_key": "UEFA-Nations League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "national_team", "country_code": "INT"},
    ("fbref", "122"): {"canonical_key": "UEFA-Super Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    # Wave 1: whoscored
    ("whoscored", "WS-252-7"): {"canonical_key": "ENG-Championship", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ENG"},
    ("whoscored", "FRA-Ligue 1"): {"canonical_key": "FRA-Ligue 1", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "FRA"},
    # Wave 2 expansion (smart-wide Americas & major world leagues >=3 Silver sources, CONMEBOL/CONCACAF/AFC/FIFA)
    # Wave 2: transfermarkt
    ("transfermarkt", "ACLE"): {"canonical_key": "AFC-Champions League Elite", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("transfermarkt", "ACL2"): {"canonical_key": "AFC-Champions League Two", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("transfermarkt", "ARCA"): {"canonical_key": "ARG-Copa Argentina", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "ARG"},
    ("transfermarkt", "ARG1"): {"canonical_key": "ARG-Liga Profesional", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ARG"},
    ("transfermarkt", "URL3"): {"canonical_key": "ARG-Primera B Metropolitana", "tier": 3, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ARG"},
    ("transfermarkt", "ARG2"): {"canonical_key": "ARG-Primera Nacional", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ARG"},
    ("transfermarkt", "TDCS"): {"canonical_key": "ARG-Trofeo de Campeones", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "ARG"},
    ("transfermarkt", "BRCG"): {"canonical_key": "BRA-Campeonato Carioca", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "BRA"},
    ("transfermarkt", "BRRS"): {"canonical_key": "BRA-Campeonato Gaucho", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "BRA"},
    ("transfermarkt", "BRCM"): {"canonical_key": "BRA-Campeonato Mineiro", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "BRA"},
    ("transfermarkt", "BCP1"): {"canonical_key": "BRA-Campeonato Paulista", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "BRA"},
    ("transfermarkt", "BRC"): {"canonical_key": "BRA-Copa do Brasil", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "BRA"},
    ("transfermarkt", "BRNE"): {"canonical_key": "BRA-Copa do Nordeste", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "BRA"},
    ("transfermarkt", "BRA1"): {"canonical_key": "BRA-Serie A", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "BRA"},
    ("transfermarkt", "BRA2"): {"canonical_key": "BRA-Serie B", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "BRA"},
    ("transfermarkt", "BRA3"): {"canonical_key": "BRA-Serie C", "tier": 3, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "BRA"},
    ("transfermarkt", "SCBR"): {"canonical_key": "BRA-Supercopa do Brasil", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "BRA"},
    ("transfermarkt", "COPO"): {"canonical_key": "COL-Copa Colombia", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "COL"},
    ("transfermarkt", "COLP"): {"canonical_key": "COL-Primera A", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "COL"},
    ("transfermarkt", "COL1"): {"canonical_key": "COL-Primera A Clausura", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "COL"},
    ("transfermarkt", "CO2T"): {"canonical_key": "COL-Primera B", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "COL"},
    ("transfermarkt", "COSP"): {"canonical_key": "COL-Superliga", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "COL"},
    ("transfermarkt", "CAMC"): {"canonical_key": "CONCACAF-Campeones Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("transfermarkt", "CCL"): {"canonical_key": "CONCACAF-Champions Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("transfermarkt", "USMX"): {"canonical_key": "CONCACAF-Leagues Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("transfermarkt", "CLI"): {"canonical_key": "CONMEBOL-Copa Libertadores", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("transfermarkt", "CS"): {"canonical_key": "CONMEBOL-Copa Sudamericana", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("transfermarkt", "RECO"): {"canonical_key": "CONMEBOL-Recopa Sudamericana", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("transfermarkt", "JEMP"): {"canonical_key": "JPN-Emperors Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "JPN"},
    ("transfermarkt", "JAPC"): {"canonical_key": "JPN-J.League Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "JPN"},
    ("transfermarkt", "JAP1"): {"canonical_key": "JPN-J1 League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "JPN"},
    ("transfermarkt", "JAP2"): {"canonical_key": "JPN-J2 League", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "JPN"},
    ("transfermarkt", "JAP3"): {"canonical_key": "JPN-J3 League", "tier": 3, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "JPN"},
    ("transfermarkt", "SA2L"): {"canonical_key": "KSA-First Division", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "KSA"},
    ("transfermarkt", "SAKC"): {"canonical_key": "KSA-Kings Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "KSA"},
    ("transfermarkt", "SA1"): {"canonical_key": "KSA-Saudi Pro League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "KSA"},
    ("transfermarkt", "MXSC"): {"canonical_key": "MEX-Campeon de Campeones", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "MEX"},
    ("transfermarkt", "MEXA"): {"canonical_key": "MEX-Liga MX", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "MEX"},
    ("transfermarkt", "MEX1"): {"canonical_key": "MEX-Liga MX Clausura", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "MEX"},
    ("transfermarkt", "MEXB"): {"canonical_key": "MEX-Liga de Expansion MX", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "MEX"},
    ("transfermarkt", "MEX2"): {"canonical_key": "MEX-Liga de Expansion MX Clausura", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "MEX"},
    ("transfermarkt", "URP1"): {"canonical_key": "URU-Copa Uruguay", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "URU"},
    ("transfermarkt", "URU1"): {"canonical_key": "URU-Primera Division", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "URU"},
    ("transfermarkt", "URU2"): {"canonical_key": "URU-Segunda Division", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "URU"},
    ("transfermarkt", "URSC"): {"canonical_key": "URU-Supercopa Uruguaya", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "URU"},
    ("transfermarkt", "MLS1"): {"canonical_key": "USA-MLS", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "USA"},
    ("transfermarkt", "MNP3"): {"canonical_key": "USA-MLS Next Pro", "tier": 1, "gender": "male", "age_group": "reserve", "competition_type": "league", "country_code": "USA"},
    ("transfermarkt", "MLSP"): {"canonical_key": "USA-US Open Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "USA"},
    ("transfermarkt", "USL"): {"canonical_key": "USA-USL Championship", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "USA"},
    ("transfermarkt", "USLC"): {"canonical_key": "USA-USL Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "USA"},
    ("transfermarkt", "USC3"): {"canonical_key": "USA-USL League One", "tier": 3, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "USA"},
    # Wave 2: sofascore
    ("sofascore", "463"): {"canonical_key": "AFC-Champions League Elite", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("sofascore", "668"): {"canonical_key": "AFC-Champions League Two", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("sofascore", "1024"): {"canonical_key": "ARG-Copa Argentina", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "ARG"},
    ("sofascore", "155"): {"canonical_key": "ARG-Liga Profesional", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ARG"},
    ("sofascore", "1347"): {"canonical_key": "ARG-Primera B Metropolitana", "tier": 3, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ARG"},
    ("sofascore", "703"): {"canonical_key": "ARG-Primera Nacional", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ARG"},
    ("sofascore", "1618"): {"canonical_key": "ARG-Supercopa Argentina", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "ARG"},
    ("sofascore", "19841"): {"canonical_key": "ARG-Supercopa Internacional", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "ARG"},
    ("sofascore", "18436"): {"canonical_key": "ARG-Trofeo de Campeones", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "ARG"},
    ("sofascore", "92"): {"canonical_key": "BRA-Campeonato Carioca", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "BRA"},
    ("sofascore", "377"): {"canonical_key": "BRA-Campeonato Gaucho", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "BRA"},
    ("sofascore", "379"): {"canonical_key": "BRA-Campeonato Mineiro", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "BRA"},
    ("sofascore", "372"): {"canonical_key": "BRA-Campeonato Paulista", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "BRA"},
    ("sofascore", "373"): {"canonical_key": "BRA-Copa do Brasil", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "BRA"},
    ("sofascore", "1596"): {"canonical_key": "BRA-Copa do Nordeste", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "BRA"},
    ("sofascore", "325"): {"canonical_key": "BRA-Serie A", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "BRA"},
    ("sofascore", "390"): {"canonical_key": "BRA-Serie B", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "BRA"},
    ("sofascore", "1281"): {"canonical_key": "BRA-Serie C", "tier": 3, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "BRA"},
    ("sofascore", "14602"): {"canonical_key": "BRA-Supercopa do Brasil", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "BRA"},
    ("sofascore", "1335"): {"canonical_key": "COL-Copa Colombia", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "COL"},
    ("sofascore", "11539"): {"canonical_key": "COL-Primera A", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "COL"},
    ("sofascore", "11536"): {"canonical_key": "COL-Primera A Clausura", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "COL"},
    ("sofascore", "1238"): {"canonical_key": "COL-Primera B", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "COL"},
    ("sofascore", "10756"): {"canonical_key": "COL-Superliga", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "COL"},
    ("sofascore", "11454"): {"canonical_key": "CONCACAF-Campeones Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("sofascore", "498"): {"canonical_key": "CONCACAF-Champions Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("sofascore", "13783"): {"canonical_key": "CONCACAF-Leagues Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("sofascore", "384"): {"canonical_key": "CONMEBOL-Copa Libertadores", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("sofascore", "480"): {"canonical_key": "CONMEBOL-Copa Sudamericana", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("sofascore", "490"): {"canonical_key": "CONMEBOL-Recopa Sudamericana", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("sofascore", "357"): {"canonical_key": "FIFA-Club World Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("sofascore", "23674"): {"canonical_key": "FIFA-Intercontinental Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("sofascore", "323"): {"canonical_key": "JPN-Emperors Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "JPN"},
    ("sofascore", "101"): {"canonical_key": "JPN-J.League Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "JPN"},
    ("sofascore", "196"): {"canonical_key": "JPN-J1 League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "JPN"},
    ("sofascore", "402"): {"canonical_key": "JPN-J2 League", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "JPN"},
    ("sofascore", "2293"): {"canonical_key": "JPN-J3 League", "tier": 3, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "JPN"},
    ("sofascore", "2120"): {"canonical_key": "KSA-First Division", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "KSA"},
    ("sofascore", "2058"): {"canonical_key": "KSA-Kings Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "KSA"},
    ("sofascore", "955"): {"canonical_key": "KSA-Saudi Pro League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "KSA"},
    ("sofascore", "2103"): {"canonical_key": "MEX-Campeon de Campeones", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "MEX"},
    ("sofascore", "11621"): {"canonical_key": "MEX-Liga MX", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "MEX"},
    ("sofascore", "11620"): {"canonical_key": "MEX-Liga MX Clausura", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "MEX"},
    ("sofascore", "11611"): {"canonical_key": "MEX-Liga de Expansion MX", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "MEX"},
    ("sofascore", "11612"): {"canonical_key": "MEX-Liga de Expansion MX Clausura", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "MEX"},
    ("sofascore", "18877"): {"canonical_key": "URU-Copa Uruguay", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "URU"},
    ("sofascore", "278"): {"canonical_key": "URU-Primera Division", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "URU"},
    ("sofascore", "1908"): {"canonical_key": "URU-Segunda Division", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "URU"},
    ("sofascore", "11705"): {"canonical_key": "URU-Supercopa Uruguaya", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "URU"},
    ("sofascore", "242"): {"canonical_key": "USA-MLS", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "USA"},
    ("sofascore", "18641"): {"canonical_key": "USA-MLS Next Pro", "tier": 1, "gender": "male", "age_group": "reserve", "competition_type": "league", "country_code": "USA"},
    ("sofascore", "495"): {"canonical_key": "USA-US Open Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "USA"},
    ("sofascore", "13363"): {"canonical_key": "USA-USL Championship", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "USA"},
    ("sofascore", "22382"): {"canonical_key": "USA-USL Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "USA"},
    ("sofascore", "13362"): {"canonical_key": "USA-USL League One", "tier": 3, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "USA"},
    # Wave 2: fotmob
    ("fotmob", "525"): {"canonical_key": "AFC-Champions League Elite", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("fotmob", "9469"): {"canonical_key": "AFC-Champions League Two", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("fotmob", "9305"): {"canonical_key": "ARG-Copa Argentina", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "ARG"},
    ("fotmob", "8965"): {"canonical_key": "ARG-Primera Nacional", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ARG"},
    ("fotmob", "9381"): {"canonical_key": "ARG-Supercopa Argentina", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "ARG"},
    ("fotmob", "10832"): {"canonical_key": "ARG-Supercopa Internacional", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "ARG"},
    ("fotmob", "10053"): {"canonical_key": "ARG-Trofeo de Campeones", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "ARG"},
    ("fotmob", "10272"): {"canonical_key": "BRA-Campeonato Carioca", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "BRA"},
    ("fotmob", "10274"): {"canonical_key": "BRA-Campeonato Gaucho", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "BRA"},
    ("fotmob", "10273"): {"canonical_key": "BRA-Campeonato Mineiro", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "BRA"},
    ("fotmob", "10244"): {"canonical_key": "BRA-Campeonato Paulista", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "BRA"},
    ("fotmob", "9067"): {"canonical_key": "BRA-Copa do Brasil", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "BRA"},
    ("fotmob", "9429"): {"canonical_key": "BRA-Copa do Nordeste", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "BRA"},
    ("fotmob", "268"): {"canonical_key": "BRA-Serie A", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "BRA"},
    ("fotmob", "8814"): {"canonical_key": "BRA-Serie B", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "BRA"},
    ("fotmob", "8971"): {"canonical_key": "BRA-Serie C", "tier": 3, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "BRA"},
    ("fotmob", "10077"): {"canonical_key": "BRA-Supercopa do Brasil", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "BRA"},
    ("fotmob", "9490"): {"canonical_key": "COL-Copa Colombia", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "COL"},
    ("fotmob", "274"): {"canonical_key": "COL-Primera A", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "COL"},
    ("fotmob", "9125"): {"canonical_key": "COL-Primera B", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "COL"},
    ("fotmob", "11536"): {"canonical_key": "COL-Superliga", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "COL"},
    ("fotmob", "9875"): {"canonical_key": "CONCACAF-Campeones Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("fotmob", "297"): {"canonical_key": "CONCACAF-Champions Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("fotmob", "10043"): {"canonical_key": "CONCACAF-Leagues Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("fotmob", "45"): {"canonical_key": "CONMEBOL-Copa Libertadores", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("fotmob", "299"): {"canonical_key": "CONMEBOL-Copa Sudamericana", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("fotmob", "491"): {"canonical_key": "CONMEBOL-Recopa Sudamericana", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("fotmob", "78"): {"canonical_key": "FIFA-Club World Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("fotmob", "10703"): {"canonical_key": "FIFA-Intercontinental Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("fotmob", "9011"): {"canonical_key": "JPN-Emperors Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "JPN"},
    ("fotmob", "224"): {"canonical_key": "JPN-J.League Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "JPN"},
    ("fotmob", "223"): {"canonical_key": "JPN-J1 League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "JPN"},
    ("fotmob", "8974"): {"canonical_key": "JPN-J2 League", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "JPN"},
    ("fotmob", "9136"): {"canonical_key": "JPN-J3 League", "tier": 3, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "JPN"},
    ("fotmob", "10721"): {"canonical_key": "KSA-First Division", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "KSA"},
    ("fotmob", "9942"): {"canonical_key": "KSA-Kings Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "KSA"},
    ("fotmob", "536"): {"canonical_key": "KSA-Saudi Pro League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "KSA"},
    ("fotmob", "11039"): {"canonical_key": "MEX-Campeon de Campeones", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "MEX"},
    ("fotmob", "230"): {"canonical_key": "MEX-Liga MX", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "MEX"},
    ("fotmob", "8976"): {"canonical_key": "MEX-Liga de Expansion MX", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "MEX"},
    ("fotmob", "10342"): {"canonical_key": "URU-Copa Uruguay", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "URU"},
    ("fotmob", "161"): {"canonical_key": "URU-Primera Division", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "URU"},
    ("fotmob", "9122"): {"canonical_key": "URU-Segunda Division", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "URU"},
    ("fotmob", "10343"): {"canonical_key": "URU-Supercopa Uruguaya", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "URU"},
    ("fotmob", "130"): {"canonical_key": "USA-MLS", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "USA"},
    ("fotmob", "9441"): {"canonical_key": "USA-US Open Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "USA"},
    ("fotmob", "8972"): {"canonical_key": "USA-USL Championship", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "USA"},
    ("fotmob", "10654"): {"canonical_key": "USA-USL Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "USA"},
    ("fotmob", "9296"): {"canonical_key": "USA-USL League One", "tier": 3, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "USA"},
    # Wave 2: espn
    ("espn", "afc.champions"): {"canonical_key": "AFC-Champions League Elite", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("espn", "afc.cup"): {"canonical_key": "AFC-Champions League Two", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("espn", "arg.copa"): {"canonical_key": "ARG-Copa Argentina", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "ARG"},
    ("espn", "arg.1"): {"canonical_key": "ARG-Liga Profesional", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ARG"},
    ("espn", "arg.3"): {"canonical_key": "ARG-Primera B Metropolitana", "tier": 3, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ARG"},
    ("espn", "arg.2"): {"canonical_key": "ARG-Primera Nacional", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ARG"},
    ("espn", "arg.supercopa"): {"canonical_key": "ARG-Supercopa Argentina", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "ARG"},
    ("espn", "arg.supercopa.internacional"): {"canonical_key": "ARG-Supercopa Internacional", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "ARG"},
    ("espn", "arg.trofeo_de_la_campeones"): {"canonical_key": "ARG-Trofeo de Campeones", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "ARG"},
    ("espn", "bra.camp.carioca"): {"canonical_key": "BRA-Campeonato Carioca", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "BRA"},
    ("espn", "bra.camp.gaucho"): {"canonical_key": "BRA-Campeonato Gaucho", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "BRA"},
    ("espn", "bra.camp.mineiro"): {"canonical_key": "BRA-Campeonato Mineiro", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "BRA"},
    ("espn", "bra.camp.paulista"): {"canonical_key": "BRA-Campeonato Paulista", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "BRA"},
    ("espn", "bra.copa_do_brazil"): {"canonical_key": "BRA-Copa do Brasil", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "BRA"},
    ("espn", "bra.1"): {"canonical_key": "BRA-Serie A", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "BRA"},
    ("espn", "bra.2"): {"canonical_key": "BRA-Serie B", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "BRA"},
    ("espn", "bra.supercopa_do_brazil"): {"canonical_key": "BRA-Supercopa do Brasil", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "BRA"},
    ("espn", "col.copa"): {"canonical_key": "COL-Copa Colombia", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "COL"},
    ("espn", "col.1"): {"canonical_key": "COL-Primera A", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "COL"},
    ("espn", "col.superliga"): {"canonical_key": "COL-Superliga", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "COL"},
    ("espn", "campeones.cup"): {"canonical_key": "CONCACAF-Campeones Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("espn", "concacaf.champions"): {"canonical_key": "CONCACAF-Champions Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("espn", "concacaf.leagues.cup"): {"canonical_key": "CONCACAF-Leagues Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("espn", "conmebol.libertadores"): {"canonical_key": "CONMEBOL-Copa Libertadores", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("espn", "conmebol.sudamericana"): {"canonical_key": "CONMEBOL-Copa Sudamericana", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("espn", "conmebol.recopa"): {"canonical_key": "CONMEBOL-Recopa Sudamericana", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("espn", "fifa.cwc"): {"canonical_key": "FIFA-Club World Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("espn", "fifa.intercontinental_cup"): {"canonical_key": "FIFA-Intercontinental Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("espn", "jpn.1"): {"canonical_key": "JPN-J1 League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "JPN"},
    ("espn", "ksa.kings.cup"): {"canonical_key": "KSA-Kings Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "KSA"},
    ("espn", "ksa.1"): {"canonical_key": "KSA-Saudi Pro League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "KSA"},
    ("espn", "mex.campeon"): {"canonical_key": "MEX-Campeon de Campeones", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "super_cup", "country_code": "MEX"},
    ("espn", "mex.1"): {"canonical_key": "MEX-Liga MX", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "MEX"},
    ("espn", "mex.2"): {"canonical_key": "MEX-Liga de Expansion MX", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "MEX"},
    ("espn", "uru.1"): {"canonical_key": "URU-Primera Division", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "URU"},
    ("espn", "usa.1"): {"canonical_key": "USA-MLS", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "USA"},
    ("espn", "usa.open"): {"canonical_key": "USA-US Open Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "USA"},
    ("espn", "usa.usl.1"): {"canonical_key": "USA-USL Championship", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "USA"},
    ("espn", "usa.usl.l1.cup"): {"canonical_key": "USA-USL Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "USA"},
    ("espn", "usa.usl.l1"): {"canonical_key": "USA-USL League One", "tier": 3, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "USA"},
    # Wave 2: fbref
    ("fbref", "21"): {"canonical_key": "ARG-Liga Profesional", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "ARG"},
    ("fbref", "24"): {"canonical_key": "BRA-Serie A", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "BRA"},
    ("fbref", "38"): {"canonical_key": "BRA-Serie B", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "BRA"},
    ("fbref", "41"): {"canonical_key": "COL-Primera A", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "COL"},
    ("fbref", "133"): {"canonical_key": "CONCACAF-Champions Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("fbref", "939"): {"canonical_key": "CONCACAF-Leagues Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("fbref", "14"): {"canonical_key": "CONMEBOL-Copa Libertadores", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("fbref", "205"): {"canonical_key": "CONMEBOL-Copa Sudamericana", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("fbref", "719"): {"canonical_key": "FIFA-Club World Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "international_club", "country_code": "INT"},
    ("fbref", "25"): {"canonical_key": "JPN-J1 League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "JPN"},
    ("fbref", "49"): {"canonical_key": "JPN-J2 League", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "JPN"},
    ("fbref", "70"): {"canonical_key": "KSA-Saudi Pro League", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "KSA"},
    ("fbref", "31"): {"canonical_key": "MEX-Liga MX", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "MEX"},
    ("fbref", "45"): {"canonical_key": "URU-Primera Division", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "URU"},
    ("fbref", "22"): {"canonical_key": "USA-MLS", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "USA"},
    ("fbref", "577"): {"canonical_key": "USA-US Open Cup", "tier": 1, "gender": "male", "age_group": "senior", "competition_type": "cup", "country_code": "USA"},
    ("fbref", "73"): {"canonical_key": "USA-USL Championship", "tier": 2, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "USA"},
    ("fbref", "137"): {"canonical_key": "USA-USL League One", "tier": 3, "gender": "male", "age_group": "senior", "competition_type": "league", "country_code": "USA"},
}

COMPETITION_SPONSOR_PREFIXES: tuple[str, ...] = (
    "trendyol ",
    "sky bet ",
    "ea sports ",
    "mcdonalds ",
    "mcdonald's ",
    "barclays ",
    "fussball ",
    "fußball ",
    "bkt ",
    "hypermotion ",
    "betclic ",
    "jupiler ",
    "eredivisie ",
    "stoiximan ",
    "mozzart bet ",
    "mozzart ",
    "william hill ",
    "betano ",
    "campobet ",
    "betinia ",
    "admiral ",
    "niké ",
    "nike ",
    "supersport ",
    "chance ",
    "fortuna ",
    "brack ",
    "credit suisse ",
    "clydesdale ",
    "scottish ",
    "roshn ",
    "meiji yasuda ",
    "torneo betano ",
    "liga betplay ",
    "betplay ",
    "liga bbva ",
    "bbva ",
)

TEAM_ALIAS_EXPANSIONS: dict[str, str] = {
    "man utd": "manchester united",
    "man united": "manchester united",
    "man city": "manchester city",
    "sheff utd": "sheffield united",
    "sheffield utd": "sheffield united",
    "sheff wed": "sheffield wednesday",
    "sheffield wed": "sheffield wednesday",
    "nottm forest": "nottingham forest",
    "nott forest": "nottingham forest",
    "nottingham": "nottingham forest",
    "wolves": "wolverhampton wanderers",
    "wolverhampton": "wolverhampton wanderers",
    "spurs": "tottenham hotspur",
    "tottenham": "tottenham hotspur",
    "psg": "paris saint germain",
    "paris sg": "paris saint germain",
    "st etienne": "saint etienne",
    "as st etienne": "saint etienne",
    "bvb": "borussia dortmund",
    "dortmund": "borussia dortmund",
    "gladbach": "borussia monchengladbach",
    "m gladbach": "borussia monchengladbach",
    "b monchengladbach": "borussia monchengladbach",
    "monchengladbach": "borussia monchengladbach",
    "inter": "internazionale",
    "inter milan": "internazionale",
    "west brom": "west bromwich albion",
    "west bromwich": "west bromwich albion",
    "qpr": "queens park rangers",
    "brighton": "brighton hove albion",
    "brighton and hove albion": "brighton hove albion",
    "west ham": "west ham united",
    "newcastle": "newcastle united",
    "leeds": "leeds united",
    "leicester": "leicester city",
    "norwich": "norwich city",
    "coventry": "coventry city",
    "bristol": "bristol city",
    "stoke": "stoke city",
    "swansea": "swansea city",
    "cardiff": "cardiff city",
    "hull": "hull city",
    "birmingham": "birmingham city",
    "derby": "derby county",
    "ipswich": "ipswich town",
    "luton": "luton town",
    "oxford": "oxford united",
    "plymouth": "plymouth argyle",
    "blackburn": "blackburn rovers",
    "preston": "preston north end",
    "charlton": "charlton athletic",
    "peterborough": "peterborough united",
    "ath bilbao": "athletic bilbao",
    "athletic bilbao": "athletic bilbao",
    "atletico madrid": "atletico madrid",
    "atl madrid": "atletico madrid",
    "rb leipzig": "rasenballsport leipzig",
    "rbl": "rasenballsport leipzig",
    "bayern munich": "bayern munchen",
    "bayern": "bayern munchen",
    "bayer leverkusen": "bayer 04 leverkusen",
    "leverkusen": "bayer 04 leverkusen",
    "frankfurt": "eintracht frankfurt",
    "eint frankfurt": "eintracht frankfurt",
    "ein frankfurt": "eintracht frankfurt",
    "stuttgart": "vfb stuttgart",
    "freiburg": "sc freiburg",
    "mainz": "mainz 05",
    "mainz 05": "mainz 05",
    "1 fsv mainz 05": "mainz 05",
    "koln": "koln",
    "1 fc koln": "koln",
    "fc koln": "koln",
    "cologne": "koln",
    "st pauli": "saint pauli",
    "union berlin": "1 union berlin",
    "olympique lyonnais": "lyon",
    "ol lyon": "lyon",
    "olympique marseille": "marseille",
    "om marseille": "marseille",
    "stade rennais": "rennes",
    "losc lille": "lille",
    "losc": "lille",
    "stade brestois": "brest",
    "stade brestois 29": "brest",
    "brest 29": "brest",
    "rc strasbourg": "strasbourg",
    "strasbourg alsace": "strasbourg",
    "rc lens": "lens",
    "ogc nice": "nice",
    "aj auxerre": "auxerre",
    "angers sco": "angers",
    "fc nantes": "nantes",
    "toulouse fc": "toulouse",
    "havre": "le havre",
    "le havre ac": "le havre",
    "afc ajax": "ajax",
    "ajax amsterdam": "ajax",
    "psv eindhoven": "psv",
    "feyenoord rotterdam": "feyenoord",
    "az alkmaar": "az",
    "sporting cp": "sporting lisbon",
    "sporting clube de portugal": "sporting lisbon",
    "sl benfica": "benfica",
    "fc porto": "porto",
    "sc braga": "braga",
    "vitoria guimaraes": "vitoria de guimaraes",
    "vitoria sc": "vitoria de guimaraes",
    "betis": "real betis",
    "sociedad": "real sociedad",
    "celta vigo": "celta de vigo",
    "celta": "celta de vigo",
    "rayo": "rayo vallecano",
    "alaves": "deportivo alaves",
    "espanyol": "rcd espanyol",
    "milan": "ac milan",
    "juve": "juventus",
    "napoli": "ssc napoli",
    "roma": "as roma",
    "lazio": "ss lazio",
    "atalanta": "atalanta bc",
    "verona": "hellas verona",
    "bournemouth": "afc bournemouth",
    "afc bournemouth": "afc bournemouth",
    "crystal palace": "crystal palace",
    "aston villa": "aston villa",
    "nottingham forest": "nottingham forest",
    "brentford": "brentford",
    "fulham": "fulham",
    "everton": "everton",
    "southampton": "southampton",
    "burnley": "burnley",
    "sunderland": "sunderland",
    "middlesbrough": "middlesbrough",
    "millwall": "millwall",
    "watford": "watford",
    "portsmouth": "portsmouth",
    # Russia (RPL, First League, Russian Cup, Super Cup, ClubElo)
    "zenit": "zenit saint petersburg",
    "samara": "krylya sovetov samara",
    "krylia sovetov": "krylya sovetov samara",
    "kryliya sovetov": "krylya sovetov samara",
    "krylya sovetov": "krylya sovetov samara",
    "nizhny novgorod": "pari nizhny novgorod",
    "nizhniy novgorod": "pari nizhny novgorod",
    "pari nn": "pari nizhny novgorod",
    "pari nizhniy novgorod": "pari nizhny novgorod",
    "akhmat": "akhmat grozny",
    "terek": "akhmat grozny",
    "terek grozny": "akhmat grozny",
    "gazovik orenburg": "orenburg",
    "akron": "akron tolyatti",
    "akron togliatti": "akron tolyatti",
    "pfc sochi": "sochi",
    "pfc cska moscow": "cska moscow",
    "cska moskva": "cska moscow",
    "spartak moskva": "spartak moscow",
    "lok moskva": "lokomotiv moscow",
    "lokomotiv moskva": "lokomotiv moscow",
    "dinamo moscow": "dynamo moscow",
    "dynamo moskva": "dynamo moscow",
    "dinamo moskva": "dynamo moscow",
    "dinamo makhachkala": "dynamo makhachkala",
    "makhachkala": "dynamo makhachkala",
    "torpedo moskva": "torpedo moscow",
    "rodina": "rodina moscow",
    "rodina moskva": "rodina moscow",
    "veles moskva": "veles moscow",
    "2drots moskau": "2drots moscow",
    "pfc kuban krasnodar": "kuban krasnodar",
    "baltika": "baltika kaliningrad",
    "fakel": "fakel voronezh",
    "ural": "ural yekaterinburg",
    "ural ekaterinburg": "ural yekaterinburg",
    "sverdlovsk": "ural yekaterinburg",
    "tula": "arsenal tula",
    "noworossisk": "chernomorets novorossiysk",
    "novorossiysk": "chernomorets novorossiysk",
    "tekstilshchik": "tekstilshchik ivanovo",
    "ivanovo": "tekstilshchik ivanovo",
    "shinnik jaroslawl": "shinnik yaroslavl",
    "volga uljanovsk": "volga ulyanovsk",
    "enisey krasnoyarsk": "yenisey krasnoyarsk",
    "yenisey": "yenisey krasnoyarsk",
    "alanya": "alania vladikavkaz",
    "kamaz": "kamaz naberezhnye chelny",
    "neftekhimik": "neftekhimik nizhnekamsk",
    "chayka": "chayka peschanokopskoye",
    # Wave 1 Europe (BEL, TUR, SCO, AUT, SUI, GRE, DEN, NOR, SWE, POL, CZE, CRO, SRB)
    "club brugge": "club brugge",
    "club brugge kv": "club brugge",
    "royal antwerp": "antwerp",
    "antwerp fc": "antwerp",
    "union sg": "union saint gilloise",
    "royale union saint gilloise": "union saint gilloise",
    "rusg": "union saint gilloise",
    "rsc anderlecht": "anderlecht",
    "krc genk": "genk",
    "kaa gent": "gent",
    "standard liege": "standard liege",
    "st truiden": "sint truidense",
    "sint truiden": "sint truidense",
    "stvv": "sint truidense",
    "oh leuven": "oud heverlee leuven",
    "ohl": "oud heverlee leuven",
    "kv mechelen": "mechelen",
    "kv kortrijk": "kortrijk",
    "kvc westerlo": "westerlo",
    "cercle brugge": "cercle brugge",
    "sporting charleroi": "charleroi",
    "istanbul basaksehir": "basaksehir",
    "basaksehir fk": "basaksehir",
    "galatasaray sk": "galatasaray",
    "fenerbahce sk": "fenerbahce",
    "besiktas jk": "besiktas",
    "trabzonspor": "trabzonspor",
    "adana demirspor": "adana demirspor",
    "karagumruk": "fatih karagumruk",
    "rangers fc": "rangers",
    "glasgow rangers": "rangers",
    "celtic fc": "celtic",
    "hearts": "heart of midlothian",
    "heart of midlothian": "heart of midlothian",
    "hibs": "hibernian",
    "st mirren": "saint mirren",
    "st johnstone": "saint johnstone",
    "aberdeen fc": "aberdeen",
    "dundee utd": "dundee united",
    "rb salzburg": "salzburg",
    "red bull salzburg": "salzburg",
    "fc salzburg": "salzburg",
    "sk sturm graz": "sturm graz",
    "sk rapid": "rapid wien",
    "rapid vienna": "rapid wien",
    "fk austria wien": "austria wien",
    "austria vienna": "austria wien",
    "lask linz": "lask",
    "tsv hartberg": "hartberg",
    "wolfsberger ac": "wolfsberger",
    "wac": "wolfsberger",
    "bsc young boys": "young boys",
    "yb bern": "young boys",
    "fc basel 1893": "basel",
    "fc zurich": "zurich",
    "servette fc": "servette",
    "fc lugano": "lugano",
    "fc st gallen": "saint gallen",
    "st gallen": "saint gallen",
    "fc luzern": "luzern",
    "grasshoppers": "grasshopper zurich",
    "grasshopper club zurich": "grasshopper zurich",
    "olympiakos": "olympiacos",
    "olympiacos piraeus": "olympiacos",
    "olympiacos fc": "olympiacos",
    "paok thessaloniki": "paok",
    "paok fc": "paok",
    "aek athens": "aek athens",
    "aek": "aek athens",
    "panathinaikos fc": "panathinaikos",
    "aris thessaloniki": "aris",
    "fc copenhagen": "kobenhavn",
    "fc kobenhavn": "kobenhavn",
    "fck": "kobenhavn",
    "fc midtjylland": "midtjylland",
    "brondby if": "brondby",
    "agf aarhus": "agf",
    "fc nordsjaelland": "nordsjaelland",
    "odense bk": "odense",
    "ob": "odense",
    "aab": "aalborg",
    "bodo glimt": "bodo glimt",
    "fk bodo glimt": "bodo glimt",
    "molde fk": "molde",
    "rosenborg bk": "rosenborg",
    "sk brann": "brann",
    "viking fk": "viking",
    "valerenga": "valerenga",
    "malmo ff": "malmo",
    "djurgardens if": "djurgarden",
    "djurgardens": "djurgarden",
    "hammarby if": "hammarby",
    "ifk goteborg": "goteborg",
    "if elfsborg": "elfsborg",
    "bk hacken": "hacken",
    "aik stockholm": "aik",
    "legia warszawa": "legia warsaw",
    "legia warsaw": "legia warsaw",
    "lech poznan": "lech poznan",
    "rakow czestochowa": "rakow czestochowa",
    "pogon szczecin": "pogon szczecin",
    "jagiellonia bialystok": "jagiellonia",
    "slask wroclaw": "slask wroclaw",
    "gornik zabrze": "gornik zabrze",
    "wisla krakow": "wisla krakow",
    "slavia praha": "slavia prague",
    "sk slavia praha": "slavia prague",
    "sparta praha": "sparta prague",
    "ac sparta praha": "sparta prague",
    "viktoria plzen": "viktoria plzen",
    "fc viktoria plzen": "viktoria plzen",
    "banik ostrava": "banik ostrava",
    "gnk dinamo zagreb": "dinamo zagreb",
    "hnk hajduk split": "hajduk split",
    "hnk rijeka": "rijeka",
    "nk osijek": "osijek",
    "red star belgrade": "crvena zvezda",
    "fk crvena zvezda": "crvena zvezda",
    "crvena zvezda": "crvena zvezda",
    "fk partizan": "partizan",
    "partizan belgrade": "partizan",
    "fk tsc backa topola": "tsc backa topola",
    "fk vojvodina": "vojvodina",
    # Wave 2 Americas & Major World Leagues (BRA, ARG, COL, URU, MEX, USA, KSA, JPN)
    # Brazil
    "athletico pr": "athletico paranaense",
    "atletico paranaense": "athletico paranaense",
    "athletico paranaense": "athletico paranaense",
    "atletico mg": "atletico mineiro",
    "atletico mineiro": "atletico mineiro",
    "rb bragantino": "red bull bragantino",
    "bragantino": "red bull bragantino",
    "vasco": "vasco da gama",
    "cr vasco da gama": "vasco da gama",
    "fluminense fc": "fluminense",
    "cr flamengo": "flamengo",
    "se palmeiras": "palmeiras",
    "sao paulo fc": "sao paulo",
    "sc corinthians paulista": "corinthians",
    "corinthians sp": "corinthians",
    "gremio fbpa": "gremio",
    "sc internacional": "internacional",
    "botafogo fr": "botafogo",
    "santos fc": "santos",
    "ec bahia": "bahia",
    "fortaleza ec": "fortaleza",
    "ceara sc": "ceara",
    "cruzeiro ec": "cruzeiro",
    "ec vitoria": "vitoria",
    "coritiba fbc": "coritiba",
    "goias ec": "goias",
    "sport recife": "sport recife",
    "sport club do recife": "sport recife",
    "cuiaba ec": "cuiaba",
    "ec juventude": "juventude",
    "america mg": "america mineiro",
    "america mineiro": "america mineiro",
    "chapecoense": "chapecoense",
    "associacao chapecoense": "chapecoense",
    "avai fc": "avai",
    "ponte preta": "ponte preta",
    "guarani fc": "guarani",
    "criciuma ec": "criciuma",
    "atletico go": "atletico goianiense",
    "atletico goianiense": "atletico goianiense",
    # Argentina
    "boca jrs": "boca juniors",
    "ca boca juniors": "boca juniors",
    "river plate": "river plate",
    "ca river plate": "river plate",
    "argentinos jrs": "argentinos juniors",
    "aa argentinos juniors": "argentinos juniors",
    "newells": "newells old boys",
    "newells old boys": "newells old boys",
    "newell s old boys": "newells old boys",
    "estudiantes lp": "estudiantes de la plata",
    "estudiantes la plata": "estudiantes de la plata",
    "estudiantes de la plata": "estudiantes de la plata",
    "gimnasia lp": "gimnasia y esgrima la plata",
    "gimnasia la plata": "gimnasia y esgrima la plata",
    "gimnasia y esgrima la plata": "gimnasia y esgrima la plata",
    "velez": "velez sarsfield",
    "ca velez sarsfield": "velez sarsfield",
    "san lorenzo": "san lorenzo de almagro",
    "ca san lorenzo de almagro": "san lorenzo de almagro",
    "rosario central": "rosario central",
    "talleres cordoba": "talleres de cordoba",
    "talleres de cordoba": "talleres de cordoba",
    "defensa y justicia": "defensa y justicia",
    "atletico tucuman": "atletico tucuman",
    "belgrano cordoba": "belgrano",
    "banfield": "banfield",
    "ca lanus": "lanus",
    "ca huracan": "huracan",
    "ca independientes": "independiente avellaneda",
    "independiente avellaneda": "independiente avellaneda",
    "racing avellaneda": "racing club avellaneda",
    "racing club": "racing club avellaneda",
    "racing club de avellaneda": "racing club avellaneda",
    "union santa fe": "union de santa fe",
    "union de santa fe": "union de santa fe",
    "central cordoba sde": "central cordoba santiago del estero",
    "central cordoba santiago del estero": "central cordoba santiago del estero",
    "platense": "platense",
    "godoy cruz": "godoy cruz",
    "instituto cordoba": "instituto",
    "barracas central": "barracas central",
    "deportivo riestra": "deportivo riestra",
    "independiente rivadavia": "independiente rivadavia",
    "sarmiento junin": "sarmiento",
    # Colombia
    "atletico junior": "junior barranquilla",
    "junior barranquilla": "junior barranquilla",
    "junior": "junior barranquilla",
    "ind medellin": "independiente medellin",
    "indep medellin": "independiente medellin",
    "dim": "independiente medellin",
    "deportivo cali": "deportivo cali",
    "dep cali": "deportivo cali",
    "atletico nacional": "atletico nacional medellin",
    "atletico nacional medellin": "atletico nacional medellin",
    "atl nacional": "atletico nacional medellin",
    "america de cali": "america de cali",
    "america cali": "america de cali",
    "santa fe": "independiente santa fe",
    "independiente santa fe": "independiente santa fe",
    "millonarios fc": "millonarios",
    "deportes tolima": "deportes tolima",
    "once caldas": "once caldas",
    "deportivo pereira": "deportivo pereira",
    "deportivo pasto": "deportivo pasto",
    "la equidad": "la equidad",
    "aguilas doradas": "aguilas doradas",
    "rionegro aguilas": "aguilas doradas",
    # Uruguay
    "penarol": "penarol",
    "ca penarol": "penarol",
    "nacional montevideo": "nacional de montevideo",
    "club nacional de football": "nacional de montevideo",
    "defensor": "defensor sporting",
    "defensor sporting": "defensor sporting",
    "liverpool montevideo": "liverpool montevideo",
    "liverpool uru": "liverpool montevideo",
    "danubio fc": "danubio",
    "montevideo wanderers": "wanderers montevideo",
    "river plate montevideo": "river plate montevideo",
    "cerro largo": "cerro largo",
    "boston river": "boston river",
    "racing montevideo": "racing club de montevideo",
    # Mexico
    "tigres uanl": "tigres uanl",
    "tigres": "tigres uanl",
    "chivas": "guadalajara",
    "chivas guadalajara": "guadalajara",
    "cd guadalajara": "guadalajara",
    "rayados": "monterrey",
    "cf monterrey": "monterrey",
    "club america": "club america mexico",
    "cf america": "club america mexico",
    "america mexico": "club america mexico",
    "cruz azul": "cruz azul",
    "pumas unam": "pumas unam",
    "pumas": "pumas unam",
    "unam pumas": "pumas unam",
    "unam": "pumas unam",
    "deportivo toluca": "toluca",
    "cf pachuca": "pachuca",
    "club leon": "leon",
    "club tijuana": "tijuana",
    "xolos": "tijuana",
    "santos laguna": "santos laguna",
    "atletico san luis": "atletico de san luis",
    "atletico de san luis": "atletico de san luis",
    "fc juarez": "juarez",
    "queretaro fc": "queretaro",
    "mazatlan fc": "mazatlan",
    "puebla fc": "puebla",
    "necaxa": "necaxa",
    "atlas guadalajara": "atlas",
    "atlas fc": "atlas",
    # USA (MLS)
    "ny red bulls": "new york red bulls",
    "red bull new york": "new york red bulls",
    "nycfc": "new york city",
    "new york city fc": "new york city",
    "la galaxy": "los angeles galaxy",
    "los angeles galaxy": "los angeles galaxy",
    "lafc": "los angeles fc",
    "los angeles": "los angeles fc",
    "st louis city": "saint louis city",
    "st louis city sc": "saint louis city",
    "saint louis city": "saint louis city",
    "inter miami": "inter miami cf",
    "inter miami cf": "inter miami cf",
    "atlanta utd": "atlanta united",
    "columbus": "columbus crew",
    "seattle": "seattle sounders",
    "portland": "portland timbers",
    "vancouver": "vancouver whitecaps",
    "philadelphia": "philadelphia union",
    "dc utd": "dc united",
    "d c united": "dc united",
    "fc dallas": "dallas",
    "houston": "houston dynamo",
    "sporting kc": "sporting kansas city",
    "minnesota utd": "minnesota united",
    "san jose": "san jose earthquakes",
    "real salt lake": "real salt lake",
    "colorado": "colorado rapids",
    "new england": "new england revolution",
    "orlando": "orlando city",
    "cf montreal": "montreal",
    "toronto": "toronto fc",
    "nashville": "nashville sc",
    "charlotte": "charlotte fc",
    "austin": "austin fc",
    "fc cincinnati": "cincinnati",
    "san diego": "san diego fc",
    # Saudi Arabia & AFC
    "al hilal": "al hilal riyadh",
    "al hilal sfc": "al hilal riyadh",
    "al nassr": "al nassr riyadh",
    "al nassr fc": "al nassr riyadh",
    "al ittihad": "al ittihad jeddah",
    "al ahli saudi": "al ahli jeddah",
    "al qadsiah": "al qadisiyah",
    "al qadisiyah": "al qadisiyah",
    "al qadisiya": "al qadisiyah",
    "al shabab riyadh": "al shabab riyadh",
    "al ettifaq": "al ettifaq",
    "al taawoun": "al taawoun",
    "al fayha": "al fayha",
    "al fateh": "al fateh",
    "al khaleej": "al khaleej",
    "al raed": "al raed",
    "al riyadh": "al riyadh",
    "al okhdood": "al okhdood",
    "al orobah": "al orobah",
    "al kholood": "al kholood",
    "al wahda ii": "al wahda",
    "al wahda fc ii": "al wahda",
    "damac fc": "damac",
    # Japan (J1/J2/J3)
    "yokohama f marinos": "yokohama f marinos",
    "yokohama marinos": "yokohama f marinos",
    "yokohama fm": "yokohama f marinos",
    "kawasaki": "kawasaki frontale",
    "kashima": "kashima antlers",
    "urawa reds": "urawa red diamonds",
    "urawa red diamonds": "urawa red diamonds",
    "nagoya": "nagoya grampus",
    "nagoya grampus": "nagoya grampus",
    "cerezo osaka": "cerezo osaka",
    "gamba osaka": "gamba osaka",
    "vissel kobe": "vissel kobe",
    "sanfrecce": "sanfrecce hiroshima",
    "sanfrecce hiroshima": "sanfrecce hiroshima",
    "tokyo verdy": "tokyo verdy",
    "fc tokyo": "tokyo",
    "machida zelvia": "machida zelvia",
    "fc machida zelvia": "machida zelvia",
    "shonan bellmare": "shonan bellmare",
    "kyoto sanga": "kyoto sanga",
    "avispa fukuoka": "avispa fukuoka",
    "albirex niigata": "albirex niigata",
    "kashiwa reysol": "kashiwa reysol",
    "shimizu s pulse": "shimizu s pulse",
    "shimizu": "shimizu s pulse",
    "jubilo iwata": "jubilo iwata",
    "sagan tosu": "sagan tosu",
    "hokkaido consadole sapporo": "consadole sapporo",
    "consadole sapporo": "consadole sapporo",
    "fagiano okayama": "fagiano okayama",
    "yokohama fc": "yokohama fc",
}

_SQUAD_MARKER_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"\(\s*(?:w|women|f|femenino|femminile|frauen)\s*\)", re.IGNORECASE),
    re.compile(r"\b(?:women|woman|ladies|femminile|femenina|femenino|femenil|feminines|féminines|frauen|dames)\b", re.IGNORECASE),
    re.compile(r"\b(?:u-?23|u-?21|u-?20|u-?19|u-?18|u-?17|under[- ]?23|under[- ]?21|under[- ]?19|under[- ]?17)\b", re.IGNORECASE),
    re.compile(r"\b(?:reserves?|reserve|b-team|youth|academy|juvenil|primavera|castilla|atl[eè]tic)\b", re.IGNORECASE),
    re.compile(r"^jong\s+", re.IGNORECASE),
    re.compile(r"\s+(?:ii|b|w|u23|u21|u19|u17)$", re.IGNORECASE),
)

_RESERVE_NAME_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"^jong\s+", re.IGNORECASE),
    re.compile(r"\b(?:reserves?|b-team|castilla|atl[eè]tic|next pro)\b", re.IGNORECASE),
    re.compile(r"\s+(?:ii|b)$", re.IGNORECASE),
)

_AGE_ORDER_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("u23", re.compile(r"\b(?:u-?23|under[- ]?23)\b", re.IGNORECASE)),
    ("u21", re.compile(r"\b(?:u-?21|under[- ]?21|pl2|premier league 2)\b", re.IGNORECASE)),
    ("u20", re.compile(r"\b(?:u-?20|under[- ]?20)\b", re.IGNORECASE)),
    ("u19", re.compile(r"\b(?:u-?19|under[- ]?19|primavera)\b", re.IGNORECASE)),
    ("u18", re.compile(r"\b(?:u-?18|under[- ]?18)\b", re.IGNORECASE)),
    ("u17", re.compile(r"\b(?:u-?17|under[- ]?17)\b", re.IGNORECASE)),
    ("reserve", re.compile(r"\b(?:reserves?|b-team|next pro)\b", re.IGNORECASE)),
    ("youth", re.compile(r"\b(?:youth|academy|juvenil|junior)\b", re.IGNORECASE)),
)

_WOMEN_WORD_RE = re.compile(
    r"\b(?:women|woman|wsl|frauen|feminin|féminin|feminine|femenina|femenil|femminile|liga f|nwsl|damallsvenskan|ladies|female)\b|\(\s*w\s*\)|\.w\.",
    re.IGNORECASE,
)

_PHASE_ORDER: dict[str, int] = {
    "full": 0,
    "apertura": 1,
    "inicial": 1,
    "spring": 1,
    "verano": 1,
    "stage 1": 1,
    "clausura": 2,
    "final": 2,
    "fall": 2,
    "autumn": 2,
    "invierno": 2,
    "stage 2": 2,
    "championship group": 2,
    "relegation group": 2,
    "group stage": 1,
    "knockout": 2,
    "playoffs": 3,
}


# ---------------------------------------------------------------------------
# Composite SourceRefKey builders (matching configs/identity/source_key_inventory.yaml)
# ---------------------------------------------------------------------------


def competition_ref_key(source_system: str, source_comp_id: str) -> SourceRefKey:
    src = source_system.strip().lower()
    cid = str(source_comp_id).strip()
    if src == "sofascore":
        return SourceRefKey("sofascore", "tournament_id", "global", cid)
    if src == "fotmob":
        return SourceRefKey("fotmob", "competition_id", "global", cid)
    if src == "whoscored":
        return SourceRefKey("whoscored", "competition_id", "global", cid)
    if src == "espn":
        return SourceRefKey("espn", "competition_slug", "global", cid)
    if src == "fbref":
        return SourceRefKey("fbref", "competition_id", "global", cid)
    if src == "transfermarkt":
        return SourceRefKey("transfermarkt", "competition_id", "global", cid)
    raise ValueError(f"Unsupported competition source_system: {source_system!r}")


def season_ref_key(
    source_system: str,
    source_comp_id: str,
    source_season_id: str,
) -> SourceRefKey:
    src = source_system.strip().lower()
    cid = str(source_comp_id).strip()
    sid = str(source_season_id).strip()
    if src == "sofascore":
        return SourceRefKey("sofascore", "season_id", cid, sid)
    if src == "fotmob":
        return SourceRefKey("fotmob", "season_key", cid, sid)
    if src == "whoscored":
        return SourceRefKey("whoscored", "season_id", cid, sid)
    if src == "espn":
        return SourceRefKey("espn", "season_slug", cid, sid)
    if src == "fbref":
        return SourceRefKey("fbref", "season_id", cid, sid)
    if src == "transfermarkt":
        return SourceRefKey("transfermarkt", "edition_id", cid, sid)
    raise ValueError(f"Unsupported season source_system: {source_system!r}")


def team_ref_key(source_system: str, source_team_id: str) -> SourceRefKey:
    src = source_system.strip().lower()
    tid = str(source_team_id).strip()
    if src == "transfermarkt":
        return SourceRefKey("transfermarkt", "club_id", "global", tid)
    if src in MATCH_SOURCES:
        return SourceRefKey(src, "team_id", "global", tid)
    raise ValueError(f"Unsupported team source_system: {source_system!r}")


def parent_club_ref_key(source_system: str, source_club_id: str) -> SourceRefKey:
    """Distinct source_scope='parent_club' prevents collision with team_ref_key."""
    src = source_system.strip().lower()
    cid = str(source_club_id).strip()
    id_type = "club_id" if src == "transfermarkt" else "team_id"
    return SourceRefKey(src, id_type, "parent_club", cid)


def match_ref_key(
    source_system: str,
    source_match_id: str,
    *,
    competition_slug: str | None = None,
    season_year: int | str | None = None,
) -> SourceRefKey:
    src = source_system.strip().lower()
    mid = str(source_match_id).strip()
    if src == "sofascore":
        return SourceRefKey("sofascore", "match_id", "global", mid)
    if src == "fotmob":
        return SourceRefKey("fotmob", "match_id", "global", mid)
    if src == "whoscored":
        return SourceRefKey("whoscored", "game_id", "global", mid)
    if src == "espn":
        if not competition_slug or season_year is None:
            raise ValueError("ESPN match_ref_key requires competition_slug and season_year")
        return SourceRefKey("espn", "event_id", f"{competition_slug}:{season_year}", mid)
    if src == "fbref":
        return SourceRefKey("fbref", "match_id", "global", mid)
    raise ValueError(f"Unsupported match source_system: {source_system!r}")


# ---------------------------------------------------------------------------
# Dataclasses
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class CompetitionInput:
    source_system: str
    source_competition_id: str
    competition_name: str
    country_raw: str | None = None
    gender_raw: str | None = None
    age_group_raw: str | None = None
    competition_type_raw: str | None = None
    tier_raw: int | None = None
    canonical_competition_id_hint: str | None = None
    is_youth_by_name: bool = False


@dataclass(frozen=True)
class SeasonInput:
    source_system: str
    source_competition_id: str
    source_season_id: str
    raw_season: str
    parent_season_key: str | None = None
    season_part: str | None = None
    season_format_hint: str | None = None
    season_year: int | None = None
    start_date: date | str | None = None
    end_date: date | str | None = None
    is_duplicate_edition: bool = False
    duplicate_of: str | None = None


@dataclass(frozen=True)
class TeamInput:
    source_system: str
    source_team_id: str
    team_name: str
    country_raw: str | None = None
    gender_raw: str | None = None
    team_type_raw: str | None = None
    is_national_team: bool = False
    parent_team_id: str | None = None
    parent_team_name: str | None = None
    competition_ids: tuple[str, ...] = ()
    season_refs: tuple[tuple[str, str], ...] = ()  # (source_comp_id, source_season_id)


@dataclass(frozen=True)
class MatchInput:
    source_system: str
    source_match_id: str
    source_competition_id: str
    source_season_id: str
    home_team_id: str
    home_team_name: str
    away_team_id: str
    away_team_name: str
    match_date_utc: date | str
    kickoff_utc: datetime | str | None = None
    home_score_regular: int | None = None
    away_score_regular: int | None = None
    home_score_extra_time: int | None = None
    away_score_extra_time: int | None = None
    home_score_penalties: int | None = None
    away_score_penalties: int | None = None
    raw_status: str | None = None
    raw_status_detail: str | None = None
    score_raw: str | None = None
    is_postponed_flag: bool = False
    is_completed_flag: bool | None = None
    is_neutral_venue: bool = False
    is_duplicate_edition: bool = False
    duplicate_of: str | None = None
    season_year: int | None = None
    season_slug: str | None = None
    parent_season_key: str | None = None
    gender_raw: str | None = None
    age_group_raw: str | None = None
    competition_type_raw: str | None = None
    competition_name: str | None = None
    tier_raw: int | None = None
    venue_name: str | None = None


@dataclass(frozen=True)
class MatchParticipation:
    """Source-agnostic match signature input for iterative team confirmation (reused by P3 ClubElo)."""

    team_ref: str
    source_system: str
    match_ref: str
    match_date_utc: date
    side: str  # home | away
    opponent_ref: str
    goals_for: int | None
    goals_against: int | None
    is_neutral_venue: bool
    competition_entity_id: str | None
    match_status: str
    gender: str
    age_group: str
    team_kind: str
    alt_goals_for: int | None = None
    alt_goals_against: int | None = None


@dataclass(frozen=True)
class ResolvedCompetitionContext:
    canonical_key_hint: str | None
    country_code: str | None
    gender: str
    age_group: str
    competition_type: str
    tier: int | None
    is_aggregate: bool
    stratum: str
    edge_case_tags: tuple[str, ...]
    norm_name: str


@dataclass(frozen=True)
class TeamProfile:
    team_kind: str  # first | reserve | u23 | u21 | u19 | u17 | youth | women | national
    gender: str  # male | female | unknown
    age_group: str  # senior | u23 | u21 | u20 | u19 | u18 | u17 | youth | reserve | unknown
    is_friendly_only: bool
    conflict_reason: str | None


@dataclass
class ReepBridgeIndex:
    """Verified Reep v1 lookup indexed by (provider, entity_type, external_id) -> reep_id."""

    release_id: str | None = None
    competitions: dict[tuple[str, str], str] = field(default_factory=dict)
    teams: dict[tuple[str, str], str] = field(default_factory=dict)
    matches: dict[tuple[str, str], str] = field(default_factory=dict)

    def get_competition(self, source_system: str, source_comp_id: str) -> str | None:
        return self.competitions.get((source_system, str(source_comp_id)))

    def get_team(self, source_system: str, source_team_id: str) -> str | None:
        return self.teams.get((source_system, str(source_team_id)))

    def get_match(self, source_system: str, source_match_id: str) -> str | None:
        return self.matches.get((source_system, str(source_match_id)))


@dataclass
class BackboneRunResult:
    run_id: str
    use_reep_evidence: bool
    iterations_to_converge: int
    competition_clusters: int
    season_clusters: int
    phase_rows: int
    club_clusters: int
    team_clusters: int
    match_clusters: int
    confirmed_team_pairs: int
    review_items_created: int
    review_items_total: int
    store_stats: dict[str, int]
    invariants: dict[str, Any]
    replay_zero_diff: bool | None = None
    wall_seconds: float = 0.0
    comp_entity_by_ref: dict[SourceRefKey, str] = field(default_factory=dict)
    season_entity_by_ref: dict[SourceRefKey, str] = field(default_factory=dict)
    phase_entity_by_ref: dict[SourceRefKey, str] = field(default_factory=dict)
    team_entity_by_ref: dict[SourceRefKey, str] = field(default_factory=dict)
    club_entity_by_team_eid: dict[str, str | None] = field(default_factory=dict)
    match_entity_by_ref: dict[SourceRefKey, str] = field(default_factory=dict)


# ---------------------------------------------------------------------------
# Pure normalizers
# ---------------------------------------------------------------------------


def parse_iso_date(val: date | datetime | str | None) -> date | None:
    if val is None:
        return None
    if isinstance(val, datetime):
        return val.date()
    if isinstance(val, date):
        return val
    s = str(val).strip()
    if len(s) >= 10:
        try:
            return date.fromisoformat(s[:10])
        except ValueError:
            return None
    return None


def parse_iso_datetime(val: datetime | str | None) -> datetime | None:
    if val is None:
        return None
    if isinstance(val, datetime):
        return val.replace(tzinfo=None) if val.tzinfo is not None else val
    s = str(val).strip()
    if not s:
        return None
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        return dt.replace(tzinfo=None) if dt.tzinfo is not None else dt
    except ValueError:
        return None


def normalize_country_code(raw: str | None) -> str | None:
    if raw is None:
        return None
    s = str(raw).strip()
    if not s:
        return None
    up = s.upper()
    if up in ("INT", "WORLD", "INTERNATIONAL", "EUROPE", "UEFA", "FIFA", "AFRICA", "ASIA", "CONMEBOL", "CONCACAF", "OFC", "SOUTH AMERICA", "NORTH AMERICA", "AMERICAS", "NORTH-AMERICA", "SOUTH-AMERICA", "CENTRAL AMERICA"):
        return "INT"
    hit = normalize_country(s)
    if hit is not None:
        return str(hit["fifa_code"])
    return None


def normalize_competition_name(name: str | None) -> str:
    if not name:
        return ""
    s = str(name).strip()
    # Strip trailing display markers like "(M)" or "(Men)"
    s = re.sub(r"\(\s*(?:m|men)\s*\)$", "", s, flags=re.IGNORECASE).strip()
    norm = normalize_name(s, kind="club")
    for prefix in COMPETITION_SPONSOR_PREFIXES:
        p = prefix.strip()
        if norm.startswith(p + " ") and len(norm) > len(p) + 2:
            norm = norm[len(p) + 1 :].strip()
    if norm == "efl championship":
        norm = "championship"
    elif norm == "efl league one":
        norm = "league one"
    elif norm == "efl league two":
        norm = "league two"
    elif norm == "spanish segunda division":
        norm = "segunda division"
    elif norm == "laliga 2":
        norm = "laliga2"
    elif norm == "la liga":
        norm = "laliga"
    elif norm == "primeira liga" or norm == "liga portugal":
        norm = "liga portugal"
    return norm


def infer_competition_context(comp: CompetitionInput) -> ResolvedCompetitionContext:
    """Derive canonical isolation context (country, gender, age_group, type, tier, stratum)."""
    tiers_cfg = load_competition_tiers()
    overrides = tiers_cfg.get("competition_tier_overrides") or {}
    known = KNOWN_COMPETITION_MAP.get((comp.source_system.lower(), str(comp.source_competition_id)))

    name_clean = str(comp.competition_name or "").strip()
    # Guard against malformed TM percentages like "41.7 %"
    if re.match(r"^\d+(?:\.\d+)?\s*%$", name_clean):
        name_clean = ""
    name_l = name_clean.lower()

    canonical_hint: str | None = (
        (known or {}).get("canonical_key")
        or (comp.canonical_competition_id_hint or "").strip()
        or None
    )
    if canonical_hint == "":
        canonical_hint = None

    override = overrides.get(canonical_hint) if canonical_hint else None
    is_aggregate = bool((known or {}).get("is_aggregate", False)) or str(comp.source_competition_id) == "Big5"

    # Gender: explicit override/metadata first, name pattern fallback only
    gender_raw = (comp.gender_raw or "").strip().lower()
    if known and known.get("gender"):
        gender = str(known["gender"])
    elif override and override.get("gender"):
        gender = str(override["gender"])
    elif gender_raw in ("female", "women", "woman", "f", "w"):
        gender = "female"
    elif gender_raw in ("male", "men", "man", "m"):
        gender = "male"
    elif _WOMEN_WORD_RE.search(name_l) or _WOMEN_WORD_RE.search(str(comp.source_competition_id).lower()):
        gender = "female"
    else:
        gender = "male"

    # Competition type
    ctype_raw = (comp.competition_type_raw or "").strip().lower()
    if known and known.get("competition_type"):
        comp_type = str(known["competition_type"])
    elif override and override.get("competition_type"):
        comp_type = str(override["competition_type"])
    elif ctype_raw in ("continental_club", "international_club"):
        comp_type = "international_club"
    elif ctype_raw in ("national_team_tournament", "national_team"):
        comp_type = "national_team"
    elif ctype_raw in ("domestic_cup", "cup", "super_cup"):
        comp_type = "cup"
    elif ctype_raw in ("friendly", "club_friendly", "international_friendly"):
        comp_type = "friendly"
    elif ctype_raw in ("domestic_league", "league"):
        comp_type = "league"
    elif "friendly" in name_l or "friendlies" in name_l:
        comp_type = "friendly"
    elif "champions league" in name_l or "europa league" in name_l or "conference league" in name_l or "libertadores" in name_l or "sudamericana" in name_l:
        comp_type = "international_club"
    elif "world cup" in name_l or "euro u21" in name_l or "asian cup" in name_l or "gold cup" in name_l or "nations league" in name_l or "olympics" in name_l:
        comp_type = "national_team"
    elif "cup" in name_l or "pokal" in name_l or "copa" in name_l or "coppa" in name_l or "coupe" in name_l or "trophy" in name_l:
        comp_type = "cup"
    else:
        comp_type = "league"

    # Age group
    age_raw = (comp.age_group_raw or "").strip().lower()
    if known and known.get("age_group"):
        age_group = str(known["age_group"])
    elif override and override.get("age_group"):
        age_group = str(override["age_group"])
    elif age_raw in ("u23", "u21", "u20", "u19", "u18", "u17", "youth", "reserve"):
        age_group = age_raw
    elif age_raw == "uxx":
        age_group = "reserve" if "reserve" in (comp.competition_type_raw or "").lower() else "youth"
        for ag, pat in _AGE_ORDER_PATTERNS:
            if pat.search(name_l):
                age_group = ag
                break
    elif comp_type == "friendly" and "club" in name_l:
        age_group = "unknown"
    else:
        age_group = "senior"
        if comp.is_youth_by_name:
            age_group = "youth"
        for ag, pat in _AGE_ORDER_PATTERNS:
            if pat.search(name_l):
                age_group = ag
                break

    # Country: force INT for continental / national_team / international friendlies
    if comp_type in ("international_club", "national_team"):
        country_code: str | None = "INT"
    elif known and known.get("country_code"):
        country_code = str(known["country_code"])
    else:
        country_code = normalize_country_code(comp.country_raw)
        if canonical_hint and "-" in canonical_hint and not country_code:
            prefix = canonical_hint.split("-", 1)[0].upper()
            if prefix in ("UEFA", "FIFA", "INT", "AGG", "CONMEBOL", "CONCACAF", "AFC", "CAF", "OFC"):
                country_code = "INT"
            else:
                country_code = normalize_country_code(prefix)

    tier: int | None = (
        comp.tier_raw
        if comp.tier_raw is not None
        else (known or {}).get("tier")
        if known
        else None
    )
    if tier is None and override:
        tier = override.get("tier")

    stratum, tags = classify_stratum(
        tier=tier,
        gender=gender,
        age_group=age_group,
        competition_type=comp_type,
        competition_name=name_clean,
    )
    if canonical_hint == "INT-International Friendlies" or ("international" in name_l and comp_type == "friendly"):
        if "national_team" not in tags:
            tags = sorted({*tags, "national_team"})

    return ResolvedCompetitionContext(
        canonical_key_hint=canonical_hint,
        country_code=country_code,
        gender=gender,
        age_group=age_group,
        competition_type=comp_type,
        tier=tier,
        is_aggregate=is_aggregate,
        stratum=stratum,
        edge_case_tags=tuple(tags),
        norm_name=normalize_competition_name(name_clean),
    )


def normalize_season_phase(season: SeasonInput) -> tuple[str, str, str, int]:
    """Return (canonical_season_key, phase_name, season_format, phase_order)."""
    src = season.source_system.lower()
    raw = str(season.raw_season or "").strip()
    parent = str(season.parent_season_key or "").strip() or None
    part = str(season.season_part or "").strip() or None

    # FotMob split seasons: "2026 - Apertura" with parent_season_key="2026"
    if src == "fotmob" and parent and raw != parent:
        canon, phase_name, fmt = normalize_season(raw, parent_season_key=parent, source_system="fotmob")
        if part and phase_name == "full":
            phase_name = part
        order = _PHASE_ORDER.get(phase_name.lower(), 1)
        return canon, phase_name, fmt, order

    # ESPN season_year is integer start year; prefer raw slug or infer split from dates
    if src == "espn":
        if re.match(r"^\d{4}[\-/]\d{2,4}$", raw):
            canon, phase_name, fmt = normalize_season(raw, source_system="espn")
            return canon, phase_name, fmt, _PHASE_ORDER.get(phase_name.lower(), 0)
        if re.fullmatch(r"\d{4}", raw) and raw[:2] not in ("19", "20") and int(raw[2:]) == (int(raw[:2]) + 1) % 100:
            canon, phase_name, fmt = normalize_season(raw, source_system="espn")
            return canon, phase_name, fmt, _PHASE_ORDER.get(phase_name.lower(), 0)
        sd = parse_iso_date(season.start_date)
        ed = parse_iso_date(season.end_date)
        yr = season.season_year
        if yr is None and re.match(r"^\d{4}$", raw):
            yr = int(raw)
        if yr is not None and ((sd and ed and sd.year != ed.year) or (season.season_format_hint == "split_year")):
            return f"{yr}-{(yr + 1) % 100:02d}", "full", "split_year", 0
        if yr is not None:
            return f"{yr}", "full", "calendar_year", 0

    # Transfermarkt edition_id is start year (19xx/20xx, e.g. '2025') when season_format is split_year,
    # whereas season_slug is already a 4-digit split slug like '2526' or '2627'.
    if src == "transfermarkt":
        fmt_hint = (season.season_format_hint or "").strip().lower()
        is_calendar_start_year = bool(re.match(r"^(19|20)\d{2}$", raw)) and raw != "2021"
        if is_calendar_start_year and (fmt_hint == "split_year" or (
            parse_iso_date(season.start_date) is not None
            and parse_iso_date(season.end_date) is not None
            and parse_iso_date(season.start_date).year != parse_iso_date(season.end_date).year
        )):
            yr = int(raw)
            return f"{yr}-{(yr + 1) % 100:02d}", "full", "split_year", 0

    canon, phase_name, fmt = normalize_season(raw, parent_season_key=parent, source_system=src)
    if part and phase_name == "full":
        phase_name = part
    return canon, phase_name, fmt, _PHASE_ORDER.get(phase_name.lower(), 0)


# ---------------------------------------------------------------------------
# Team profiling & parent-club extraction
# ---------------------------------------------------------------------------


def expand_team_aliases(norm_name: str) -> str:
    if not norm_name:
        return ""
    if norm_name in TEAM_ALIAS_EXPANSIONS:
        return TEAM_ALIAS_EXPANSIONS[norm_name]
    tokens = norm_name.split()
    mapped = [
        "united" if tok == "utd" else
        "saint" if tok == "st" and len(tokens) > 1 and tokens[0] != "st" else
        tok
        for tok in tokens
    ]
    joined = " ".join(mapped)
    return TEAM_ALIAS_EXPANSIONS.get(joined, joined)


def normalize_team_name(name: str | None) -> str:
    return expand_team_aliases(normalize_name(name, kind="club"))


def extract_parent_club_name(name: str | None) -> str:
    """Strip squad-kind markers (Women, U21, II, Jong, B, Reserves) before normalizing."""
    if not name:
        return ""
    s = str(name).strip()
    changed = True
    while changed:
        changed = False
        for pat in _SQUAD_MARKER_PATTERNS:
            new_s = pat.sub(" ", s).strip()
            if new_s and new_s != s:
                s = new_s
                changed = True
    s = re.sub(r"\s+", " ", s).strip()
    return normalize_team_name(s)


_NON_RESERVE_II_CLUBS: frozenset[str] = frozenset({
    "willem ii",
    "willem ii tilburg",
    "al-wahda fc ii",
    "al wahda fc ii",
})


def has_reserve_marker(name: str | None) -> bool:
    if not name:
        return False
    raw = str(name).strip()
    if raw.lower() in _NON_RESERVE_II_CLUBS:
        return False
    return any(pat.search(raw) for pat in _RESERVE_NAME_PATTERNS)


def detect_age_marker_in_name(name: str | None) -> str | None:
    if not name:
        return None
    s = str(name).strip()
    for ag, pat in _AGE_ORDER_PATTERNS:
        if pat.search(s):
            return ag
    return None


def derive_team_profile(
    team: TeamInput,
    comp_contexts: dict[str, ResolvedCompetitionContext],
) -> TeamProfile:
    """Derive team_kind, gender, and age_group strictly from competition context first.

    Name markers are only used to distinguish reserve squads inside mixed senior leagues
    (e.g., Jong Ajax in Eerste Divisie, Borussia Dortmund II in 3. Liga) or TM clubs
    without match competitions.
    """
    ctxs = [comp_contexts[cid] for cid in team.competition_ids if cid in comp_contexts]
    non_friendly = [c for c in ctxs if c.competition_type != "friendly"]
    is_friendly_only = bool(ctxs) and not non_friendly

    # Collect gender & age groups from non-friendly competition contexts
    genders = {c.gender for c in non_friendly if c.gender in ("male", "female")}
    ages = {c.age_group for c in non_friendly if c.age_group != "unknown"}
    has_national_comp = any(c.competition_type == "national_team" for c in non_friendly)
    is_national = bool(team.is_national_team) or has_national_comp or (
        (team.team_type_raw or "").strip().lower() == "national"
    )

    conflict: str | None = None
    if len(genders) > 1:
        conflict = "gender_age_group_isolation"
        gender = "unknown"
    elif len(genders) == 1:
        gender = next(iter(genders))
    else:
        g_raw = (team.gender_raw or "").strip().lower()
        if g_raw in ("female", "f", "w", "women"):
            gender = "female"
        elif g_raw in ("male", "m", "men"):
            gender = "male"
        elif _WOMEN_WORD_RE.search(team.team_name):
            gender = "female"
        else:
            gender = "unknown" if is_friendly_only else "male"

    # Age group from competition context (never mix senior league and U21/U19 league)
    compatible_ages = set(ages)
    if "senior" in compatible_ages and "reserve" in compatible_ages:
        compatible_ages.discard("senior")  # mixed senior/reserve league participation
    if len(compatible_ages) > 1:
        conflict = conflict or "team_level_conflict"
        age_group = "unknown"
    elif len(compatible_ages) == 1:
        age_group = next(iter(compatible_ages))
    elif is_friendly_only:
        age_group = "unknown"
    else:
        # Fallback for matchless TM clubs or teams with no comp context
        name_age = detect_age_marker_in_name(team.team_name)
        if name_age:
            age_group = name_age
        elif (team.team_type_raw or "").strip().lower() == "reserve":
            age_group = "reserve"
        else:
            age_group = "senior"

    # Reserve disambiguation inside mixed senior leagues (explicit parent_team_id or suffix)
    if age_group == "senior" and not is_national and gender != "female":
        if team.parent_team_id or has_reserve_marker(team.team_name):
            age_group = "reserve"

    # Map (is_national, gender, age_group) -> team_kind
    if is_national:
        team_kind = "national"
    elif gender == "female":
        team_kind = "women"
    elif age_group in ("u23", "u21", "u19", "u17", "youth", "reserve"):
        team_kind = age_group
    elif age_group in ("u20", "u18"):
        team_kind = "youth"
    elif is_friendly_only:
        team_kind = "women" if gender == "female" else "first"
    else:
        team_kind = "first"

    return TeamProfile(
        team_kind=team_kind,
        gender=gender,
        age_group=age_group,
        is_friendly_only=is_friendly_only,
        conflict_reason=conflict,
    )


# ---------------------------------------------------------------------------
# Match status & score-type normalization
# ---------------------------------------------------------------------------


def parse_fbref_score_raw(
    score_raw: str | None,
) -> tuple[int | None, int | None, int | None, int | None, str | None]:
    """Parse FBref score_raw into (home_reg, away_reg, home_pen, away_pen, status_hint)."""
    if not score_raw:
        return None, None, None, None, None
    s = str(score_raw).strip()
    sl = s.lower()
    if any(tok in sl for tok in ("award", "awd", "forfeit", "walkover")):
        m = re.search(r"(\d+)\s*[–\-:]\s*(\d+)", s)
        return (int(m.group(1)), int(m.group(2)), None, None, "forfeit") if m else (None, None, None, None, "forfeit")
    if "postpon" in sl:
        return None, None, None, None, "postponed"
    if any(tok in sl for tok in ("abandon", "cancel", "suspend")):
        return None, None, None, None, "abandoned"
    # Penalties format: "(4) 1–1 (3)"
    m_pen = re.search(r"\((\d+)\)\s*(\d+)\s*[–\-:]\s*(\d+)\s*\((\d+)\)", s)
    if m_pen:
        return (
            int(m_pen.group(2)),
            int(m_pen.group(3)),
            int(m_pen.group(1)),
            int(m_pen.group(4)),
            "penalties",
        )
    m_reg = re.search(r"(\d+)\s*[–\-:]\s*(\d+)", s)
    if m_reg:
        hint = "extra_time" if "a.e.t" in sl or "aet" in sl else "regular_90"
        return int(m_reg.group(1)), int(m_reg.group(2)), None, None, hint
    return None, None, None, None, None


def normalize_match_status(match: MatchInput) -> tuple[str, str]:
    """Return (match_status, score_type) from real Silver status fields."""
    src = match.source_system.lower()
    s1 = str(match.raw_status or "").strip().lower()
    s2 = str(match.raw_status_detail or "").strip().lower()
    combined = f"{s1} {s2}".strip()

    if src == "sofascore":
        if "walkover" in s2 or "forfeit" in combined:
            return "forfeit", "forfeit"
        if "postpon" in combined:
            return "postponed", "none"
        if any(t in s2 for t in ("retired", "removed", "coverage canceled", "abandon", "cancel")):
            return "abandoned", "none"
        if s2 == "ap" or (match.home_score_penalties is not None and match.away_score_penalties is not None):
            return "completed", "penalties"
        if s2 == "aet" or (match.home_score_extra_time is not None and match.away_score_extra_time is not None):
            return "completed", "extra_time"
        if s1 == "notstarted" or "not started" in s2:
            return "scheduled", "none"
        if s1 == "finished" or s2 == "ended":
            return "completed", "regular_90"
        return "unknown", "none"

    if src == "fotmob":
        if match.is_postponed_flag or "postpon" in s1:
            return "postponed", "none"
        if any(t in s1 for t in ("abort", "cancel", "abandon")):
            return "abandoned", "none"
        if "forfeit" in s1 or "walkover" in s1 or "award" in s1:
            return "forfeit", "forfeit"
        if "penalt" in s1 or (match.home_score_penalties is not None and match.away_score_penalties is not None):
            return "completed", "penalties"
        if "extratime" in s1 or "aet" in s1:
            return "completed", "extra_time"
        if "fulltime" in s1 or (match.home_score_regular is not None and match.away_score_regular is not None):
            return "completed", "regular_90"
        return "unknown", "none"

    if src == "espn":
        if "POSTPONED" in str(match.raw_status or "").upper():
            return "postponed", "none"
        if any(t in s1 for t in ("abandon", "cancel", "suspend")):
            return "abandoned", "none"
        if "forfeit" in s1 or "walkover" in s1 or "award" in s1:
            return "forfeit", "forfeit"
        if "pen" in s1 or (match.home_score_penalties is not None and match.away_score_penalties is not None):
            return "completed", "penalties"
        if "aet" in s1 or (match.home_score_extra_time is not None and match.away_score_extra_time is not None):
            return "completed", "extra_time"
        if "scheduled" in s1:
            return "scheduled", "none"
        if any(t in s1 for t in ("full_time", "final", "agt")):
            return "completed", "regular_90"
        return "unknown", "none"

    if src == "whoscored":
        if any(t in combined for t in ("walkover", "award", "forfeit")):
            return "forfeit", "forfeit"
        if "postpon" in combined:
            return "postponed", "none"
        if any(t in combined for t in ("abandon", "cancel")):
            return "abandoned", "none"
        if any(t in combined for t in ("ap", "pen")):
            return "completed", "penalties"
        if "aet" in combined:
            return "completed", "extra_time"
        if s1 in ("ft", "ended", "completed", "6") or s2 == "6" or (
            match.home_score_regular is not None and match.away_score_regular is not None
        ):
            return "completed", "regular_90"
        return "unknown", "none"

    if src == "fbref":
        _, _, _, _, hint = parse_fbref_score_raw(match.score_raw)
        if hint == "forfeit":
            return "forfeit", "forfeit"
        if hint == "postponed":
            return "postponed", "none"
        if hint == "abandoned":
            return "abandoned", "none"
        if hint == "penalties":
            return "completed", "penalties"
        if hint == "extra_time":
            return "completed", "extra_time"
        if match.is_completed_flag or (match.home_score_regular is not None and match.away_score_regular is not None):
            return "completed", "regular_90"
        if match.is_completed_flag is False:
            return "scheduled", "none"
        return "unknown", "none"

    return "unknown", "none"


def normalize_sofascore_scores(
    hs_nt: Any,
    as_nt: Any,
    hs_cur: Any,
    as_cur: Any,
    hs_et: Any,
    as_et: Any,
    sdesc: Any,
) -> tuple[int | None, int | None, int | None, int | None]:
    """Normalize SofaScore scores into (home_reg, away_reg, home_et_cum, away_et_cum).

    SofaScore's overtime columns hold the 30-min extra-time delta, while home_score_current
    on AP matches includes shootout goals (e.g. 6:5 for 1:1 + 1:1 + 4:3 pen).
    """
    def _opt_int(v: Any) -> int | None:
        if v is None or str(v).strip() == "":
            return None
        try:
            return int(float(str(v)))
        except (ValueError, TypeError):
            return None

    desc = str(sdesc or "").strip().upper()
    nt_h, nt_a = _opt_int(hs_nt), _opt_int(as_nt)
    cur_h, cur_a = _opt_int(hs_cur), _opt_int(as_cur)
    et_h, et_a = _opt_int(hs_et), _opt_int(as_et)

    reg_h = nt_h if nt_h is not None else (cur_h if desc == "ENDED" else None)
    reg_a = nt_a if nt_a is not None else (cur_a if desc == "ENDED" else None)

    if nt_h is not None and nt_a is not None and et_h is not None and et_a is not None:
        return reg_h, reg_a, nt_h + et_h, nt_a + et_a
    if desc == "AET" and cur_h is not None and cur_a is not None:
        return reg_h, reg_a, cur_h, cur_a
    return reg_h, reg_a, None, None


def normalize_espn_scores(
    hs: Any,
    as_: Any,
    hset: Any,
    aset: Any,
    status: Any,
) -> tuple[int | None, int | None, int | None, int | None]:
    """Normalize ESPN scores into (home_reg, away_reg, home_et_cum, away_et_cum).

    - On STATUS_FINAL_AET: (hs, as_) is the 120' total and (hset, aset) is the 30' ET delta.
    - On STATUS_FINAL_PEN: (hs, as_) is the pre-shootout tied score and (hset, aset) is the shootout!
    """
    def _opt_int(v: Any) -> int | None:
        if v is None or str(v).strip() == "":
            return None
        try:
            return int(float(str(v)))
        except (ValueError, TypeError):
            return None

    st = str(status or "").strip().upper()
    sh, sa = _opt_int(hs), _opt_int(as_)
    eh, ea = _opt_int(hset), _opt_int(aset)

    if re.search(r"(?:^|[^A-Z])PEN(?:[^A-Z]|$)", st) or "PENALT" in st:
        return sh, sa, sh, sa
    if "AET" in st:
        if sh is not None and sa is not None and eh is not None and ea is not None and sh >= eh and sa >= ea:
            return sh - eh, sa - ea, sh, sa
        return sh, sa, sh, sa
    return sh, sa, eh, ea


def resolve_match_scores(match: MatchInput) -> tuple[int | None, int | None, int | None, int | None, int | None, int | None]:
    """Return (home_reg, away_reg, home_et, away_et, home_pen, away_pen)."""
    h_reg, a_reg = match.home_score_regular, match.away_score_regular
    h_et, a_et = match.home_score_extra_time, match.away_score_extra_time
    h_pen, a_pen = match.home_score_penalties, match.away_score_penalties
    if match.source_system.lower() == "fbref" and match.score_raw:
        pr_h, pr_a, pp_h, pp_a, _ = parse_fbref_score_raw(match.score_raw)
        if h_reg is None:
            h_reg = pr_h
        if a_reg is None:
            a_reg = pr_a
        if h_pen is None:
            h_pen = pp_h
        if a_pen is None:
            a_pen = pp_a
    return h_reg, a_reg, h_et, a_et, h_pen, a_pen


# ---------------------------------------------------------------------------
# Reep v1 bridge index loader (evidence only, never canonical IDs)
# ---------------------------------------------------------------------------

_REEP_PROVIDER_NS: dict[tuple[str, str], str] = {
    ("sofascore", "competition"): "competition",
    ("sofascore", "unique_tournament"): "competition",
    ("sofascore", "team"): "team",
    ("sofascore", "event"): "match",
    ("fotmob", "competition"): "competition",
    ("fotmob", "team"): "team",
    ("fotmob", "match"): "match",
    ("whoscored", "tournament"): "competition",
    ("whoscored", "competition"): "competition",
    ("whoscored", "team"): "team",
    ("whoscored", "match"): "match",
    ("transfermarkt", "wettbewerb"): "competition",
    ("transfermarkt", "verein"): "team",
    ("transfermarkt", "spiel"): "match",
    ("fbref", "competition"): "competition",
    ("fbref", "team"): "team",
    ("fbref", "match"): "match",
}


def load_reep_bridge_index(
    con: duckdb.DuckDBPyConnection,
    *,
    release_id: str | None = None,
    allowed_team_ids: set[tuple[str, str]] | None = None,
    allowed_match_ids: set[tuple[str, str]] | None = None,
    allowed_comp_ids: set[tuple[str, str]] | None = None,
) -> ReepBridgeIndex:
    """Load competition/team/match Reep bridges from ref_reep_bridge with optional ID scoping."""
    idx = ReepBridgeIndex(release_id=release_id)
    where = "WHERE entity_type IN ('competition', 'team', 'match')"
    params: list[Any] = []
    if release_id:
        where += " AND release_id = ?"
        params.append(release_id)
    rows = con.execute(
        f"""
        SELECT provider, namespace, external_id, reep_id, entity_type
        FROM ref_reep_bridge
        {where}
        ORDER BY provider, namespace, external_id
        """,
        params,
    ).fetchall()
    for provider, ns, ext_id, reep_id, _etype in rows:
        mapped = _REEP_PROVIDER_NS.get((str(provider), str(ns)))
        if mapped is None:
            continue
        key = (str(provider), str(ext_id))
        if mapped == "competition":
            if allowed_comp_ids is None or key in allowed_comp_ids:
                idx.competitions.setdefault(key, str(reep_id))
        elif mapped == "team":
            if allowed_team_ids is None or key in allowed_team_ids:
                idx.teams.setdefault(key, str(reep_id))
        elif mapped == "match":
            if allowed_match_ids is None or key in allowed_match_ids:
                idx.matches.setdefault(key, str(reep_id))
    return idx
