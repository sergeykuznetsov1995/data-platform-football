"""
Transfermarkt Scraper
=====================

Bronze ingest for Transfermarkt — player snapshots (`bronze.transfermarkt_players`),
transfer events (`bronze.transfermarkt_transfers`), and market-value history
(`bronze.transfermarkt_market_value_history`).

NOTICE
------
URL patterns and DataFrame column shapes informed by oseymour/ScraperFC
(`src/ScraperFC/transfermarkt.py`, GPL-3.0). All code in this module is
written independently from scratch against the live Transfermarkt HTML and
the ``ceapi`` JSON endpoints. The two parts of ScraperFC that broke between
its last release and 2026-05-23 (inline Highcharts script for MV history,
and the ``div.grid.tm-player-transfer-history-grid`` block) were replaced
with the JSON endpoints that the live site now exposes:

  - /ceapi/marketValueDevelopment/graph/{player_id}  →  MV history
  - /ceapi/transferHistory/list/{player_id}          →  transfer events

See ``scripts/research/bench_transfermarkt_fetch.py`` for the bounded live
benchmark that validates the production transport and parser contracts.

Source: https://www.transfermarkt.com
"""

from __future__ import annotations

from scrapers.transfermarkt.revisions import (
    PARSER_REVISION as DEFAULT_PARSER_REVISION,
    SCHEMA_REVISION as DEFAULT_SCHEMA_REVISION,
)

import hashlib
import json
import logging
import math
import os
import re
from collections import defaultdict
from datetime import date, datetime, timezone
from zoneinfo import ZoneInfo
from decimal import Decimal, InvalidOperation
from typing import Dict, List, Mapping, Optional, Tuple
from urllib.parse import urlsplit, urlunsplit

import pandas as pd

from scrapers.base.base_scraper import BaseScraper
from scrapers.transfermarkt.client import (
    ProxyFilterLeaseProvider,
    TransfermarktHttpClient,
)
from scrapers.transfermarkt.models import (
    PRODUCTION_ENTITY_BUDGETS,
    FetchOutcome,
    FetchRecord,
    FetchStatus,
    TransfermarktError,
)
from scrapers.transfermarkt.registry import (
    CompetitionRecord,
    SeasonFormat,
    canonical_season,
    deterministic_scope_id,
    resolve_competition,
    season_window_year,
)
from scrapers.transfermarkt.parsing import (
    _AGE_IN_PARENS_RE,
    _CEAPI_CLUB_HREF_RE,
    _COACH_HREF_RE,
    _EVENT_SEASON_RE,
    _HEIGHT_RE,
    _INJURY_TITLE_RE,
    _INT_RE,
    _LOAN_TITLE_RE,
    _NATIONALITY_PLACEHOLDERS,
    _PLAYER_HREF_RE,
    _SQUAD_HEADER_FIELDS,
    _SIGNED_FROM_TITLE_RE,
    _TM_DATE_FORMATS,
    _TM_MONEY_RE,
    _TM_MONEY_UNITS,
    _TM_TZ,
    _TM_UNKNOWN_DATE_SENTINELS,
    _VEREIN_ID_RE,
    MoneyLocaleError,
    SQUAD_CONTEXT_FIELDS,
    _career_collection_error,
    _coach_history_page_is_empty,
    _coerce_int,
    _extract_club_id_from_href,
    _image_id,
    _market_value_date,
    _normalise_decimal_number,
    _normalise_event_season,
    _parse_coach_history,
    _parse_coach_profile,
    _parse_height_cm,
    _parse_loan_marker,
    _parse_mv_history,
    _parse_player_contract_profile,
    _parse_signed_from,
    _parse_squad_page,
    _parse_tm_date,
    _parse_tm_money_eur,
    _parse_transfers,
    _squad_page_is_empty_roster,
    _season_window,
    _source_row_semantic_error,
    _stable_transfer_id,
    _stint_overlaps_season,
    _transfer_date,
    _transfer_date_is_unknown,
    contract_status,
    endpoint_validator,
)
from scrapers.transfermarkt import tmapi
from scrapers.transfermarkt.season import saison_id_to_season, season_to_saison_id
from scrapers.utils.proxy_manager import ProxyManager
from scrapers.utils.rate_limiter import RateLimiter

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Endpoints & constants
# ---------------------------------------------------------------------------

# The .com host is what the registry crawl reads and what every residential
# exit serves reliably; the .us mirror carries the same English content but a
# share of exits cannot reach it, which exhausts a scope's retries.
_TM_BASE = "https://www.transfermarkt.com"
_PLAYER_PROFILE_PATH = '/{player_slug}/profil/spieler/{player_id}'

# {club_slug}/kader/verein/{club_id}/saison_id/{year}/plus/1  (the /plus/1
# variant exposes the wider, detailed squad table — same selector contract
# as the default page but with extra metadata columns visible.)
_CLUB_SQUAD_PATH = "/{club_slug}/kader/verein/{club_id}/saison_id/{year}/plus/1"
# Participants of a script-rendered competition page (cups, continental
# cups, national-team tournaments) — the reserve and cross-check of tmapi.
_COMPETITION_PARTICIPANTS_PATH = (
    "/{competition_slug}/teilnehmer/pokalwettbewerb/{competition_id}"
    "/saison_id/{year}"
)
# tmapi states club ids only.  A club missing from the /teilnehmer/ page gets
# this placeholder slug; whether the squad page accepts any slug for the id is
# measured in #1392 (B7) before the draft becomes ready.
_ID_ONLY_CLUB_SLUG = "x"
# JSON, no auth, no proxy required cookie-wise (but TM CF still requires proxy).
_PLAYER_MV_HISTORY_PATH = "/ceapi/marketValueDevelopment/graph/{player_id}"
_PLAYER_TRANSFERS_PATH = "/ceapi/transferHistory/list/{player_id}"
_COACH_PROFILE_PATH = "/{coach_slug}/profil/trainer/{coach_id}"
# Club trainer-history (issue #619). The staff page above is a single
# end-of-season snapshot → it misses mid-season replacements and caretakers
# (who ARE in the FBref spine because FBref attributes them to specific
# matches). This page lists EVERY manager the club has had, with appointed /
# end-of-tenure dates and a role; we keep the rows whose tenure overlaps the
# requested season. No saison_id — the page is full history, filtered in
# _parse_coach_history.  The production-client fixture/live validation is in
# scripts/research/bench_transfermarkt_fetch.py.
_CLUB_COACH_HISTORY_PATH = (
    "/{club_slug}/mitarbeiterhistorie/verein/{club_id}/plus/1"
)

R0_2B_FALLBACK_MARKER = 'TM_FALLBACK'

PARSER_REVISION = os.environ.get('TM_PARSER_VERSION', DEFAULT_PARSER_REVISION)
SCHEMA_REVISION = os.environ.get('TM_SCHEMA_VERSION', DEFAULT_SCHEMA_REVISION)

# Per-player loops abort after this many fetch failures in a row (burned
# proxies, CF lockout). Module-level so tests can monkeypatch it.
_MAX_CONSECUTIVE_FAILURES = 50

# Per-player loops abort when the in-run success/attempted ratio falls
# below this threshold. Module-level so tests can monkeypatch it.
_MIN_SUCCESS_RATIO = 0.9


class ConsecutiveFailureError(RuntimeError):
    """Raised when a per-player loop hits the consecutive-failure cap.

    Propagating (instead of returning a partial frame) protects the
    existing bronze partition from a replace_partitions wipe (#457).
    """


class PartialScrapeError(RuntimeError):
    """Raised when the in-run success ratio falls below ``_MIN_SUCCESS_RATIO``.

    Intermittent failures (e.g. every 2nd player fails) reset the
    consecutive counter and never trip the #457 cap, yet still produce a
    half-empty frame that the runner would save with replace_partitions.
    Total failure (0 successes) is NOT raised here — the empty frame takes
    the graceful TM_FALLBACK path and nothing gets saved (#484).
    """


# ---------------------------------------------------------------------------
# Pure helpers
# ---------------------------------------------------------------------------

def _competition_listing_url(
    competition: CompetitionRecord,
    edition_id: str | int,
) -> str:
    """Build a listing URL from the discovered source URL, preserving route type."""

    parsed = urlsplit(competition.source_url)
    path = parsed.path.rstrip('/')
    if not path:
        raise TransfermarktError(
            f'{competition.competition_id}: source_url has no path'
        )
    return urlunsplit((
        'https', 'www.transfermarkt.com', f'{path}/plus/',
        f'saison_id={edition_id}', '',
    ))


# The currency symbol and the magnitude suffix are host/locale properties. A
# figure in another currency cannot become a *_eur column, and a suffix we do
# not know is a thousandfold error waiting to happen — both are schema errors,
# never a silently wrong number.
# The squad table is typed by hand: besides ``1,89m`` / ``1.89 m`` / ``1,8m``
# it carries ``1'87m``, ``1:78m`` and a low-9 quote ``1‚83m``.
# .com renders dates day-first ('17/08/1993'); .us renders them as 'Aug 17, 1993'.

# What TM sends when it knows a transfer happened but not on which day —
# youth and reserve moves carry it routinely.  The season is still filled in,
# so the row is source truth with an unknown date, not an unreadable payload.


# The market-value epoch is midnight in the source's own timezone; read as UTC
# it lands on the previous day.


# ---------------------------------------------------------------------------
# Parsers (pure, easily unit-testable)
# ---------------------------------------------------------------------------

_CLUB_HREF_RE = re.compile(r'^/(?P<slug>[^/]+)/startseite/verein/(?P<id>\d+)')


def _parse_club_listing(html: str) -> List[Dict]:
    """Extract club rows from the league `startseite` page.

    Selectors validated by ``scripts/research/bench_transfermarkt_fetch.py``:
        table.items > td.hauptlink.no-border-links > a[href]
    """
    from bs4 import BeautifulSoup

    soup = BeautifulSoup(html, 'html.parser')
    table = soup.find('table', {'class': 'items'})
    if not table:
        return []

    clubs: List[Dict] = []
    seen: set = set()
    for td in table.find_all('td', {'class': 'hauptlink no-border-links'}):
        a = td.find('a', href=True)
        if not a:
            continue
        m = _CLUB_HREF_RE.match(a['href'])
        if not m:
            continue
        club_id = m.group('id')
        if club_id in seen:
            continue
        seen.add(club_id)
        clubs.append({
            'club_id': club_id,
            'club_slug': m.group('slug'),
            'club_name': a.get_text(strip=True),
            'href': a['href'],
        })
    return clubs


def _parse_participant_table(html: str) -> List[Dict]:
    """Club rows of a ``/teilnehmer/`` page: every ``table.items``, in order.

    The page splits participants over several tables (Copa do Brasil 2026:
    4 + 122 = the 126 ids tmapi states); rows repeat the club link in the
    crest cell, so clubs are de-duplicated by id.
    """
    from bs4 import BeautifulSoup

    soup = BeautifulSoup(html, 'html.parser')
    clubs: List[Dict] = []
    seen: set = set()
    for table in soup.find_all('table', {'class': 'items'}):
        for td in table.find_all('td', class_='hauptlink'):
            a = td.find('a', href=True)
            m = _CLUB_HREF_RE.match(a['href']) if a else None
            if not m or m.group('id') in seen:
                continue
            seen.add(m.group('id'))
            clubs.append({
                'club_id': m.group('id'),
                'club_slug': m.group('slug'),
                'club_name': a.get_text(strip=True),
                'href': a['href'],
            })
    return clubs


def _participant_page_is_for(
    html: str, competition_id: str, saison_id: int | str,
) -> bool:
    """True when a page self-identifies as the participant page of exactly
    this edition: hreflang alternates carry ``/teilnehmer/.../{id}/saison_id/
    {saison_id}``.  A consent/error page, another route or another season
    proves nothing — neither participants nor their absence.
    """
    from bs4 import BeautifulSoup

    pattern = re.compile(
        r'/teilnehmer/(?:pokal)?wettbewerb/' + re.escape(str(competition_id))
        + r'/saison_id/' + re.escape(str(saison_id)) + r'(?:[/?#]|$)'
    )
    return any(
        pattern.search(str(link.get('href') or ''))
        for link in BeautifulSoup(html, 'html.parser').find_all(
            'link', rel='alternate',
        )
    )


def _participant_page_is_empty(
    html: str, competition_id: str, saison_id: int | str,
) -> bool:
    """True when this edition's ``/teilnehmer/`` page states no participant:
    it is the page of the edition and carries no ``table.items``."""
    from bs4 import BeautifulSoup

    soup = BeautifulSoup(html, 'html.parser')
    if soup.find('table', {'class': 'items'}) is not None:
        return False
    return _participant_page_is_for(html, competition_id, saison_id)


def _uses_participant_api(competition: CompetitionRecord) -> bool:
    """Script-rendered competition pages: participants come from tmapi."""

    return (
        '/pokalwettbewerb/' in str(competition.source_url)
        or competition.team_type.value == 'national_team'
    )


def _listing_page_is_empty_shell(html: str, competition_id: str) -> bool:
    """True when TM renders the competition page with no participant listing.

    Defunct cups and not-yet-seeded qualifiers (#1025: AFC Challenge Cup
    2014, ACL Elite/Two qualifying) serve the full site chrome — the hreflang
    alternates still self-identify the requested competition — but the body
    carries no tables and no club links at all. That is data truth, not
    selector drift: a drifted layout would still expose some table or club
    anchor for the parser to trip on, and a consent/error page would not
    self-reference the competition path.
    """
    from bs4 import BeautifulSoup

    soup = BeautifulSoup(html, 'html.parser')
    if soup.find('table') is not None:
        return False
    if soup.find('a', href=_CLUB_HREF_RE) is not None:
        return False
    pattern = re.compile(
        r'/(?:pokal)?wettbewerb/' + re.escape(str(competition_id)) + r'(?:/|$)'
    )
    return any(
        pattern.search(str(link.get('href') or ''))
        for link in soup.find_all('link', rel='alternate')
    )


# Header text (lowercased) → bio field for the detailed (`/plus/1`) squad
# table. The column SET varies by view: TM renders `Contract` only for the
# season IT considers current and swaps in `Current club` for past seasons
# (verified live 2026-07-01), so columns are mapped by <thead> text, not by
# position.
def contract_parser_revision(row):
    if "_contract_status" not in row:
        return PARSER_REVISION
    source = row.get("_contract_source") or {}
    if "/profil/spieler/" in (source.get("source_url") or ""):
        return PARSER_REVISION + "-contracts-v3"
    return PARSER_REVISION + "-contracts-v2"


def squad_replay_matches(html, club_id, rows):
    """Reproduce pre-contract snapshots without changing their stored evidence."""
    parsed = _parse_squad_page(html, club_id)
    saved = [dict(row) for row in rows]
    if saved and all('_contract_status' not in row for row in saved):
        for row in parsed:
            row.pop('_contract_status', None)
    from scrapers.transfermarkt.current_capture import semantic_signature
    return semantic_signature(parsed) == semantic_signature(saved)


# ---------------------------------------------------------------------------
# Scraper
# ---------------------------------------------------------------------------

_METADATA_COLUMNS = ['_source', '_entity_type', '_ingested_at', '_batch_id']
_SCOPE_LINEAGE_COLUMNS = [
    'source_competition_id', 'source_edition_id', 'source_url',
    'source_body_hash', 'fetched_at', 'parser_revision', 'schema_revision',
    'cycle_id', 'scope_id',
]

# Per-operation defaults derive from the production budget canon so the
# scraper, the runner CLI ceilings and the benchmark can never disagree.
_DEFAULT_DECODED_BUDGET_MB = {
    name: float(budget['decoded_mb'])
    for name, budget in PRODUCTION_ENTITY_BUDGETS.items()
}
_DEFAULT_REQUEST_ATTEMPT_BUDGET = {
    name: int(budget['requests'])
    for name, budget in PRODUCTION_ENTITY_BUDGETS.items()
}

SQUAD_MEMBERSHIP_COLUMNS = [
    'competition_id', 'edition_id', 'league', 'season', 'club_id', 'club_slug',
    'club_name', 'player_id', 'player_slug', 'player_name', 'observed_at',
    *_SCOPE_LINEAGE_COLUMNS, *SQUAD_CONTEXT_FIELDS,
]
PLAYER_ATTRIBUTE_OBSERVATION_COLUMNS = [
    'player_id', 'player_slug', 'name', 'position', 'dob', 'age', 'height_cm',
    'foot', 'nationality', 'contract_until', 'market_value_eur', 'league',
    'season', 'competition_id', 'edition_id', 'club_id', 'club_name',
    'observed_at', *_SCOPE_LINEAGE_COLUMNS,
]
PLAYER_CONTRACT_OBSERVATION_COLUMNS = [
    'competition_id', 'edition_id', 'team_id', 'team_name', 'player_id',
    'contract_until', 'observed_at', 'applicability_status', 'source_url',
    'source_body_hash', 'fetched_at', 'parser_revision', 'schema_revision',
    'cycle_id', 'scope_id',
]
MARKET_VALUE_POINT_COLUMNS = [
    'player_id', 'mv_date', 'value_eur', 'club_name', 'age', 'mv_raw',
    'is_value_removed', 'club_id', 'mv_last_change',
    *_SCOPE_LINEAGE_COLUMNS,
]
TRANSFER_EVENT_COLUMNS = [
    'transfer_id', 'player_id', 'transfer_date', 'event_season',
    'from_club_id', 'from_club_name', 'to_club_id', 'to_club_name',
    'fee_text', 'fee_eur', 'market_value_eur', 'is_upcoming',
    'from_is_special', 'to_is_special', 'from_country_flag', 'to_country_flag',
    'from_country_id', 'to_country_id', 'is_loan_end',
    *_SCOPE_LINEAGE_COLUMNS,
]
COACH_PROFILE_COLUMNS = [
    'coach_id', 'coach_slug', 'name', 'dob', 'nationality',
    *_SCOPE_LINEAGE_COLUMNS,
]
COACH_STINT_COLUMNS = [
    'club_id', 'club_name', 'coach_id', 'coach_slug', 'name', 'role',
    'appointed_date', 'left_date', *_SCOPE_LINEAGE_COLUMNS,
]

LEGACY_PLAYER_COLUMNS = [
    'player_id', 'player_slug', 'name', 'position', 'dob', 'age', 'height_cm',
    'foot', 'nationality', 'contract_until', 'market_value_eur',
    'market_value_last_update', 'current_club_id', 'current_club_name',
    'league', 'season',
]
LEGACY_MV_COLUMNS = [
    'player_id', 'mv_date', 'value_eur', 'club_name', 'age', 'mv_raw',
    'league', 'season',
]
LEGACY_TRANSFER_COLUMNS = [
    'player_id', 'transfer_date', 'season', 'from_club_id', 'from_club_name',
    'to_club_id', 'to_club_name', 'fee_text', 'fee_eur', 'market_value_eur',
    'is_upcoming', 'league',
]
LEGACY_COACH_COLUMNS = [
    'coach_id', 'coach_slug', 'name', 'role', 'dob', 'nationality',
    'current_club_id', 'current_club_name', 'league', 'season',
]

_NULLABLE_INTEGER_COLUMNS = {
    'age', 'height_cm', 'market_value_eur', 'value_eur', 'fee_eur',
    'shirt_number', 'signed_from_fee_eur',
}
_NULLABLE_BOOLEAN_COLUMNS = {
    'is_upcoming', 'is_on_loan', 'is_captain', 'is_value_removed',
    'from_is_special', 'to_is_special', 'is_loan_end',
}
# Added after the tables existed: a first batch where one is all-NULL must not
# evolve the column as VARCHAR (Arrow types an all-None object column as null).
SQUAD_DATE_COLUMNS = ('joined_at', 'loan_until', 'injury_return_date')
CAREER_DATE_COLUMNS = ('mv_last_change',)


def _apply_nullable_dtypes(frame: pd.DataFrame) -> pd.DataFrame:
    """Keep null integer/boolean values out of pandas' float coercion."""

    for column in _NULLABLE_INTEGER_COLUMNS.intersection(frame.columns):
        frame[column] = pd.to_numeric(frame[column], errors='coerce').astype('Int64')
    for column in _NULLABLE_BOOLEAN_COLUMNS.intersection(frame.columns):
        frame[column] = frame[column].astype('boolean')
    return frame


def _with_metadata(
    rows: List[Dict],
    columns: List[str],
    *,
    entity_type: str,
    batch_id: str,
    ingested_at: Optional[datetime] = None,
) -> pd.DataFrame:
    """Build a schema-stable DataFrame, including typed empty results."""

    frame = pd.DataFrame(rows).reindex(columns=columns)
    for column in _METADATA_COLUMNS:
        if column not in frame.columns:
            frame[column] = pd.Series(dtype='object') if frame.empty else None
    if not frame.empty:
        now = ingested_at or datetime.utcnow()
        frame['_source'] = 'transfermarkt'
        frame['_entity_type'] = entity_type
        # A scalar datetime becomes a microsecond column on pandas>=2.1 while
        # every inferred datetime column (bronze reads, fetched_at) is
        # nanosecond; pandas 2.1 cannot concat the two units (#982).
        frame['_ingested_at'] = pd.Series(
            now, index=frame.index, dtype='datetime64[ns]',
        )
        frame['_batch_id'] = batch_id
    return _apply_nullable_dtypes(
        frame.reindex(columns=columns + _METADATA_COLUMNS)
    )


def _normalise_requested_season(
    season,
    season_format: SeasonFormat | str,
) -> str:
    # A season is stated as the year it opens in; the registry says how to read
    # it.  Guessing from the digits alone cannot tell the year 2021 from the
    # key of the 2020/21 season — they are the same four characters — and it
    # guessed wrong for exactly that year.
    return canonical_season(season, season_format)


def _ensure_metadata(frame: pd.DataFrame, entity_type: str) -> pd.DataFrame:
    """Preserve native ingest metadata while changing the entity projection."""

    out = frame.copy()
    for column in _METADATA_COLUMNS:
        if column not in out.columns:
            out[column] = None
    if not out.empty:
        out['_source'] = out['_source'].fillna('transfermarkt')
        out['_entity_type'] = entity_type
        out['_ingested_at'] = out['_ingested_at'].fillna(datetime.utcnow())
    return out


def materialize_legacy_players(
    memberships: pd.DataFrame,
    attribute_observations: pd.DataFrame,
) -> pd.DataFrame:
    """Pure dual-write adapter to legacy ``transfermarkt_players``.

    Native memberships retain every multi-club relationship.  The transitional
    legacy projection preserves the historical club-player surface for
    rollback/parity; it never collapses a multi-club player globally.
    """

    if attribute_observations is None or attribute_observations.empty:
        return pd.DataFrame(columns=LEGACY_PLAYER_COLUMNS + _METADATA_COLUMNS)
    observations = attribute_observations.copy()
    membership_keys = ['league', 'season', 'club_id', 'player_id']
    if memberships is not None and not memberships.empty:
        valid_memberships = memberships.reindex(
            columns=membership_keys,
        ).drop_duplicates()
        observations = observations.merge(
            valid_memberships,
            on=membership_keys,
            how='inner',
        )
    for column in ['observed_at', 'club_id']:
        if column not in observations.columns:
            observations[column] = None
    observations['_club_sort'] = observations['club_id'].astype(str)
    observations = observations.sort_values(
        ['league', 'season', 'player_id', '_club_sort', 'observed_at'],
        ascending=[True, True, True, True, False],
        na_position='last',
        kind='mergesort',
    ).drop_duplicates(
        ['league', 'season', 'player_id', 'club_id'], keep='first',
    )

    # Age is a fact the source prints; recomputing it "as of now" over pages
    # that may be a day old (the scope cache lives 24h) drifts by a year for any
    # player whose birthday falls in between, and the dual-write parity gate
    # compares the two projections' age. Derive it only when the source omits it.
    today = datetime.utcnow().date()
    ages = []
    for _, row in observations.iterrows():
        age = row.get('age')
        dob = row.get('dob')
        if pd.isna(age) and isinstance(dob, date):
            age = (
                today.year - dob.year
                - ((today.month, today.day) < (dob.month, dob.day))
            )
        ages.append(age)
    observations['age'] = ages
    observations['market_value_last_update'] = None
    observations['current_club_id'] = observations['club_id']
    observations['current_club_name'] = observations['club_name']
    observations = _ensure_metadata(observations, 'players')
    return _apply_nullable_dtypes(
        observations.reindex(columns=LEGACY_PLAYER_COLUMNS + _METADATA_COLUMNS)
    )


def materialize_legacy_market_value_history(
    points: pd.DataFrame,
    league: str,
    season,
    season_format: SeasonFormat | str,
) -> pd.DataFrame:
    """Pure global-point → legacy scrape-partition projection."""

    if points is None or points.empty:
        return pd.DataFrame(columns=LEGACY_MV_COLUMNS + _METADATA_COLUMNS)
    out = points.copy()
    out['league'] = league
    out['season'] = _normalise_requested_season(season, season_format)
    out = _ensure_metadata(out, 'market_value_history')
    return _apply_nullable_dtypes(
        out.reindex(columns=LEGACY_MV_COLUMNS + _METADATA_COLUMNS)
    )


def materialize_legacy_transfers(
    events: pd.DataFrame,
    league: str,
    season,
    season_format: SeasonFormat | str,
) -> pd.DataFrame:
    """Pure global-event → legacy scrape-partition projection.

    The requested partition season is written only to this copy.  Native
    ``event_season`` remains the season supplied by the transfer payload.
    """

    if events is None or events.empty:
        return pd.DataFrame(columns=LEGACY_TRANSFER_COLUMNS + _METADATA_COLUMNS)
    out = events.copy()
    out['league'] = league
    out['season'] = _normalise_requested_season(season, season_format)
    out = _ensure_metadata(out, 'transfers')
    return _apply_nullable_dtypes(
        out.reindex(columns=LEGACY_TRANSFER_COLUMNS + _METADATA_COLUMNS)
    )


def materialize_legacy_coaches(
    profiles: pd.DataFrame,
    stints: pd.DataFrame,
    league: str,
    season,
    season_format: SeasonFormat | str,
) -> pd.DataFrame:
    """Pure global profile/stint → legacy league-season coach projection."""

    if stints is None or stints.empty:
        return pd.DataFrame(columns=LEGACY_COACH_COLUMNS + _METADATA_COLUMNS)
    win_start, win_end = _season_window(int(season), season_format)
    scoped = stints[
        stints.apply(
            lambda row: _stint_overlaps_season(row.to_dict(), win_start, win_end),
            axis=1,
        )
    ].copy()
    if scoped.empty:
        return pd.DataFrame(columns=LEGACY_COACH_COLUMNS + _METADATA_COLUMNS)

    profile_cols = ['coach_id', 'name', 'dob', 'nationality']
    available_profiles = (
        profiles.reindex(columns=profile_cols).drop_duplicates('coach_id')
        if profiles is not None else pd.DataFrame(columns=profile_cols)
    )
    out = scoped.merge(
        available_profiles,
        on='coach_id',
        how='left',
        suffixes=('_stint', '_profile'),
    )
    out['name'] = out['name_profile'].combine_first(out['name_stint'])
    out['current_club_id'] = out['club_id']
    out['current_club_name'] = out['club_name']
    out['league'] = league
    out['season'] = _normalise_requested_season(season, season_format)
    out = out.sort_values(
        ['club_id', 'coach_id', 'appointed_date'],
        ascending=[True, True, False],
        na_position='last',
        kind='mergesort',
    ).drop_duplicates(['club_id', 'coach_id'], keep='first')
    out = _ensure_metadata(out, 'coaches')
    return out.reindex(columns=LEGACY_COACH_COLUMNS + _METADATA_COLUMNS)

def _close_quietly(resource: object) -> None:
    if resource is None:
        return
    closer = getattr(resource, 'close', None)
    if callable(closer):
        try:
            closer()
        except Exception:  # noqa: BLE001
            pass


def _is_missing_bronze_table_error(exc: BaseException) -> bool:
    rendered = str(exc).lower()
    if 'refusing legacy fallback' in rendered:
        return False
    return any(
        marker in rendered
        for marker in (
            'table_not_found',
            'table not found',
            'does not exist',
            'tables absent',
            'no such table',
        )
    )


class TransfermarktScraper(BaseScraper):
    """Bronze ingest for Transfermarkt.

    Public entry points:
      - ``read_players(league, season, limit)`` → snapshot per-player
      - ``read_market_value_history(league, season, player_ids, limit)``
      - ``read_transfers(league, season, player_ids, limit)``
      - ``scrape_all()`` → writes only ``players`` (transfers + MV history
        depend on a fresh ``bronze.transfermarkt_players``, so the runner
        orchestrates them sequentially).
    """

    SOURCE_NAME = 'transfermarkt'
    # Cloudflare-protected; the bounded production benchmark validates the
    # conservative 12 req/min policy.
    DEFAULT_RATE_LIMIT = 12

    # Public pure projections used by the consolidated dual-write runner.
    materialize_legacy_players = staticmethod(materialize_legacy_players)
    materialize_legacy_coaches = staticmethod(materialize_legacy_coaches)
    materialize_legacy_market_value_history = staticmethod(
        materialize_legacy_market_value_history
    )
    materialize_legacy_transfers = staticmethod(materialize_legacy_transfers)

    def __init__(
        self,
        leagues: Optional[List[str]] = None,
        seasons: Optional[List[int]] = None,
        **kwargs,
    ):
        # BaseScraper validates every proxy eagerly when a file holds >10
        # entries.  Production has ~999 residential endpoints, so doing that
        # for every short-lived entity run wastes hundreds of TCP probes.  Load
        # the pool here without validation; the real request outcome is the
        # authoritative health check.
        proxy_file = kwargs.pop('proxy_file', None)
        proxy = kwargs.pop('proxy', None)
        configured_control_url = os.environ.get('TM_PROXY_CONTROL_URL')
        if os.environ.get('TM_DAG_ID', '').strip() == 'dag_backfill_transfermarkt':
            # Dedicated source pool/token; a missing value is fail-closed and
            # never falls through to the production Transfermarkt quota.
            configured_control_url = os.environ.get(
                'TM_BACKFILL_PROXY_CONTROL_URL'
            )
        proxy_control_url = kwargs.pop(
            'proxy_control_url', configured_control_url,
        )
        competition_records = kwargs.pop('competition_records', None)
        traffic_ledger = kwargs.pop('traffic_ledger', None)
        # A league larger than one cycle's byte cap can only be finished across
        # several cycles, and only if the pages already paid for are reused.
        response_cache = kwargs.pop('response_cache', None)
        resume_squad_cache = kwargs.pop('resume_squad_cache', False)
        cache_ttl_seconds = kwargs.pop('cache_ttl_seconds', None)
        request_deadline_monotonic = kwargs.pop('request_deadline_monotonic', None)
        from .history_portion import enabled as history_enabled, request_deadline
        if history_enabled():
            history_deadline = request_deadline()
            request_deadline_monotonic = min(request_deadline_monotonic, history_deadline) if request_deadline_monotonic is not None else history_deadline
        self._cache_generation_by_url = dict(kwargs.pop('cache_generation_by_url', {}) or {})
        canonical_season_override = kwargs.pop('canonical_season', None)
        retry_budget_raw = kwargs.pop(
            'retry_budget', os.environ.get('TM_RETRY_BUDGET'),
        )
        retry_budget = (
            None if retry_budget_raw is None else int(retry_budget_raw)
        )
        if retry_budget is not None and retry_budget < 0:
            raise ValueError('retry_budget must be non-negative')
        lease_metadata = kwargs.pop('lease_metadata', None)
        lease_ttl_seconds = int(kwargs.pop(
            'lease_ttl_seconds', os.environ.get('TM_PROXY_LEASE_TTL_SECONDS', '3600'),
        ))
        requested_rate = kwargs.pop('rate_limit', None)
        super().__init__(
            leagues=leagues,
            seasons=seasons,
            proxy=proxy,
            proxy_file=None,
            rate_limit=None,
            **kwargs,
        )
        from scrapers.transfermarkt.writer import TransfermarktIcebergWriter
        original_writer = self._iceberg_writer
        self._iceberg_writer = TransfermarktIcebergWriter(
            trino_host=original_writer.trino_host, trino_port=original_writer.trino_port,
            catalog=original_writer.catalog,
        )
        require_metered = os.environ.get(
            'TM_REQUIRE_METERED_PROXY', 'false',
        ).strip().lower() in {'1', 'true', 'yes', 'on'}
        if require_metered and not proxy_control_url:
            raise TransfermarktError(
                'TM_REQUIRE_METERED_PROXY requires TM_PROXY_CONTROL_URL; '
                'direct/unmetered fallback is forbidden'
            )
        if proxy_control_url and proxy:
            raise TransfermarktError(
                'proxy lease mode is exclusive with an explicit upstream proxy'
            )
        self.proxy_file = None if proxy_control_url else proxy_file
        if competition_records is None:
            raw_registry = os.environ.get('TM_COMPETITION_RECORDS_JSON', '').strip()
            if raw_registry:
                decoded_registry = json.loads(raw_registry)
                if not isinstance(decoded_registry, list):
                    raise TransfermarktError(
                        'TM_COMPETITION_RECORDS_JSON must be a JSON list'
                    )
                competition_records = tuple(
                    CompetitionRecord.from_mapping(item)
                    for item in decoded_registry
                )
        self._competition_records = (
            tuple(competition_records) if competition_records is not None else None
        )
        if self.proxy_file and os.path.exists(self.proxy_file):
            # Each entity is a short-lived process.  A round-robin pool would
            # restart at proxy 0 every time and repeatedly pay for the same
            # burned prefix; random initial selection distributes runs while
            # the HTTP client remains sticky after success.
            manager = ProxyManager(rotation_strategy='random')
            count = manager.load_from_file_custom_format(self.proxy_file)
            self._proxy_manager = manager
            logger.info(
                "Loaded %d Transfermarkt proxies without eager pre-validation",
                count,
            )

        # Base's unknown-source preset is 10/min with burst=10, and passing a
        # custom rate creates burst=N.  TM must never burst: one initial token,
        # then a steady maximum of 12 requests/minute.
        if requested_rate is None:
            effective_rate = self.DEFAULT_RATE_LIMIT
        else:
            try:
                effective_rate = max(
                    1, min(self.DEFAULT_RATE_LIMIT, int(requested_rate)),
                )
            except (TypeError, ValueError) as exc:
                raise ValueError('rate_limit must be an integer') from exc
        self._rate_limiter = RateLimiter(
            max_requests=effective_rate,
            window_seconds=60,
            burst_size=1,
        )

        lease_provider = (
            ProxyFilterLeaseProvider(proxy_control_url)
            if proxy_control_url else None
        )
        if lease_metadata is None:
            lease_metadata = {
                'dag_id': os.environ.get('TM_DAG_ID', ''),
                'run_id': os.environ.get('TM_RUN_ID', ''),
                'task_id': os.environ.get('TM_TASK_ID', ''),
                'scope': os.environ.get('TM_SCOPE_ID', ''),
            }
        self._canonical_season = str(canonical_season_override or '').strip()
        self._response_cache = response_cache
        self._cache_ttl_seconds = (
            float(cache_ttl_seconds) if cache_ttl_seconds else None
        )
        self._http_client = TransfermarktHttpClient(
            proxy_manager=(None if lease_provider else self._proxy_manager),
            proxy=(None if lease_provider else self.proxy),
            lease_provider=lease_provider,
            traffic_ledger=traffic_ledger,
            retry_budget=retry_budget,
            lease_metadata=lease_metadata,
            lease_ttl_seconds=lease_ttl_seconds,
            rate_limiter=self._rate_limiter,
            cache=response_cache,
            resume_squad_cache=resume_squad_cache,
            request_deadline_monotonic=request_deadline_monotonic,
            timeout_seconds=12,
            circuit_failures=5,
        )
        self._last_outcome: Optional[FetchOutcome] = None
        self._fetch_records: Dict[str, Dict[str, FetchRecord]] = defaultdict(dict)
        self._career_windows: Dict[str, Dict] = {}
        self._scope_capture: Optional[Dict] = None
        self._participant_evidence: Optional[Dict] = None
        self._materialization_failure_streak = 0
        self._materialization_circuit_open = False
        self._environment_decoded_budget_started = False
        self._environment_request_budget_started = False

    @property
    def _last_endpoint_error(self) -> Optional[Dict]:
        """Legacy read-only projection of the most recent typed failure."""

        outcome = self._last_outcome
        if outcome is None or outcome.is_success:
            return None
        return {
            'label': outcome.label,
            'status': outcome.status_code,
            'outcome': outcome.status.value,
            'kind': outcome.status.value,
            'error': outcome.error,
            **dict(outcome.context),
        }

    def _resolve_scope(self, competition: str, edition_id: int | str) -> Dict:
        """Resolve one exact source scope from the central registry."""

        record = resolve_competition(
            competition,
            records=self._competition_records,
        )
        if not record.crawl_eligible:
            raise TransfermarktError(
                f'{record.competition_id}: classification blocks crawl: '
                f'{record.crawl_block_reason}'
            )
        edition = str(edition_id).strip()
        if not edition:
            raise TransfermarktError('edition_id is required')
        # A registry-planned scope states its season; without it the edition
        # id is read as a saison_id by the one rule (season.py, #1390), the
        # same fallback the runner uses — calendar saison_id 2023 is 2024.
        canonical = self._canonical_season or saison_id_to_season(
            edition, record.season_format,
        )
        return {
            'record': record,
            'competition_id': record.competition_id,
            'competition_slug': record.slug,
            'edition_id': edition,
            'season_format': record.season_format,
            'canonical_season': canonical,
            'season_year': season_window_year(
                edition, record.season_format, canonical,
            ),
            'compatibility_league': (
                record.canonical_competition_id
                or f'TM-{record.competition_id}'
            ),
            'scope_id': deterministic_scope_id(record.competition_id, edition),
        }

    def _begin_operation_budget(self, operation: str) -> None:
        decoded_env = os.environ.get('TM_DECODED_BODY_BUDGET_MB')
        request_env = os.environ.get('TM_REQUEST_BUDGET')

        if decoded_env is not None:
            # Explicit decoded budget is aggregate across every method called
            # on this scraper (the live benchmark sets the whole scope
            # cap once).
            if not self._environment_decoded_budget_started:
                self._http_client.set_decoded_body_budget(
                    int(float(decoded_env) * 1024 * 1024)
                )
                self._environment_decoded_budget_started = True
        else:
            self._http_client.set_decoded_body_budget(
                int(_DEFAULT_DECODED_BUDGET_MB[operation] * 1024 * 1024)
            )

        if request_env is not None:
            # Explicit request budget is likewise aggregate.  If only the byte
            # env is set, request limits remain per-operation instead of being
            # accidentally frozen to the first method's default.
            if not self._environment_request_budget_started:
                self._http_client.begin_request_scope(
                    request_attempt_budget=int(request_env),
                )
                self._environment_request_budget_started = True
        else:
            self._http_client.begin_request_scope(
                request_attempt_budget=_DEFAULT_REQUEST_ATTEMPT_BUDGET[operation],
            )

    def get_traffic_stats(self) -> Dict:
        """Residential-proxy bytes seen this run (#789).

        Lower bound: response-body bytes only (tls_requests gives no transport
        framing), but Transfermarkt is a JSON/HTML fetch (no browser
        sub-resources) so the body dominates the billed bytes. Shape mirrors
        ``FlareSolverrClient.get_traffic_stats`` so ``utils.proxy_traffic`` can
        consume either uniformly.
        """
        stats = self._http_client.get_traffic_stats()
        stats['endpoint_outcome_counts'] = {
            status.value: sum(
                1
                for by_source in self._fetch_records.values()
                for record in by_source.values()
                if record.status == status
            )
            for status in FetchStatus
        }
        if self._materialization_circuit_open:
            stats['circuit_state'] = 'open'
            stats['circuit_breaker_state'] = 'open'
        self._stats['requests'] = stats['request_attempts']
        self._stats['successes'] = stats['successful_attempts']
        self._stats['failures'] = stats['failed_attempts']
        return stats

    def get_fetch_outcomes(self) -> Dict[str, Dict[str, Dict]]:
        """Checkpoint records keyed by endpoint then stable source ID."""

        return {
            endpoint: {
                source_id: record.as_dict()
                for source_id, record in sorted(records.items())
            }
            for endpoint, records in sorted(self._fetch_records.items())
        }

    def get_fetch_outcomes_envelope(self) -> Dict:
        return {
            'schema_version': SCHEMA_REVISION,
            'outcomes': self.get_fetch_outcomes(),
        }

    def get_raw_capture_records(self) -> tuple[dict, ...]:
        """Metadata for every exact response committed before parsing."""

        return self._http_client.get_raw_capture_records()

    def get_raw_attempt_records(self) -> tuple[dict, ...]:
        """Immutable response/transport envelopes emitted by the HTTP client."""

        return self._http_client.get_raw_attempt_records()

    def get_cache_source_records(self) -> tuple[dict, ...]:
        return self._http_client.get_cache_source_records()

    def _competition_participants(
        self, scope: Dict, league: str, season,
    ) -> tuple[str, List[Dict], str, Optional[str]]:
        """Participants of a script-rendered competition (#1392).

        tmapi is the source; the ``/teilnehmer/`` page is the cross-check,
        the slug source and the reserve.  Returns ``(listing_status, clubs,
        source_url, body_hash)``: ``authoritative_empty`` only when BOTH
        answered and both stated no participant; ``unknown`` when neither
        proves anything — the scope then stays in the queue.
        """

        competition = scope['record']
        saison_id = scope['saison_id']
        context = {
            'league': league,
            'season': season,
            'competition_id': scope['competition_id'],
            'edition_id': scope['edition_id'],
            'scope': scope['scope_id'],
        }
        api_url = tmapi.competition_clubs_url(scope['competition_id'], saison_id)
        api_ids = tmapi.competition_clubs(
            lambda url: self._fetch_json(
                url, label='participants_api', context=context,
            ),
            scope['competition_id'],
            saison_id,
        )
        api_hash = (
            self._last_outcome.payload_hash
            if api_ids is not None and self._last_outcome is not None
            else None
        )
        page_url = _TM_BASE + _COMPETITION_PARTICIPANTS_PATH.format(
            competition_slug=competition.slug,
            competition_id=scope['competition_id'],
            year=saison_id,
        )
        page_html = self._fetch_html(
            page_url, label='teilnehmer', context=context,
        )
        page_clubs = (
            _parse_participant_table(page_html)
            if page_html is not None and _participant_page_is_for(
                page_html, scope['competition_id'], saison_id,
            )
            else None  # not this edition's participant page: no proof
        )
        if page_clubs == [] and not _participant_page_is_empty(
            page_html, scope['competition_id'], saison_id,
        ):
            page_clubs = None  # zero rows but still a table: no proof
        page_hash = (
            self._last_outcome.payload_hash
            if page_html is not None and self._last_outcome is not None
            else None
        )
        slugs = {club['club_id']: club for club in page_clubs or ()}
        evidence = {
            'saison_id': int(saison_id),
            'tmapi_url': api_url,
            'tmapi_count': None if api_ids is None else len(api_ids),
            'teilnehmer_url': page_url,
            'teilnehmer_count': None if page_clubs is None else len(page_clubs),
        }
        if api_ids is not None and page_clubs is not None:
            # Qualifying rounds may list clubs on one side only: a flag, not
            # an error (FA Cup: tmapi 124 = the main draw).
            # Ids, not counts: every difference stays auditable (#1392 B6).
            evidence['tmapi_only'] = sorted(set(api_ids) - set(slugs), key=int)
            evidence['teilnehmer_only'] = sorted(
                set(slugs) - set(api_ids), key=int,
            )
        if competition.team_type.value == 'national_team':
            # Until measured (#1392 B5) a national team's squad page is its
            # current squad, not proven to be the tournament roster.
            evidence['national_squad'] = 'kader_by_saison_id_unverified'
        self._participant_evidence = evidence

        if api_ids:
            clubs = [
                slugs.get(club_id) or {
                    'club_id': club_id,
                    'club_slug': _ID_ONLY_CLUB_SLUG,
                    'club_name': '',
                    'href': '',
                }
                for club_id in api_ids
            ]
            evidence['source'] = 'tmapi'
            return 'ok', clubs, api_url, api_hash
        if page_clubs:
            evidence['source'] = 'teilnehmer'
            return 'ok', list(page_clubs), page_url, page_hash
        if api_ids is not None and page_clubs is not None:
            evidence['source'] = 'tmapi+teilnehmer'
            return 'authoritative_empty', [], api_url, api_hash
        evidence['source'] = 'none'
        return 'unknown', [], api_url, api_hash or page_hash

    def get_participant_evidence(self) -> Optional[Dict]:
        """Both participant proofs of a script-rendered scope (#1392)."""

        if self._participant_evidence is None:
            return None
        return json.loads(json.dumps(self._participant_evidence, sort_keys=True))

    def get_scope_capture(self) -> Optional[Dict]:
        """Return listing/squad participant evidence for the exact scope."""

        if self._scope_capture is None:
            return None
        return json.loads(json.dumps(self._scope_capture, sort_keys=True))

    # -- HTTP plumbing (mirrors scrapers/sofascore/scraper.py:279 contract) --

    @staticmethod
    def _source_id(context: Optional[Dict]) -> str:
        context = context or {}
        for key in ('player_id', 'coach_id', 'club_id'):
            if context.get(key) is not None:
                return str(context[key])
        if context.get('league') is not None:
            return f"{context['league']}:{context.get('season', '')}"
        return 'global'

    def _store_fetch_outcome(
        self,
        outcome: FetchOutcome,
        *,
        row_count: int = 0,
    ) -> None:
        self._last_outcome = outcome
        source_id = self._source_id(dict(outcome.context))
        self._fetch_records[outcome.label][source_id] = FetchRecord(
            status=outcome.status,
            row_count=int(row_count),
            payload_hash=outcome.payload_hash,
            error=outcome.error,
            status_code=outcome.status_code,
            attempts=outcome.attempts,
            raw_capture_id=outcome.raw_capture_id,
            raw_body_hash=outcome.raw_body_hash,
            raw_uri=outcome.raw_uri,
            raw_fetched_at=outcome.raw_fetched_at,
            raw_attempt_envelope_id=outcome.raw_attempt_envelope_id,
            raw_attempt_envelope_ids=outcome.raw_attempt_envelope_ids,
        )

    def _circuit_open_detail(self, label: str) -> str:
        """Say what a run of failures was, not just how long it ran.

        Once the parser circuit opens every further call is refused without a
        request, so a bare counter reads like a transport outage and sends
        diagnosis after the network instead of after the parser.
        """

        if not self._materialization_circuit_open:
            return ''
        records = self._fetch_records.get(label, {})
        schema_errors = [
            record for record in records.values()
            if record.status is FetchStatus.SCHEMA_ERROR
        ]
        refused = sum(
            1 for record in records.values()
            if record.status is FetchStatus.RETRY_EXHAUSTED
        )
        first_error = next(
            (record.error for record in schema_errors if record.error),
            'not recorded',
        )
        return (
            f' — parser circuit is open: {len(schema_errors)} schema failure(s)'
            f' opened it and {refused} later call(s) were refused without a'
            f' request; first schema failure: {first_error}'
        )

    def _record_materialized_rows(
        self,
        label: str,
        context: Dict,
        row_count: int,
    ) -> None:
        source_id = self._source_id(context)
        record = self._fetch_records.get(label, {}).get(source_id)
        if record is not None:
            self._fetch_records[label][source_id] = FetchRecord(
                status=record.status,
                row_count=int(row_count),
                payload_hash=record.payload_hash,
                error=record.error,
                status_code=record.status_code,
                attempts=record.attempts,
                raw_capture_id=record.raw_capture_id,
                raw_body_hash=record.raw_body_hash,
                raw_uri=record.raw_uri,
                raw_fetched_at=record.raw_fetched_at,
                raw_attempt_envelope_id=record.raw_attempt_envelope_id,
                raw_attempt_envelope_ids=record.raw_attempt_envelope_ids,
            )
            if record.status in (FetchStatus.OK, FetchStatus.AUTHORITATIVE_EMPTY):
                self._materialization_failure_streak = 0

    def _bronze_scope_has_roster(self, league: str, season_short: str) -> bool:
        """True when Bronze already knows participants for this scope.

        #1025 guard: an edition that once had a roster cannot silently become
        authoritative-empty — that would orphan the committed rows and hide a
        source-side regression. Absent native/legacy tables count as "no
        roster" so the empty-shell path stays available during rollout, while
        real Trino/auth/network errors fail closed.
        """

        try:
            return bool(
                self._resolve_player_ids_from_bronze(league, season_short)
            )
        except Exception as exc:  # rollout: native tables may be absent
            if _is_missing_bronze_table_error(exc):
                return False
            raise

    def _bronze_club_has_roster(
        self, league: str, season_short: str, club_id: str,
    ) -> bool:
        """True when Bronze already holds squad rows for this club and season.

        #1397 guard, the per-club twin of ``_bronze_scope_has_roster``: a
        club that once had a roster cannot silently become empty — the scope
        is written with replace_partitions and would drop its committed rows.
        Absent native tables count as "no roster" (rollout), while real
        Trino/auth/network errors fail closed.
        """

        conn = None
        cur = None
        try:
            conn = self._bronze_connection()
            cur = conn.cursor()
            cur.execute(
                "SELECT 1 FROM iceberg.bronze.transfermarkt_squad_memberships "
                "WHERE league = ? AND season = ? AND club_id = ? LIMIT 1",
                (league, season_short, str(club_id)),
            )
            return bool(cur.fetchall())
        except Exception as exc:  # rollout: native tables may be absent
            if _is_missing_bronze_table_error(exc):
                return False
            raise
        finally:
            _close_quietly(cur)
            _close_quietly(conn)

    def _mark_authoritative_empty(self, label: str, context: Dict) -> None:
        """Mark a schema-valid source collection that is itself empty."""

        source_id = self._source_id(context)
        record = self._fetch_records.get(label, {}).get(source_id)
        if record is None:
            # Mirror _mark_schema_error: create the terminal record even when
            # the transport layer left none behind.
            self._fetch_records[label][source_id] = FetchRecord(
                status=FetchStatus.AUTHORITATIVE_EMPTY,
                row_count=0,
                payload_hash=None,
                error=None,
                status_code=200,
                attempts=0,
            )
        else:
            self._fetch_records[label][source_id] = FetchRecord(
                status=FetchStatus.AUTHORITATIVE_EMPTY,
                row_count=0,
                payload_hash=record.payload_hash,
                error=None,
                status_code=record.status_code,
                attempts=record.attempts,
                raw_capture_id=record.raw_capture_id,
                raw_body_hash=record.raw_body_hash,
                raw_uri=record.raw_uri,
                raw_fetched_at=record.raw_fetched_at,
                raw_attempt_envelope_id=record.raw_attempt_envelope_id,
                raw_attempt_envelope_ids=record.raw_attempt_envelope_ids,
            )
        self._materialization_failure_streak = 0

    def _mark_schema_error(
        self,
        label: str,
        context: Dict,
        error: str,
    ) -> None:
        """Convert structurally valid HTTP into an authoritative parse failure."""

        source_id = self._source_id(context)
        record = self._fetch_records.get(label, {}).get(source_id)
        if record is None:
            record = FetchRecord(
                status=FetchStatus.SCHEMA_ERROR,
                row_count=0,
                payload_hash=None,
                error=error,
                status_code=200,
                attempts=0,
            )
        else:
            record = FetchRecord(
                status=FetchStatus.SCHEMA_ERROR,
                row_count=0,
                payload_hash=record.payload_hash,
                error=error,
                status_code=record.status_code,
                attempts=record.attempts,
                raw_capture_id=record.raw_capture_id,
                raw_body_hash=record.raw_body_hash,
                raw_uri=record.raw_uri,
                raw_fetched_at=record.raw_fetched_at,
                raw_attempt_envelope_id=record.raw_attempt_envelope_id,
                raw_attempt_envelope_ids=record.raw_attempt_envelope_ids,
            )
        self._fetch_records[label][source_id] = record
        self._materialization_failure_streak += 1
        if self._materialization_failure_streak >= 5:
            self._materialization_circuit_open = True
            self._http_client.close()
        last = self._last_outcome
        if (
            last is not None
            and last.label == label
            and self._source_id(dict(last.context)) == source_id
        ):
            self._last_outcome = last.with_status(
                FetchStatus.SCHEMA_ERROR,
                error=error,
            )
        else:
            self._last_outcome = FetchOutcome(
                status=FetchStatus.SCHEMA_ERROR,
                status_code=record.status_code,
                error=error,
                attempts=record.attempts,
                label=label,
                context=context,
                payload_hash=record.payload_hash,
                raw_capture_id=record.raw_capture_id,
                raw_body_hash=record.raw_body_hash,
                raw_uri=record.raw_uri,
                raw_fetched_at=record.raw_fetched_at,
                raw_attempt_envelope_id=record.raw_attempt_envelope_id,
                raw_attempt_envelope_ids=record.raw_attempt_envelope_ids,
            )

    @staticmethod
    def _endpoint_validator(label, as_json):
        return endpoint_validator(label, as_json)

    def _fetch_endpoint_outcome(
        self,
        url: str,
        as_json: bool,
        max_attempts: int = 6,
        label: str = 'endpoint',
        context: Optional[Dict] = None,
    ) -> FetchOutcome:
        if self._materialization_circuit_open:
            outcome = FetchOutcome(
                status=FetchStatus.RETRY_EXHAUSTED,
                error='in-run parser circuit is open after five schema failures',
                label=label,
                context=context or {},
            )
            self._store_fetch_outcome(outcome)
            return outcome
        outcome = self._http_client.fetch(
            url,
            as_json=as_json,
            max_attempts=max_attempts,
            label=label,
            context=context,
            validator=self._endpoint_validator(label, as_json),
            cache_key=url if self._response_cache is not None else None,
            cache_ttl_seconds=self._cache_ttl_seconds,
            cache_generation=self._cache_generation_by_url.get(url),
        )
        self._store_fetch_outcome(outcome)
        return outcome

    def _fetch_endpoint(
        self,
        url: str,
        as_json: bool,
        max_attempts: int = 6,
        label: str = 'endpoint',
        context: Optional[Dict] = None,
    ):
        """Legacy payload/``None`` adapter over the typed fetch contract."""

        outcome = self._fetch_endpoint_outcome(
            url,
            as_json=as_json,
            max_attempts=max_attempts,
            label=label,
            context=context,
        )
        return outcome.value if outcome.status == FetchStatus.OK else None

    def _fetch_html(self, url: str, label: str = 'html', context=None) -> Optional[str]:
        return self._fetch_endpoint(url, as_json=False, label=label, context=context)

    def _fetch_json(self, url: str, label: str = 'json', context=None) -> Optional[dict]:
        return self._fetch_endpoint(url, as_json=True, label=label, context=context)

    def _track_bronze_connection(self, connection):
        owned = self.__dict__.setdefault('_owned_bronze_connections', [])
        owned.append(connection)
        return connection

    def close(self) -> None:
        owned = self.__dict__.get('_owned_bronze_connections')
        if owned:
            while owned:
                _close_quietly(owned.pop())
        _close_quietly(self.__dict__.get('_iceberg_writer'))
        self._http_client.close()
        super().close()

    # ---------------------- bronze resolver ----------------------------------

    def _bronze_connection(self):
        """Trino DB-API connection for bronze lookups (env-driven auth)."""
        import os

        import trino
        import trino.auth as trino_auth
        from scrapers.transfermarkt.writer import CommittingConnection

        user = os.environ.get('TRINO_USER', 'airflow')
        password = os.environ.get('TRINO_PASSWORD')
        session_props = {'enable_dynamic_filtering': 'false'}

        if password:
            return self._track_bronze_connection(CommittingConnection(trino.dbapi.connect(
                host=os.environ.get('TRINO_HOST', 'trino'),
                port=int(os.environ.get('TRINO_PORT', 8443)),
                user=user,
                catalog='iceberg',
                http_scheme='https',
                auth=trino_auth.BasicAuthentication(user, password),
                verify=False,
                request_timeout=300.0,
                session_properties=session_props,
            )))
        return self._track_bronze_connection(CommittingConnection(trino.dbapi.connect(
            host=os.environ.get('TRINO_HOST', 'trino'),
            port=int(os.environ.get('TRINO_PORT', 8080)),
            user=user,
            catalog='iceberg',
            request_timeout=300.0,
            session_properties=session_props,
        )))

    def _resolve_player_ids_from_bronze(
        self,
        league: str,
        season_short: str,
        limit: Optional[int] = None,
        window_offset: int = 0,
    ) -> List[str]:
        """DISTINCT player_id from native memberships, with rollout fallback.

        Mirrors ``scrapers/sofascore/scraper.py:_resolve_player_ids_from_bronze``
        — the dependent entities (``transfers``, ``mv_history``) need a fresh
        roster from the ``players`` entity before they can fan out per-player.

        ``player_id`` is a varchar Transfermarkt id, so a SQL ``ORDER BY
        player_id`` sorts lexicographically and the same ~100 ids on '1'/'2'
        win every run — ids on 3-9 are never scraped (#620). We instead sort
        the full roster numerically in Python (a ``SELECT DISTINCT`` cannot
        ``ORDER BY`` a cast expression that is not in the select list) and,
        when ``limit`` is set, return a *rotating window*: run ``window_offset``
        scrapes the next contiguous block of ``limit`` players, wrapping
        around, so the whole roster is covered over ``ceil(n/limit)`` runs and
        mv_history + transfers sample the SAME window.
        """
        native_sql = (
            "SELECT DISTINCT player_id "
            "FROM iceberg.bronze.transfermarkt_squad_memberships "
            "WHERE league = ? AND season = ?"
        )
        legacy_sql = (
            "SELECT DISTINCT player_id "
            "FROM iceberg.bronze.transfermarkt_players "
            "WHERE league = ? AND season = ?"
        )

        def _query(sql: str):
            conn = None
            cur = None
            try:
                conn = self._bronze_connection()
                cur = conn.cursor()
                cur.execute(sql, (league, season_short))
                return cur.fetchall()
            finally:
                _close_quietly(cur)
                _close_quietly(conn)

        try:
            rows = _query(native_sql)
        except Exception as exc:
            rendered = str(exc).upper()
            if not (
                'TABLE_NOT_FOUND' in rendered
                or 'DOES NOT EXIST' in rendered
                or 'NOT FOUND' in rendered
            ):
                raise TransfermarktError(
                    "native Transfermarkt roster lookup failed; refusing "
                    f"legacy fallback: {exc}"
                ) from exc
            try:
                rows = _query(legacy_sql)
            except Exception as legacy_exc:
                raise TransfermarktError(
                    f"legacy Transfermarkt roster lookup failed: {legacy_exc}"
                ) from legacy_exc
        roster = [str(row[0]) for row in rows if row and row[0]]

        # Numeric order (non-numeric ids — none expected — sort last, stably).
        roster.sort(key=lambda p: (0, int(p)) if p.isdigit() else (1, p))
        if not limit or len(roster) <= limit:
            return roster
        n = len(roster)
        start = (int(window_offset) * int(limit)) % n
        return (roster + roster)[start:start + int(limit)]

    def _resolve_coach_bios_from_bronze(self) -> Dict[str, Dict]:
        """``coach_id → {name, dob, nationality}`` from bronze, all seasons.

        Coach bios are immutable, so a profile materialised by ANY earlier
        run can be reused instead of re-fetching ~20-40 profile pages every
        cycle.  Native profile cache is queried first.  Only an explicit
        TABLE_NOT_FOUND falls back to the transitional legacy table; other
        database failures abort rather than triggering a costly mass refetch.
        """
        def _rows(sql: str):
            conn = None
            cur = None
            try:
                conn = self._bronze_connection()
                cur = conn.cursor()
                cur.execute(sql)
                return cur.fetchall()
            finally:
                _close_quietly(cur)
                _close_quietly(conn)

        native_sql = (
            "SELECT coach_id, max(name), max(dob), max(nationality) "
            "FROM iceberg.bronze.transfermarkt_coach_profiles "
            "WHERE dob IS NOT NULL OR nationality IS NOT NULL "
            "GROUP BY coach_id"
        )
        legacy_sql = (
            "SELECT coach_id, max(name), max(dob), max(nationality) "
            "FROM iceberg.bronze.transfermarkt_coaches "
            "WHERE dob IS NOT NULL OR nationality IS NOT NULL "
            "GROUP BY coach_id"
        )
        try:
            rows = _rows(native_sql)
        except Exception as exc:
            rendered = str(exc).upper()
            missing = (
                'TABLE_NOT_FOUND' in rendered
                or 'DOES NOT EXIST' in rendered
                or 'NOT FOUND' in rendered
            )
            if not missing:
                raise TransfermarktError(
                    f"native coach-profile cache lookup failed: {exc}"
                ) from exc
            logger.info("Native coach profile table absent; trying legacy cache")
            try:
                rows = _rows(legacy_sql)
            except Exception as legacy_exc:
                legacy_rendered = str(legacy_exc).upper()
                if (
                    'TABLE_NOT_FOUND' in legacy_rendered
                    or 'DOES NOT EXIST' in legacy_rendered
                    or 'NOT FOUND' in legacy_rendered
                ):
                    return {}
                raise TransfermarktError(
                    f"legacy coach-profile cache lookup failed: {legacy_exc}"
                ) from legacy_exc
        return {
            str(row[0]): {
                'name': row[1], 'dob': row[2], 'nationality': row[3],
            }
            for row in rows
            if row and row[0]
        }

    # ---------------------- read_* entry points ------------------------------

    def read_squad_data(
        self,
        league: str,
        season: int,
        limit: Optional[int] = None,
    ) -> Dict[str, pd.DataFrame]:
        """Fetch one league-season squad once and return native + legacy views.

        Native natural keys are ``(league, season, club_id, player_id)`` for
        ``memberships`` and ``(league, season, club_id, player_id,
        observed_at)`` for ``attribute_observations``.  Multi-club players keep
        every membership.  ``legacy_players`` is a pure transitional
        projection, so dual-write never repeats HTTP.
        """
        scope = self._resolve_scope(league, season)
        competition = scope['record']
        league = scope['compatibility_league']
        season_short = scope['canonical_season']
        self._begin_operation_budget('players')
        self._participant_evidence = None
        listing_url = _competition_listing_url(
            competition, scope['edition_id'],
        )
        self._scope_capture = {
            'schema_version': 1,
            'scope_id': scope['scope_id'],
            'competition_id': scope['competition_id'],
            'edition_id': scope['edition_id'],
            'competition_type': competition.competition_type.value,
            'gender': competition.gender.value,
            'team_type': competition.team_type.value,
            'age_category': competition.age_category.value,
            'listing_status': 'pending',
            'listing_source_url': listing_url,
            'listing_source_body_hash': None,
            'expected_team_ids': [],
            'observed_team_ids': [],
            'endpoint_status_by_team': {},
            'fetched_at': datetime.now(timezone.utc).isoformat(),
        }

        def _empty_bundle(
            fetch_status: Optional[str] = None,
        ) -> Dict[str, pd.DataFrame]:
            memberships = _with_metadata(
                [], SQUAD_MEMBERSHIP_COLUMNS,
                entity_type='squad_memberships', batch_id=self._batch_id,
            )
            observations = _with_metadata(
                [], PLAYER_ATTRIBUTE_OBSERVATION_COLUMNS,
                entity_type='player_attribute_observations',
                batch_id=self._batch_id,
            )
            contracts = _with_metadata(
                [], PLAYER_CONTRACT_OBSERVATION_COLUMNS,
                entity_type='player_contract_observations',
                batch_id=self._batch_id,
            )
            contracts.attrs['fetch_status'] = (
                'not_applicable'
                if competition.team_type.value == 'national_team'
                else (fetch_status or 'retry_exhausted')
            )
            legacy_players = materialize_legacy_players(
                memberships, observations,
            )
            if fetch_status is not None:
                for frame in (memberships, observations, legacy_players):
                    frame.attrs['fetch_status'] = fetch_status
            return {
                'memberships': memberships,
                'attribute_observations': observations,
                'contract_observations': contracts,
                'legacy_players': legacy_players,
            }

        participant_route = _uses_participant_api(competition)
        # A league keeps its registry edition id; a participant-route scope
        # fetches by the source saison_id of its season (season.py, #1392): a
        # registry cup edition keyed by its printed year ("2026") is 2025.
        if participant_route:
            scope['saison_id'] = season_to_saison_id(
                season_short, competition.season_format,
            )
        squad_year = (
            scope['saison_id'] if participant_route else scope['edition_id']
        )
        if participant_route:
            status, clubs, source_url, body_hash = self._competition_participants(
                scope, league, season,
            )
            self._scope_capture['listing_source_url'] = source_url
            self._scope_capture['listing_source_body_hash'] = body_hash
            self._scope_capture['fetched_at'] = (
                datetime.now(timezone.utc).isoformat()
            )
            self._record_materialized_rows(
                'listing', {'league': league, 'season': season}, len(clubs),
            )
            if status == 'authoritative_empty':
                self._scope_capture['listing_status'] = 'authoritative_empty'
                self._mark_authoritative_empty(
                    'listing', {'league': league, 'season': season},
                )
                logger.info(
                    "TM participants: %s/%s — tmapi and /teilnehmer/ both "
                    "state no participant; authoritative empty scope",
                    league, season,
                )
                return _empty_bundle(fetch_status='authoritative_empty')
            if status == 'unknown':
                # Neither source proved anything: not an empty scope.  It
                # is not committed and stays in the queue (#1392).
                self._scope_capture['listing_status'] = 'unknown'
                logger.error(
                    "%s: participants unknown for %s/%s (tmapi and "
                    "/teilnehmer/ both unproven)",
                    R0_2B_FALLBACK_MARKER, league, season,
                )
                return _empty_bundle()
        else:
            # Step 1 — exact discovered competition/edition listing → teams.
            listing_html = self._fetch_html(
                listing_url,
                label='listing',
                context={
                    'league': league,
                    'season': season,
                    'competition_id': scope['competition_id'],
                    'edition_id': scope['edition_id'],
                    'scope': scope['scope_id'],
                },
            )
            if listing_html is None:
                listing_record = self._fetch_records.get('listing', {}).get(
                    f'{league}:{season}',
                )
                self._scope_capture['listing_status'] = (
                    listing_record.status.value
                    if listing_record is not None else 'retry_exhausted'
                )
                self._scope_capture['fetched_at'] = (
                    datetime.now(timezone.utc).isoformat()
                )
                logger.error(
                    "%s: league listing fetch failed for %s/%s.",
                    R0_2B_FALLBACK_MARKER, league, season,
                )
                return _empty_bundle()

            clubs = _parse_club_listing(listing_html)
            self._scope_capture['listing_source_body_hash'] = (
                self._last_outcome.payload_hash
                if self._last_outcome is not None
                else competition.source_body_hash
            )
            self._record_materialized_rows(
                'listing', {'league': league, 'season': season}, len(clubs),
            )
            if not clubs:
                self._scope_capture['fetched_at'] = (
                    datetime.now(timezone.utc).isoformat()
                )
                if _listing_page_is_empty_shell(
                    listing_html, scope['competition_id'],
                ) and not self._bronze_scope_has_roster(league, season_short):
                    # #1025: the source shows this competition/edition with no
                    # participant listing at all — an authoritative empty scope,
                    # not selector drift. A scope that already has a Bronze
                    # roster stays on the loud schema_error path below: a
                    # populated edition cannot silently become empty.
                    self._scope_capture['listing_status'] = 'authoritative_empty'
                    self._mark_authoritative_empty(
                        'listing', {'league': league, 'season': season},
                    )
                    logger.info(
                        "TM listing: %s/%s renders no participant listing; "
                        "authoritative empty scope",
                        league, season,
                    )
                    return _empty_bundle(fetch_status='authoritative_empty')
                self._scope_capture['listing_status'] = 'schema_error'
                self._mark_schema_error(
                    'listing',
                    {'league': league, 'season': season},
                    'listing table produced zero clubs; selector/layout drift',
                )
                logger.error(
                    "%s: listing parsed zero clubs for %s/%s",
                    R0_2B_FALLBACK_MARKER, league, season,
                )
                return _empty_bundle()
        expected_team_ids = [str(club['club_id']) for club in clubs]
        self._scope_capture.update({
            'listing_status': 'ok',
            'expected_team_ids': expected_team_ids,
            'endpoint_status_by_team': {
                team_id: 'not_attempted' for team_id in expected_team_ids
            },
        })
        logger.info(
            "TM listing: %d clubs for league=%s season=%s",
            len(clubs), league, season,
        )

        # Step 2 — per-club detailed squad page → full player rows. The
        # `/plus/1` table carries the whole bio, so this is the LAST HTTP
        # hop: the former per-player profile loop (~530 req / ~58 MB
        # residential proxy per cycle) is gone.
        squad_players: List[Dict] = []
        squad_successes = 0
        clubs_attempted = 0
        for club in clubs:
            clubs_attempted += 1
            squad_url = (
                f"{_TM_BASE}"
                + _CLUB_SQUAD_PATH.format(
                    club_slug=club['club_slug'],
                    club_id=club['club_id'],
                    year=squad_year,
                )
            )
            html = self._fetch_html(
                squad_url,
                label='squad',
                context={
                    'club_id': club['club_id'],
                    'competition_id': scope['competition_id'],
                    'edition_id': scope['edition_id'],
                    'scope': scope['scope_id'],
                },
            )
            if html is None:
                record = self._fetch_records.get('squad', {}).get(
                    str(club['club_id']),
                )
                self._scope_capture['endpoint_status_by_team'][
                    str(club['club_id'])
                ] = (
                    record.status.value
                    if record is not None else 'retry_exhausted'
                )
                continue
            parsed_players = _parse_squad_page(html, club_id=club['club_id'])
            self._record_materialized_rows(
                'squad', {'club_id': club['club_id']}, len(parsed_players),
            )
            if not parsed_players:
                from bs4 import BeautifulSoup

                if _squad_page_is_empty_roster(
                    BeautifulSoup(html, 'html.parser'),
                ):
                    if not self._bronze_club_has_roster(
                        league, season_short, club['club_id'],
                    ):
                        # The manifest capture is a closed field set — log
                        # the empty roster instead of annotating the capture.
                        squad_successes += 1
                        self._scope_capture['endpoint_status_by_team'][
                            str(club['club_id'])
                        ] = 'ok'
                        self._mark_authoritative_empty(
                            'squad', {'club_id': club['club_id']},
                        )
                        logger.info(
                            "TM squad: club %s has an empty roster for this "
                            "season (data truth, counted as success)",
                            club['club_id'],
                        )
                        continue
                    logger.warning(
                        "TM squad: club %s renders an empty roster but Bronze "
                        "already holds its squad for %s/%s; refusing to "
                        "empty it (schema_error)",
                        club['club_id'], league, season_short,
                    )
                self._scope_capture['endpoint_status_by_team'][
                    str(club['club_id'])
                ] = 'schema_error'
                self._mark_schema_error(
                    'squad', {'club_id': club['club_id']},
                    'squad table produced zero players; selector/layout drift',
                )
                continue
            squad_successes += 1
            self._scope_capture['endpoint_status_by_team'][
                str(club['club_id'])
            ] = 'ok'
            payload_hash = (
                self._last_outcome.payload_hash
                if self._last_outcome is not None else None
            )
            for p in parsed_players:
                p['current_club_name'] = club['club_name']
                p['club_slug'] = club['club_slug']
                p['_source_url'] = squad_url
                p['_source_body_hash'] = payload_hash
                p['_source_fetched_at'] = (
                    self._last_outcome.raw_fetched_at
                    if self._last_outcome is not None else None
                )
                squad_players.append(p)
            # Smoke/dry-run limits must stop paid traversal as soon as enough
            # rows exist, rather than downloading every remaining club page.
            if limit and len(squad_players) >= int(limit):
                break

        self._scope_capture['observed_team_ids'] = [
            team_id for team_id in expected_team_ids
            if self._scope_capture['endpoint_status_by_team'][team_id] == 'ok'
        ]
        self._scope_capture['fetched_at'] = datetime.now(timezone.utc).isoformat()

        if not squad_players:
            logger.warning(
                "%s: zero players harvested across %d clubs.",
                R0_2B_FALLBACK_MARKER, len(clubs),
            )
            return _empty_bundle()

        # A partial squad sweep would be saved with replace_partitions and
        # shrink the bronze partition — abort instead (#484 semantics, moved
        # from the former profile loop to the squad loop).
        if squad_successes < _MIN_SUCCESS_RATIO * clubs_attempted:
            raise PartialScrapeError(
                f"only {squad_successes}/{clubs_attempted} squad pages fetched "
                f"(< {_MIN_SUCCESS_RATIO:.0%}) — aborting to protect "
                f"existing partition"
            )

        if limit:
            squad_players = squad_players[: int(limit)]

        logger.info("TM squad pages → %d players", len(squad_players))

        observed_at = datetime.utcnow()
        membership_rows: List[Dict] = []
        observation_rows: List[Dict] = []
        contract_rows: List[Dict] = []
        for sp in squad_players:
            lineage = {
                'source_competition_id': scope['competition_id'],
                'source_edition_id': scope['edition_id'],
                'source_url': sp.get('_source_url') or competition.source_url,
                'source_body_hash': (
                    sp.get('_source_body_hash') or competition.source_body_hash
                ),
                'fetched_at': (
                    datetime.fromisoformat(sp['_source_fetched_at'].replace('Z', '+00:00'))
                    .astimezone(timezone.utc).replace(tzinfo=None)
                    if sp.get('_source_fetched_at') else observed_at
                ),
                'parser_revision': contract_parser_revision(sp),
                'schema_revision': SCHEMA_REVISION,
                'cycle_id': os.environ.get('TM_RUN_ID', self._batch_id),
                'scope_id': scope['scope_id'],
            }
            membership_rows.append({
                'competition_id': scope['competition_id'],
                'edition_id': scope['edition_id'],
                'league': league,
                'season': season_short,
                'club_id': str(sp['club_id']),
                'club_slug': sp.get('club_slug'),
                'club_name': sp.get('current_club_name'),
                'player_id': str(sp['player_id']),
                'player_slug': sp.get('player_slug'),
                'player_name': sp.get('name'),
                'observed_at': observed_at,
                **lineage,
                **{field: sp.get(field) for field in SQUAD_CONTEXT_FIELDS},
            })
            observation_rows.append({
                'player_id': sp['player_id'],
                'player_slug': sp['player_slug'],
                'name': sp['name'],
                'position': sp.get('position'),
                'dob': sp.get('dob'),
                'age': sp.get('age'),
                'height_cm': sp.get('height_cm'),
                'foot': sp.get('foot'),
                'nationality': sp.get('nationality'),
                'contract_until': sp.get('contract_until'),
                'market_value_eur': sp.get('market_value_eur'),
                'league': league,
                'season': season_short,
                'competition_id': scope['competition_id'],
                'edition_id': scope['edition_id'],
                'club_id': str(sp['club_id']),
                'club_name': sp.get('current_club_name'),
                'observed_at': observed_at,
                **lineage,
            })
            if competition.team_type.value == 'club':
                contract_rows.append({
                    'competition_id': scope['competition_id'],
                    'edition_id': scope['edition_id'],
                    'team_id': str(sp['club_id']),
                    'team_name': sp.get('current_club_name'),
                    'player_id': str(sp['player_id']),
                    'contract_until': sp.get('contract_until'),
                    'observed_at': observed_at,
                    'applicability_status': contract_status(sp),
                    'source_url': lineage['source_url'],
                    'source_body_hash': lineage['source_body_hash'],
                    'fetched_at': lineage['fetched_at'],
                    'parser_revision': lineage['parser_revision'],
                    'schema_revision': SCHEMA_REVISION,
                    'cycle_id': lineage['cycle_id'],
                    'scope_id': scope['scope_id'],
                })
        memberships = _with_metadata(
            membership_rows, SQUAD_MEMBERSHIP_COLUMNS,
            entity_type='squad_memberships', batch_id=self._batch_id,
            ingested_at=observed_at,
        ).drop_duplicates([
            'competition_id', 'edition_id', 'club_id', 'player_id',
        ])
        observations = _with_metadata(
            observation_rows, PLAYER_ATTRIBUTE_OBSERVATION_COLUMNS,
            entity_type='player_attribute_observations', batch_id=self._batch_id,
            ingested_at=observed_at,
        ).drop_duplicates(
            [
                'competition_id', 'edition_id', 'club_id', 'player_id',
                'observed_at',
            ]
        )
        contracts = _with_metadata(
            contract_rows, PLAYER_CONTRACT_OBSERVATION_COLUMNS,
            entity_type='player_contract_observations', batch_id=self._batch_id,
            ingested_at=observed_at,
        ).drop_duplicates([
            'competition_id', 'edition_id', 'team_id', 'player_id',
            'observed_at',
        ])
        contracts.attrs['fetch_status'] = (
            'ok' if competition.team_type.value == 'club' else 'not_applicable'
        )
        legacy = materialize_legacy_players(memberships, observations)

        logger.info(
            "Materialised %d transfermarkt players (league=%s season=%s)",
            len(memberships), league, season,
        )
        return {
            'memberships': memberships,
            'attribute_observations': observations,
            'contract_observations': contracts,
            'legacy_players': legacy,
        }

    def read_squad_memberships(
        self,
        league: str,
        season: int,
        limit: Optional[int] = None,
        squad_data: Optional[Dict[str, pd.DataFrame]] = None,
    ) -> pd.DataFrame:
        """Return native membership grain without a second fetch when bundled."""

        data = squad_data or self.read_squad_data(league, season, limit)
        return data['memberships']

    def read_player_attribute_observations(
        self,
        league: str,
        season: int,
        limit: Optional[int] = None,
        squad_data: Optional[Dict[str, pd.DataFrame]] = None,
    ) -> pd.DataFrame:
        data = squad_data or self.read_squad_data(league, season, limit)
        return data['attribute_observations']

    def read_player_contract_observations(
        self,
        league: str,
        season: int,
        limit: Optional[int] = None,
        squad_data: Optional[Dict[str, pd.DataFrame]] = None,
    ) -> pd.DataFrame:
        """Return contract facts from the same paid squad responses."""

        data = squad_data or self.read_squad_data(league, season, limit)
        return data['contract_observations']

    def read_players(
        self,
        league: str,
        season: int,
        limit: Optional[int] = None,
    ) -> pd.DataFrame:
        """Legacy adapter; one squad fetch, then a pure one-player projection."""

        return self.read_squad_data(league, season, limit)['legacy_players']

    def read_coach_data(
        self,
        league: str,
        season: int,
        limit: Optional[int] = None,
        *,
        clubs: Optional[List[Dict]] = None,
        memberships: Optional[pd.DataFrame] = None,
        coach_profile_cache: Optional[Mapping[str, Mapping]] = None,
    ) -> Dict[str, pd.DataFrame]:
        """Return global coach profiles/stints plus one legacy projection.

        Natural keys are ``coach_id`` for profiles and
        ``(club_id, coach_id, appointed_date, left_date)`` for stints.  Passing
        the native squad ``memberships`` reuses club ids/slugs and eliminates a
        duplicate league-listing request.  ``coach_profile_cache`` is an
        optional public injection point: ``None`` resolves persisted Bronze,
        while an explicit mapping (including ``{}`` for a cold-cache GET-only
        benchmark) performs no Trino cache lookup.
        """
        scope = self._resolve_scope(league, season)
        competition = scope['record']
        league = scope['compatibility_league']
        # A stint is dated, so the window it must overlap is the season the
        # registry states — never the saison_id, which the source offsets from
        # it for calendar leagues.
        season = scope['season_year']
        self._begin_operation_budget('coaches')

        def _empty_bundle(
            fetch_status: Optional[str] = None,
        ) -> Dict[str, pd.DataFrame]:
            profiles = _with_metadata(
                [], COACH_PROFILE_COLUMNS,
                entity_type='coach_profiles', batch_id=self._batch_id,
            )
            stints = _with_metadata(
                [], COACH_STINT_COLUMNS,
                entity_type='coach_stints', batch_id=self._batch_id,
            )
            legacy_coaches = materialize_legacy_coaches(
                profiles, stints, league, season,
                scope['season_format'],
            )
            if fetch_status is not None:
                for frame in (profiles, stints, legacy_coaches):
                    frame.attrs['fetch_status'] = fetch_status
            return {
                'profiles': profiles,
                'stints': stints,
                'legacy_coaches': legacy_coaches,
            }

        # Step 1 — use the already-fetched squad membership dimension when
        # available.  Only the standalone legacy call needs a league listing.
        if clubs is None and memberships is not None and not memberships.empty:
            club_columns = ['club_id', 'club_slug', 'club_name']
            reusable = memberships.reindex(columns=club_columns).drop_duplicates('club_id')
            clubs = [
                {
                    'club_id': str(row['club_id']),
                    'club_slug': row['club_slug'],
                    'club_name': row['club_name'],
                }
                for _, row in reusable.iterrows()
                if pd.notna(row['club_id']) and pd.notna(row['club_slug'])
            ]
        if clubs is None:
            listing_url = _competition_listing_url(
                competition, scope['edition_id'],
            )
            listing_html = self._fetch_html(
                listing_url, label='listing',
                context={
                    'league': league,
                    'season': season,
                    'competition_id': scope['competition_id'],
                    'edition_id': scope['edition_id'],
                    'scope': scope['scope_id'],
                },
            )
            if listing_html is None:
                logger.error(
                    "%s: league listing fetch failed for coaches %s/%s.",
                    R0_2B_FALLBACK_MARKER, league, season,
                )
                return _empty_bundle()
            clubs = _parse_club_listing(listing_html)
            self._record_materialized_rows(
                'listing', {'league': league, 'season': season}, len(clubs),
            )
            if not clubs:
                if _listing_page_is_empty_shell(
                    listing_html, scope['competition_id'],
                ) and not self._bronze_scope_has_roster(
                    league, scope['canonical_season'],
                ):
                    # #1025: same empty-shell competition page as in
                    # read_squad_data — an authoritative empty scope.
                    self._mark_authoritative_empty(
                        'listing', {'league': league, 'season': season},
                    )
                    logger.info(
                        "TM coaches: %s/%s renders no participant listing; "
                        "authoritative empty scope",
                        league, season,
                    )
                    return _empty_bundle(fetch_status='authoritative_empty')
                self._mark_schema_error(
                    'listing', {'league': league, 'season': season},
                    'listing table produced zero clubs; selector/layout drift',
                )
                return _empty_bundle()
        else:
            clubs = list(clubs)
        if limit:
            clubs = clubs[: int(limit)]
        logger.info("TM coaches: %d clubs for %s/%s", len(clubs), league, season)

        # Step 2 — per-club trainer-history page → every manager whose tenure
        # overlaps the season (issue #619). The old staff snapshot kept only the
        # end-of-season head coach, missing mid-season replacements and
        # caretakers; the history page lists them all with appointed/left dates.
        # Dedup coach_id per club so Step 3 fetches each bio once.
        win_start, win_end = _season_window(
            season, scope['season_format'],
        )
        managers: List[Dict] = []
        stint_rows: List[Dict] = []
        history_successes = 0
        for club in clubs:
            history_url = (
                f"{_TM_BASE}"
                + _CLUB_COACH_HISTORY_PATH.format(
                    club_slug=club['club_slug'],
                    club_id=club['club_id'],
                )
            )
            html = self._fetch_html(
                history_url, label='coach_history',
                context={'club_id': club['club_id']},
            )
            if html is None:
                continue
            parsed_stints = _parse_coach_history(html, club_id=club['club_id'])
            history_hash = (
                self._last_outcome.payload_hash
                if self._last_outcome is not None else None
            )
            history_fetched_at = datetime.utcnow()
            self._record_materialized_rows(
                'coach_history', {'club_id': club['club_id']}, len(parsed_stints),
            )
            if not parsed_stints:
                if _coach_history_page_is_empty(html):
                    # Nobody on record is an answer, not a failed page: count
                    # it as covered so one amateur club cannot drag the scope
                    # under the 90% floor (#1051).
                    self._mark_authoritative_empty(
                        'coach_history', {'club_id': club['club_id']},
                    )
                    history_successes += 1
                    continue
                self._mark_schema_error(
                    'coach_history', {'club_id': club['club_id']},
                    'coach-history table produced zero dated stints',
                )
                continue
            history_successes += 1
            seen_coach: set = set()
            for stint in parsed_stints:
                stint_rows.append({
                    **stint,
                    'club_name': club.get('club_name'),
                    'source_competition_id': scope['competition_id'],
                    'source_edition_id': scope['edition_id'],
                    'source_url': history_url,
                    'source_body_hash': history_hash,
                    'fetched_at': history_fetched_at,
                    'parser_revision': PARSER_REVISION,
                    'schema_revision': SCHEMA_REVISION,
                    'cycle_id': os.environ.get('TM_RUN_ID', self._batch_id),
                    'scope_id': scope['scope_id'],
                })
                if not _stint_overlaps_season(stint, win_start, win_end):
                    continue
                if stint['coach_id'] in seen_coach:
                    continue
                seen_coach.add(stint['coach_id'])
                managers.append({
                    'coach_id': stint['coach_id'],
                    'coach_slug': stint['coach_slug'],
                    'name': stint['name'],
                    'role': stint['role'],
                    'club_id': stint['club_id'],
                    'current_club_name': club['club_name'],
                    # The club's history page is what proves this coach worked
                    # here; a profile fetch, when it succeeds, supersedes it.
                    '_source_url': history_url,
                    '_source_body_hash': history_hash,
                })

        if not managers:
            logger.warning(
                "%s: zero coaches harvested across %d clubs.",
                R0_2B_FALLBACK_MARKER, len(clubs),
            )
            # A valid page can have no season-overlapping coach while still
            # yielding authoritative historical stints.
            if not stint_rows:
                return _empty_bundle()

        if clubs and history_successes < _MIN_SUCCESS_RATIO * len(clubs):
            raise PartialScrapeError(
                f"only {history_successes}/{len(clubs)} coach-history pages "
                f"fetched (< {_MIN_SUCCESS_RATIO:.0%})"
            )

        logger.info(
            "TM trainer-history → %d in-season coaches to enrich", len(managers)
        )

        # Step 3 — per-coach profile page → dob + nationality. Coach bios
        # are immutable, so profiles already materialised in bronze (any
        # season) are reused instead of re-fetched — a typical cycle
        # downloads only genuinely new appointments (proxy-traffic fix).
        if coach_profile_cache is None:
            known_bios = self._resolve_coach_bios_from_bronze()
        else:
            # An identity row carries no bio, so it is not one to reuse.
            known_bios = {
                str(coach_id): dict(profile)
                for coach_id, profile in coach_profile_cache.items()
                if profile.get('dob') is not None
                or profile.get('nationality') is not None
            }
        resolved_bios: Dict[str, Dict] = dict(known_bios)
        unique_managers = list({
            str(manager['coach_id']): manager for manager in managers
        }.values())
        profile_rows: List[Dict] = []
        consecutive_failures = 0
        successes = 0
        attempted = 0
        reused = 0
        for idx, mgr in enumerate(unique_managers, start=1):
            bio = resolved_bios.get(mgr['coach_id'])
            if bio is not None:
                reused += 1
            else:
                attempted += 1
                profile_url = (
                    f"{_TM_BASE}"
                    + _COACH_PROFILE_PATH.format(
                        coach_slug=mgr['coach_slug'], coach_id=mgr['coach_id'],
                    )
                )
                payload = self._fetch_html(
                    profile_url, label='coach_profile',
                    context={'coach_id': mgr['coach_id']},
                )
                if payload is None:
                    consecutive_failures += 1
                    if consecutive_failures >= _MAX_CONSECUTIVE_FAILURES:
                        raise ConsecutiveFailureError(
                            f"{consecutive_failures} consecutive coach-profile "
                            f"failures at {idx}/{len(unique_managers)} — aborting to "
                            f"protect existing partition"
                        )
                    # His history page named him, so he existed here whether or
                    # not his bio page answered.  The row states the identity
                    # and leaves the bio empty; ``_resolve_coach_bios_from_bronze``
                    # reads no bio out of it, so the next cycle refetches.
                    bio = {}
                else:
                    consecutive_failures = 0
                    successes += 1
                    bio = _parse_coach_profile(payload, mgr['coach_id']) or {}
                    mgr['_source_url'] = profile_url
                    mgr['_source_body_hash'] = (
                        self._last_outcome.payload_hash
                        if self._last_outcome is not None else None
                    )
                    self._record_materialized_rows(
                        'coach_profile', {'coach_id': mgr['coach_id']},
                        1 if bio else 0,
                    )
                resolved_bios[mgr['coach_id']] = bio
            profile_rows.append({
                'coach_id': mgr['coach_id'],
                'coach_slug': mgr['coach_slug'],
                'name': bio.get('name') or mgr['name'],
                'dob': bio.get('dob'),
                'nationality': bio.get('nationality'),
                'source_competition_id': scope['competition_id'],
                'source_edition_id': scope['edition_id'],
                'source_url': (
                    mgr.get('_source_url') or competition.source_url
                ),
                'source_body_hash': (
                    mgr.get('_source_body_hash') or competition.source_body_hash
                ),
                'fetched_at': datetime.utcnow(),
                'parser_revision': PARSER_REVISION,
                'schema_revision': SCHEMA_REVISION,
                'cycle_id': os.environ.get('TM_RUN_ID', self._batch_id),
                'scope_id': scope['scope_id'],
            })

        if reused:
            logger.info(
                "coach bios reused from bronze: %d/%d", reused, len(unique_managers),
            )

        if not profile_rows and not stint_rows:
            logger.warning(
                "%s: zero coach_profile rows materialised.",
                R0_2B_FALLBACK_MARKER,
            )
            return _empty_bundle()

        if attempted and successes < _MIN_SUCCESS_RATIO * attempted:
            raise PartialScrapeError(
                f"only {successes}/{attempted} coach profiles fetched "
                f"(< {_MIN_SUCCESS_RATIO:.0%}) — aborting to protect partition"
            )

        ingested_at = datetime.utcnow()
        profiles = _with_metadata(
            profile_rows, COACH_PROFILE_COLUMNS,
            entity_type='coach_profiles', batch_id=self._batch_id,
            ingested_at=ingested_at,
        ).sort_values('coach_id', kind='mergesort').drop_duplicates(
            'coach_id', keep='first',
        )
        stints = _with_metadata(
            stint_rows, COACH_STINT_COLUMNS,
            entity_type='coach_stints', batch_id=self._batch_id,
            ingested_at=ingested_at,
        ).drop_duplicates(
            ['club_id', 'coach_id', 'appointed_date', 'left_date']
        )
        legacy = materialize_legacy_coaches(
            profiles, stints, league, season, scope['season_format'],
        )

        logger.info(
            "Materialised %d transfermarkt coaches (league=%s season=%s)",
            len(legacy), league, season,
        )
        return {
            'profiles': profiles,
            'stints': stints,
            'legacy_coaches': legacy,
        }

    def read_coach_profiles(
        self,
        league: str,
        season: int,
        limit: Optional[int] = None,
        coach_data: Optional[Dict[str, pd.DataFrame]] = None,
        **kwargs,
    ) -> pd.DataFrame:
        data = coach_data or self.read_coach_data(
            league, season, limit, **kwargs,
        )
        return data['profiles']

    def read_coach_stints(
        self,
        league: str,
        season: int,
        limit: Optional[int] = None,
        coach_data: Optional[Dict[str, pd.DataFrame]] = None,
        **kwargs,
    ) -> pd.DataFrame:
        data = coach_data or self.read_coach_data(
            league, season, limit, **kwargs,
        )
        return data['stints']

    def read_coaches(
        self,
        league: str,
        season: int,
        limit: Optional[int] = None,
    ) -> pd.DataFrame:
        """Legacy adapter over one native coach bundle fetch."""

        return self.read_coach_data(league, season, limit)['legacy_coaches']

    def get_career_window(self, endpoint: str) -> Optional[Dict]:
        """Return the admitted career keys, including attempts that failed."""
        window = self._career_windows.get(endpoint)
        if window is None:
            return None
        return {
            key: list(value) if isinstance(value, list) else value
            for key, value in window.items()
        }

    def _read_player_endpoint_rows(
        self,
        *,
        league: str,
        season: int,
        player_ids: Optional[List[str]],
        limit: Optional[int],
        window_offset: int,
        label: str,
        path_template: str,
        parser,
        columns: List[str],
        entity_type: str,
        decoded_body_soft_stop_bytes: Optional[int] = None,
    ) -> pd.DataFrame:
        """Shared per-player fan-out with completeness and early-stop guards."""

        self._career_windows.pop(label, None)
        if decoded_body_soft_stop_bytes is not None and decoded_body_soft_stop_bytes <= 0:
            raise ValueError('decoded body soft stop must be positive')
        scope = self._resolve_scope(league, season)
        league = scope['compatibility_league']
        season_short = scope['canonical_season']
        if player_ids is None:
            player_ids = self._resolve_player_ids_from_bronze(
                league, season_short, limit=limit, window_offset=window_offset,
            )
        if not player_ids:
            logger.warning(
                "%s: no player_ids resolved for %s (%s/%s).",
                R0_2B_FALLBACK_MARKER, label, league, season_short,
            )
            return _with_metadata(
                [], columns, entity_type=entity_type, batch_id=self._batch_id,
            )
        selected_ids = list(dict.fromkeys(str(pid) for pid in player_ids))
        if limit:
            selected_ids = selected_ids[: int(limit)]

        window = {
            'requested_ids': selected_ids,
            'attempted_ids': [],
            'deferred_ids': list(selected_ids),
            'stop_reason': 'window_complete',
            'decoded_body_soft_stop_bytes': decoded_body_soft_stop_bytes,
        }
        if decoded_body_soft_stop_bytes is not None:
            self._career_windows[label] = window

        rows: List[Dict] = []
        consecutive_failures = 0
        successes = 0
        required_successes = int(math.ceil(_MIN_SUCCESS_RATIO * len(selected_ids)))
        for idx, pid in enumerate(selected_ids, start=1):
            from .history_portion import enabled as history_enabled, career_admitted
            if decoded_body_soft_stop_bytes is not None and history_enabled() and not career_admitted(self._http_client):
                window['stop_reason'] = 'portion_boundary'
                if not window['attempted_ids']:
                    from .history_portion import HistoryContinuation
                    raise HistoryContinuation('no room for another complete career')
                required_successes = int(math.ceil(_MIN_SUCCESS_RATIO * len(window['attempted_ids'])))
                break
            if decoded_body_soft_stop_bytes is not None:
                decoded = self._http_client.get_traffic_stats().get(
                    'decoded_response_body_bytes',
                )
                if not isinstance(decoded, int) or decoded < 0:
                    raise TransfermarktError('career window decoded telemetry unavailable')
                if decoded >= decoded_body_soft_stop_bytes:
                    window['stop_reason'] = 'decoded_body_soft_stop'
                    if not window['attempted_ids']:
                        raise PartialScrapeError('no career requests admitted before decoded soft stop')
                    required_successes = int(math.ceil(
                        _MIN_SUCCESS_RATIO * len(window['attempted_ids']),
                    ))
                    break
            window['attempted_ids'].append(pid)
            window['deferred_ids'] = selected_ids[idx:]
            url = f"{_TM_BASE}" + path_template.format(player_id=pid)
            payload = self._fetch_json(
                url, label=label, context={
                    'player_id': pid,
                    'competition_id': scope['competition_id'],
                    'edition_id': scope['edition_id'],
                    'scope': scope['scope_id'],
                },
            )
            if payload is None:
                consecutive_failures += 1
                if consecutive_failures >= _MAX_CONSECUTIVE_FAILURES:
                    raise ConsecutiveFailureError(
                        f"{consecutive_failures} consecutive {label} "
                        f"failures at {idx}/{len(selected_ids)} — aborting "
                        f"to protect existing partition"
                        + self._circuit_open_detail(label)
                    )
            else:
                source_field = (
                    'list'
                    if label in {'mv_history', 'market_value_points'}
                    else 'transfers'
                )
                source_rows = payload.get(source_field)
                try:
                    parsed_rows = parser(payload, pid)
                except Exception as exc:  # parser failures are typed schema drift
                    parsed_rows = []
                    collection_error = (
                        f'parser raised {type(exc).__name__}: {exc}'
                    )
                else:
                    collection_error = _career_collection_error(
                        label, pid, source_rows, parsed_rows,
                    )

                if collection_error is not None:
                    consecutive_failures += 1
                    self._mark_schema_error(
                        label, {'player_id': pid}, collection_error,
                    )
                    if consecutive_failures >= _MAX_CONSECUTIVE_FAILURES:
                        raise ConsecutiveFailureError(
                            f"{consecutive_failures} consecutive {label} parser "
                            f"failures at {idx}/{len(selected_ids)}"
                        )
                elif source_rows == []:
                    consecutive_failures = 0
                    successes += 1
                    self._mark_authoritative_empty(
                        label, {'player_id': pid},
                    )
                else:
                    consecutive_failures = 0
                    successes += 1
                    fetched_at = datetime.utcnow()
                    payload_hash = (
                        self._last_outcome.payload_hash
                        if self._last_outcome is not None else None
                    )
                    for row in parsed_rows:
                        row.update({
                            'source_competition_id': scope['competition_id'],
                            'source_edition_id': scope['edition_id'],
                            'source_url': url,
                            'source_body_hash': payload_hash,
                            'fetched_at': fetched_at,
                            'parser_revision': PARSER_REVISION,
                            'schema_revision': SCHEMA_REVISION,
                            'cycle_id': os.environ.get(
                                'TM_RUN_ID', self._batch_id,
                            ),
                            'scope_id': scope['scope_id'],
                        })
                    rows.extend(parsed_rows)
                    self._record_materialized_rows(
                        label, {'player_id': pid}, len(parsed_rows),
                    )

            remaining = len(selected_ids) - idx
            if successes + remaining < required_successes:
                # The 90% target is mathematically unreachable.  Do not spend
                # paid traffic on requests that cannot make the run writable.
                if successes:
                    raise PartialScrapeError(
                        f"only {successes}/{idx} {label} payloads fetched and "
                        f"{remaining} remain; {_MIN_SUCCESS_RATIO:.0%} target "
                        "is unreachable"
                    )
                break
            if idx % 50 == 0:
                logger.info("%s progress: %d/%d", label, idx, len(selected_ids))

        if successes and successes < required_successes:
            raise PartialScrapeError(
                f"only {successes}/{len(window['attempted_ids'])} {label} payloads "
                f"fetched (< {_MIN_SUCCESS_RATIO:.0%}) — aborting to protect "
                "existing partition"
            )
        frame = _with_metadata(
            rows, columns, entity_type=entity_type, batch_id=self._batch_id,
        )
        return frame

    def read_market_value_points(
        self,
        league: str,
        season: int,
        player_ids: Optional[List[str]] = None,
        limit: Optional[int] = None,
        window_offset: int = 0,
        *,
        decoded_body_soft_stop_bytes: Optional[int] = None,
    ) -> pd.DataFrame:
        """Return global market-value facts keyed by ``(player_id, mv_date)``.

        ``league``/``season`` select the roster only and are intentionally not
        copied into the global output.
        """
        self._begin_operation_budget('market_value_history')
        df = self._read_player_endpoint_rows(
            league=league,
            season=season,
            player_ids=player_ids,
            limit=limit,
            window_offset=window_offset,
            label='market_value_points',
            path_template=_PLAYER_MV_HISTORY_PATH,
            parser=_parse_mv_history,
            columns=MARKET_VALUE_POINT_COLUMNS,
            entity_type='market_value_points',
            decoded_body_soft_stop_bytes=decoded_body_soft_stop_bytes,
        )
        if not df.empty:
            df = df.sort_values(
                ['player_id', 'mv_date'], kind='mergesort',
            ).drop_duplicates(['player_id', 'mv_date'], keep='last')
        logger.info(
            "Materialised %d mv_history rows for %d players",
            len(df), df['player_id'].nunique() if not df.empty else 0,
        )
        return df

    def read_market_value_history(
        self,
        league: str,
        season: int,
        player_ids: Optional[List[str]] = None,
        limit: Optional[int] = None,
        window_offset: int = 0,
        *,
        decoded_body_soft_stop_bytes: Optional[int] = None,
    ) -> pd.DataFrame:
        """Legacy adapter over global market-value points."""

        points = self.read_market_value_points(
            league, season, player_ids, limit, window_offset,
            decoded_body_soft_stop_bytes=decoded_body_soft_stop_bytes,
        )
        scope = self._resolve_scope(league, season)
        return materialize_legacy_market_value_history(
            points, scope['compatibility_league'], scope['season_year'],
            scope['season_format'],
        )

    def read_transfer_events(
        self,
        league: str,
        season: int,
        player_ids: Optional[List[str]] = None,
        limit: Optional[int] = None,
        window_offset: int = 0,
        *,
        decoded_body_soft_stop_bytes: Optional[int] = None,
    ) -> pd.DataFrame:
        """Return global transfer facts keyed by globally unique transfer_id.

        ``event_season`` is derived only from the payload/date and is never
        overwritten by the requested roster season.
        """
        self._begin_operation_budget('transfers')
        df = self._read_player_endpoint_rows(
            league=league,
            season=season,
            player_ids=player_ids,
            limit=limit,
            window_offset=window_offset,
            label='transfer_events',
            path_template=_PLAYER_TRANSFERS_PATH,
            parser=_parse_transfers,
            columns=TRANSFER_EVENT_COLUMNS,
            entity_type='transfer_events',
            decoded_body_soft_stop_bytes=decoded_body_soft_stop_bytes,
        )
        if not df.empty:
            df = df.sort_values(
                ['transfer_id', 'player_id'], kind='mergesort',
            ).drop_duplicates('transfer_id', keep='last')
        logger.info(
            "Materialised %d transfer rows for %d players",
            len(df), df['player_id'].nunique() if not df.empty else 0,
        )
        return df

    def read_transfers(
        self,
        league: str,
        season: int,
        player_ids: Optional[List[str]] = None,
        limit: Optional[int] = None,
        window_offset: int = 0,
        *,
        decoded_body_soft_stop_bytes: Optional[int] = None,
    ) -> pd.DataFrame:
        """Legacy adapter over global transfer events."""

        events = self.read_transfer_events(
            league, season, player_ids, limit, window_offset,
            decoded_body_soft_stop_bytes=decoded_body_soft_stop_bytes,
        )
        scope = self._resolve_scope(league, season)
        return materialize_legacy_transfers(
            events, scope['compatibility_league'], scope['season_year'],
            scope['season_format'],
        )

    # ---------------------- BaseScraper contract -----------------------------

    def scrape_all(self) -> Dict[str, str]:
        """Anchor entity only — ``read_players``.

        ``read_transfers`` / ``read_market_value_history`` depend on a fresh
        ``bronze.transfermarkt_players`` table and are orchestrated by
        ``dags/scripts/run_transfermarkt_scraper.py`` as separate runs.
        """
        results: Dict[str, str] = {}
        for league in self.leagues:
            for season in self.seasons:
                df = self.read_players(league=league, season=season)
                if df.empty:
                    continue
                # Completeness guard (#513): refuse a replace that would shrink
                # the partition below 90% of the existing distinct players.
                table_path = self.save_to_iceberg(
                    df,
                    'transfermarkt_players',
                    partition_cols=['league', 'season'],
                    replace_partitions=['league', 'season'],
                    min_replace_ratio=0.9,
                    replace_guard_key='player_id',
                )
                results[f'players_{league}_{season}'] = table_path
        return results
