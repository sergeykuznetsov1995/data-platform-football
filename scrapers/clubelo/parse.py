"""Fail-closed parsers of clubelo.com pages (#1462).

Ported from the review prototype (``/root/clubelo-review-20260924/proto_parse.py``).
Every parser either returns fully parsed data or raises ``LayoutChanged``:
the site was rebuilt recently and keeps changing, so a page that does not look
exactly as expected must not be half-written (R-54). The raw page is stored
before parsing, so a fixed parser can re-read it later.
"""

from __future__ import annotations

import ast
import json
import math
import re
from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Any, Dict, List, Optional, Tuple

from lxml import etree, html as lxml_html

MATCH_TABLE_COLUMNS = 14
_INT32_MIN, _INT32_MAX = -2_147_483_648, 2_147_483_647
_INT64_MAX = 9_223_372_036_854_775_807
# Positional parse: the 14 headers must be exactly these, in this order. The
# first one is "<year> Date" (the year span changes), so only "Date" is fixed.
MATCH_TABLE_HEADERS = (
    "Date", "H/A", "Opponent", "Prior Δ", "HFA", "Elo %", "FT", "ET", "P",
    "Game Δ", "Post-Game Δ", "Elo +/-", "New Elo", "New Rank",
)
MATCH_ROW_CELLS = (6, 14)  # 6 = fixture without a result, 14 = played match

_H1_HREF = re.compile(r'<h1><a href="/(\d{4}-\d{2}-\d{2})/([^"]+)">')
_H1_HREF_EXACT = re.compile(r"/(\d{4}-\d{2}-\d{2})/([^\"]+)")
_HEADER_LINE = re.compile(
    # The club header lives in its own <p> (after lxml repairs the nested
    # "Spain, <p>Elo: ..." markup into siblings). The "(Best: N, reached
    # on D)" block is either complete or absent (clubs without a recorded
    # best, observed 2026-11-21). fullmatch over that paragraph alone
    # fails closed on ANY remnant — case ("best:"), punctuation or a
    # missing paren cannot hide behind the match like they could in a
    # whole-document search (Astra review rounds 1–2).
    r"Elo:\s*(-?\d+)"
    r"(?:\s*\(Best:\s*(-?\d+),\s*reached on (\d{4}-\d{2}-\d{2})\))?"
    r"(?:,\s*Golo:\s*(-?\d+(?:\.\d+)?))?"
)
_VEGA_MARKER = "var vegaJson = "
_NUMBER = re.compile(r"\A-?\d+(?:\.\d+)?\Z")
_INT_EXACT = re.compile(r"\A-?\d+\Z")
_VALUE_SIGMA = re.compile(r"\A(-?\d+(?:\.\d+)?)(?:\s*±\s*(\d+(?:\.\d+)?))?\Z")
_POINT_KEYS = ("Date", "Elo", "Golo", "segment_id")


class LayoutChanged(Exception):
    """The page does not have the expected layout — write nothing parsed."""


@dataclass
class ClubPage:
    # None when the page h1 is the valid dateless variant ``<h1>Club</h1>``.
    captured_rating_date: Optional[date]
    club_name: str
    header: Dict[str, Any]
    points: List[Dict[str, Any]] = field(default_factory=list)
    matches: List[Dict[str, Any]] = field(default_factory=list)


def _iso_date(text: str, what: str) -> date:
    try:
        return date.fromisoformat(text)
    except (TypeError, ValueError):
        raise LayoutChanged(f"{what}: not an ISO date: {text!r}") from None


def _text(el) -> str:
    return " ".join(el.text_content().replace("−", "-").split())


def _parse_html(html: str, what: str = "HTML"):
    if not isinstance(html, str):
        raise LayoutChanged(f"{what}: HTML must be str")
    try:
        return lxml_html.fromstring(html)
    except (etree.ParserError, ValueError) as exc:
        raise LayoutChanged(f"{what}: unreadable HTML: {exc}") from None


def page_h1(html: str) -> Tuple[date, str]:
    """``(rating date, page path)`` from ``<h1><a href="/<date>/<page>">``."""

    match = _H1_HREF.search(html)
    if not match:
        raise LayoutChanged("h1 rating date not found")
    return _iso_date(match.group(1), "h1 date"), match.group(2)


_REGIONAL_SECTIONS = frozenset({
    "Africa", "Asia", "Europe", "North America", "South America", "Oceania", "World",
})


def _country_sections(doc):
    """A linked regional header (e.g. Europe → UEFA) is not a country."""
    return [
        section for section in doc.xpath(
            '//div[@class="stamm"]//div[@class="accordion-item"]'
            '[div[@class="accordion-header"]/a/@href]'
        )
        if _text(section.xpath('./div[@class="accordion-header"]')[0])
        not in _REGIONAL_SECTIONS
    ]


def _regional_sections(doc):
    """Linked regional catch-all sections (World, Europe, Africa, ...)."""
    return [
        section for section in doc.xpath(
            '//div[@class="stamm"]//div[@class="accordion-item"]'
            '[div[@class="accordion-header"]/a/@href]'
        )
        if _text(section.xpath('./div[@class="accordion-header"]')[0])
        in _REGIONAL_SECTIONS
    ]


def _section_elements(section, xpath):
    # lxml repairs malformed markup into nested accordion items. Descendant
    # rows/links belong to their nearest section, not to a country ancestor.
    return [
        element for element in section.xpath(xpath)
        if element.xpath('ancestor::div[@class="accordion-item"][1]')[0] == section
    ]


def parse_ranking_slugs(html: str) -> Tuple[date, List[str]]:
    """Rating date and the club slugs linked from the country tables.

    Only clubs with a link ``href="/<slug>"`` in a country section of /Ranking
    have a club page (M-05); the country flag link ``href="/<CC>"`` wraps an
    ``<img>``, not ``span.NonAst``, so it never matches.
    """

    rating_date, page = page_h1(html)
    if page != "Ranking":
        raise LayoutChanged(f"h1 points to {page!r}, expected 'Ranking'")
    doc = _parse_html(html, "/Ranking")
    sections = _country_sections(doc)
    if not sections:
        raise LayoutChanged("no country sections on /Ranking")
    slugs: List[str] = []
    seen = set()
    for section in sections:
        for link in _section_elements(
            section, './/table[@class="ast"]//a[span[@class="NonAst"]][@href]'
        ):
            href = link.get("href")
            if not href.startswith("/") or "/" in href[1:] or len(href) < 2:
                raise LayoutChanged(f"unexpected club link {href!r}")
            slug = href[1:]
            if slug not in seen:
                seen.add(slug)
                slugs.append(slug)
    if not slugs:
        raise LayoutChanged("no club links in the country sections of /Ranking")
    return rating_date, slugs


def _vega_points(html: str) -> List[Dict[str, Any]]:
    start = html.find(_VEGA_MARKER)
    if start < 0:
        raise LayoutChanged("vegaJson not found")
    try:
        vega, _ = json.JSONDecoder().raw_decode(html[start + len(_VEGA_MARKER):])
        datasets = vega["datasets"]
    except (ValueError, KeyError, TypeError) as exc:
        raise LayoutChanged(f"vegaJson unreadable: {exc}") from None
    if not isinstance(datasets, dict) or not all(isinstance(v, list) for v in datasets.values()):
        raise LayoutChanged("vegaJson datasets is not a mapping of lists")
    # The dataset key is a content hash (data-<hash>): take the only non-empty one.
    filled = [rows for rows in datasets.values() if rows]
    if len(filled) != 1:
        raise LayoutChanged(f"expected one non-empty vega dataset, got {len(filled)}")
    points = []
    for seq, row in enumerate(filled[0]):
        if not isinstance(row, dict) or any(k not in row for k in _POINT_KEYS):
            raise LayoutChanged(f"vega point {seq} lacks {_POINT_KEYS}: {row!r}")
        segment = row["segment_id"]
        if (
            not isinstance(segment, int)
            or isinstance(segment, bool)
            or not (_INT32_MIN <= segment <= _INT32_MAX)
        ):
            raise LayoutChanged(f"vega point {seq}: segment_id is not an int32: {segment!r}")
        raw_date = row["Date"]
        if not isinstance(raw_date, str):
            raise LayoutChanged(f"vega point {seq}: Date is not a string: {raw_date!r}")
        points.append(
            {
                "point_seq": seq,
                "point_date": _iso_date(raw_date[:10], "vega Date"),
                "elo": _finite(row["Elo"], f"vega point {seq} Elo"),
                "golo": None if row["Golo"] is None else _finite(row["Golo"], f"vega point {seq} Golo"),
                "segment_id": segment,
            }
        )
    return points


def _finite(value: Any, what: str) -> float:
    """A JSON number that is finite ("NaN"/"Infinity" strings or values fail)."""

    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise LayoutChanged(f"{what}: not a finite number: {value!r}")
    return float(value)


def _number(text: str, what: str) -> Optional[float]:
    if text == "":
        return None
    if not _NUMBER.match(text):
        raise LayoutChanged(f"{what}: not a number: {text!r}")
    value = float(text)
    if not math.isfinite(value):
        raise LayoutChanged(f"{what}: non-finite number: {text!r}")
    return value


def _integer(text: str, what: str) -> Optional[int]:
    if text == "":
        return None
    if not _INT_EXACT.match(text):
        raise LayoutChanged(f"{what}: not an integer: {text!r}")
    value = int(text)
    if not (_INT32_MIN <= value <= _INT32_MAX):
        raise LayoutChanged(f"{what}: integer out of int32 range: {text!r}")
    return value


def _value_sigma(text: str, what: str) -> Tuple[Optional[float], Optional[float]]:
    """``'55 ±80'`` → ``(55.0, 80.0)``; empty → ``(None, None)``."""

    if text == "":
        return None, None
    match = _VALUE_SIGMA.match(text)
    if not match:
        raise LayoutChanged(f"{what}: not 'value ±sigma': {text!r}")
    val = float(match.group(1))
    sigma_raw = match.group(2)
    sigma = None if sigma_raw is None else float(sigma_raw)
    if not math.isfinite(val) or (sigma is not None and not math.isfinite(sigma)):
        raise LayoutChanged(f"{what}: non-finite 'value ±sigma': {text!r}")
    return val, sigma


def _first(values: List[str]) -> Optional[str]:
    return values[0] if values else None


def _match_rows(doc) -> List[Dict[str, Any]]:
    tables = [t for t in doc.xpath("//table") if "Post-Game" in _text(t) and "New Elo" in _text(t)]
    if len(tables) != 1:
        raise LayoutChanged(f"expected one match table, got {len(tables)}")
    table = tables[0]
    headers = table.xpath("./tr[th]|./thead/tr[th]|./tbody/tr[th]")
    if not headers:
        raise LayoutChanged("match table has no headers")
    # The last 16 matches can span years, each with its own identical header.
    for header in headers:
        if len(header.xpath("./th")) != MATCH_TABLE_COLUMNS:
            raise LayoutChanged("match table header is not a row of 14 th")
        names = [_text(th) for th in header.xpath("./th")]
        names[0] = re.sub(r"^\d{4}\s*", "", names[0])  # "2026Date" → "Date"
        if tuple(names) != MATCH_TABLE_HEADERS:
            raise LayoutChanged(f"match table headers changed: {names}")
    rows = []
    for seq, tr in enumerate(table.xpath(".//tr[td]")):
        tds = tr.xpath("./td")
        if len(tds) not in MATCH_ROW_CELLS:
            raise LayoutChanged(f"match row {seq} has {len(tds)} cells")
        cells = [_text(td) for td in tds] + [""] * (MATCH_TABLE_COLUMNS - len(tds))
        date_href = _first(tds[0].xpath(".//a/@href")) or ""
        opp = tds[2]
        opp_href = _first(opp.xpath('.//a[span[@class="max640"]]/@href'))
        opp_rank = _first(opp.xpath(".//small/text()"))
        elo_pct = "".join(tds[5].xpath('./span[@class="min1081"]/text()')).strip()
        if not elo_pct and (_text(tds[5]) or cells[3] or cells[4]):
            raise LayoutChanged(f"match row {seq}: Elo % (span.min1081) is empty")
        # NEW marks a club without a prior rating, as on /Results.
        prior, prior_sigma = (None, None) if cells[3] == "NEW" else _value_sigma(cells[3], "Prior Δ")
        game, game_sigma = _value_sigma(cells[9], "Game Δ")
        post, post_sigma = _value_sigma(cells[10], "Post-Game Δ")
        if cells[1] not in ("H", "A", "N"):
            raise LayoutChanged(f"match row {seq}: H/A is {cells[1]!r}")
        rows.append(
            {
                "row_seq": seq,
                "match_date": _iso_date(date_href.lstrip("/"), "match date"),
                "venue": cells[1],
                "opp_slug": opp_href.lstrip("/") if opp_href else None,
                "opp_tlc": "".join(opp.xpath('.//span[@class="max640"]/text()')) or None,
                # Long names are split: first 16 chars in span.min641, the rest
                # in span.min1081 ("Argentinos Junio" + "rs").
                "opp_name": "".join(opp.xpath(
                    './/span[@class="min641"]/text() | .//span[@class="min1081"]/text()'
                )) or None,
                "opp_country": _first(opp.xpath(".//img/@alt")),
                "opp_rank": _integer(opp_rank.strip(), "opponent rank") if opp_rank else None,
                "prior_delta": prior,
                "prior_delta_sigma": prior_sigma,
                "hfa": _number(cells[4], "HFA"),
                "elo_pct": _number(elo_pct, "Elo %"),
                "ft": cells[6] or None,
                "et": cells[7] or None,
                "pen": cells[8] or None,
                "game_delta": game,
                "game_delta_sigma": game_sigma,
                "post_game_delta": post,
                "post_game_delta_sigma": post_sigma,
                "elo_change": _number(cells[11], "Elo +/-"),
                "new_elo": _integer(cells[12], "New Elo"),
                "new_rank": _integer(cells[13], "New Rank"),
                "has_result": bool(cells[6]),
            }
        )
    if not rows:
        raise LayoutChanged("match table has no rows")
    return rows


# Exact confirmed pairs (requested → canonical) from the saved club pages:
# the requested slug is the legacy one while the single h1 anchor already
# links the renamed canonical slug. Exact pairs only, no name normalization
# or case aliasing: any other requested-slug → h1 mismatch stays
# LayoutChanged.
H1_SLUG_ALIASES = {
    "Antequera": "antequera-cf",
    "ArenasdeGetxo": "arenas-de-getxo",
    "Vicenza": "l-r-vicenza",
    "Juventude": "juventude-rs",
    "Criciuma": "criciuma-sc",
    "VilaNovaGO": "vila-nova-go",
    "CRBrasil": "cr-brasil-al",
    "Cuiaba": "cuiaba-mt",
    "Nautico": "lsapi-3966",
    "Londrina": "londrina-pr",
    "SportingB": "sporting-cp-b",
    "BenficaB": "sl-benfica-b",
    "Porto B": "fc-porto-b",
    "AcademiaPuertoCabello": "academia-puerto-cabello",
    "AlianzaPetrolera": "alianza-fc",
    "AmericadeCali": "america-de-cali",
    "Atlas": "atlas-guadalajara",
    "AtleticoNacional": "atletico-nacional",
    "AustinFC": "austin-fc",
    "AvispaFukuoka": "avispa-fukuoka",
    "Blooming": "blooming",
    "BrisbaneRoar": "brisbane-roar",
    "Caracas": "caracas-fc",
    "Cienciano": "cienciano",
    "ColoradoRapids": "colorado-rapids",
    "CruzAzul": "cruz-azul",
    "DeportivoCali": "deportivo-cali",
    "FCDallas": "fc-dallas",
    "FCTokyo": "fc-tokyo",
    "FagianoOkayama": "fagiano-okayama",
    "Guabira": "cd-guabira",
    "Gwangju": "gwangju-fc",
    "HoustonDynamo": "houston-dynamo",
    "JejuSK": "jeju-sk-fc",
    "JuanPablo2College": "lsapi-8022",
    "Kairat": "fk-kairat",
    "KashimaAntlers": "kashima-antlers",
    "KashiwaReysol": "kashiwa-reysol",
    "KawasakiFrontale": "kawasaki-frontale",
    "KyotoSanga": "kyoto-sanga-fc",
    "LAFC": "lafc",
    "LAGalaxy": "los-angeles-galaxy",
    "Llaneros": "llaneros-fc",
    "Macarthur": "macarthur-fc",
    "Melgar": "fbc-melgar",
    "MinnesotaUtd": "minnesota-united-fc",
    "Monagas": "monagas",
    "Monterrey": "monterrey",
    "NagoyaGrampus": "nagoya-grampus",
    "NewcastleJets": "newcastle-united-jets",
    "OrientePetrolero": "oriente-petrolero",
    "Pachuca": "pachuca",
    "Pereira": "deportivo-pereira",
    "PerthGlory": "perth-glory",
    "PortlandTimbers": "portland-timbers",
    "Puebla": "puebla-fc",
    "Queretaro": "gallos-blancos",
    "RealSaltLake": "real-salt-lake",
    "SKAKhabarovsk": "ska-khabarovsk",
    "SanAntonioBuloBulo": "san-antonio-bulo-bulo",
    "SanDiegoFC": "san-diego-fc",
    "SanJose": "san-jose-earthquakes",
    "SeattleSounders": "seattlesounders",
    "ShonanBellmare": "shonan-bellmare",
    "SportHuancayo": "sport-huancayo",
    "SportingKC": "sporting-kansas-city",
    "StLouisCity": "st-louis-city-sc",
    "SuwonBluewings": "suwon-bluewings",
    "Tachira": "deportivo-tachira",
    "Toluca": "deportivo-toluca",
    "UANL": "uanl-tigres",
    "UNAM": "pumas-unam",
    "VVarenNagasaki": "v-varen-nagasaki",
    "YokohamaMarinos": "yokohama-f-marinos",
    "AguilasDoradas": "aguilas-doradas",
    "AtleticoJunior": "atletico-junior",
    "BoyacaChico": "boyaca-chico",
    "Bucaramanga": "atletico-bucaramanga",
    "Envigado": "envigado-fc",
    "ExeterCity": "exeter-city",
    "FortalezaFC": "fortaleza-fc",
    "Gimcheon": "gimcheon-sangmu",
    "Goias": "goias-go",
    "IndMedellin": "independiente-medellin",
    "Jaguares": "jaguares-de-cordoba",
    "LaEquidad": "la-equidad",
    "OnceCaldas": "once-caldas",
    "Pasto": "deportivo-pasto",
    "Rochdale": "rochdale-afc",
    "Tolima": "deportes-tolima",
    "AlAhly": "alahly",
    "AlMasry": "al-masry-club",
    "AlMokawloon": "al-mokawloon",
    "Berkane": "rs-berkane",
    "ENPPI": "enppi",
    "ElGaish": "talaea-el-gaish-sc",
    "ElGouna": "el-gouna",
    "ElIskandary": "ittihad-el-iskandary",
    "ElJadida": "difaa-del-jadida",
    "FUS": "fus-de-rabat",
    "Fes": "maghrib-de-fes",
    "KACM": "lsapi-927",
    "Meknes": "cod-meknes",
    "MoghrebTetouan": "moghreb-de-tetouan",
    "Pyramids": "pyramids-fc",
    "Smouha": "smouha-sporting-club",
    "Tanger": "ittihad-tanger",
    "WydadTemara": "lsapi-5197",
    "Zamalek": "zamalek",
    "Zemamra": "cr-khemis-zemamra",
}


def _header_match(doc):
    """fullmatch of ``_HEADER_LINE`` over the single club-header ``<p>``.

    Exactly one ``<p>`` whose flattened text starts with ``Elo:`` must exist
    (a decoy or a missing paragraph fails closed); the whole paragraph must
    be exactly the known grammar, so no malformed ``(Best: …)`` remnant can
    stay unread after a successful match.
    """

    lines = [_text(p) for p in doc.xpath("//p")]
    elo_lines = [text for text in lines if text.startswith("Elo:")]
    if len(elo_lines) != 1:
        raise LayoutChanged(
            f"expected one 'Elo:' header paragraph, got {len(elo_lines)}"
        )
    match = _HEADER_LINE.fullmatch(elo_lines[0])
    if not match:
        raise LayoutChanged("header 'Elo: …' not found")
    return match


def parse_club_page(html: str, slug: str) -> ClubPage:
    """Parse ``/{slug}``: h1, header, vega points, last-16 match table.

    The h1 is either the linked ``<h1><a href="/<date>/<slug>">`` (its ISO date
    becomes ``captured_rating_date``) or a single non-empty ``<h1>Club</h1>``
    without a link and without a date (``captured_rating_date is None``); every
    other h1 shape fails closed. A linked h1 may point at the exact canonical
    alias of the requested slug (``H1_SLUG_ALIASES``, confirmed pairs only);
    any other mismatch fails closed.
    """

    doc = _parse_html(html, f"/{slug}")
    h1s = doc.xpath("//h1")
    # Exactly one h1; the variant (linked/dateless) is decided by the DOM of
    # that h1 alone. A regex over the raw document would let a decoy string in
    # a comment/script/another element fake the linked h1.
    if len(h1s) != 1:
        raise LayoutChanged(f"expected exactly one h1, got {len(h1s)}")
    h1 = h1s[0]
    if not _text(h1):
        raise LayoutChanged("empty h1")
    anchors = h1.xpath(".//a")
    if anchors:
        # Linked variant: the h1 consists of exactly one direct anchor with the
        # exact href "/<ISO-date>/<slug>"; anything else fails closed.
        if len(anchors) != 1 or anchors[0].getparent() is not h1:
            raise LayoutChanged("h1 link markup changed")
        if (h1.text or "").strip() or (anchors[0].tail or "").strip():
            raise LayoutChanged("h1 link markup changed")
        match = _H1_HREF_EXACT.fullmatch(anchors[0].get("href") or "")
        if not match:
            raise LayoutChanged("h1 rating date not found")
        captured: Optional[date] = _iso_date(match.group(1), "h1 date")
        page = match.group(2)
        # Exact slug, or the exact confirmed alias pair; anything else
        # (including a canonical slug of someone else's pair) fails closed.
        if page != slug and H1_SLUG_ALIASES.get(slug) != page:
            raise LayoutChanged(f"h1 points to {page!r}, expected {slug!r}")
    else:
        # Dateless variant: a single non-empty ``<h1>Club</h1>`` without any
        # link, so no rating date can be captured from it.
        captured = None
    header_match = _header_match(doc)
    elo, best, reached, golo = header_match.groups()
    return ClubPage(
        captured_rating_date=captured,
        club_name=_text(h1s[0]),
        header={
            "elo": _integer(elo, "header Elo"),
            "elo_best": None if best is None else _integer(best, "header Best Elo"),
            "elo_best_reached_on": (
                None if reached is None else _iso_date(reached, "Best reached on")
            ),
            "golo": None if golo is None else _number(golo, "header Golo"),
        },
        points=_vega_points(html),
        matches=_match_rows(doc),
    )


# ---------------------------------------------------------------------------
# /Ranking and /Results — the daily snapshot (#1463)
# ---------------------------------------------------------------------------

RANKING_MIN_ROWS = 1500  # eloData rows; 1741 on 2026-09-22 (C5)
LEVELS_MIN_RATIO = 0.97  # eloData clubs matched in country or regional tables (C6)
# Country-table floor (C6): 85.45% on 2026-12-21, 60.45% (1047/1732) on
# 2026-12-26 when calendar-year leagues entered winter off-season and moved
# into regional catch-all tables while total accordion coverage stayed 100.0%.
COUNTRY_LEVELS_MIN_RATIO = 0.50  # eloData clubs found in country tables (C6 floor)
# Club-page links of the country tables: 498 on 22–25.09.2026 (the history
# queue, same floor as history.MIN_QUEUE). Fewer = the link markup changed and
# the new-slug branch would silently see nothing (Sol r1 #5).
RANKING_MIN_LINKED = 400
RESULTS_HEADERS = (
    "Home", "Away", "Prior Δ", "HFA", "Elo %", "FT", "ET", "P", "Game Δ", "Post-Game Δ",
)
RESULT_ROW_CELLS = (5, 10)  # 5 = fixture without a result, 10 = played match

_ISO_DATE = re.compile(r"\d{4}-\d{2}-\d{2}")
_PAGE_CREATED = re.compile(r"Page created on (\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})")
_ELO_DATA_MARKER = "eloData = ["
_ELO_INT = re.compile(r"\A-?\d+\Z")
_ELO_DECIMAL = re.compile(r"\A-?\d+\.\d+\Z")
_ELO_DELTA = re.compile(r"\A[-+]?\d+\.\d+\Z")  # "-0.00" and "+0.00" both occur (25.09)
_TABLE_ELO = re.compile(r"\A(-?\d+)(p?)\Z")  # "2046", provisional "1255p" / "-29p"
_LEVEL_GROUP = re.compile(r"^Level (\d+) \((\d+) teams\)")


@dataclass
class RankingPage:
    rating_date: date
    page_created_at: datetime
    rows: List[Dict[str, Any]]  # eloData clubs first, then provisional clubs
    elo_rows: int
    provisional: int
    levels_matched: int
    elo_precise_matched: int
    elo_precise_ambiguous: int
    linked_slugs: List[str]
    regional_matched: int = 0

    @property
    def levels_matched_pct(self) -> float:
        return round(100.0 * self.levels_matched / self.elo_rows, 2) if self.elo_rows else 0.0

    @property
    def accordion_matched(self) -> int:
        return self.levels_matched + self.regional_matched

    @property
    def accordion_matched_pct(self) -> float:
        return round(100.0 * self.accordion_matched / self.elo_rows, 2) if self.elo_rows else 0.0


@dataclass
class ResultsPage:
    rating_date: date
    page_created_at: datetime
    rows: List[Dict[str, Any]]
    duplicates: int = 0


def page_created_at(html: str) -> datetime:
    """"Page created on YYYY-MM-DD HH:MM:SS" as a naive UTC timestamp (M-15)."""

    match = _PAGE_CREATED.search(html)
    if not match:
        raise LayoutChanged("C1 'Page created on …' not found")
    return datetime.strptime(match.group(1), "%Y-%m-%d %H:%M:%S")


def _parse_elo_cell(cell_html: str, seq: int) -> Dict[str, Any]:
    """Parse cell 0 of an ``eloData`` row via lxml, failing closed on structural drift."""
    err = f"C3 eloData row {seq} club cell unparsed: {cell_html!r:.200}"
    try:
        td = lxml_html.fragment_fromstring(cell_html, create_parent=False)
    except (etree.ParserError, ValueError, TypeError):
        raise LayoutChanged(err) from None
    if td.tag != "td" or dict(td.attrib) != {"class": "l"}:
        raise LayoutChanged(err)
    if (td.text or "").strip() or (td.tail or "").strip():
        raise LayoutChanged(err)
    children = list(td)
    if not 1 <= len(children) <= 3:
        raise LayoutChanged(err)

    idx = 0
    country: Optional[str] = None
    if children[idx].tag == "a" and len(children[idx]) == 1 and children[idx][0].tag == "img":
        flag_a = children[idx]
        flag_href = flag_a.get("href") or ""
        if (
            dict(flag_a.attrib) != {"href": flag_href}
            or not flag_href.startswith("/")
            or (flag_a.text or "").strip()
            or (flag_a.tail or "").strip()
        ):
            raise LayoutChanged(err)
        img = flag_a[0]
        if (
            len(img) != 0
            or (img.tail or "").strip()
            or "alt" not in img.attrib
            or not (img.get("src") or "").strip()
        ):
            raise LayoutChanged(err)
        country = img.get("alt") or None
        idx += 1

    rank: Optional[int] = None
    if idx < len(children) and children[idx].tag == "small":
        small = children[idx]
        if (
            dict(small.attrib)
            or len(small) != 0
            or (small.tail or "").strip()
        ):
            raise LayoutChanged(err)
        rank_text = (small.text or "").strip()
        if not rank_text.isascii() or not rank_text.isdigit():
            raise LayoutChanged(err)
        rank = _integer(rank_text, f"C3 eloData row {seq} rank")
        idx += 1

    if idx != len(children) - 1:
        raise LayoutChanged(err)
    club_a = children[idx]
    if club_a.tag != "a":
        raise LayoutChanged(err)
    href = club_a.get("href") or ""
    if (
        dict(club_a.attrib) != {"href": href}
        or not href.startswith("/")
        or "/" in href[1:]
        or len(href) < 2
        or (club_a.tail or "").strip()
        or len(club_a) != 1
    ):
        raise LayoutChanged(err)
    span = club_a[0]
    if (
        span.tag != "span"
        or dict(span.attrib) != {"class": "min481"}
        or len(span) != 0
        or (span.tail or "").strip()
    ):
        raise LayoutChanged(err)
    return {
        "slug": href[1:],
        "name": (club_a.text or "") + (span.text or ""),
        "country": country,
        "rank": rank,
    }


def _elo_data(html: str) -> List[Dict[str, Any]]:
    start = html.find(_ELO_DATA_MARKER)
    if start < 0:
        raise LayoutChanged("C1 eloData not found")
    start += len(_ELO_DATA_MARKER) - 1
    end = html.find("];", start)
    if end < 0:
        raise LayoutChanged("C1 eloData is not closed by '];'")
    try:
        data = ast.literal_eval(html[start:end + 1])
    except (ValueError, SyntaxError) as exc:
        raise LayoutChanged(f"C2 eloData unreadable: {exc}") from None
    if not isinstance(data, list):
        raise LayoutChanged("C2 eloData is not a list")
    rows = []
    for seq, row in enumerate(data):
        if not isinstance(row, (list, tuple)) or len(row) != 4 or not all(
            isinstance(v, str) for v in row
        ):
            raise LayoutChanged(f"C2 eloData row {seq} is not 4 strings: {row!r:.200}")
        cell = _parse_elo_cell(row[0], seq)
        if not _ELO_INT.match(row[1]):
            raise LayoutChanged(f"C3 eloData row {seq} Elo is not an integer: {row[1]!r}")
        if not _ELO_DELTA.match(row[2]):
            raise LayoutChanged(f"C3 eloData row {seq} 1-day Δ unparsed: {row[2]!r}")
        if not _ELO_DECIMAL.match(row[3]):
            raise LayoutChanged(f"C3 eloData row {seq} Golo unparsed: {row[3]!r}")
        rows.append(
            {
                **cell,
                "elo": _integer(row[1], f"C3 eloData row {seq} Elo"),
                "elo_delta_1d_raw": row[2],
                "golo": _number(row[3], f"C3 eloData row {seq} Golo"),
            }
        )
    return rows


def _vega_ranking(html: str) -> List[Dict[str, Any]]:
    """The /Ranking vega dataset (top 100): rows with Name, FedURL and a precise Elo.

    Unlike a club page it has no slug or URL: a row is matched to eloData by
    ``(FedURL, Name)`` (100/100 unique on 2026-09-22).
    """

    start = html.find(_VEGA_MARKER)
    if start < 0:
        raise LayoutChanged("C1 vegaJson not found")
    try:
        vega, _ = json.JSONDecoder().raw_decode(html[start + len(_VEGA_MARKER):])
        datasets = vega["datasets"]
    except (ValueError, KeyError, TypeError) as exc:
        raise LayoutChanged(f"C1 vegaJson unreadable: {exc}") from None
    if not isinstance(datasets, dict) or not all(isinstance(v, list) for v in datasets.values()):
        raise LayoutChanged("C1 vegaJson datasets is not a mapping of lists")
    filled = [rows for rows in datasets.values() if rows]
    if len(filled) != 1:
        raise LayoutChanged(f"C1 expected one non-empty vega dataset, got {len(filled)}")
    out = []
    for seq, row in enumerate(filled[0]):
        if not isinstance(row, dict) or any(k not in row for k in ("Name", "FedURL", "Elo")):
            raise LayoutChanged(f"C3 vega row {seq} lacks Name/FedURL/Elo: {row!r:.200}")
        if not isinstance(row["Name"], str) or (
            row["FedURL"] is not None and not isinstance(row["FedURL"], str)
        ):
            raise LayoutChanged(f"C3 vega row {seq} Name/FedURL invalid: {row!r:.200}")
        out.append({"name": row["Name"], "country": row["FedURL"],
                    "elo": _finite(row["Elo"], f"vega row {seq} Elo")})
    return out


def _country_tables(doc) -> List[Dict[str, Any]]:
    """Rows of the per-country accordion tables (sections with a flag link)."""

    sections = _country_sections(doc)
    if not sections:
        raise LayoutChanged("C1 no country tables on /Ranking")
    rows = []
    for section in sections:
        section_name = _text(section.xpath('./div[@class="accordion-header"]')[0])
        group: Optional[str] = None
        level: Optional[int] = None
        for tr in _section_elements(section, './/table[@class="ast"]//tr'):
            if tr.xpath('.//div[@class="accordion-item"]'):
                raise LayoutChanged(f"C3 country table {section_name!r}: nested section in row")
            if tr.xpath('./td[@class="l"]/i'):
                group = " ".join(_text(td) for td in tr.xpath("./td"))  # "Level 1 (18 teams) ⌀1751"
                match = _LEVEL_GROUP.match(group)
                if not match and group.split(" ")[0] != "Lower":
                    # only "Level N (k teams)" and "Lower" exist: a renamed
                    # header would leave every level NULL (Sol r1 #3)
                    raise LayoutChanged(f"C3 country table {section_name!r}: group header {group!r}")
                level = _integer(match.group(1), f"C3 country table {section_name!r} level") if match else None
                continue
            tds = tr.xpath("./td")
            if not tds:
                continue  # header row (th) or an empty <tr> of the broken markup
            if len(tds) != 2:
                raise LayoutChanged(f"C3 country table {section_name!r}: row with {len(tds)} cells")
            club, elo_cell = tds
            href = _first(club.xpath('.//a[span[@class="NonAst"]]/@href'))
            elo_raw = _text(elo_cell)
            elo_match = _TABLE_ELO.match(elo_raw)
            if not elo_match:
                raise LayoutChanged(f"C3 country table {section_name!r}: Elo cell {elo_raw!r}")
            rank = _first(club.xpath(".//small/text()"))
            rows.append(
                {
                    "level_section": section_name,
                    "level_group": group,
                    "level": level,
                    "slug": href[1:] if href and href.startswith("/") and len(href) > 1 else None,
                    "name": "".join(club.xpath('.//span[@class="Ast"]/text()')),
                    "country": _first(club.xpath(".//img/@alt")),
                    "rank": _integer(rank.strip(), "country table rank") if rank else None,
                    "elo_raw": elo_raw,
                    "elo": _integer(elo_match.group(1), f"C3 country table {section_name!r} Elo"),
                    "is_provisional": bool(elo_match.group(2)),
                }
            )
    return rows


def _regional_table_index(doc) -> Dict[str, List[Tuple[Optional[str], str]]]:
    """Index non-provisional club links inside regional catch-all sections."""

    by_slug: Dict[str, List[Tuple[Optional[str], str]]] = {}
    for section in _regional_sections(doc):
        for tr in _section_elements(section, './/table[@class="ast"]//tr'):
            if tr.xpath('.//div[@class="accordion-item"]') or tr.xpath('./td[@class="l"]/i'):
                continue
            tds = tr.xpath("./td")
            if len(tds) != 2:
                continue
            club, elo_cell = tds
            elo_raw = _text(elo_cell)
            elo_match = _TABLE_ELO.match(elo_raw)
            if not elo_match or elo_match.group(2):
                continue
            href = _first(club.xpath('.//a[span[@class="NonAst"]]/@href'))
            if not href or not href.startswith("/") or "/" in href[1:] or len(href) < 2:
                continue
            country = _first(club.xpath(".//img/@alt"))
            by_slug.setdefault(href[1:], []).append((country, elo_raw))
    return by_slug


def _unique(candidates: List[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    return candidates[0] if len(candidates) == 1 else None


def parse_ranking(html: str) -> RankingPage:
    """Parse ``/Ranking`` into snapshot rows; structural breaks raise ``LayoutChanged``.

    - eloData (1741 clubs): slug, name, country, rank, integer Elo, raw 1-day Δ, Golo;
    - vegaJson (top 100): ``elo_precise`` matched by ``(country, name)``;
    - country tables: level / level_group / level_section, matched by slug, or
      for a club without a page link by ``(country, Elo)`` and a name prefix
      (the table name is cut at 16 characters);
    - provisional clubs ("1255p", "-29p") exist only in the country tables:
      ``slug`` NULL (no link), ``club_key`` = ``~CC:Name``.

    Thresholds (rows, matched levels) are checked by ``check_ranking``.
    """

    rating_date, page = page_h1(html)
    if page != "Ranking":
        raise LayoutChanged(f"C1 h1 points to {page!r}, expected 'Ranking'")
    created = page_created_at(html)
    elo_rows = _elo_data(html)
    vega = _vega_ranking(html)
    doc = _parse_html(html, "/Ranking")
    table_rows = _country_tables(doc)
    regional_by_slug = _regional_table_index(doc)

    precise: Dict[Tuple[Optional[str], str], List[float]] = {}
    for row in vega:
        precise.setdefault((row["country"], row["name"]), []).append(row["elo"])
    by_slug: Dict[str, List[Dict[str, Any]]] = {}
    unlinked: Dict[Tuple[Optional[str], str], List[Dict[str, Any]]] = {}
    for row in table_rows:
        if row["slug"]:
            by_slug.setdefault(row["slug"], []).append(row)
        elif not row["is_provisional"]:
            unlinked.setdefault((row["country"], row["elo_raw"]), []).append(row)

    rows: List[Dict[str, Any]] = []
    levels_matched = regional_matched = precise_matched = precise_ambiguous = 0
    for club in elo_rows:
        if club["slug"] in by_slug:
            table = _unique(by_slug[club["slug"]])
        else:
            table = _unique([
                r for r in unlinked.get((club["country"], str(club["elo"])), [])
                if club["name"].startswith(r["name"])
            ])
        levels_matched += table is not None
        if table is None:
            reg = regional_by_slug.get(club["slug"], [])
            if len(reg) == 1 and reg[0] == (club["country"], str(club["elo"])):
                regional_matched += 1
        values = precise.get((club["country"], club["name"]), [])
        precise_matched += len(values) == 1
        precise_ambiguous += len(values) > 1
        rows.append(
            {
                "club_key": club["slug"],
                **club,
                "level": table["level"] if table else None,
                "level_group": table["level_group"] if table else None,
                "level_section": table["level_section"] if table else None,
                "elo_precise": values[0] if len(values) == 1 else None,
                "is_provisional": False,
            }
        )
    provisional = 0
    for row in table_rows:
        if not row["is_provisional"]:
            continue
        if not row["slug"] and not (row["country"] and row["name"]):
            raise LayoutChanged(f"C3 provisional club without country or name: {row!r:.200}")
        provisional += 1
        rows.append(
            {
                "club_key": row["slug"] or f"~{row['country'] or ''}:{row['name']}",
                "slug": row["slug"],
                "name": row["name"],
                "country": row["country"],
                "rank": row["rank"],
                "elo": row["elo"],
                "elo_delta_1d_raw": None,
                "golo": None,
                "level": row["level"],
                "level_group": row["level_group"],
                "level_section": row["level_section"],
                "elo_precise": None,
                "is_provisional": True,
            }
        )
    keys = [row["club_key"] for row in rows]
    if len(set(keys)) != len(keys):
        twins = sorted({k for k in keys if keys.count(k) > 1})[:5]
        raise LayoutChanged(f"C3 club_key not unique: {twins}")
    return RankingPage(
        rating_date=rating_date,
        page_created_at=created,
        rows=rows,
        elo_rows=len(elo_rows),
        provisional=provisional,
        levels_matched=levels_matched,
        elo_precise_matched=precise_matched,
        elo_precise_ambiguous=precise_ambiguous,
        linked_slugs=list(dict.fromkeys(r["slug"] for r in table_rows if r["slug"])),
        regional_matched=regional_matched,
    )


def check_ranking(
    page: RankingPage,
    *,
    min_rows: int = RANKING_MIN_ROWS,
    min_levels_ratio: float = LEVELS_MIN_RATIO,
    min_country_levels_ratio: float = COUNTRY_LEVELS_MIN_RATIO,
    min_linked: int = RANKING_MIN_LINKED,
) -> None:
    """Fail-closed thresholds of a parsed /Ranking (C5 rows, C6 levels, C7 links)."""

    if page.elo_rows < min_rows:
        raise LayoutChanged(f"C5 eloData has {page.elo_rows} rows, expected >= {min_rows}")
    covered = page.accordion_matched
    if covered < min_levels_ratio * page.elo_rows:
        raise LayoutChanged(
            f"C6 levels matched {covered}/{page.elo_rows} "
            f"({page.accordion_matched_pct}%, country {page.levels_matched}, "
            f"regional {page.regional_matched}), expected >= {min_levels_ratio:.0%}"
        )
    if page.levels_matched < min_country_levels_ratio * page.elo_rows:
        raise LayoutChanged(
            f"C6 country levels matched {page.levels_matched}/{page.elo_rows} "
            f"({page.levels_matched_pct}%), expected >= {min_country_levels_ratio:.0%}"
        )
    if len(page.linked_slugs) < min_linked:
        raise LayoutChanged(
            f"C7 country tables link {len(page.linked_slugs)} club pages, expected >= {min_linked}"
        )


def _external_result_team(td) -> bool:
    # Observed /Results clubs outside ClubElo: no link, flag or rank.
    spans = list(td)
    classes = ("min481", "max640", "min641", "min1081")
    return (
        td.attrib == {"class": "l"}
        and len(spans) == len(classes)
        and not (td.text or "").strip()
        and all(
            span.tag == "span" and span.attrib == {"class": cls}
            and len(span) == 0 and not (span.tail or "").strip()
            for span, cls in zip(spans, classes)
        )
        and not (spans[0].text or "").strip()
        and bool((spans[1].text or "").strip())
        and bool((spans[2].text or "").strip())
    )


def _team(td) -> Dict[str, Any]:
    slug = _first(td.xpath('.//a[span[@class="max640"]]/@href'))
    rank = _first(td.xpath(".//small/text()"))
    team = {
        "slug": slug[1:] if slug and slug.startswith("/") and len(slug) > 1 else None,
        "tlc": "".join(td.xpath('.//span[@class="max640"]/text()')) or None,
        "name": "".join(td.xpath(
            './/span[@class="min641"]/text() | .//span[@class="min1081"]/text()'
        )) or None,
        "country": _first(td.xpath(".//img/@alt")),
        "rank": _integer(rank.strip(), "team rank") if rank and rank.strip() else None,
    }
    if (not team["slug"] and not (team["country"] and team["name"])
            and not _external_result_team(td)):
        raise LayoutChanged(f"C3 result team without link, country or name: {_text(td)!r}")
    team["key"] = team["slug"] or f"~{team['country'] or ''}:{team['name']}"
    return team


def parse_results(html: str) -> ResultsPage:
    """Parse ``/Results``: rows under date separators, the first block is the h1 date.

    A page with one day of results has no separators: all rows get the h1 date.

    The markup is broken (``<tr><tr>`` after a separator); lxml repairs it into
    an empty ``<tr>`` that has no cells and is skipped. A row without a score
    is kept (``ft`` NULL); ``is_final`` is true when "Game Δ" is filled. A key
    ``(match_date, home_key, away_key)`` seen twice keeps the first row and is
    counted in ``duplicates``.
    """

    rating_date, page = page_h1(html)
    if page != "Results":
        raise LayoutChanged(f"C1 h1 points to {page!r}, expected 'Results'")
    created = page_created_at(html)
    doc = _parse_html(html, "/Results")
    tables = [t for t in doc.xpath("//table") if "Post-Game" in _text(t) and "Home" in _text(t)]
    if len(tables) != 1:
        raise LayoutChanged(f"C1 expected one results table, got {len(tables)}")
    header = tables[0].xpath("./tr[th]|./thead/tr[th]|./tbody/tr[th]")
    names = tuple(_text(th) for th in header[0].xpath("./th")) if len(header) == 1 else ()
    if names != RESULTS_HEADERS:
        raise LayoutChanged(f"C1 results table headers changed: {names}")
    rows: List[Dict[str, Any]] = []
    seen = set()
    duplicates = separators = 0
    current = rating_date
    for tr in tables[0].xpath(".//tr[td]"):
        tds = tr.xpath("./td")
        if len(tds) == 1 and tds[0].get("colspan"):
            day = _iso_date(_text(tds[0]), "C3 results date separator")
            if day >= current:
                raise LayoutChanged(f"C3 results date separator {day} is not before {current}")
            current = day
            separators += 1
            continue
        if len(tds) not in RESULT_ROW_CELLS:
            raise LayoutChanged(f"C3 results row {len(rows)} has {len(tds)} cells")
        cells = [_text(td) for td in tds] + [""] * (10 - len(tds))
        home, away = _team(tds[0]), _team(tds[1])
        elo_pct = "".join(tds[4].xpath('./span[@class="min1081"]/text()')).strip()
        # An unrated match on /Results (e.g. 2026-12-01 row 91 Guadalajara–Pachuca)
        # leaves all five Elo cells empty while keeping the score, as in club history.
        if not elo_pct and (_text(tds[4]) or cells[2] or cells[3] or cells[8] or cells[9]):
            raise LayoutChanged(f"C3 results row {len(rows)}: Elo % (span.min1081) is empty")
        # "NEW" instead of a number: a club without a prior rating (25.09)
        prior, prior_sigma = (None, None) if cells[2] == "NEW" else _value_sigma(cells[2], "Prior Δ")
        game, game_sigma = _value_sigma(cells[8], "Game Δ")
        post, post_sigma = _value_sigma(cells[9], "Post-Game Δ")
        key = (current, home["key"], away["key"])
        if key in seen:
            duplicates += 1
            continue
        seen.add(key)
        row = {"match_date": current, "row_seq": len(rows) + duplicates}
        for side, team in (("home", home), ("away", away)):
            for name in ("key", "slug", "tlc", "name", "country", "rank"):
                row[f"{side}_{name}"] = team[name]
        row.update(
            prior_delta=prior,
            prior_delta_sigma=prior_sigma,
            prior_delta_raw=cells[2],
            hfa=_number(cells[3], "HFA"),
            elo_pct=_number(elo_pct, "Elo %"),
            ft=cells[5] or None,
            et=cells[6] or None,
            pen=cells[7] or None,
            game_delta=game,
            game_delta_sigma=game_sigma,
            post_game_delta=post,
            post_game_delta_sigma=post_sigma,
            is_final=game is not None,
        )
        rows.append(row)
    if not rows:
        raise LayoutChanged("C5 results table has no rows")
    if not any(row["home_slug"] or row["away_slug"] for row in rows):
        # 50/63 teams are linked on 24.09: no link at all = the link markup
        # changed and every key would silently become "~CC:Name", so the MERGE
        # would add a second copy of each match (Sol r2 log)
        raise LayoutChanged("C7 results table has no club links")
    if len(_ISO_DATE.findall(_text(tables[0]))) != separators:
        # a one-day page has no separators (30.09, h1 2026-09-26); a date in
        # the table that was not read as a separator means the separator
        # markup changed and its rows would get the previous date (Sol r1 #6,
        # Astra r1 P1: also when only some separators changed)
        raise LayoutChanged("C3 results table has dates outside date separators")
    return ResultsPage(rating_date=rating_date, page_created_at=created, rows=rows,
                       duplicates=duplicates)


# ---- /Fixtures (#1982) -------------------------------------------------------

FIXTURES_HEADERS = (
    "Date", "Game", "So Far", "1", "X", "2", "At stake", "Chance", "|Win", "|Draw", "|Loss",
)
FIXTURE_HOME_CELLS, FIXTURE_AWAY_CELLS = 11, 9
FIXTURE_PCT_SUM = (99.0, 101.0)  # 1 + X + 2 of one match, rounding of three values
_UTC_KICKOFF = re.compile(r"\A(\d{4}-\d{2}-\d{2}T\d{2}:\d{2})Z\Z")
# 02.11: a game already played when the page was built shows its status and
# score ("FT<br/>3-1") in the date cell instead of the kick-off.
_GAME_STATUS = re.compile(r"\A(?:[A-Za-z]{1,4}|\d{1,3}(?:\+\d{1,2})?') ?\d{1,3}-\d{1,3}\Z")
# Stake cells show a bound outside the display precision — "<0.1" below it
# and ">99.9" above it (04/08/10.11: |loss/chance; #2279) — and an impossible
# outcome as "0%" (narrow layout "⨉"): kept as text without "%".
_STAKE_PCT = re.compile(r"\A([<>]?\d+(?:\.\d+)?)%?\Z")


@dataclass
class FixturesPage:
    rating_date: date
    page_created_at: datetime
    rows: List[Dict[str, Any]]


def _wide_text(el) -> str:
    """Cell text as the wide layout shows it: ``max*`` (narrow) spans dropped.

    A dropped span becomes a space so "Clausura<🏆>Champion" keeps two words,
    while "Champ"+"ion" (two wide spans) stays one.
    """

    parts: List[str] = []

    def walk(node) -> None:
        if node.text:
            parts.append(node.text)
        for child in node:
            if isinstance(child.tag, str):
                if (child.get("class") or "").startswith("max"):
                    parts.append(" ")
                else:
                    walk(child)
            if child.tail:
                parts.append(child.tail)

    walk(el)
    return " ".join("".join(parts).replace("−", "-").split())


def _pct(td, what: str) -> Optional[float]:
    """Percent cell: the precise value is the ``min1081`` span (wide layout)."""

    value = "".join(td.xpath('./span[@class="min1081"]/text()')).strip()
    if not value and _text(td):
        raise LayoutChanged(f"{what}: percent cell without span.min1081: {_text(td)!r}")
    return _number(value, what)


def _stake_pct(td, what: str) -> Optional[str]:
    value = "".join(td.xpath('./span[@class="min1081"]/text()')).strip()
    if not value and not _text(td):
        return None
    match = _STAKE_PCT.match(value)
    if not match:
        raise LayoutChanged(f"{what}: not a percent or '<bound': {_text(td)!r}")
    return match.group(1)


def _fixture_side(team_td, cells, so_far, win, stake) -> Dict[str, Any]:
    team = _team(team_td)
    return {
        "key": team["key"], "slug": team["slug"], "tlc": team["tlc"], "name": team["name"],
        "country": team["country"], "rank": team["rank"],
        "so_far": _number(_text(cells[so_far]), "F3 so far"),
        "win_pct": _pct(cells[win], "F3 win %"),
        "stake": _wide_text(cells[stake]) or None,
        "stake_chance": _stake_pct(cells[stake + 1], "F3 chance"),
        "stake_if_win": _stake_pct(cells[stake + 2], "F3 |win"),
        "stake_if_draw": _stake_pct(cells[stake + 3], "F3 |draw"),
        "stake_if_loss": _stake_pct(cells[stake + 4], "F3 |loss"),
    }


def _no_stake_padded(cells: List[Any], stake: int, full: int) -> List[Any]:
    """02.11: a side with nothing at stake may come with fewer, empty stake
    cells (home 4 instead of 5, away none) — padded with empty cells; a short
    row with any stake text is left short and fails closed."""

    if stake <= len(cells) < full and not any(_text(c) for c in cells[stake:]):
        return cells + [lxml_html.Element("td") for _ in range(full - len(cells))]
    return cells


def parse_fixtures(html: str) -> FixturesPage:
    """Parse the main ``/Fixtures`` table: one row per match (two ``tr``).

    A match is a home ``tr`` of 11 cells — the date cell carries the site's
    game id and the UTC kick-off (a game played by the page build: its
    status and score, ``kickoff_utc`` NULL), "X" spans both rows — followed
    by an away ``tr`` of 9 cells; a side with nothing at stake may lack empty
    stake cells. Section rows (2 cells) name the competition/stage and
    the unit of "So Far"; the header repeats inside the table. The country
    accordion after the table is not read. An empty table is data truth (24.09).
    Anything else raises ``LayoutChanged`` and nothing parsed is written.
    """

    rating_date, page = page_h1(html)
    if page != "Fixtures":
        raise LayoutChanged(f"F1 h1 points to {page!r}, expected 'Fixtures'")
    created = page_created_at(html)
    doc = _parse_html(html, "/Fixtures")
    blatt = doc.xpath('//div[@class="blatt"]')
    if len(blatt) != 1:
        raise LayoutChanged(f"F1 expected one main block, got {len(blatt)}")
    tables = blatt[0].xpath("./table")
    if not tables and not blatt[0].xpath(".//tr") and len(blatt[0]) == 2:
        # 24.09: only the h1 and "Page created on" — no matches announced
        return FixturesPage(rating_date=rating_date, page_created_at=created, rows=[])
    if len(tables) != 1:
        raise LayoutChanged(f"F1 expected one fixtures table, got {len(tables)}")
    trs = [tr for tr in tables[0].xpath(".//tr") if tr.xpath("./td|./th")]
    header = tuple(_wide_text(c) for c in trs[0].xpath("./th")) if trs else ()
    if header != FIXTURES_HEADERS:
        raise LayoutChanged(f"F1 fixtures table headers changed: {header}")
    rows: List[Dict[str, Any]] = []
    seen = set()
    competition = unit = None
    i = 1
    while i < len(trs):
        cells = trs[i].xpath("./td|./th")
        i += 1
        if tuple(_wide_text(c) for c in cells) == FIXTURES_HEADERS:
            continue  # the header repeats inside the table
        if len(cells) == 1 and cells[0].get("colspan") == "11" and not _text(cells[0]):
            continue  # spacer
        if len(cells) == 2 and cells[0].get("colspan") == "3":
            competition, unit = _text(cells[0]) or None, _text(cells[1]) or None
            if not competition:
                raise LayoutChanged("F2 fixtures section row without a name")
            continue
        game = cells[0].get("data-live-status-game-id") if cells else None
        cells = _no_stake_padded(cells, 6, FIXTURE_HOME_CELLS) if game else cells
        if len(cells) != FIXTURE_HOME_CELLS or not game:
            raise LayoutChanged(f"F2 fixtures row {len(rows)} has {len(cells)} cells")
        away = _no_stake_padded(trs[i].xpath("./td"), 4, FIXTURE_AWAY_CELLS) if i < len(trs) else []
        i += 1
        if len(away) != FIXTURE_AWAY_CELLS:
            raise LayoutChanged(f"F2 fixtures game {game}: away row has {len(away)} cells")
        if competition is None:
            raise LayoutChanged(f"F2 fixtures game {game} before any section row")
        if not (game.isascii() and game.isdigit()) or game in seen:
            raise LayoutChanged(f"F3 fixtures game id {game!r} invalid or repeated")
        game_id = int(game)
        if game_id > _INT64_MAX:
            raise LayoutChanged(f"F3 fixtures game id {game!r} exceeds int64")
        seen.add(game)
        kickoffs = set(cells[0].xpath(".//@data-utc-time"))
        kickoff = _UTC_KICKOFF.match(next(iter(kickoffs))) if len(kickoffs) == 1 else None
        played = not kickoffs and _GAME_STATUS.match(_text(cells[0]))
        if not kickoff and not played:
            raise LayoutChanged(f"F3 fixtures game {game}: kick-off {sorted(kickoffs)}")
        if _text(cells[5]) or _text(away[2]):
            raise LayoutChanged(f"F3 fixtures game {game}: '1'/'2' cell of the wrong side filled")
        home = _fixture_side(cells[1], cells, 2, 3, 6)
        visitor = _fixture_side(away[0], away, 1, 3, 4)
        draw = _pct(cells[4], "F3 draw %")
        shares = (home["win_pct"], draw, visitor["win_pct"])
        if None in shares or not FIXTURE_PCT_SUM[0] <= sum(shares) <= FIXTURE_PCT_SUM[1]:
            raise LayoutChanged(f"F3 fixtures game {game}: 1/X/2 {shares} do not sum to 100")
        row = {
            "game_id": game_id,
            "kickoff_utc": (datetime.strptime(kickoff.group(1), "%Y-%m-%dT%H:%M")
                            if kickoff else None),
            "competition": competition,
            "so_far_unit": unit,
            "row_seq": len(rows),
            "draw_pct": draw,
        }
        for side, team in (("home", home), ("away", visitor)):
            for name, value in team.items():
                row[f"{side}_{name}"] = value
        rows.append(row)
    if rows and not any(row["home_slug"] or row["away_slug"] for row in rows):
        raise LayoutChanged("F4 fixtures table has no club links")
    return FixturesPage(rating_date=rating_date, page_created_at=created, rows=rows)
