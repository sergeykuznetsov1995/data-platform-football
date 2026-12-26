"""Pure replay parsers for all 7 SoFIFA v2 Bronze tables (zero network/DB/soccerdata)."""

from __future__ import annotations

import io
import json
import re
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Any, Mapping, Sequence
from urllib.parse import parse_qs, urlsplit

from lxml import html as lxml_html

from scrapers.base.pyiceberg_writer import deduplicate_rows
from scrapers.base.raw_pipeline import PlanItem, RawRecord, TableBatch
from scrapers.sofifa_v2.contracts import (
    LEAGUE_TABLE,
    PARSER_VERSION,
    PLAYER_CHANGELOG_TABLE,
    PLAYER_ROLE_TABLE,
    PLAYER_TABLE,
    POSITION_CODE_BY_LABEL,
    ROLE_SHOW_COLS,
    ROSTER_TABLE,
    SHOW_COL_TO_PLAYER_FIELD,
    SOURCE_NAME,
    SQUAD_TABLE,
    TABLE_CONTRACTS,
    TEAM_TABLE,
    build_write_spec,
)

_ROSTER_PARAM_RE = re.compile(r"[?&]r=(\d+)", re.IGNORECASE)
_EDITION_RE = re.compile(r"^([A-Za-z]+)\s*(\d{2})$")
_PLAYER_LINK_RE = re.compile(r"/player/(\d+)/([^/?#]+)/?(?:(\d+)/)?")
_TEAM_LINK_RE = re.compile(r"/team/(\d+)/([^/?#]+)/?(?:(\d+)/)?")
_LEAGUE_LINK_RE = re.compile(r"[?&]lg(?:\[\])?=(\d+)|/league/(\d+)/")
_NAT_LINK_RE = re.compile(r"[?&]na=(\d+)")
_CONTRACT_RANGE_RE = re.compile(r"(\d{4})\s*~\s*(\d{4})")
_DATE_FULL_RE = re.compile(r"([A-Z][a-z]{2}\s+\d{1,2},\s+\d{4})")
_MONEY_RE = re.compile(r"€\s*([\d.]+)\s*([BMK]?)", re.IGNORECASE)
_DELTA_RE = re.compile(r"([+-]\d+)")
_INT_RE = re.compile(r"(-?\d+)")
_FLOAT_RE = re.compile(r"(-?\d+(?:\.\d+)?)")
_HEIGHT_RE = re.compile(r"(\d{2,3})\s*cm", re.IGNORECASE)
_WEIGHT_RE = re.compile(r"(\d{2,3})\s*kg", re.IGNORECASE)
_ROLE_RE = re.compile(r"^([A-Z]{2,3})\s+(.+?)\s*(\+\+|\+)?$")
_ARROW_CHANGE_RE = re.compile(r"^(.*?)\s*(?:→|->)\s*(.*?)$")

_WOMEN_TOKEN_RE = re.compile(
    r"\b(?:women|woman|frauen|f[ée]minine|femminile|femenin[ao]|damallsvenskan|nwsl|wsl|arkema|liga\s+f|super\s+league\s+women)\b",
    re.IGNORECASE,
)

_PLAYER_INT_FIELDS = frozenset(
    {
        "age",
        "birth_year",
        "height_cm",
        "weight_kg",
        "overall_rating",
        "overall_delta",
        "potential",
        "potential_delta",
        "best_overall",
        "growth",
        "weak_foot",
        "skill_moves",
        "international_reputation",
        "club_kit_number",
        "contract_start_year",
        "contract_valid_until",
        "national_kit_number",
        "pace",
        "shooting",
        "passing",
        "dribbling_agg",
        "defending_agg",
        "physical_agg",
        "total_attacking",
        "total_skill",
        "total_movement",
        "total_power",
        "total_mentality",
        "total_defending",
        "total_goalkeeping",
        "total_stats",
        "base_stats",
        "crossing",
        "finishing",
        "heading_accuracy",
        "short_passing",
        "volleys",
        "dribbling",
        "curve",
        "fk_accuracy",
        "long_passing",
        "ball_control",
        "acceleration",
        "sprint_speed",
        "agility",
        "reactions",
        "balance",
        "shot_power",
        "jumping",
        "stamina",
        "strength",
        "long_shots",
        "aggression",
        "interceptions",
        "attack_position",
        "vision",
        "penalties",
        "composure",
        "defensive_awareness",
        "standing_tackle",
        "sliding_tackle",
        "gk_diving",
        "gk_handling",
        "gk_kicking",
        "gk_positioning",
        "gk_reflexes",
        "playstyles_count",
    }
)
_PLAYER_BIGINT_FIELDS = frozenset({"player_id", "wage_eur", "value_eur", "release_clause_eur"})

_MAIN6_JS = {
    "pace": "PAC",
    "shooting": "SHO",
    "passing": "PAS",
    "dribbling_agg": "DRI",
    "defending_agg": "DEF",
    "physical_agg": "PHY",
}

_CARD_SKILL_LABELS: dict[str, str] = {
    "Crossing": "crossing",
    "Finishing": "finishing",
    "Heading accuracy": "heading_accuracy",
    "Short passing": "short_passing",
    "Volleys": "volleys",
    "Dribbling": "dribbling",
    "Curve": "curve",
    "FK Accuracy": "fk_accuracy",
    "Long passing": "long_passing",
    "Ball control": "ball_control",
    "Acceleration": "acceleration",
    "Sprint speed": "sprint_speed",
    "Agility": "agility",
    "Reactions": "reactions",
    "Balance": "balance",
    "Shot power": "shot_power",
    "Jumping": "jumping",
    "Stamina": "stamina",
    "Strength": "strength",
    "Long shots": "long_shots",
    "Aggression": "aggression",
    "Interceptions": "interceptions",
    "Attack position": "attack_position",
    "Vision": "vision",
    "Penalties": "penalties",
    "Composure": "composure",
    "Defensive awareness": "defensive_awareness",
    "Standing tackle": "standing_tackle",
    "Sliding tackle": "sliding_tackle",
    "GK Diving": "gk_diving",
    "GK Handling": "gk_handling",
    "GK Kicking": "gk_kicking",
    "GK Positioning": "gk_positioning",
    "GK Reflexes": "gk_reflexes",
}

_TEAM_LIST_COL_MAP: dict[str, tuple[str, str]] = {
    "oa": ("overall_rating", "int"),
    "at": ("attack_rating", "int"),
    "md": ("midfield_rating", "int"),
    "df": ("defence_rating", "int"),
    "tb": ("transfer_budget_eur", "eur"),
    "cw": ("club_worth_eur", "eur"),
    "ps": ("players_count", "int"),
    "sa": ("starting_xi_avg_age", "float"),
}


class SoFIFAParseError(ValueError):
    """Raised when a SoFIFA page or payload fails structural validation."""


@dataclass(frozen=True)
class LineageContext:
    """Lineage metadata attached to every row produced by pure replay parsers."""

    batch_id: str
    fetched_at: datetime
    raw_uri: str
    raw_sha256: str
    ingested_at: datetime | None = None
    parser_version: str = PARSER_VERSION
    source: str = SOURCE_NAME

    def to_columns(self) -> dict[str, Any]:
        fetched = _to_naive_utc(self.fetched_at)
        ingested = _to_naive_utc(self.ingested_at or self.fetched_at)
        return {
            "_source": self.source,
            "_ingested_at": ingested,
            "_batch_id": self.batch_id,
            "_source_fetched_at": fetched,
            "raw_uri": self.raw_uri,
            "raw_sha256": self.raw_sha256,
            "parser_version": self.parser_version,
        }


def _to_naive_utc(value: datetime | str) -> datetime:
    if isinstance(value, str):
        text = value.strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        dt = datetime.fromisoformat(text)
    else:
        dt = value
    if dt.tzinfo is not None:
        return dt.astimezone(timezone.utc).replace(tzinfo=None)
    return dt


def _parse_html(body: bytes) -> lxml_html.HtmlElement:
    parser = lxml_html.HTMLParser(encoding="utf-8")
    return lxml_html.parse(io.BytesIO(body), parser=parser).getroot()


def _clean_text(text: str | None) -> str | None:
    if text is None:
        return None
    normalized = " ".join(text.split()).strip()
    return normalized or None


def _parse_int(text: str | None) -> int | None:
    cleaned = _clean_text(text)
    if not cleaned:
        return None
    m = _INT_RE.search(cleaned.replace(",", ""))
    return int(m.group(1)) if m else None


def _parse_float(text: str | None) -> float | None:
    cleaned = _clean_text(text)
    if not cleaned:
        return None
    m = _FLOAT_RE.search(cleaned.replace(",", ""))
    return float(m.group(1)) if m else None


def _parse_eur(text: str | None) -> int | None:
    cleaned = _clean_text(text)
    if not cleaned:
        return None
    m = _MONEY_RE.search(cleaned)
    if not m:
        return None
    suffix = m.group(2).upper()
    mult = {"B": 1_000_000_000, "M": 1_000_000, "K": 1_000, "": 1}[suffix]
    return int(round(float(m.group(1)) * mult))


def _parse_date(text: str | None) -> date | None:
    cleaned = _clean_text(text)
    if not cleaned:
        return None
    for fmt in ("%b %d, %Y", "%B %d, %Y", "%Y-%m-%d"):
        try:
            return datetime.strptime(cleaned, fmt).date()
        except ValueError:
            continue
    return None


def _parse_edition_meta(label: str) -> tuple[str, int | None]:
    compact = re.sub(r"\s+", "", label.strip())
    m = _EDITION_RE.match(compact)
    if not m:
        return compact.upper(), None
    prefix, digits = m.group(1).upper(), int(m.group(2))
    return f"{prefix}{digits:02d}", digits


def _extract_roster_id_from_url(value: str | None) -> str | None:
    if not value:
        return None
    m = _ROSTER_PARAM_RE.search(value)
    return m.group(1) if m else None


def _extract_cell_value_and_delta(td: lxml_html.HtmlElement) -> tuple[str | None, int | None]:
    """Extract primary value from ./em (or direct text) without concatenating delta spans."""
    ems = td.xpath("./em")
    if ems:
        primary = _clean_text(ems[0].text_content())
    else:
        direct_texts = [t.strip() for t in td.xpath("./text()") if t.strip()]
        if direct_texts:
            primary = _clean_text(" ".join(direct_texts))
        else:
            spans = td.xpath("./span")
            if spans:
                primary = _clean_text(spans[0].text_content())
            else:
                primary = _clean_text(td.text_content())
    delta: int | None = None
    delta_nodes = td.xpath(
        ".//span[contains(@class,'plus') or contains(@class,'minus')]"
    )
    if delta_nodes:
        dm = _DELTA_RE.search(delta_nodes[0].text_content())
        if dm:
            delta = int(dm.group(1))
    return primary, delta


def parse_role_cell_text(raw: str | None) -> tuple[str | None, str, str] | None:
    """Parse role text such as 'RB Fullback ++' -> ('RB', 'Fullback', '++')."""
    cleaned = _clean_text(raw)
    if not cleaned:
        return None
    m = _ROLE_RE.match(cleaned)
    if m and m.group(1) in POSITION_CODE_BY_LABEL:
        pos_code = m.group(1)
        role_name = m.group(2).strip()
        level = m.group(3) or "base"
        return pos_code, role_name, level
    if cleaned.endswith("++"):
        return None, cleaned[:-2].strip(), "++"
    if cleaned.endswith("+"):
        return None, cleaned[:-1].strip(), "+"
    return None, cleaned, "base"


def _classify_league_gender(name: str, explicit_gender: str | None = None) -> str:
    if explicit_gender is not None:
        eg = str(explicit_gender).strip().lower()
        if eg in {"male", "men", "m", "0"}:
            return "male"
        if eg in {"female", "women", "f", "w", "1"}:
            return "female"
    if _WOMEN_TOKEN_RE.search(name):
        return "female"
    return "male"


def _classify_competition_type(name: str, explicit_type: str | None = None) -> str:
    if explicit_type:
        et = str(explicit_type).strip().lower()
        if et in {"domestic", "national", "international", "rest_of_world"}:
            return et
    low = name.lower()
    if "national" in low or "international" in low or "world cup" in low:
        return "national"
    if "rest of world" in low:
        return "rest_of_world"
    return "domestic"


def _new_empty_player_row(roster_id: str, player_id: int, source_tier: str, lineage: LineageContext) -> dict[str, Any]:
    row: dict[str, Any] = {
        field.name: None
        for field in TABLE_CONTRACTS[PLAYER_TABLE].schema
    }
    row.update(lineage.to_columns())
    row["roster_id"] = roster_id
    row["player_id"] = int(player_id)
    row["source_tier"] = source_tier
    row["is_free_agent"] = False
    return row


def _new_empty_team_row(roster_id: str, team_id: int, source_tier: str, lineage: LineageContext) -> dict[str, Any]:
    row: dict[str, Any] = {
        field.name: None
        for field in TABLE_CONTRACTS[TEAM_TABLE].schema
    }
    row.update(lineage.to_columns())
    row["roster_id"] = roster_id
    row["team_id"] = int(team_id)
    row["source_tier"] = source_tier
    return row


def parse_rosters_html(
    body: bytes,
    *,
    lineage: LineageContext,
) -> tuple[dict[str, Any], ...]:
    """Parse select#select-version and select#select-roster from SoFIFA homepage."""
    root = _parse_html(body)
    version_opts = root.xpath('//select[@id="select-version"]/option')
    if not version_opts:
        raise SoFIFAParseError("Missing select#select-version options in SoFIFA homepage")

    rows_by_id: dict[str, dict[str, Any]] = {}
    roster_dates: dict[str, tuple[str, date | None]] = {}

    for opt in root.xpath('//select[@id="select-roster"]/option'):
        rid = _extract_roster_id_from_url(opt.get("value"))
        if not rid:
            continue
        label = _clean_text(opt.text_content()) or rid
        roster_dates[rid] = (label, _parse_date(label))

    current_edition_code: str | None = None
    current_edition_label: str | None = None
    current_version_num: int | None = None

    for idx, opt in enumerate(version_opts):
        rid = _extract_roster_id_from_url(opt.get("value"))
        if not rid:
            continue
        ed_label = _clean_text(opt.text_content()) or rid
        ed_code, ver_num = _parse_edition_meta(ed_label)
        if opt.get("selected") is not None or (idx == 0 and current_edition_code is None):
            current_edition_code = ed_code
            current_edition_label = ed_label
            current_version_num = ver_num
        date_label, parsed_date = roster_dates.get(rid, (ed_label, None))
        row = {
            "roster_id": rid,
            "edition_code": ed_code,
            "edition_label": ed_label,
            "version_number": ver_num,
            "roster_date": parsed_date,
            "roster_label": date_label,
            "is_edition_final": True,
            "is_selected": opt.get("selected") is not None,
        }
        row.update(lineage.to_columns())
        rows_by_id[rid] = row

    if not rows_by_id:
        raise SoFIFAParseError("0 valid rosters extracted from select#select-version")

    for rid, (date_label, parsed_date) in roster_dates.items():
        if rid in rows_by_id:
            continue
        inferred_ver = int(rid[:2]) if len(rid) >= 2 and rid[:2].isdigit() else current_version_num
        row = {
            "roster_id": rid,
            "edition_code": current_edition_code or (f"FC{inferred_ver:02d}" if inferred_ver is not None else rid),
            "edition_label": current_edition_label or (f"FC{inferred_ver:02d}" if inferred_ver is not None else rid),
            "version_number": inferred_ver,
            "roster_date": parsed_date,
            "roster_label": date_label,
            "is_edition_final": False,
            "is_selected": False,
        }
        row.update(lineage.to_columns())
        rows_by_id[rid] = row

    return tuple(rows_by_id[k] for k in sorted(rows_by_id, reverse=True))


def parse_leagues_payload(
    body: bytes,
    *,
    roster_id: str,
    lineage: LineageContext,
    male_only: bool = True,
) -> tuple[dict[str, Any], ...]:
    """Parse leagues from /api/league JSON, partner JSON, or /leagues HTML."""
    roster_str = str(roster_id).strip()
    if not roster_str:
        raise SoFIFAParseError("roster_id must not be empty")
    text = body.decode("utf-8", "replace").lstrip()
    records: list[dict[str, Any]] = []

    if text.startswith("{") or text.startswith("["):
        payload = json.loads(text)
        data = payload.get("data", []) if isinstance(payload, dict) else payload
        for entry in data:
            if not isinstance(entry, dict):
                continue
            children = entry.get("childs")
            if isinstance(children, list):
                parent_country = _clean_text(entry.get("value") or entry.get("country"))
                parent_country_id = _parse_int(str(entry.get("id"))) if entry.get("id") is not None else None
                for child in children:
                    if not isinstance(child, dict) or child.get("id") is None:
                        continue
                    name = _clean_text(child.get("value") or child.get("name")) or ""
                    country = _clean_text(child.get("nationName") or child.get("country")) or parent_country
                    gender = _classify_league_gender(name, child.get("gender"))
                    comp_type = _classify_competition_type(name, child.get("type"))
                    row = {
                        "roster_id": roster_str,
                        "league_id": int(child["id"]),
                        "league_name": name,
                        "country_name": country,
                        "country_id": (
                            int(child["nationId"])
                            if child.get("nationId") is not None
                            else parent_country_id
                        ),
                        "competition_type": comp_type,
                        "gender": gender,
                    }
                    row.update(lineage.to_columns())
                    records.append(row)
            elif entry.get("id") is not None:
                name = _clean_text(entry.get("name") or entry.get("value")) or ""
                gender = _classify_league_gender(name, entry.get("gender"))
                comp_type = _classify_competition_type(name, entry.get("type"))
                row = {
                    "roster_id": roster_str,
                    "league_id": int(entry["id"]),
                    "league_name": name,
                    "country_name": _clean_text(entry.get("country") or entry.get("nationName")),
                    "country_id": int(entry["countryId"]) if entry.get("countryId") is not None else None,
                    "competition_type": comp_type,
                    "gender": gender,
                }
                row.update(lineage.to_columns())
                records.append(row)
    else:
        root = _parse_html(body)
        for tr in root.xpath("//table/tbody/tr"):
            links = tr.xpath(".//a[@href]")
            lid: int | None = None
            name: str | None = None
            for link in links:
                href = link.get("href") or ""
                m = _LEAGUE_LINK_RE.search(href)
                if m:
                    lid = int(m.group(1) or m.group(2))
                    name = _clean_text(link.text_content())
                    break
            if lid is None:
                continue
            country_imgs = tr.xpath(".//img[contains(@class,'flag')]/@title")
            country = _clean_text(country_imgs[0]) if country_imgs else None
            explicit_gender = tr.get("data-gender")
            gender = _classify_league_gender(name or "", explicit_gender)
            comp_type = _classify_competition_type(name or "", tr.get("data-type"))
            row = {
                "roster_id": roster_str,
                "league_id": lid,
                "league_name": name or str(lid),
                "country_name": country,
                "country_id": None,
                "competition_type": comp_type,
                "gender": gender,
            }
            row.update(lineage.to_columns())
            records.append(row)

    if male_only:
        records = [r for r in records if r["gender"] == "male"]
    deduped = deduplicate_rows(records, ("roster_id", "league_id"), policy="keep_last")
    if not deduped:
        raise SoFIFAParseError(f"0 leagues parsed for roster_id={roster_str} (male_only={male_only})")
    deduped.sort(key=lambda r: int(r["league_id"]))
    return tuple(deduped)


def _parse_team_cell(row: dict[str, Any], team_td: lxml_html.HtmlElement) -> None:
    """Handle all 4 observed FC 27 team/contract cell layouts."""
    team_links = [
        (a, _TEAM_LINK_RE.search(a.get("href") or ""))
        for a in team_td.xpath(".//a[@href]")
    ]
    team_links = [(a, m) for a, m in team_links if m is not None]
    sub_text = _clean_text(team_td.xpath("string(.//div[contains(@class,'sub')])")) or ""

    if len(team_links) == 0:
        row["is_free_agent"] = "free" in sub_text.lower() or "free" in (
            _clean_text(team_td.text_content()) or ""
        ).lower()
        return

    first_a, first_m = team_links[0]
    first_id = int(first_m.group(1))
    first_name = _clean_text(first_a.text_content())

    if len(team_links) >= 2:
        # On loan: first link is current club, second link inside div.sub is parent club.
        second_a, second_m = team_links[1]
        row["club_team_id"] = first_id
        row["club_team_name"] = first_name
        row["loaned_from_team_id"] = int(second_m.group(1))
        row["loaned_from_team_name"] = _clean_text(second_a.text_content())
        row["is_free_agent"] = False
        dm = _DATE_FULL_RE.search(sub_text)
        if dm and not row.get("loan_date_end_raw"):
            row["loan_date_end_raw"] = dm.group(1)
        return

    # Exactly 1 team link: either club with contract range OR national team + "Free".
    if "free" in sub_text.lower():
        row["is_free_agent"] = True
        row["national_team_id"] = first_id
        row["national_team_name"] = first_name
        return

    row["club_team_id"] = first_id
    row["club_team_name"] = first_name
    row["is_free_agent"] = False
    cm = _CONTRACT_RANGE_RE.search(sub_text)
    if cm:
        row["contract_start_year"] = int(cm.group(1))
        row["contract_valid_until"] = int(cm.group(2))


def parse_players_list_html(
    body: bytes,
    *,
    roster_id: str | None,
    lineage: LineageContext,
) -> tuple[tuple[dict[str, Any], ...], tuple[dict[str, Any], ...]]:
    """Parse /players listing HTML into (sofifa_player rows, sofifa_player_role rows)."""
    root = _parse_html(body)
    trs = root.xpath("//table/tbody/tr")
    if not trs:
        raise SoFIFAParseError("No player rows found in //table/tbody/tr")

    players: list[dict[str, Any]] = []
    roles: list[dict[str, Any]] = []

    for tr in trs:
        player_links = tr.xpath(".//a[contains(@href,'/player/')]")
        if not player_links:
            continue
        link = player_links[0]
        href = link.get("href") or ""
        pm = _PLAYER_LINK_RE.search(href)
        if not pm:
            continue
        pid = int(pm.group(1))
        slug = pm.group(2)
        row_roster = str(pm.group(3) or roster_id or "").strip()
        if not row_roster:
            raise SoFIFAParseError(f"Cannot determine roster_id for player {pid}")

        row = _new_empty_player_row(row_roster, pid, "list", lineage)
        row["player_slug"] = slug
        row["short_name"] = _clean_text(link.text_content())
        row["full_name"] = _clean_text(link.get("data-tippy-content")) or row["short_name"]

        # Flags -> primary and optional secondary nationality.
        na_links = tr.xpath(".//a[contains(@href,'/players?na=')]")
        for idx, na_a in enumerate(na_links[:2]):
            nm = _NAT_LINK_RE.search(na_a.get("href") or "")
            img_titles = na_a.xpath(".//img/@title")
            nat_id = int(nm.group(1)) if nm else None
            nat_name = _clean_text(img_titles[0]) if img_titles else None
            if idx == 0:
                row["nationality_id"] = nat_id
                row["nationality_name"] = nat_name
            else:
                row["secondary_nationality_id"] = nat_id
                row["secondary_nationality_name"] = nat_name

        # Position badges scoped strictly inside the player cell (avoid leaking bp/cp badges).
        name_td = link.getparent()
        pos_labels = (
            [
                p
                for p in (_clean_text(s.text_content()) for s in name_td.xpath(".//span[contains(@class,'pos')]"))
                if p
            ]
            if name_td is not None
            else []
        )
        if pos_labels:
            row["positions"] = ", ".join(pos_labels)
            row["primary_position"] = pos_labels[0]

        # Team / contract / loan / free-agent cell.
        tds = tr.xpath("./td")
        team_td = None
        for td in tds:
            if td.get("data-col") is None and (
                td.xpath(".//a[contains(@href,'/team/')]")
                or td.xpath(".//div[contains(@class,'sub')]")
            ):
                team_td = td
                break
        if team_td is not None:
            _parse_team_cell(row, team_td)

        # Named data-col cells (covers all 91 showCol[] options).
        for td in tr.xpath("./td[@data-col]"):
            col = str(td.get("data-col") or "").strip()
            if not col:
                continue
            if col in ROLE_SHOW_COLS:
                slot = int(col[2:])
                parsed_role = parse_role_cell_text(td.text_content())
                if parsed_role is not None:
                    pos_code, role_name, role_level = parsed_role
                    role_row = {
                        "roster_id": row_roster,
                        "player_id": pid,
                        "slot": slot,
                        "position_code": pos_code,
                        "role_name": role_name,
                        "role_level": role_level,
                        "role_raw": _clean_text(td.text_content()),
                        "focus": None,
                        "source_tier": "list",
                    }
                    role_row.update(lineage.to_columns())
                    roles.append(role_row)
                continue

            field_name = SHOW_COL_TO_PLAYER_FIELD.get(col)
            if not field_name:
                continue
            val_text, delta = _extract_cell_value_and_delta(td)
            if col == "pi":
                parsed_pi = _parse_int(val_text)
                if parsed_pi is not None and parsed_pi != pid:
                    raise SoFIFAParseError(
                        f"data-col='pi' ({parsed_pi}) does not match player URL id ({pid})"
                    )
                continue
            if col == "oa" and delta is not None:
                row["overall_delta"] = delta
            elif col == "pt" and delta is not None:
                row["potential_delta"] = delta

            if field_name in _PLAYER_BIGINT_FIELDS:
                if col in {"wg", "vl", "rc"}:
                    row[field_name] = _parse_eur(val_text)
                else:
                    row[field_name] = _parse_int(val_text)
            elif field_name in _PLAYER_INT_FIELDS:
                row[field_name] = _parse_int(val_text)
            elif col in {"ps1", "ps2"}:
                items = list(
                    dict.fromkeys(
                        t
                        for t in (_clean_text(n.text_content()) for n in td.xpath(".//span|.//a[not(.//span)]"))
                        if t
                    )
                )
                row[field_name] = ", ".join(items) if items else val_text
            else:
                row[field_name] = val_text

        players.append(row)

    if not players:
        raise SoFIFAParseError("0 player rows parsed from listing HTML")
    return tuple(players), tuple(roles)


def parse_player_card_html(
    body: bytes,
    *,
    player_id: int | None,
    roster_id: str | None,
    lineage: LineageContext,
) -> tuple[dict[str, Any], tuple[dict[str, Any], ...]]:
    """Parse /player/{id}/ card HTML into (sofifa_player row, sofifa_player_role rows)."""
    raw_text = body.decode("utf-8", "replace")
    root = _parse_html(body)

    profile_nodes = root.xpath("//div[contains(@class,'profile')]")
    if not profile_nodes:
        raise SoFIFAParseError("Missing div.profile in SoFIFA player card HTML")
    prof = profile_nodes[0]

    resolved_pid = player_id
    resolved_roster = str(roster_id).strip() if roster_id else None
    slug = None
    if resolved_pid is None or not resolved_roster:
        for href in root.xpath("//link[@rel='canonical']/@href | //a[contains(@href,'/player/')]/@href"):
            pm = _PLAYER_LINK_RE.search(href)
            if pm:
                if resolved_pid is None:
                    resolved_pid = int(pm.group(1))
                if slug is None:
                    slug = pm.group(2)
                if not resolved_roster and pm.group(3):
                    resolved_roster = pm.group(3)
                if resolved_pid is not None and resolved_roster:
                    break
    if resolved_pid is None or not resolved_roster:
        raise SoFIFAParseError("Cannot resolve player_id/roster_id from player card HTML")

    row = _new_empty_player_row(resolved_roster, resolved_pid, "card", lineage)
    row["player_slug"] = slug

    h1_nodes = prof.xpath(".//h1")
    if h1_nodes:
        h1 = h1_nodes[0]
        before_br = _clean_text(h1.xpath("string(./text()[1])"))
        after_br = _clean_text(h1.xpath("string(./br/following-sibling::text()[1])"))
        row["short_name"] = before_br or after_br
        row["full_name"] = after_br or before_br

    prof_text = _clean_text(prof.text_content()) or ""
    mp = re.search(r"\b([A-Z]{2,3}(?:,\s*[A-Z]{2,3})*)\b\s+(\d{1,2})\s*y\.o\.", prof_text)
    if mp:
        row["positions"] = mp.group(1)
        row["primary_position"] = mp.group(1).split(",")[0].strip()
        row["age"] = int(mp.group(2))
    md = re.search(r"\(([A-Z][a-z]{2}\s+\d{1,2},\s+\d{4})\)", prof_text)
    if md:
        parsed_dob = _parse_date(md.group(1))
        row["dob"] = parsed_dob
        if parsed_dob is not None:
            row["birth_year"] = parsed_dob.year
    mh = _HEIGHT_RE.search(prof_text)
    if mh:
        row["height_cm"] = int(mh.group(1))
    mw = _WEIGHT_RE.search(prof_text)
    if mw:
        row["weight_kg"] = int(mw.group(1))

    flag_links = prof.xpath(".//a[contains(@href,'/players?na=')]")
    for idx, fa in enumerate(flag_links[:2]):
        nm = _NAT_LINK_RE.search(fa.get("href") or "")
        titles = fa.xpath(".//img/@title")
        if idx == 0:
            row["nationality_id"] = int(nm.group(1)) if nm else None
            row["nationality_name"] = _clean_text(titles[0]) if titles else None
        else:
            row["secondary_nationality_id"] = int(nm.group(1)) if nm else None
            row["secondary_nationality_name"] = _clean_text(titles[0]) if titles else None

    # 6 card aggregates from inline JS POINT_* vars.
    for col, ab in _MAIN6_JS.items():
        m = re.search(rf"POINT_{ab}\s*=\s*(\d+)", raw_text)
        if m:
            row[col] = int(m.group(1))

    # Top-level Overall rating / Potential.
    for field_name, label in (("overall_rating", "Overall rating"), ("potential", "Potential")):
        nodes = root.xpath(
            f"//div[contains(@class,'block-quarter')][.//*[normalize-space()='{label}']]//em/text()"
            f" | //p[.//text()[contains(.,'{label}')]]/span/em/text()"
            f" | //div[contains(.,'{label}')]/em/text()"
        )
        if nodes:
            row[field_name] = _parse_int(nodes[0])

    body_text = root.text_content()
    mv = re.search(r"(€\s*[\d.]+[MK]?)\s*Value", body_text, re.IGNORECASE)
    mwage = re.search(r"(€\s*[\d.]+[MK]?)\s*Wage", body_text, re.IGNORECASE)
    mrc = re.search(r"Release clause\s*(€\s*[\d.]+[MK]?)", body_text, re.IGNORECASE)
    if mv:
        row["value_eur"] = _parse_eur(mv.group(1))
    if mwage:
        row["wage_eur"] = _parse_eur(mwage.group(1))
    if mrc:
        row["release_clause_eur"] = _parse_eur(mrc.group(1))

    # 34 detailed skills (Attack position != GK Positioning; Dribbling != POINT_DRI).
    for label, field_name in _CARD_SKILL_LABELS.items():
        val: int | None = None
        for xpath in (
            f"//p[.//text()[contains(.,'{label}')]]/span/em/text()",
            f"//li[not(self::script)][.//text()[contains(.,'{label}')]]/em/text()",
            f"//div[not(.//div)][contains(.,'{label}')]/em/text()",
        ):
            nodes = root.xpath(xpath)
            if nodes:
                val = _parse_int(nodes[0])
                if val is not None:
                    break
        row[field_name] = val

    # Text fields where value is the label's following sibling text.
    for field_name, label in (
        ("preferred_foot", "Preferred foot"),
        ("body_type", "Body type"),
        ("real_face", "Real face"),
        ("accelerate_type", "Acceleration type"),
        ("accelerate_type", "AcceleRATE"),
    ):
        if row.get(field_name):
            continue
        nodes = root.xpath(f"//label[normalize-space()='{label}']/following-sibling::text()[1]")
        if nodes and _clean_text(nodes[0]):
            row[field_name] = _clean_text(nodes[0])

    # Star-rated fields where number sits BEFORE the <label>.
    for field_name, label in (
        ("weak_foot", "Weak foot"),
        ("skill_moves", "Skill moves"),
        ("international_reputation", "International reputation"),
    ):
        nodes = root.xpath(f"//p[label[normalize-space()='{label}']]/text()[1]")
        if nodes:
            row[field_name] = _parse_int(nodes[0])

    bp = root.xpath("//p[label[normalize-space()='Best position']]/span/text()")
    if bp:
        row["best_position"] = _clean_text(bp[0])
    bo = root.xpath("//p[label[normalize-space()='Best overall']]/em/text()")
    if bo:
        row["best_overall"] = _parse_int(bo[0])

    # PlayStyles split into base vs gold (+).
    ps_nodes = root.xpath("//div[h5[normalize-space()='PlayStyles']]/p//span/text()")
    base_ps: list[str] = []
    plus_ps: list[str] = []
    for raw_ps in ps_nodes:
        ps = _clean_text(raw_ps)
        if not ps:
            continue
        if ps.endswith("+"):
            plus_ps.append(ps)
        else:
            base_ps.append(ps)
    if base_ps:
        row["playstyles"] = ", ".join(base_ps)
    if plus_ps:
        row["playstyles_plus"] = ", ".join(plus_ps)
    if base_ps or plus_ps:
        row["playstyles_count"] = len(base_ps) + len(plus_ps)

    sp_nodes = root.xpath("//div[h5[normalize-space()='Player specialities']]/p/a/text()")
    specs = [s.lstrip("#").strip() for s in (_clean_text(x) for x in sp_nodes) if s]
    if specs:
        row["specialities"] = ", ".join(specs)

    # Club, loan, and national team blocks.
    for col in root.xpath("//div[contains(@class,'col')][.//a[contains(@href,'/team/')]]"):
        h5_text = (_clean_text(col.xpath("string(./h5)")) or "").lower()
        t_links = col.xpath(".//a[contains(@href,'/team/')]")
        if not t_links:
            continue
        tm = _TEAM_LINK_RE.search(t_links[0].get("href") or "")
        if not tm:
            continue
        tid = int(tm.group(1))
        tname = _clean_text(t_links[0].text_content())
        pos_node = col.xpath(".//label[normalize-space()='Position']/following-sibling::span/text()")
        kit_node = col.xpath(".//label[normalize-space()='Kit number']/following-sibling::text()[1]")

        if "national" in h5_text:
            row["national_team_id"] = tid
            row["national_team_name"] = tname
            if pos_node:
                row["national_position"] = _clean_text(pos_node[0])
            if kit_node:
                row["national_kit_number"] = _parse_int(kit_node[0])
        elif row.get("club_team_id") is None:
            row["club_team_id"] = tid
            row["club_team_name"] = tname
            if pos_node:
                row["club_position"] = _clean_text(pos_node[0])
            if kit_node:
                row["club_kit_number"] = _parse_int(kit_node[0])
            joined_node = col.xpath(".//label[normalize-space()='Joined']/following-sibling::text()[1]")
            if joined_node:
                row["joined_date_raw"] = _clean_text(joined_node[0])
            contract_node = col.xpath(
                ".//label[normalize-space()='Contract valid until']/following-sibling::text()[1]"
            )
            if contract_node:
                row["contract_valid_until"] = _parse_int(contract_node[0])
            loan_links = col.xpath(".//p[label[normalize-space()='Loaned from']]/a[contains(@href,'/team/')]")
            if loan_links:
                lm = _TEAM_LINK_RE.search(loan_links[0].get("href") or "")
                if lm:
                    row["loaned_from_team_id"] = int(lm.group(1))
                    row["loaned_from_team_name"] = _clean_text(loan_links[0].text_content())
            loan_end_node = col.xpath(
                ".//label[normalize-space()='Loan date end']/following-sibling::text()[1]"
            )
            if loan_end_node:
                row["loan_date_end_raw"] = _clean_text(loan_end_node[0])

    # FC IQ Roles block (optional focus).
    role_rows: list[dict[str, Any]] = []
    role_items = root.xpath(
        "//div[h5[normalize-space()='Roles' or normalize-space()='Player roles' or normalize-space()='FC IQ Roles']]"
        "//li | "
        "//div[h5[normalize-space()='Roles' or normalize-space()='Player roles' or normalize-space()='FC IQ Roles']]"
        "//p"
    )
    slot = 1
    for item in role_items:
        raw_role = _clean_text(
            item.xpath("string(./span[not(contains(@class,'focus'))][1])")
        )
        focus = _clean_text(item.xpath("string(.//span[contains(@class,'focus')])"))
        if not raw_role:
            raw_role = _clean_text(item.text_content())
            if focus and raw_role and raw_role.endswith(focus):
                raw_role = raw_role[: -len(focus)].strip(" -·:")
        if not raw_role:
            continue
        parsed_role = parse_role_cell_text(raw_role)
        if parsed_role is None:
            continue
        pos_code, role_name, role_level = parsed_role
        role_row = {
            "roster_id": resolved_roster,
            "player_id": resolved_pid,
            "slot": slot,
            "position_code": pos_code,
            "role_name": role_name,
            "role_level": role_level,
            "role_raw": raw_role,
            "focus": focus,
            "source_tier": "card",
        }
        role_row.update(lineage.to_columns())
        role_rows.append(role_row)
        slot += 1

    return row, tuple(role_rows)


def parse_player_changelog_html(
    body: bytes,
    *,
    player_id: int | None,
    default_roster_id: str | None,
    lineage: LineageContext,
) -> tuple[dict[str, Any], ...]:
    """Parse /player/{id}/{slug}/changeLog HTML into sofifa_player_changelog rows."""
    root = _parse_html(body)
    resolved_pid = player_id
    if resolved_pid is None:
        for href in root.xpath("//link[@rel='canonical']/@href | //a[contains(@href,'/player/')]/@href"):
            pm = _PLAYER_LINK_RE.search(href)
            if pm:
                resolved_pid = int(pm.group(1))
                break
    if resolved_pid is None:
        raise SoFIFAParseError("Cannot resolve player_id from changeLog HTML")

    blocks = root.xpath(
        "//div[contains(@class,'card') and .//h5] | //article[.//h5]"
    )
    rows: list[dict[str, Any]] = []
    for block in blocks:
        header = _clean_text(block.xpath("string(.//h5[1])"))
        if not header:
            continue
        dm = _DATE_FULL_RE.search(header)
        date_raw = dm.group(1) if dm else None
        change_date = _parse_date(date_raw)
        ed_label = header.replace(date_raw, "").strip(" -·,") if date_raw else header

        block_roster = block.get("data-roster")
        if not block_roster:
            for href in block.xpath(".//a/@href"):
                rid = _extract_roster_id_from_url(href)
                if rid:
                    block_roster = rid
                    break
                pm = _PLAYER_LINK_RE.search(href)
                if pm and pm.group(3):
                    block_roster = pm.group(3)
                    break
        if not block_roster:
            if change_date is not None:
                ed_code, _ = _parse_edition_meta(ed_label)
                block_roster = f"{ed_code}:{change_date.isoformat()}"
            elif default_roster_id:
                block_roster = str(default_roster_id).strip()
            else:
                continue

        # Prefer structured list/table items inside the update block.
        entries = block.xpath(".//li | .//tbody/tr")
        for entry in entries:
            tds = entry.xpath("./td")
            field_name: str | None = None
            old_val: str | None = None
            new_val: str | None = None
            if len(tds) >= 3:
                field_name = _clean_text(tds[0].text_content())
                old_val = _clean_text(tds[1].text_content())
                new_val = _clean_text(tds[2].text_content())
            else:
                text = _clean_text(entry.text_content())
                if not text:
                    continue
                if ":" in text:
                    cat, rest = text.split(":", 1)
                    cat = cat.strip()
                    rest = rest.strip()
                    am = _ARROW_CHANGE_RE.match(rest)
                    if am:
                        field_name = cat
                        old_val = _clean_text(am.group(1))
                        new_val = _clean_text(am.group(2))
                    else:
                        # Added / Removed tags disambiguated as "<Category>: <Item>".
                        if rest.lower().startswith("added "):
                            item = rest[6:].strip()
                            field_name = f"{cat}: {item}"
                            old_val = None
                            new_val = "added"
                        elif rest.lower().startswith("removed "):
                            item = rest[8:].strip()
                            field_name = f"{cat}: {item}"
                            old_val = "present"
                            new_val = "removed"
                        else:
                            field_name = f"{cat}: {rest}"
                            old_val = None
                            new_val = rest
                else:
                    am = _ARROW_CHANGE_RE.match(text)
                    if am:
                        field_name = _clean_text(am.group(1))
                        new_val = _clean_text(am.group(2))
            if not field_name:
                continue
            delta: int | None = None
            old_int = int(old_val) if old_val is not None and old_val.lstrip("-+").isdigit() else None
            new_int = int(new_val) if new_val is not None and new_val.lstrip("-+").isdigit() else None
            if old_int is not None and new_int is not None:
                delta = new_int - old_int

            rec = {
                "roster_id": str(block_roster),
                "player_id": int(resolved_pid),
                "field_name": field_name,
                "edition_label": ed_label or None,
                "change_date": change_date,
                "change_date_raw": date_raw,
                "old_value": old_val,
                "new_value": new_val,
                "delta": delta,
            }
            rec.update(lineage.to_columns())
            rows.append(rec)

    if not rows:
        has_player_link = False
        for href in root.xpath("//link[@rel='canonical']/@href | //a[contains(@href,'/player/')]/@href"):
            pm = _PLAYER_LINK_RE.search(href)
            if pm and int(pm.group(1)) == resolved_pid:
                has_player_link = True
                break
        has_profile_h1 = bool(root.xpath("//div[contains(@class,'profile')]//h1"))
        title_text = _clean_text(root.xpath("string(//title[1])")) or ""
        is_sofifa_page_with_h1 = (
            "sofifa" in title_text.lower() and bool(root.xpath("//h1"))
        )
        if has_player_link or has_profile_h1 or is_sofifa_page_with_h1:
            return ()
        raise SoFIFAParseError(
            f"Invalid or unparseable changeLog HTML for player_id={resolved_pid}"
        )
    return tuple(deduplicate_rows(rows, ("player_id", "roster_id", "field_name"), policy="keep_last"))


def parse_teams_list_html(
    body: bytes,
    *,
    roster_id: str | None,
    league_id: int | None,
    lineage: LineageContext,
    league_name: str | None = None,
) -> tuple[dict[str, Any], ...]:
    """Parse /teams listing HTML (8 live showCol[] columns)."""
    root = _parse_html(body)
    trs = root.xpath("//table/tbody/tr")
    if not trs:
        raise SoFIFAParseError("No team rows found in //table/tbody/tr")

    teams: list[dict[str, Any]] = []
    for tr in trs:
        links = tr.xpath(".//a[contains(@href,'/team/')]")
        if not links:
            continue
        tm = _TEAM_LINK_RE.search(links[0].get("href") or "")
        if not tm:
            continue
        tid = int(tm.group(1))
        slug = tm.group(2)
        row_roster = str(roster_id or tm.group(3) or "").strip()
        if not row_roster:
            raise SoFIFAParseError(f"Cannot determine roster_id for team {tid}")

        row = _new_empty_team_row(row_roster, tid, "list", lineage)
        row["team_slug"] = slug
        row["team_name"] = _clean_text(links[0].text_content())
        row["league_id"] = int(league_id) if league_id is not None else None
        row["league_name"] = league_name

        if row["league_id"] is None:
            for lhref in tr.xpath(".//a[contains(@href,'lg=')]/@href"):
                lm = _LEAGUE_LINK_RE.search(lhref)
                if lm:
                    row["league_id"] = int(lm.group(1) or lm.group(2))
                    break

        for td in tr.xpath("./td[@data-col]"):
            col = str(td.get("data-col") or "").strip()
            spec = _TEAM_LIST_COL_MAP.get(col)
            if not spec:
                continue
            field_name, kind = spec
            raw_val, _delta = _extract_cell_value_and_delta(td)
            if kind == "int":
                row[field_name] = _parse_int(raw_val)
            elif kind == "eur":
                row[field_name] = _parse_eur(raw_val)
            else:
                row[field_name] = _parse_float(raw_val)
        teams.append(row)

    if not teams:
        raise SoFIFAParseError("0 team rows parsed from teams listing HTML")
    return tuple(teams)


def parse_team_card_html(
    body: bytes,
    *,
    team_id: int | None,
    roster_id: str | None,
    lineage: LineageContext,
) -> tuple[dict[str, Any], tuple[dict[str, Any], ...]]:
    """Parse /team/{id}/ card HTML into (sofifa_team row, sofifa_squad rows)."""
    root = _parse_html(body)
    resolved_tid = team_id
    resolved_roster = str(roster_id).strip() if roster_id else None
    slug = None
    if resolved_tid is None or not resolved_roster:
        for href in root.xpath("//link[@rel='canonical']/@href | //a[contains(@href,'/team/')]/@href"):
            tm = _TEAM_LINK_RE.search(href)
            if tm:
                if resolved_tid is None:
                    resolved_tid = int(tm.group(1))
                if slug is None:
                    slug = tm.group(2)
                if not resolved_roster and tm.group(3):
                    resolved_roster = tm.group(3)
                if resolved_tid is not None and resolved_roster:
                    break
    if resolved_tid is None or not resolved_roster:
        raise SoFIFAParseError("Cannot resolve team_id/roster_id from team card HTML")

    row = _new_empty_team_row(resolved_roster, resolved_tid, "card", lineage)
    row["team_slug"] = slug

    h1 = root.xpath("//div[contains(@class,'profile')]//h1 | //h1")
    if h1:
        row["team_name"] = _clean_text(h1[0].text_content())

    league_links = root.xpath("//div[contains(@class,'profile')]//a[contains(@href,'lg=') or contains(@href,'/teams?lg=')]")
    if league_links:
        lm = _LEAGUE_LINK_RE.search(league_links[0].get("href") or "")
        if lm:
            row["league_id"] = int(lm.group(1) or lm.group(2))
        row["league_name"] = _clean_text(league_links[0].text_content())

    # Ratings & numeric metadata
    for field_name, label, kind in (
        ("overall_rating", "Overall", "int"),
        ("attack_rating", "Attack", "int"),
        ("midfield_rating", "Midfield", "int"),
        ("defence_rating", "Defence", "int"),
        ("transfer_budget_eur", "Transfer budget", "eur"),
        ("club_worth_eur", "Club worth", "eur"),
        ("domestic_prestige", "Domestic prestige", "int"),
        ("international_prestige", "International prestige", "int"),
        ("starting_xi_avg_age", "Starting XI average age", "float"),
        ("whole_team_avg_age", "Whole team average age", "float"),
        ("defensive_depth", "Depth", "int"),
        ("defensive_width", "Width", "int"),
    ):
        nodes = root.xpath(
            f"//p[label[normalize-space()='{label}']]/em/text()"
            f" | //li[label[normalize-space()='{label}']]/em/text()"
            f" | //div[span[normalize-space()='{label}']]//em/text()"
            f" | //label[normalize-space()='{label}']/following-sibling::text()[1]"
        )
        for n in nodes:
            txt = _clean_text(n)
            if not txt:
                continue
            if kind == "eur":
                val = _parse_eur(txt)
            elif kind == "float":
                val = _parse_float(txt)
            else:
                val = _parse_int(txt)
            if val is not None:
                row[field_name] = val
                break

    for field_name, label in (
        ("formation", "Formation"),
        ("defensive_style", "Defensive style"),
        ("offensive_style", "Offensive style"),
        ("build_up_play", "Build up play"),
        ("chance_creation", "Chance creation"),
        ("home_stadium", "Home stadium"),
    ):
        nodes = root.xpath(
            f"//label[normalize-space()='{label}']/following-sibling::text()[1]"
            f" | //p[label[normalize-space()='{label}']]/span/text()"
        )
        if nodes and _clean_text(nodes[0]):
            row[field_name] = _clean_text(nodes[0])

    rival_links = root.xpath("//p[label[normalize-space()='Rival team']]/a[contains(@href,'/team/')]")
    if rival_links:
        rm = _TEAM_LINK_RE.search(rival_links[0].get("href") or "")
        if rm:
            row["rival_team_id"] = int(rm.group(1))

    tactics: dict[str, Any] = {}
    for key in (
        "formation",
        "defensive_style",
        "defensive_depth",
        "defensive_width",
        "offensive_style",
        "build_up_play",
        "chance_creation",
    ):
        if row.get(key) is not None:
            tactics[key] = row[key]
    for sp_label in ("Captain", "Short free kick", "Long free kick", "Penalties", "Left corner", "Right corner"):
        nodes = root.xpath(f"//p[label[normalize-space()='{sp_label}']]/a/text()")
        if nodes and _clean_text(nodes[0]):
            tactics[sp_label.lower().replace(" ", "_")] = _clean_text(nodes[0])
    if tactics:
        row["tactics_json"] = json.dumps(tactics, sort_keys=True, ensure_ascii=False)

    # Squad rows
    squad_rows: list[dict[str, Any]] = []
    squad_trs = root.xpath("//article//table/tbody/tr | //table[contains(@class,'table')]/tbody/tr")
    for idx, tr in enumerate(squad_trs, start=1):
        p_links = tr.xpath(".//a[contains(@href,'/player/')]")
        if not p_links:
            continue
        pm = _PLAYER_LINK_RE.search(p_links[0].get("href") or "")
        if not pm:
            continue
        pid = int(pm.group(1))
        pname = _clean_text(p_links[0].get("data-tippy-content")) or _clean_text(p_links[0].text_content())

        pos_label: str | None = None
        pos_spans = tr.xpath(".//span[contains(@class,'pos')]")
        if pos_spans:
            pos_label = _clean_text(pos_spans[0].text_content())
        pos_code = POSITION_CODE_BY_LABEL.get(pos_label or "")
        if pos_code == 28:
            squad_role = "sub"
        elif pos_code == 29:
            squad_role = "reserve"
        elif pos_code is not None:
            squad_role = "starting_xi"
        else:
            squad_role = "unknown"

        kit_num: int | None = None
        kit_td = tr.xpath("./td[@data-col='cj']")
        if kit_td:
            kit_num = _parse_int(kit_td[0].text_content())
        else:
            first_td = tr.xpath("./td[1]")
            if first_td:
                cand = _clean_text(first_td[0].text_content())
                if cand and cand.isdigit():
                    kit_num = int(cand)

        ae_td = tr.xpath("./td[@data-col='ae']")
        oa_td = tr.xpath("./td[@data-col='oa']")
        pt_td = tr.xpath("./td[@data-col='pt']")
        age = _parse_int(_extract_cell_value_and_delta(ae_td[0])[0]) if ae_td else None
        oa = _parse_int(_extract_cell_value_and_delta(oa_td[0])[0]) if oa_td else None
        pt = _parse_int(_extract_cell_value_and_delta(pt_td[0])[0]) if pt_td else None

        joined_raw = None
        contract_until = None
        loaned_from_id = None
        loaned_from_name = None
        loan_end_raw = None
        is_on_loan = False

        loan_links = tr.xpath(".//a[contains(@href,'/team/')]")
        if loan_links:
            lm = _TEAM_LINK_RE.search(loan_links[0].get("href") or "")
            if lm:
                is_on_loan = True
                loaned_from_id = int(lm.group(1))
                loaned_from_name = _clean_text(loan_links[0].text_content())
        row_text = _clean_text(tr.text_content()) or ""
        cm = _CONTRACT_RANGE_RE.search(row_text)
        if cm:
            joined_raw = cm.group(1)
            contract_until = int(cm.group(2))
        if is_on_loan:
            dm = _DATE_FULL_RE.search(row_text)
            if dm:
                loan_end_raw = dm.group(1)

        srow = {
            "roster_id": resolved_roster,
            "team_id": resolved_tid,
            "player_id": pid,
            "player_name": pname,
            "squad_slot": idx,
            "squad_role": squad_role,
            "position_code": pos_code,
            "position_label": pos_label,
            "kit_number": kit_num,
            "overall_rating": oa,
            "potential": pt,
            "age": age,
            "joined_date_raw": joined_raw,
            "contract_valid_until": contract_until,
            "is_on_loan": is_on_loan,
            "loaned_from_team_id": loaned_from_id,
            "loaned_from_team_name": loaned_from_name,
            "loan_date_end_raw": loan_end_raw,
        }
        srow.update(lineage.to_columns())
        squad_rows.append(srow)

    row["players_count"] = row["players_count"] if row["players_count"] is not None else len(squad_rows)
    return row, tuple(deduplicate_rows(squad_rows, ("team_id", "roster_id", "player_id"), policy="keep_last"))


class SoFIFAReplayParser:
    """Pure ReplayParserProtocol mapping raw SoFIFA captures to Bronze TableBatches."""

    def __init__(
        self,
        *,
        batch_id: str | None = None,
        ingested_at: datetime | None = None,
    ) -> None:
        self.batch_id = batch_id
        self.ingested_at = ingested_at

    def _lineage(self, item: PlanItem, record: RawRecord) -> LineageContext:
        batch_id = self.batch_id or f"sofifa-v2-{record.capture_id[:16]}"
        return LineageContext(
            batch_id=batch_id,
            fetched_at=_to_naive_utc(record.fetched_at),
            raw_uri=record.raw_uri,
            raw_sha256=record.body_sha256,
            ingested_at=self.ingested_at,
        )

    def _wrap(
        self,
        table_name: str,
        rows: Sequence[Mapping[str, Any]],
        *,
        roster_id: str | None = None,
    ) -> list[TableBatch]:
        if not rows:
            return []
        contract = TABLE_CONTRACTS[table_name]
        by_roster: dict[str, list[dict[str, Any]]] = {}
        for r in rows:
            rid = str(roster_id if roster_id is not None else r["roster_id"])
            by_roster.setdefault(rid, []).append(dict(r))

        batches: list[TableBatch] = []
        for rid in sorted(by_roster):
            deduped = deduplicate_rows(by_roster[rid], contract.natural_key, policy="keep_last")
            batches.append(
                TableBatch(
                    spec=build_write_spec(
                        table_name,
                        roster_id=rid,
                        batch_id=self.batch_id,
                    ),
                    rows=tuple(deduped),
                )
            )
        return batches

    def parse(
        self,
        item: PlanItem,
        raw_records: Sequence[RawRecord],
    ) -> tuple[TableBatch, ...]:
        if not raw_records:
            raise SoFIFAParseError(f"No raw records provided for {item.item_id}")

        scope_roster = item.scope.get("roster_id")
        if scope_roster == "bootstrap":
            scope_roster = None

        endpoint = item.endpoint
        if endpoint == "rosters":
            roster_rows: list[dict[str, Any]] = []
            for rec in raw_records:
                roster_rows.extend(parse_rosters_html(rec.body, lineage=self._lineage(item, rec)))
            return tuple(self._wrap(ROSTER_TABLE, roster_rows))

        if endpoint == "leagues":
            if not scope_roster:
                raise SoFIFAParseError("leagues item requires scope.roster_id")
            league_rows: list[dict[str, Any]] = []
            for rec in raw_records:
                league_rows.extend(
                    parse_leagues_payload(rec.body, roster_id=scope_roster, lineage=self._lineage(item, rec))
                )
            return tuple(self._wrap(LEAGUE_TABLE, league_rows, roster_id=scope_roster))

        if endpoint == "players_list":
            player_rows: list[dict[str, Any]] = []
            role_rows: list[dict[str, Any]] = []
            for rec in raw_records:
                ps, rs = parse_players_list_html(
                    rec.body,
                    roster_id=scope_roster,
                    lineage=self._lineage(item, rec),
                )
                player_rows.extend(ps)
                role_rows.extend(rs)
            return tuple(
                [
                    *self._wrap(PLAYER_TABLE, player_rows),
                    *self._wrap(PLAYER_ROLE_TABLE, role_rows),
                ]
            )

        if endpoint == "player_card":
            player_rows = []
            role_rows = []
            pid = int(item.scope["player_id"]) if item.scope.get("player_id") else None
            for rec in raw_records:
                p, rs = parse_player_card_html(
                    rec.body,
                    player_id=pid,
                    roster_id=scope_roster,
                    lineage=self._lineage(item, rec),
                )
                player_rows.append(p)
                role_rows.extend(rs)
            return tuple(
                [
                    *self._wrap(PLAYER_TABLE, player_rows),
                    *self._wrap(PLAYER_ROLE_TABLE, role_rows),
                ]
            )

        if endpoint == "player_changelog":
            changelog_rows: list[dict[str, Any]] = []
            pid = int(item.scope["player_id"]) if item.scope.get("player_id") else None
            for rec in raw_records:
                changelog_rows.extend(
                    parse_player_changelog_html(
                        rec.body,
                        player_id=pid,
                        default_roster_id=scope_roster,
                        lineage=self._lineage(item, rec),
                    )
                )
            return tuple(self._wrap(PLAYER_CHANGELOG_TABLE, changelog_rows))

        if endpoint == "teams_list":
            team_rows: list[dict[str, Any]] = []
            lid = int(item.scope["league_id"]) if item.scope.get("league_id") else None
            lname = str(item.metadata.get("league_name") or "") or None
            for rec in raw_records:
                team_rows.extend(
                    parse_teams_list_html(
                        rec.body,
                        roster_id=scope_roster,
                        league_id=lid,
                        lineage=self._lineage(item, rec),
                        league_name=lname,
                    )
                )
            return tuple(self._wrap(TEAM_TABLE, team_rows, roster_id=scope_roster))

        if endpoint == "team_card":
            team_rows = []
            squad_rows: list[dict[str, Any]] = []
            tid = int(item.scope["team_id"]) if item.scope.get("team_id") else None
            for rec in raw_records:
                t, sq = parse_team_card_html(
                    rec.body,
                    team_id=tid,
                    roster_id=scope_roster,
                    lineage=self._lineage(item, rec),
                )
                team_rows.append(t)
                squad_rows.extend(sq)
            return tuple(
                [
                    *self._wrap(TEAM_TABLE, team_rows, roster_id=scope_roster),
                    *self._wrap(SQUAD_TABLE, squad_rows, roster_id=scope_roster),
                ]
            )

        raise SoFIFAParseError(f"Unsupported SoFIFA v2 endpoint: {endpoint!r}")
