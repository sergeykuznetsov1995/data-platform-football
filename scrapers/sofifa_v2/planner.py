"""Pure deterministic planner for SoFIFA v2 (male-only, 1 final roster per edition)."""

from __future__ import annotations

import re
from typing import Any, AbstractSet, Literal, Mapping, Sequence
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from scrapers.base.raw_pipeline import PlanItem
from scrapers.sofifa_v2.contracts import ALL_91_SHOW_COLS, TEAM_LIST_SHOW_COLS

DEFAULT_BASE_URL = "https://sofifa.com"
_SLUG_RE = re.compile(r"[^a-z0-9]+")


def _slugify(value: str | None) -> str:
    if not value:
        return "item"
    slug = _SLUG_RE.sub("-", value.strip().lower()).strip("-")
    return slug or "item"


def _roster_sort_key(roster: Mapping[str, Any]) -> tuple[int, str]:
    rid = str(roster.get("roster_id") or "").strip()
    return (int(rid), rid) if rid.isdigit() else (-1, rid)


def force_english_mens_url(
    url: str,
    *,
    include_gender_men: bool = False,
) -> str:
    """Ensure deterministic English locale (and optionally gender=0 men filter)."""
    parts = urlsplit(url.strip())
    pairs = [(k, v) for k, v in parse_qsl(parts.query, keep_blank_values=True)]
    filtered = [
        (k, v)
        for k, v in pairs
        if k != "hl" and not (include_gender_men and k == "gender")
    ]
    filtered.append(("hl", "en-US"))
    if include_gender_men:
        filtered.append(("gender", "0"))
    filtered.sort()
    return urlunsplit((parts.scheme, parts.netloc, parts.path or "/", urlencode(filtered, doseq=True), ""))


def select_target_rosters(
    rosters: Sequence[Mapping[str, Any]],
    *,
    mode: Literal["current", "history", "all"] = "current",
    editions: Sequence[str] | None = None,
) -> tuple[dict[str, Any], ...]:
    """Select target rosters per W0.2 contract.

    - Current edition (highest version_number): strictly the single latest roster_id.
    - Historical editions: strictly ``is_edition_final == True`` (1 roster per edition).
    """
    if mode not in {"current", "history", "all"}:
        raise ValueError(f"Unsupported roster selection mode: {mode!r}")
    if not rosters:
        raise ValueError("Cannot select target rosters from empty sequence")

    edition_filter = {e.strip().upper() for e in editions} if editions else None
    max_version = max(int(r["version_number"]) for r in rosters if r.get("version_number") is not None)

    by_edition: dict[str, list[Mapping[str, Any]]] = {}
    for row in rosters:
        ed = str(row.get("edition_code") or "").strip().upper()
        if not ed:
            continue
        if edition_filter is not None and ed not in edition_filter:
            continue
        by_edition.setdefault(ed, []).append(row)

    selected: list[dict[str, Any]] = []
    for ed in sorted(by_edition, key=lambda code: -max(int(r["version_number"]) for r in by_edition[code])):
        group = by_edition[ed]
        version_num = max(int(r["version_number"]) for r in group)
        is_current_edition = version_num == max_version

        if is_current_edition:
            if mode == "history":
                continue
            chosen = max(group, key=_roster_sort_key)
            item = dict(chosen)
            item["is_selected"] = True
            selected.append(item)
        else:
            if mode == "current":
                continue
            finals = [r for r in group if bool(r.get("is_edition_final"))]
            if not finals:
                continue
            chosen = max(finals, key=_roster_sort_key)
            item = dict(chosen)
            item["is_selected"] = True
            selected.append(item)

    return tuple(selected)


def filter_male_leagues(leagues: Sequence[Mapping[str, Any]]) -> tuple[dict[str, Any], ...]:
    """Keep strictly male leagues/competitions sorted by league_id; fail closed if empty."""
    male = [
        dict(row)
        for row in leagues
        if str(row.get("gender") or "").strip().lower() == "male"
    ]
    if not male:
        raise ValueError("No male leagues found after filtering")
    male.sort(key=lambda r: int(r["league_id"]))
    return tuple(male)


def _assert_all_male_leagues(leagues: Sequence[Mapping[str, Any]]) -> tuple[dict[str, Any], ...]:
    out: list[dict[str, Any]] = []
    for row in leagues:
        gender = str(row.get("gender") or "").strip().lower()
        if gender != "male":
            raise ValueError(
                f"Non-male league refused by W0.2 contract: "
                f"league_id={row.get('league_id')} name={row.get('league_name')!r} gender={gender!r}"
            )
        out.append(dict(row))
    out.sort(key=lambda r: int(r["league_id"]))
    return tuple(out)


def _build_query_url(base_url: str, path: str, params: Sequence[tuple[str, str]]) -> str:
    base = base_url.rstrip("/")
    sorted_params = sorted((str(k), str(v)) for k, v in params)
    return f"{base}{path}?{urlencode(sorted_params, doseq=True)}"


def plan_rosters_bootstrap(
    *,
    base_url: str = DEFAULT_BASE_URL,
    completed_item_ids: AbstractSet[str] = frozenset(),
) -> tuple[PlanItem, ...]:
    """Plan the single homepage capture that discovers editions and rosters."""
    item_id = "rosters:bootstrap"
    if item_id in completed_item_ids:
        return ()
    url = force_english_mens_url(f"{base_url.rstrip('/')}/", include_gender_men=True)
    return (
        PlanItem(
            item_id=item_id,
            endpoint="rosters",
            url=url,
            scope={"roster_id": "bootstrap"},
        ),
    )


def plan_leagues(
    roster_id: str,
    *,
    base_url: str = DEFAULT_BASE_URL,
    use_json_endpoint: bool = True,
    completed_item_ids: AbstractSet[str] = frozenset(),
) -> tuple[PlanItem, ...]:
    """Plan the league directory capture for one roster_id."""
    roster_str = str(roster_id).strip()
    if not roster_str:
        raise ValueError("roster_id must not be empty")
    item_id = f"leagues:{roster_str}"
    if item_id in completed_item_ids:
        return ()
    if use_json_endpoint:
        url = _build_query_url(
            base_url,
            "/api/league",
            [("hl", "en-US"), ("r", roster_str), ("set", "true")],
        )
    else:
        url = _build_query_url(
            base_url,
            "/leagues",
            [("gender", "0"), ("hl", "en-US"), ("r", roster_str), ("set", "true")],
        )
    return (
        PlanItem(
            item_id=item_id,
            endpoint="leagues",
            url=url,
            scope={"roster_id": roster_str},
        ),
    )


def plan_players_listing(
    roster_id: str,
    *,
    male_leagues: Sequence[Mapping[str, Any]] | None = None,
    show_cols: Sequence[str] = ALL_91_SHOW_COLS,
    base_url: str = DEFAULT_BASE_URL,
    completed_item_ids: AbstractSet[str] = frozenset(),
) -> tuple[PlanItem, ...]:
    """Plan men's player listing pages (with all 91 showCol[] by default)."""
    roster_str = str(roster_id).strip()
    if not roster_str:
        raise ValueError("roster_id must not be empty")
    cols = tuple(str(c) for c in show_cols)
    base_params: list[tuple[str, str]] = [
        ("gender", "0"),
        ("hl", "en-US"),
        ("r", roster_str),
        ("set", "true"),
        ("type", "all"),
    ]
    base_params.extend(("showCol[]", col) for col in cols)

    items: list[PlanItem] = []
    if male_leagues is None:
        item_id = f"players_list:{roster_str}:all_men"
        if item_id not in completed_item_ids:
            items.append(
                PlanItem(
                    item_id=item_id,
                    endpoint="players_list",
                    url=_build_query_url(base_url, "/players", base_params),
                    scope={"roster_id": roster_str, "gender": "male"},
                )
            )
        return tuple(items)

    checked = _assert_all_male_leagues(male_leagues)
    for league in checked:
        lid = int(league["league_id"])
        item_id = f"players_list:{roster_str}:lg:{lid}"
        if item_id in completed_item_ids:
            continue
        params = [*base_params, ("lg[]", str(lid))]
        items.append(
            PlanItem(
                item_id=item_id,
                endpoint="players_list",
                url=_build_query_url(base_url, "/players", params),
                scope={"roster_id": roster_str, "league_id": str(lid), "gender": "male"},
                metadata={"league_name": str(league.get("league_name") or "")},
            )
        )
    return tuple(items)


def plan_player_changelogs(
    roster_id: str,
    players: Sequence[Mapping[str, Any]],
    *,
    base_url: str = DEFAULT_BASE_URL,
    completed_item_ids: AbstractSet[str] = frozenset(),
) -> tuple[PlanItem, ...]:
    """Plan player change-log pages on the same slice cadence as the player listing."""
    roster_str = str(roster_id).strip()
    if not roster_str:
        raise ValueError("roster_id must not be empty")
    by_pid: dict[int, str] = {}
    for player in players:
        pid = int(player["player_id"])
        slug = _slugify(str(player.get("player_slug") or player.get("short_name") or "player"))
        by_pid.setdefault(pid, slug)

    items: list[PlanItem] = []
    for pid in sorted(by_pid):
        item_id = f"player_changelog:{roster_str}:{pid}"
        if item_id in completed_item_ids:
            continue
        slug = by_pid[pid]
        url = _build_query_url(
            base_url,
            f"/player/{pid}/{slug}/changeLog",
            [("hl", "en-US")],
        )
        items.append(
            PlanItem(
                item_id=item_id,
                endpoint="player_changelog",
                url=url,
                scope={"roster_id": roster_str, "player_id": str(pid)},
                metadata={"player_slug": slug},
            )
        )
    return tuple(items)


def plan_deep_cards(
    roster_id: str,
    *,
    male_leagues: Sequence[Mapping[str, Any]] = (),
    team_ids: Sequence[int] = (),
    player_ids: Sequence[int] = (),
    base_url: str = DEFAULT_BASE_URL,
    completed_item_ids: AbstractSet[str] = frozenset(),
) -> tuple[PlanItem, ...]:
    """Plan the separate, rarer deep pass (teams list, team cards, player cards)."""
    roster_str = str(roster_id).strip()
    if not roster_str:
        raise ValueError("roster_id must not be empty")
    items: list[PlanItem] = []

    if male_leagues:
        checked = _assert_all_male_leagues(male_leagues)
        for league in checked:
            lid = int(league["league_id"])
            item_id = f"teams_list:{roster_str}:lg:{lid}"
            if item_id in completed_item_ids:
                continue
            params: list[tuple[str, str]] = [
                ("gender", "0"),
                ("hl", "en-US"),
                ("lg", str(lid)),
                ("r", roster_str),
                ("set", "true"),
            ]
            params.extend(("showCol[]", col) for col in TEAM_LIST_SHOW_COLS)
            items.append(
                PlanItem(
                    item_id=item_id,
                    endpoint="teams_list",
                    url=_build_query_url(base_url, "/teams", params),
                    scope={"roster_id": roster_str, "league_id": str(lid), "gender": "male"},
                    metadata={"league_name": str(league.get("league_name") or "")},
                )
            )

    for tid in sorted({int(t) for t in team_ids}):
        item_id = f"team_card:{roster_str}:{tid}"
        if item_id in completed_item_ids:
            continue
        url = _build_query_url(
            base_url,
            f"/team/{tid}/",
            [("hl", "en-US"), ("r", roster_str), ("set", "true")],
        )
        items.append(
            PlanItem(
                item_id=item_id,
                endpoint="team_card",
                url=url,
                scope={"roster_id": roster_str, "team_id": str(tid)},
            )
        )

    for pid in sorted({int(p) for p in player_ids}):
        item_id = f"player_card:{roster_str}:{pid}"
        if item_id in completed_item_ids:
            continue
        url = _build_query_url(
            base_url,
            f"/player/{pid}/",
            [("hl", "en-US"), ("r", roster_str), ("set", "true")],
        )
        items.append(
            PlanItem(
                item_id=item_id,
                endpoint="player_card",
                url=url,
                scope={"roster_id": roster_str, "player_id": str(pid)},
            )
        )

    return tuple(items)
