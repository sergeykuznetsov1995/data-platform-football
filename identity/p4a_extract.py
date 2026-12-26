"""Read-only Silver extractor & Parquet loaders for P4a referees, managers, and venues (#2890).

Uses flat read-only Trino queries via `/root/.claude/bin/trino-ro.sh`.
Strictly checks `iceberg.ops.fotmob_reader_state` and records `post_switchover` metadata.
"""

from __future__ import annotations

import argparse
import json
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import duckdb

from identity.backbone_extract import _query_tuples, _to_bool, _to_int, _write_parquet
from identity.backbone_models import normalize_country_code, parse_iso_date
from identity.contracts import normalize_season
from identity.ids import SourceRefKey
from identity.managers import (
    MatchManagerObs,
    PlayerCandidateForRoleLink,
    SourcePlayerManagerHint,
    TMCoachStintInput,
)
from identity.player_extract import (
    _query_batched,
    _read_fotmob_reader_state,
    _sql_in_int,
    _sql_in_str,
)
from identity.referees import (
    MatchRefereeObs,
    RefereeProfileInput,
    TMRefereeAggregateInput,
)
from identity.snapshot import InputSliceManifest, build_table_slice_entry, save_manifest_json
from identity.staff_models import load_p4a_scope_from_store, parse_confirmed_dob
from identity.store import IdentityStore
from identity.venues import MatchVenueObs, TeamHomeVenueInput

MSK = ZoneInfo("Europe/Moscow")
FOTMOB_SWITCHOVER_MSK = datetime(2026, 12, 27, 0, 35, tzinfo=MSK)


def _to_float(val: Any) -> float | None:
    if val is None or str(val).strip() == "":
        return None
    try:
        return float(str(val))
    except ValueError:
        return None


def _read_scope_ids(p3_db_path: Path) -> dict[str, Any]:
    with IdentityStore(db_path=p3_db_path, memory_limit="2GB", threads=2) as store:
        scope = load_p4a_scope_from_store(store)
        match_ids_by_src: dict[str, list[str]] = defaultdict(list)
        for (ss, sid), cm_id in scope["match_map"].items():
            _ = cm_id
            match_ids_by_src[ss].append(sid)
        tm_club_ids = sorted(
            set(scope["tm_club_to_canon_club"]) | set(scope["tm_club_to_canon_teams"])
        )
        tm_comp_map: dict[str, str] = {}
        for ss, sid, eid in store.con.execute(
            """
            SELECT source_system, source_id, entity_id
            FROM source_ref_current
            WHERE source_system = 'transfermarkt' AND entity_type = 'competition'
            """
        ).fetchall():
            _ = ss
            tm_comp_map[str(sid).upper().strip()] = str(eid)
        return {
            "match_ids_by_src": {k: sorted(set(v)) for k, v in match_ids_by_src.items()},
            "tm_club_ids": tm_club_ids,
            "tm_comp_map": tm_comp_map,
            "match_map": scope["match_map"],
            "match_meta": scope["match_meta"],
            "team_meta": scope["team_meta"],
            "tm_club_to_canon_club": scope["tm_club_to_canon_club"],
            "tm_club_to_canon_teams": scope["tm_club_to_canon_teams"],
        }


def extract_p4a_silver_slice(
    *,
    p3_db_path: Path,
    out_dir: Path,
    run_id: str = "p4a_live_slice",
) -> dict[str, Any]:
    """Extract read-only Silver Parquet slice for P4a referees, managers, and venues."""
    out_dir.mkdir(parents=True, exist_ok=True)
    now_msk = datetime.now(MSK)
    fm_state = _read_fotmob_reader_state()
    post_switchover = now_msk >= FOTMOB_SWITCHOVER_MSK and str(fm_state.get("active_slot", "a")) != "a"

    scope = _read_scope_ids(p3_db_path)
    match_ids = scope["match_ids_by_src"]
    match_map: dict[tuple[str, str], str] = scope["match_map"]
    match_meta: dict[str, dict[str, Any]] = scope["match_meta"]
    team_meta: dict[str, dict[str, Any]] = scope["team_meta"]
    tm_club_to_canon_club: dict[int, str] = scope["tm_club_to_canon_club"]
    tm_club_to_canon_teams: dict[int, set[str]] = scope["tm_club_to_canon_teams"]
    tm_comp_map: dict[str, str] = scope["tm_comp_map"]

    def _m_ctx(ss: str, smid: str) -> tuple[str | None, dict[str, Any]]:
        cm_id = match_map.get((ss, str(smid)))
        if not cm_id:
            return None, {}
        return cm_id, match_meta.get(cm_id, {})

    ref_rows: list[dict[str, Any]] = []
    mgr_rows: list[dict[str, Any]] = []
    ven_rows: list[dict[str, Any]] = []
    team_home_ven_rows: list[dict[str, Any]] = []
    seen_ss_ref_ids: set[str] = set()
    seen_fm_coach_ids: set[str] = set()

    # 1. SofaScore matches
    ss_ids = match_ids.get("sofascore", [])
    print(f"[p4a-extract] sofascore matches={len(ss_ids)}", flush=True)
    ss_match_rows = _query_batched(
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
        batch_size=800,
        is_int=True,
    ) if ss_ids else []

    # Supplement SofaScore managers & home venues from sofascore_match_teams
    ss_mt_rows = _query_batched(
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
        batch_size=800,
        is_int=True,
    ) if ss_ids else []

    ss_mt_by_match_side: dict[tuple[str, str], dict[str, Any]] = {}
    for r in ss_mt_rows:
        smid = str(r["match_id"])
        side = str(r.get("team_side") or "").lower()
        ss_mt_by_match_side[(smid, side)] = r

    # Supplement SofaScore match venues surface/capacity from sofascore_match_venues
    ss_mv_rows = _query_batched(
        """
        SELECT match_id, venue_id, venue_name, stadium_name, stadium_capacity, surface_type,
               city_name, country_alpha2
        FROM iceberg.silver.sofascore_match_venues
        WHERE match_id IN {in_list}
        """,
        ss_ids,
        ["match_id", "venue_id", "venue_name", "stadium_name", "stadium_capacity", "surface_type", "city_name", "country_alpha2"],
        batch_size=800,
        is_int=True,
    ) if ss_ids else []
    ss_mv_by_match = {str(r["match_id"]): r for r in ss_mv_rows}

    for r in ss_match_rows:
        smid = str(r["match_id"])
        cm_id, meta = _m_ctx("sofascore", smid)
        if not cm_id:
            continue
        stratum = meta.get("stratum", "lower_leagues")
        tags = list(meta.get("edge_case_tags", ()))
        mdate = meta.get("match_date_utc")
        is_neutral = bool(meta.get("is_neutral_venue", False))
        ht = meta.get("home_team_entity_id")
        at = meta.get("away_team_entity_id")

        # Referee
        if r.get("referee_id") or r.get("referee_name"):
            rid = str(r["referee_id"]) if r.get("referee_id") else None
            if rid:
                seen_ss_ref_ids.add(rid)
            ref_rows.append(
                {
                    "source_system": "sofascore",
                    "source_match_id": smid,
                    "canonical_match_id": cm_id,
                    "referee_id": rid,
                    "referee_name": r.get("referee_name"),
                    "country_code": r.get("referee_country_alpha2"),
                    "dob": None,
                    "dob_source_field": None,
                    "competition_entity_id": meta.get("competition_entity_id"),
                    "season_entity_id": meta.get("season_entity_id"),
                    "stratum": stratum,
                    "edge_case_tags_json": json.dumps(tags),
                    "match_date_utc": mdate,
                }
            )

        # Managers (home / away)
        for side, tid, mid_col, mname_col in (
            ("home", ht, "home_manager_id", "home_manager_name"),
            ("away", at, "away_manager_id", "away_manager_name"),
        ):
            mt_r = ss_mt_by_match_side.get((smid, side), {})
            mgr_id = r.get(mid_col) or mt_r.get("manager_id")
            mgr_name = r.get(mname_col) or mt_r.get("manager_name")
            if mgr_id or mgr_name:
                t_info = team_meta.get(tid or "", {})
                mgr_rows.append(
                    {
                        "source_system": "sofascore",
                        "source_match_id": smid,
                        "canonical_match_id": cm_id,
                        "canonical_team_id": tid,
                        "canonical_club_id": t_info.get("club_entity_id"),
                        "team_side": side,
                        "is_neutral_venue": is_neutral,
                        "manager_id": str(mgr_id) if mgr_id else None,
                        "manager_name": mgr_name,
                        "country_code": mt_r.get("manager_country_alpha2"),
                        "dob": None,
                        "dob_source_field": None,
                        "gender": t_info.get("gender", "male"),
                        "age_group": t_info.get("age_group", "senior"),
                        "stratum": stratum,
                        "edge_case_tags_json": json.dumps(tags),
                        "match_date_utc": mdate,
                    }
                )

        # Venue
        mv_r = ss_mv_by_match.get(smid, {})
        vid = r.get("venue_id") or mv_r.get("venue_id")
        vname = r.get("venue_name") or mv_r.get("venue_name")
        sname = r.get("venue_stadium_name") or mv_r.get("stadium_name")
        if vid or vname or sname:
            ven_rows.append(
                {
                    "source_system": "sofascore",
                    "source_match_id": smid,
                    "canonical_match_id": cm_id,
                    "home_team_entity_id": ht,
                    "is_neutral_venue": is_neutral,
                    "venue_id": str(vid) if vid else None,
                    "venue_name": vname,
                    "stadium_name": sname,
                    "city_name": r.get("venue_city_name") or mv_r.get("city_name"),
                    "country_code": r.get("venue_country_alpha2") or mv_r.get("country_alpha2"),
                    "latitude": _to_float(r.get("venue_latitude")),
                    "longitude": _to_float(r.get("venue_longitude")),
                    "capacity": _to_int(r.get("venue_stadium_capacity") or mv_r.get("stadium_capacity")),
                    "surface_type": mv_r.get("surface_type"),
                    "stratum": stratum,
                    "edge_case_tags_json": json.dumps(tags),
                    "match_date_utc": mdate,
                }
            )

    # SofaScore team home venues metadata
    seen_ss_hv: set[tuple[str, str]] = set()
    for (smid, side), r in ss_mt_by_match_side.items():
        cm_id, meta = _m_ctx("sofascore", smid)
        if not cm_id:
            continue
        tid = meta.get("home_team_entity_id") if side == "home" else meta.get("away_team_entity_id")
        hvid = r.get("home_venue_id")
        if not tid or not hvid:
            continue
        dk = (tid, str(hvid))
        if dk in seen_ss_hv:
            continue
        seen_ss_hv.add(dk)
        team_home_ven_rows.append(
            {
                "source_system": "sofascore",
                "canonical_team_id": tid,
                "venue_id": str(hvid),
                "venue_name": r.get("home_venue_stadium_name") or r.get("home_venue_name"),
                "city_name": r.get("home_venue_city_name"),
                "country_code": r.get("home_venue_country_alpha2"),
                "latitude": _to_float(r.get("home_venue_latitude")),
                "longitude": _to_float(r.get("home_venue_longitude")),
                "capacity": _to_int(r.get("home_venue_capacity")),
            }
        )

    # 2. SofaScore referee profiles
    ss_ref_prof_rows = _query_tuples(
        """
        SELECT requested_referee_id, referee_id, name, country_alpha2, date_of_birth
        FROM iceberg.silver.sofascore_referee_profiles
        """,
        ["requested_referee_id", "referee_id", "name", "country_alpha2", "date_of_birth"],
    )
    print(f"[p4a-extract] sofascore_referee_profiles={len(ss_ref_prof_rows)}", flush=True)
    ref_prof_rows = [
        {
            "source_system": "sofascore",
            "referee_id": str(r.get("referee_id") or r.get("requested_referee_id")),
            "requested_referee_id": str(r.get("requested_referee_id")),
            "name": r.get("name"),
            "country_code": r.get("country_alpha2"),
            "dob": r.get("date_of_birth"),
            "dob_source_field": "sofascore.date_of_birth",
        }
        for r in ss_ref_prof_rows
        if r.get("referee_id") or r.get("requested_referee_id")
    ]

    # 3. FotMob matches & match_teams
    fm_ids = match_ids.get("fotmob", [])
    print(f"[p4a-extract] fotmob matches={len(fm_ids)}", flush=True)
    fm_match_rows = _query_batched(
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
        batch_size=800,
        is_int=True,
    ) if fm_ids else []

    fm_mt_rows = _query_batched(
        """
        SELECT match_id, side, team_id, coach_id, coach_name, coach_country_code
        FROM iceberg.silver.fotmob_match_teams
        WHERE match_id IN {in_list}
        """,
        fm_ids,
        ["match_id", "side", "team_id", "coach_id", "coach_name", "coach_country_code"],
        batch_size=800,
        is_int=True,
    ) if fm_ids else []

    for r in fm_match_rows:
        smid = str(r["match_id"])
        cm_id, meta = _m_ctx("fotmob", smid)
        if not cm_id:
            continue
        stratum = meta.get("stratum", "lower_leagues")
        tags = list(meta.get("edge_case_tags", ()))
        mdate = meta.get("match_date_utc")
        is_neutral = bool(meta.get("is_neutral_venue", False))
        ht = meta.get("home_team_entity_id")

        if r.get("referee_id") or r.get("referee_name"):
            ref_rows.append(
                {
                    "source_system": "fotmob",
                    "source_match_id": smid,
                    "canonical_match_id": cm_id,
                    "referee_id": str(r["referee_id"]) if r.get("referee_id") else None,
                    "referee_name": r.get("referee_name"),
                    "country_code": r.get("referee_country_code"),
                    "dob": None,
                    "dob_source_field": None,
                    "competition_entity_id": meta.get("competition_entity_id"),
                    "season_entity_id": meta.get("season_entity_id"),
                    "stratum": stratum,
                    "edge_case_tags_json": json.dumps(tags),
                    "match_date_utc": mdate,
                }
            )
        if r.get("venue_name"):
            ven_rows.append(
                {
                    "source_system": "fotmob",
                    "source_match_id": smid,
                    "canonical_match_id": cm_id,
                    "home_team_entity_id": ht,
                    "is_neutral_venue": is_neutral,
                    "venue_id": None,
                    "venue_name": r.get("venue_name"),
                    "stadium_name": r.get("venue_name"),
                    "city_name": r.get("venue_city"),
                    "country_code": r.get("venue_country"),
                    "latitude": _to_float(r.get("venue_latitude")),
                    "longitude": _to_float(r.get("venue_longitude")),
                    "capacity": _to_int(r.get("venue_capacity")),
                    "surface_type": r.get("venue_surface"),
                    "stratum": stratum,
                    "edge_case_tags_json": json.dumps(tags),
                    "match_date_utc": mdate,
                }
            )

    for r in fm_mt_rows:
        smid = str(r["match_id"])
        cm_id, meta = _m_ctx("fotmob", smid)
        if not cm_id:
            continue
        side = str(r.get("side") or "").lower()
        cid = r.get("coach_id")
        cname = r.get("coach_name")
        if not cid and not cname:
            continue
        if cid:
            seen_fm_coach_ids.add(str(cid))
        tid = meta.get("home_team_entity_id") if side == "home" else meta.get("away_team_entity_id")
        t_info = team_meta.get(tid or "", {})
        mgr_rows.append(
            {
                "source_system": "fotmob",
                "source_match_id": smid,
                "canonical_match_id": cm_id,
                "canonical_team_id": tid,
                "canonical_club_id": t_info.get("club_entity_id"),
                "team_side": side,
                "is_neutral_venue": bool(meta.get("is_neutral_venue", False)),
                "manager_id": str(cid) if cid else None,
                "manager_name": cname,
                "country_code": r.get("coach_country_code"),
                "dob": None,
                "dob_source_field": None,
                "gender": t_info.get("gender", "male"),
                "age_group": t_info.get("age_group", "senior"),
                "stratum": meta.get("stratum", "lower_leagues"),
                "edge_case_tags_json": json.dumps(list(meta.get("edge_case_tags", ()))),
                "match_date_utc": meta.get("match_date_utc"),
            }
        )

    # 4. WhoScored matches
    ws_ids = match_ids.get("whoscored", [])
    print(f"[p4a-extract] whoscored matches={len(ws_ids)}", flush=True)
    ws_rows = _query_batched(
        """
        SELECT game_id, referee_id, referee_name, home_manager, away_manager, venue_name
        FROM iceberg.silver.whoscored_matches
        WHERE game_id IN {in_list}
        """,
        ws_ids,
        ["game_id", "referee_id", "referee_name", "home_manager", "away_manager", "venue_name"],
        batch_size=800,
        is_int=True,
    ) if ws_ids else []
    for r in ws_rows:
        smid = str(r["game_id"])
        cm_id, meta = _m_ctx("whoscored", smid)
        if not cm_id:
            continue
        stratum = meta.get("stratum", "lower_leagues")
        tags = list(meta.get("edge_case_tags", ()))
        mdate = meta.get("match_date_utc")
        is_neutral = bool(meta.get("is_neutral_venue", False))
        ht, at = meta.get("home_team_entity_id"), meta.get("away_team_entity_id")

        if r.get("referee_id") or r.get("referee_name"):
            ref_rows.append(
                {
                    "source_system": "whoscored",
                    "source_match_id": smid,
                    "canonical_match_id": cm_id,
                    "referee_id": str(r["referee_id"]) if r.get("referee_id") else None,
                    "referee_name": r.get("referee_name"),
                    "country_code": None,
                    "dob": None,
                    "dob_source_field": None,
                    "competition_entity_id": meta.get("competition_entity_id"),
                    "season_entity_id": meta.get("season_entity_id"),
                    "stratum": stratum,
                    "edge_case_tags_json": json.dumps(tags),
                    "match_date_utc": mdate,
                }
            )
        for side, tid, col in (("home", ht, "home_manager"), ("away", at, "away_manager")):
            if r.get(col):
                t_info = team_meta.get(tid or "", {})
                mgr_rows.append(
                    {
                        "source_system": "whoscored",
                        "source_match_id": smid,
                        "canonical_match_id": cm_id,
                        "canonical_team_id": tid,
                        "canonical_club_id": t_info.get("club_entity_id"),
                        "team_side": side,
                        "is_neutral_venue": is_neutral,
                        "manager_id": None,
                        "manager_name": r.get(col),
                        "country_code": None,
                        "dob": None,
                        "dob_source_field": None,
                        "gender": t_info.get("gender", "male"),
                        "age_group": t_info.get("age_group", "senior"),
                        "stratum": stratum,
                        "edge_case_tags_json": json.dumps(tags),
                        "match_date_utc": mdate,
                    }
                )
        if r.get("venue_name"):
            ven_rows.append(
                {
                    "source_system": "whoscored",
                    "source_match_id": smid,
                    "canonical_match_id": cm_id,
                    "home_team_entity_id": ht,
                    "is_neutral_venue": is_neutral,
                    "venue_id": None,
                    "venue_name": r.get("venue_name"),
                    "stadium_name": r.get("venue_name"),
                    "city_name": None,
                    "country_code": None,
                    "latitude": None,
                    "longitude": None,
                    "capacity": None,
                    "surface_type": None,
                    "stratum": stratum,
                    "edge_case_tags_json": json.dumps(tags),
                    "match_date_utc": mdate,
                }
            )

    # 5. ESPN matches
    es_ids = match_ids.get("espn", [])
    print(f"[p4a-extract] espn matches={len(es_ids)}", flush=True)
    es_rows = _query_batched(
        """
        SELECT event_id, referee_name, venue_id, venue_name
        FROM iceberg.silver.espn_matches
        WHERE event_id IN {in_list} AND is_duplicate_edition = false
        """,
        es_ids,
        ["event_id", "referee_name", "venue_id", "venue_name"],
        batch_size=800,
        is_int=True,
    ) if es_ids else []
    for r in es_rows:
        smid = str(r["event_id"])
        cm_id, meta = _m_ctx("espn", smid)
        if not cm_id:
            continue
        stratum = meta.get("stratum", "lower_leagues")
        tags = list(meta.get("edge_case_tags", ()))
        mdate = meta.get("match_date_utc")
        if r.get("referee_name"):
            ref_rows.append(
                {
                    "source_system": "espn",
                    "source_match_id": smid,
                    "canonical_match_id": cm_id,
                    "referee_id": None,
                    "referee_name": r.get("referee_name"),
                    "country_code": None,
                    "dob": None,
                    "dob_source_field": None,
                    "competition_entity_id": meta.get("competition_entity_id"),
                    "season_entity_id": meta.get("season_entity_id"),
                    "stratum": stratum,
                    "edge_case_tags_json": json.dumps(tags),
                    "match_date_utc": mdate,
                }
            )
        if r.get("venue_id") or r.get("venue_name"):
            ven_rows.append(
                {
                    "source_system": "espn",
                    "source_match_id": smid,
                    "canonical_match_id": cm_id,
                    "home_team_entity_id": meta.get("home_team_entity_id"),
                    "is_neutral_venue": bool(meta.get("is_neutral_venue", False)),
                    "venue_id": str(r["venue_id"]) if r.get("venue_id") else None,
                    "venue_name": r.get("venue_name"),
                    "stadium_name": r.get("venue_name"),
                    "city_name": None,
                    "country_code": None,
                    "latitude": None,
                    "longitude": None,
                    "capacity": None,
                    "surface_type": None,
                    "stratum": stratum,
                    "edge_case_tags_json": json.dumps(tags),
                    "match_date_utc": mdate,
                }
            )

    # 6. FBref matches & match_teams
    fb_ids = match_ids.get("fbref", [])
    print(f"[p4a-extract] fbref matches={len(fb_ids)}", flush=True)
    fb_rows = _query_batched(
        """
        SELECT match_id, referee, venue
        FROM iceberg.silver.fbref_matches
        WHERE match_id IN {in_list}
        """,
        fb_ids,
        ["match_id", "referee", "venue"],
        batch_size=800,
        is_int=False,
    ) if fb_ids else []
    fb_mt_rows = _query_batched(
        """
        SELECT match_id, team_side, manager_name, manager_fbref_id
        FROM iceberg.silver.fbref_match_teams
        WHERE match_id IN {in_list}
        """,
        fb_ids,
        ["match_id", "team_side", "manager_name", "manager_fbref_id"],
        batch_size=800,
        is_int=False,
    ) if fb_ids else []
    for r in fb_rows:
        smid = str(r["match_id"])
        cm_id, meta = _m_ctx("fbref", smid)
        if not cm_id:
            continue
        stratum = meta.get("stratum", "lower_leagues")
        tags = list(meta.get("edge_case_tags", ()))
        mdate = meta.get("match_date_utc")
        if r.get("referee"):
            ref_rows.append(
                {
                    "source_system": "fbref",
                    "source_match_id": smid,
                    "canonical_match_id": cm_id,
                    "referee_id": None,
                    "referee_name": r.get("referee"),
                    "country_code": None,
                    "dob": None,
                    "dob_source_field": None,
                    "competition_entity_id": meta.get("competition_entity_id"),
                    "season_entity_id": meta.get("season_entity_id"),
                    "stratum": stratum,
                    "edge_case_tags_json": json.dumps(tags),
                    "match_date_utc": mdate,
                }
            )
        if r.get("venue"):
            ven_rows.append(
                {
                    "source_system": "fbref",
                    "source_match_id": smid,
                    "canonical_match_id": cm_id,
                    "home_team_entity_id": meta.get("home_team_entity_id"),
                    "is_neutral_venue": bool(meta.get("is_neutral_venue", False)),
                    "venue_id": None,
                    "venue_name": r.get("venue"),
                    "stadium_name": r.get("venue"),
                    "city_name": None,
                    "country_code": None,
                    "latitude": None,
                    "longitude": None,
                    "capacity": None,
                    "surface_type": None,
                    "stratum": stratum,
                    "edge_case_tags_json": json.dumps(tags),
                    "match_date_utc": mdate,
                }
            )
    for r in fb_mt_rows:
        smid = str(r["match_id"])
        cm_id, meta = _m_ctx("fbref", smid)
        if not cm_id:
            continue
        side = str(r.get("team_side") or "").lower()
        if not r.get("manager_name") and not r.get("manager_fbref_id"):
            continue
        tid = meta.get("home_team_entity_id") if side == "home" else meta.get("away_team_entity_id")
        t_info = team_meta.get(tid or "", {})
        mgr_rows.append(
            {
                "source_system": "fbref",
                "source_match_id": smid,
                "canonical_match_id": cm_id,
                "canonical_team_id": tid,
                "canonical_club_id": t_info.get("club_entity_id"),
                "team_side": side,
                "is_neutral_venue": bool(meta.get("is_neutral_venue", False)),
                "manager_id": r.get("manager_fbref_id"),
                "manager_name": r.get("manager_name"),
                "country_code": None,
                "dob": None,
                "dob_source_field": None,
                "gender": t_info.get("gender", "male"),
                "age_group": t_info.get("age_group", "senior"),
                "stratum": meta.get("stratum", "lower_leagues"),
                "edge_case_tags_json": json.dumps(list(meta.get("edge_case_tags", ()))),
                "match_date_utc": meta.get("match_date_utc"),
            }
        )

    # 7. Cross-role DOB hints for player <-> manager verification
    hint_rows: list[dict[str, Any]] = []
    ss_pm_rows = _query_tuples(
        """
        SELECT DISTINCT player_id, manager_id, player_name, date_of_birth, gender, country_alpha2
        FROM iceberg.silver.sofascore_player_profiles
        WHERE manager_id IS NOT NULL
        """,
        ["player_id", "manager_id", "player_name", "date_of_birth", "gender", "country_alpha2"],
    )
    for r in ss_pm_rows:
        hint_rows.append(
            {
                "source_system": "sofascore",
                "source_player_id": str(r["player_id"]),
                "source_manager_id": str(r["manager_id"]),
                "person_name": r.get("player_name"),
                "dob": r.get("date_of_birth"),
                "dob_source_field": "sofascore.date_of_birth",
                "gender": str(r.get("gender") or "male").lower() if str(r.get("gender") or "").lower() in ("male", "female") else "male",
                "country_code": r.get("country_alpha2"),
            }
        )
    if seen_fm_coach_ids:
        fm_pm_rows = _query_batched(
            """
            SELECT DISTINCT player_id, player_name, birth_date, gender, country_code
            FROM iceberg.silver.fotmob_players
            WHERE player_id IN {in_list}
            """,
            sorted(seen_fm_coach_ids),
            ["player_id", "player_name", "birth_date", "gender", "country_code"],
            batch_size=800,
            is_int=True,
        )
        for r in fm_pm_rows:
            g = str(r.get("gender") or "male").lower()
            hint_rows.append(
                {
                    "source_system": "fotmob",
                    "source_player_id": str(r["player_id"]),
                    "source_manager_id": str(r["player_id"]),
                    "person_name": r.get("player_name"),
                    "dob": r.get("birth_date"),
                    "dob_source_field": "fotmob.birth_date",
                    "gender": g if g in ("male", "female") else "male",
                    "country_code": r.get("country_code"),
                }
            )
    print(f"[p4a-extract] manager_player_dob_hints={len(hint_rows)}", flush=True)

    # 8. Transfermarkt coach_stints (scoped to P1 clubs, modern era appointed/left overlapping >= 2020)
    tm_club_ids = scope["tm_club_ids"]
    all_tm_stints = _query_tuples(
        """
        SELECT stint_id, coach_id, club_id, coach_slug, coach_name, role, appointed_date, left_date
        FROM iceberg.silver.transfermarkt_coach_stints
        """,
        ["stint_id", "coach_id", "club_id", "coach_slug", "coach_name", "role", "appointed_date", "left_date"],
    )
    tm_club_set = set(tm_club_ids)
    tm_stint_rows: list[dict[str, Any]] = []
    for r in all_tm_stints:
        cid_int = _to_int(r.get("club_id"))
        if cid_int is None or cid_int not in tm_club_set:
            continue
        left_dt = parse_iso_date(r.get("left_date"))
        if left_dt is not None and left_dt.year < 2023:
            continue
        tm_stint_rows.append(
            {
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
            }
        )
    print(f"[p4a-extract] tm_coach_stints={len(tm_stint_rows)} (scoped from {len(all_tm_stints)})", flush=True)

    # 9. Transfermarkt referee_aggregates (deduped to 1 row per (referee_id, competition_id, edition_id))
    tm_ref_raw = _query_tuples(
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
            canon_sea = None
            try:
                canon_sea, _, _ = normalize_season(ed_id)
            except ValueError:
                canon_sea = ed_id
            entry = {
                "referee_id": rid,
                "competition_id": comp_id,
                "edition_id": ed_id,
                "canonical_competition_id": tm_comp_map.get(comp_id),
                "canonical_season_key": canon_sea,
                "matches_officiated": None,
                "yellow_cards": None,
                "direct_red_cards": None,
                "second_yellow_cards": None,
                "penalties_awarded": None,
            }
            tm_ref_agg_map[key] = entry
        metric = str(r.get("metric") or "")
        if metric in ("matches_officiated", "yellow_cards", "direct_red_cards", "second_yellow_cards", "penalties_awarded"):
            entry[metric] = _to_int(r.get("metric_value"))
    tm_ref_rows = [tm_ref_agg_map[k] for k in sorted(tm_ref_agg_map)]
    print(f"[p4a-extract] tm_referee_aggregates={len(tm_ref_rows)} (unique ref-comp-ed)", flush=True)

    # Write Parquet files & manifest
    outputs = {
        "match_referees": (ref_rows, "canonical_match_id"),
        "sofascore_referee_profiles": (ref_prof_rows, "referee_id"),
        "tm_referee_aggregates": (tm_ref_rows, "referee_id"),
        "match_managers": (mgr_rows, "canonical_match_id"),
        "manager_player_dob_hints": (hint_rows, "source_manager_id"),
        "tm_coach_stints": (tm_stint_rows, "stint_id"),
        "match_venues": (ven_rows, "canonical_match_id"),
        "team_home_venues": (team_home_ven_rows, "canonical_team_id"),
    }
    from identity.contracts import load_policy
    from identity.snapshot import TableSliceEntry

    policy_ver = str(load_policy()["policy_version"])
    entries: dict[str, TableSliceEntry] = {}
    for name, (data, pk_col) in outputs.items():
        pq_path = out_dir / f"{name}.parquet"
        _write_parquet(data, pq_path)
        keys = [str(r.get(pk_col, "")) for r in data]
        entries[name] = build_table_slice_entry(
            name,
            keys,
            snapshot_id=run_id,
            parquet_path=str(pq_path),
        )

    manifest = InputSliceManifest(
        identity_version="p4a_staff_venues_v1",
        run_id=run_id,
        policy_version=policy_ver,
        algorithm_version="identity-p4a-extract-0.1.0",
        created_at=datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
        tables=entries,
    )
    save_manifest_json(manifest, out_dir / "input_manifest.json")

    meta = {
        "run_id": run_id,
        "captured_at_msk": now_msk.isoformat(),
        "fotmob_switchover_target_msk": FOTMOB_SWITCHOVER_MSK.isoformat(),
        "fotmob_reader_state": fm_state,
        "post_switchover": post_switchover,
        "p3_db_path": str(p3_db_path),
        "row_counts": {k: len(v[0]) for k, v in outputs.items()},
    }
    (out_dir / "manifest.json").write_text(
        json.dumps({"extra": meta, "input_manifest": manifest.to_dict()}, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return meta


def _load_parquet_dicts(path: Path) -> list[dict[str, Any]]:
    if not path.is_file():
        return []
    con = duckdb.connect(":memory:")
    try:
        rel = con.execute(f"SELECT * FROM read_parquet('{path}')")
        cols = [d[0] for d in rel.description]
        return [dict(zip(cols, row)) for row in rel.fetchall()]
    finally:
        con.close()


def load_p4a_slice(
    slice_dir: Path,
) -> dict[str, list[Any]]:
    """Load all typed P4a input records from a Parquet slice directory."""
    match_refs = [
        MatchRefereeObs(
            source_system=str(r["source_system"]),
            source_match_id=str(r["source_match_id"]),
            canonical_match_id=str(r["canonical_match_id"]),
            referee_id=str(r["referee_id"]) if r.get("referee_id") else None,
            referee_name=str(r["referee_name"]) if r.get("referee_name") else None,
            country_code=str(r["country_code"]) if r.get("country_code") else None,
            dob=str(r["dob"]) if r.get("dob") else None,
            dob_source_field=str(r["dob_source_field"]) if r.get("dob_source_field") else None,
            competition_entity_id=str(r["competition_entity_id"]) if r.get("competition_entity_id") else None,
            season_entity_id=str(r["season_entity_id"]) if r.get("season_entity_id") else None,
            stratum=str(r.get("stratum") or "lower_leagues"),
            edge_case_tags=tuple(json.loads(r["edge_case_tags_json"])) if r.get("edge_case_tags_json") else (),
            match_date_utc=str(r["match_date_utc"]) if r.get("match_date_utc") else None,
        )
        for r in _load_parquet_dicts(slice_dir / "match_referees.parquet")
    ]
    ref_profs = [
        RefereeProfileInput(
            source_system=str(r["source_system"]),
            referee_id=str(r["referee_id"]),
            name=str(r["name"]) if r.get("name") else None,
            country_code=str(r["country_code"]) if r.get("country_code") else None,
            dob=str(r["dob"]) if r.get("dob") else None,
            dob_source_field=str(r["dob_source_field"]) if r.get("dob_source_field") else "sofascore.date_of_birth",
            requested_referee_id=str(r["requested_referee_id"]) if r.get("requested_referee_id") else None,
        )
        for r in _load_parquet_dicts(slice_dir / "sofascore_referee_profiles.parquet")
    ]
    tm_refs = [
        TMRefereeAggregateInput(
            referee_id=int(r["referee_id"]),
            competition_id=str(r["competition_id"]),
            edition_id=str(r["edition_id"]),
            canonical_competition_id=str(r["canonical_competition_id"]) if r.get("canonical_competition_id") else None,
            canonical_season_key=str(r["canonical_season_key"]) if r.get("canonical_season_key") else None,
            matches_officiated=_to_int(r.get("matches_officiated")),
            yellow_cards=_to_int(r.get("yellow_cards")),
            direct_red_cards=_to_int(r.get("direct_red_cards")),
            second_yellow_cards=_to_int(r.get("second_yellow_cards")),
            penalties_awarded=_to_int(r.get("penalties_awarded")),
            referee_name=str(r["referee_name"]) if r.get("referee_name") else None,
        )
        for r in _load_parquet_dicts(slice_dir / "tm_referee_aggregates.parquet")
    ]
    match_mgrs = [
        MatchManagerObs(
            source_system=str(r["source_system"]),
            source_match_id=str(r["source_match_id"]),
            canonical_match_id=str(r["canonical_match_id"]),
            canonical_team_id=str(r["canonical_team_id"]) if r.get("canonical_team_id") else None,
            canonical_club_id=str(r["canonical_club_id"]) if r.get("canonical_club_id") else None,
            team_side=str(r.get("team_side") or ""),
            is_neutral_venue=_to_bool(r.get("is_neutral_venue")),
            manager_id=str(r["manager_id"]) if r.get("manager_id") else None,
            manager_name=str(r["manager_name"]) if r.get("manager_name") else None,
            country_code=str(r["country_code"]) if r.get("country_code") else None,
            dob=str(r["dob"]) if r.get("dob") else None,
            dob_source_field=str(r["dob_source_field"]) if r.get("dob_source_field") else None,
            gender=str(r.get("gender") or "male"),
            age_group=str(r.get("age_group") or "senior"),
            stratum=str(r.get("stratum") or "lower_leagues"),
            edge_case_tags=tuple(json.loads(r["edge_case_tags_json"])) if r.get("edge_case_tags_json") else (),
            match_date_utc=str(r["match_date_utc"]) if r.get("match_date_utc") else None,
        )
        for r in _load_parquet_dicts(slice_dir / "match_managers.parquet")
    ]
    hints = [
        SourcePlayerManagerHint(
            source_system=str(r["source_system"]),
            source_player_id=str(r["source_player_id"]),
            source_manager_id=str(r["source_manager_id"]),
            person_name=str(r["person_name"]) if r.get("person_name") else None,
            dob=str(r["dob"]) if r.get("dob") else None,
            dob_source_field=str(r["dob_source_field"]) if r.get("dob_source_field") else None,
            gender=str(r.get("gender") or "male"),
            country_code=str(r["country_code"]) if r.get("country_code") else None,
        )
        for r in _load_parquet_dicts(slice_dir / "manager_player_dob_hints.parquet")
    ]
    tm_stints = [
        TMCoachStintInput(
            stint_id=str(r["stint_id"]),
            coach_id=int(r["coach_id"]),
            club_id=_to_int(r.get("club_id")),
            canonical_club_id=str(r["canonical_club_id"]) if r.get("canonical_club_id") else None,
            canonical_team_ids=tuple(json.loads(r["canonical_team_ids_json"])) if r.get("canonical_team_ids_json") else (),
            coach_name=str(r.get("coach_name") or ""),
            coach_slug=str(r["coach_slug"]) if r.get("coach_slug") else None,
            role=str(r.get("role") or "Manager"),
            appointed_date=str(r["appointed_date"]) if r.get("appointed_date") else None,
            left_date=str(r["left_date"]) if r.get("left_date") else None,
        )
        for r in _load_parquet_dicts(slice_dir / "tm_coach_stints.parquet")
    ]
    match_venues = [
        MatchVenueObs(
            source_system=str(r["source_system"]),
            source_match_id=str(r["source_match_id"]),
            canonical_match_id=str(r["canonical_match_id"]),
            home_team_entity_id=str(r["home_team_entity_id"]) if r.get("home_team_entity_id") else None,
            is_neutral_venue=_to_bool(r.get("is_neutral_venue")),
            venue_id=str(r["venue_id"]) if r.get("venue_id") else None,
            venue_name=str(r["venue_name"]) if r.get("venue_name") else None,
            stadium_name=str(r["stadium_name"]) if r.get("stadium_name") else None,
            city_name=str(r["city_name"]) if r.get("city_name") else None,
            country_code=str(r["country_code"]) if r.get("country_code") else None,
            latitude=_to_float(r.get("latitude")),
            longitude=_to_float(r.get("longitude")),
            capacity=_to_int(r.get("capacity")),
            surface_type=str(r["surface_type"]) if r.get("surface_type") else None,
            stratum=str(r.get("stratum") or "lower_leagues"),
            edge_case_tags=tuple(json.loads(r["edge_case_tags_json"])) if r.get("edge_case_tags_json") else (),
            match_date_utc=str(r["match_date_utc"]) if r.get("match_date_utc") else None,
        )
        for r in _load_parquet_dicts(slice_dir / "match_venues.parquet")
    ]
    team_home_venues = [
        TeamHomeVenueInput(
            source_system=str(r["source_system"]),
            canonical_team_id=str(r["canonical_team_id"]),
            venue_id=str(r["venue_id"]) if r.get("venue_id") else None,
            venue_name=str(r["venue_name"]) if r.get("venue_name") else None,
            city_name=str(r["city_name"]) if r.get("city_name") else None,
            country_code=str(r["country_code"]) if r.get("country_code") else None,
            latitude=_to_float(r.get("latitude")),
            longitude=_to_float(r.get("longitude")),
            capacity=_to_int(r.get("capacity")),
        )
        for r in _load_parquet_dicts(slice_dir / "team_home_venues.parquet")
    ]
    return {
        "match_referees": match_refs,
        "referee_profiles": ref_profs,
        "tm_referee_aggregates": tm_refs,
        "match_managers": match_mgrs,
        "source_role_hints": hints,
        "tm_coach_stints": tm_stints,
        "match_venues": match_venues,
        "team_home_venues": team_home_venues,
    }


def load_player_candidates_for_role_link(
    store: IdentityStore,
    *,
    p2_slice_dir: Path | None = None,
    p3_slice_dir: Path | None = None,
) -> list[PlayerCandidateForRoleLink]:
    """Build PlayerCandidateForRoleLink list from persisted P2/P3 `plr_` entities + DOB profiles."""
    dob_by_src_id: dict[tuple[str, str], tuple[str, str]] = {}
    name_by_src_id: dict[tuple[str, str], str] = {}
    cc_by_src_id: dict[tuple[str, str], str] = {}

    if p2_slice_dir is not None and (p2_slice_dir / "player_profiles.parquet").is_file():
        con = duckdb.connect(":memory:")
        try:
            for ss, spid, pname, dob, dob_field, nat in con.execute(
                f"""
                SELECT source_system, source_player_id, player_name, dob, dob_source_field, nationality_raw
                FROM read_parquet('{p2_slice_dir}/player_profiles.parquet')
                """
            ).fetchall():
                k = (str(ss).lower(), str(spid))
                if pname:
                    name_by_src_id.setdefault(k, str(pname))
                if nat:
                    nc = normalize_country_code(str(nat))
                    if nc:
                        cc_by_src_id.setdefault(k, nc)
                cdob = parse_confirmed_dob(dob, dob_source_field=str(dob_field or ""))
                if cdob:
                    dob_by_src_id.setdefault(k, (cdob, str(dob_field or f"{ss}.date_of_birth")))
        finally:
            con.close()

    if p3_slice_dir is not None and (p3_slice_dir / "tm_players.parquet").is_file():
        con = duckdb.connect(":memory:")
        try:
            for pid, pname, dob, nat in con.execute(
                f"""
                SELECT player_id, player_name, dob, nationality
                FROM read_parquet('{p3_slice_dir}/tm_players.parquet')
                """
            ).fetchall():
                k = ("transfermarkt", str(pid))
                if pname:
                    name_by_src_id.setdefault(k, str(pname))
                if nat:
                    nc = normalize_country_code(str(nat))
                    if nc:
                        cc_by_src_id.setdefault(k, nc)
                cdob = parse_confirmed_dob(dob, dob_source_field="transfermarkt.dob")
                if cdob:
                    dob_by_src_id.setdefault(k, (cdob, "transfermarkt.dob"))
        finally:
            con.close()

    refs_by_eid: dict[str, list[SourceRefKey]] = defaultdict(list)
    ent_meta: dict[str, tuple[str, str, str | None]] = {}
    for eid, cname, gender, cc in store.con.execute(
        """
        SELECT entity_id, canonical_name, gender, country_code
        FROM entity
        WHERE entity_type = 'player' AND status IN ('active', 'provisional')
        """
    ).fetchall():
        ent_meta[str(eid)] = (str(cname or ""), str(gender or "male"), str(cc) if cc else None)

    for eid, ss, sit, sscope, sid in store.con.execute(
        """
        SELECT entity_id, source_system, source_id_type, source_scope, source_id
        FROM source_ref_current
        WHERE entity_type = 'player' AND source_scope = 'global'
        """
    ).fetchall():
        eid_s = str(eid)
        if eid_s in ent_meta:
            refs_by_eid[eid_s].append(SourceRefKey(str(ss), str(sit), str(sscope), str(sid)))

    out: list[PlayerCandidateForRoleLink] = []
    for eid in sorted(ent_meta):
        refs = sorted(refs_by_eid.get(eid, ()))
        if not refs:
            continue
        cname, gender, cc = ent_meta[eid]
        best_dob: tuple[str, str] | None = None
        src_pairs: list[tuple[str, str]] = []
        for rk in refs:
            pair = (rk.source_system.lower(), rk.source_id)
            src_pairs.append(pair)
            if not best_dob and pair in dob_by_src_id:
                best_dob = dob_by_src_id[pair]
            if not cname and pair in name_by_src_id:
                cname = name_by_src_id[pair]
            if not cc and pair in cc_by_src_id:
                cc = cc_by_src_id[pair]
        if not cname:
            continue
        out.append(
            PlayerCandidateForRoleLink(
                player_entity_id=eid,
                anchor_ref=refs[0],
                player_name=cname,
                dob=best_dob[0] if best_dob else None,
                dob_source_field=best_dob[1] if best_dob else None,
                gender=gender if gender in ("male", "female") else "male",
                country_code=cc,
                source_player_ids_by_src=tuple(src_pairs),
            )
        )
    return out


def main() -> None:
    parser = argparse.ArgumentParser(description="Extract read-only Silver slice for P4a (#2890)")
    parser.add_argument("--p3-db", type=Path, required=True)
    parser.add_argument("--out-dir", type=Path, required=True)
    parser.add_argument("--run-id", default="p4a_live_slice")
    args = parser.parse_args()
    extra = extract_p4a_silver_slice(p3_db_path=args.p3_db, out_dir=args.out_dir, run_id=args.run_id)
    print(json.dumps(extra, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
