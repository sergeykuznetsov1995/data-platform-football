"""Read-only Silver lineup/event/profile extractor for P2 player resolution (#2887).

Uses flat partition-pruned SELECT queries via /root/.claude/bin/trino-ro.sh.
All joins across lineups, minutes, events, and player profiles happen locally in DuckDB.
Strictly respects ops.fotmob_reader_state and records switchover status in slice_meta.json.
"""

from __future__ import annotations

import argparse
import csv
import json
import subprocess
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from identity.backbone_extract import _query_tuples, _to_bool, _to_int, _write_parquet
from identity.backbone_models import normalize_country_code
from identity.player_models import (
    LineupSlotInput,
    PlayerProfileSummary,
    normalize_position_group,
    player_ref_key,
)
from identity.snapshot import (
    InputSliceManifest,
    build_table_slice_entry,
    save_manifest_json,
)

TRINO_RO = "/root/.claude/bin/trino-ro.sh"
MSK = ZoneInfo("Europe/Moscow")
FOTMOB_SWITCHOVER_MSK = datetime(2026, 12, 27, 0, 35, tzinfo=MSK)


def _read_fotmob_reader_state() -> dict[str, Any]:
    rows = _query_tuples(
        "SELECT source, state_key, active_slot, revision, updated_at, updated_by FROM iceberg.ops.fotmob_reader_state",
        ["source", "state_key", "active_slot", "revision", "updated_at", "updated_by"],
    )
    return rows[0] if rows else {}


_YOUTH_RESERVE_TEAM_KINDS = frozenset({"reserve", "u21", "u19", "u17"})


def _slot_stratum(base_stratum: str, canonical_team_id: str | None, team_kind_map: dict[str, str]) -> str:
    """Attribute reserve/youth team slots to youth_reserves even inside senior leagues."""
    if base_stratum == "women":
        return "women"
    if canonical_team_id and team_kind_map.get(canonical_team_id, "") in _YOUTH_RESERVE_TEAM_KINDS:
        return "youth_reserves"
    return base_stratum


def _load_p1_match_context(
    p1_db_path: Path,
) -> tuple[dict[tuple[str, str], dict[str, Any]], dict[tuple[str, str], str], list[str], dict[str, str]]:
    """Read P1 canonical match & team mappings strictly read-only."""
    con = duckdb.connect(str(p1_db_path), read_only=True)
    try:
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
    finally:
        con.close()


def _sql_in_str(values: list[str]) -> str:
    escaped = [v.replace("'", "''") for v in sorted(set(values))]
    return "(" + ",".join(f"'{v}'" for v in escaped) + ")"


def _sql_in_int(values: list[str]) -> str:
    ints = sorted({int(v) for v in values if str(v).strip().isdigit()})
    return "(" + ",".join(str(v) for v in ints) + ")"


def _query_batched(
    sql_template: str,
    ids: list[str],
    cols: list[str],
    *,
    is_int: bool = False,
    batch_size: int = 800,
) -> list[dict[str, Any]]:
    """Run flat Trino SELECT in ID batches to stay strictly within Trino query limits."""
    unique_ids = sorted(set(ids))
    out: list[dict[str, Any]] = []
    for i in range(0, len(unique_ids), batch_size):
        chunk = unique_ids[i : i + batch_size]
        in_list = _sql_in_int(chunk) if is_int else _sql_in_str(chunk)
        if in_list == "()":
            continue
        sql = sql_template.format(in_list=in_list)
        out.extend(_query_tuples(sql, cols))
    return out


def _norm_side(val: Any) -> str:
    s = str(val or "").strip().lower()
    if s in ("home", "h", "1", "true"):
        return "home"
    if s in ("away", "a", "0", "false"):
        return "away"
    return ""


def _build_event_bucket() -> dict[str, Any]:
    return {
        "goals": 0,
        "assists": 0,
        "own_goals": 0,
        "yellow_cards": 0,
        "red_cards": 0,
        "sub_in_minute": None,
        "sub_out_minute": None,
        "minutes_played": None,
        "goal_minutes": [],
        "card_minutes": [],
        "assist_minutes": [],
    }


def _safe_int(val: Any) -> int | None:
    if val is None or str(val).strip() == "":
        return None
    try:
        return int(round(float(str(val).strip())))
    except ValueError:
        return None


def extract_live_player_slice(
    p1_db_path: Path,
    out_dir: Path,
    *,
    run_id: str = "p2_live_slice",
    only_multi_source_matches: bool = True,
) -> dict[str, Any]:
    """Extract lineups, events/subs/minutes, and player profiles for P1 matched matches."""
    out_dir.mkdir(parents=True, exist_ok=True)
    now_msk = datetime.now(MSK)
    reader_state = _read_fotmob_reader_state()
    match_ctx, team_eid_map, multi_match_eids, team_kind_map = _load_p1_match_context(p1_db_path)
    multi_set = set(multi_match_eids)

    # Filter match IDs per source
    mids_by_src: dict[str, list[str]] = defaultdict(list)
    for (src, mid), ctx in match_ctx.items():
        if only_multi_source_matches and ctx["canonical_match_id"] not in multi_set:
            continue
        mids_by_src[src].append(mid)

    all_lineups: list[dict[str, Any]] = []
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
        h_eid = mctx.get("home_team_entity_id")
        a_eid = mctx.get("away_team_entity_id")
        # In sofascore_match_lineups, team_id can hold a player's current/transferred club
        # (even the opponent in a former-club fixture!). Always resolve via match home/away side first.
        if side == "home" and h_eid:
            return h_eid
        if side == "away" and a_eid:
            return a_eid
        return team_eid_map.get((src, str(raw_tid)))

    # 1. SofaScore
    ss_mids = mids_by_src.get("sofascore", [])
    if ss_mids:
        ss_l_rows = _query_batched(
            """
            SELECT match_id, team_id, team_side, player_id, player_name, position,
                   shirt_number, jersey_number, is_starter, is_unused_substitute,
                   is_substitute, participation_status
            FROM iceberg.silver.sofascore_match_lineups
            WHERE bronze_season IN ('2425','2526','2627','2025','2026')
              AND match_id IN {in_list}
            """,
            ss_mids,
            ["mid", "tid", "side", "pid", "pname", "pos", "shirt", "jersey", "starter", "unused", "issub", "pstatus"],
            is_int=True,
        )
        ss_s_rows = _query_batched(
            """
            SELECT match_id, player_id, minutes_played, goals, goal_assist, own_goals
            FROM iceberg.silver.sofascore_match_player_stats
            WHERE bronze_season IN ('2425','2526','2627','2025','2026')
              AND match_id IN {in_list}
            """,
            ss_mids,
            ["mid", "pid", "mins", "goals", "assists", "og"],
            is_int=True,
        )
        ss_i_rows = _query_batched(
            """
            SELECT match_id, incident_type, minute, player_id, player_in_id, player_out_id, assist1_id
            FROM iceberg.silver.sofascore_match_incidents
            WHERE bronze_season IN ('2425','2526','2627','2025','2026')
              AND match_id IN {in_list}
            """,
            ss_mids,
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

        ss_pids = sorted({str(r["pid"]) for r in ss_l_rows if r["pid"] and str(r["pid"]) != "0"})
        ss_p_rows = _query_batched(
            """
            SELECT player_id, player_name, date_of_birth, gender, country_alpha3, country_alpha2
            FROM iceberg.silver.sofascore_player_profiles
            WHERE player_id IN {in_list}
            """,
            ss_pids,
            ["pid", "pname", "dob", "gender", "c3", "c2"],
            is_int=True,
            batch_size=1500,
        )
        ss_prof_map: dict[str, dict[str, Any]] = {}
        for r in ss_p_rows:
            pid = str(r["pid"])
            prev = ss_prof_map.get(pid)
            dob = str(r["dob"])[:10] if r["dob"] else None
            gender = "male" if str(r["gender"] or "").upper() == "M" else ("female" if str(r["gender"] or "").upper() == "F" else None)
            cc = r["c3"] or r["c2"]
            if prev is None or (not prev["dob"] and dob):
                ss_prof_map[pid] = {"name": r["pname"], "dob": dob, "gender": gender, "nat": cc}
            _register_profile(
                "sofascore", pid, r["pname"] or "",
                dob=dob, dob_source_field=("sofascore.date_of_birth" if dob else None),
                nationality_raw=cc, gender=gender,
            )

        for r in ss_l_rows:
            mid = str(r["mid"])
            mctx = match_ctx.get(("sofascore", mid))
            if not mctx:
                continue
            pid = str(r["pid"]) if r["pid"] and str(r["pid"]) != "0" else None
            side = _norm_side(r["side"])
            ev = ss_ev.get((mid, pid or ""), _build_event_bucket())
            pr = ss_prof_map.get(pid or "", {})
            shirt = _safe_int(r["shirt"]) or _safe_int(r["jersey"])
            pos_g = normalize_position_group("sofascore", r["pos"])
            ctid = _canon_team_for_slot("sofascore", str(r["tid"] or ""), side, mctx)
            all_lineups.append({
                "source_system": "sofascore",
                "source_match_id": mid,
                "canonical_match_id": mctx["canonical_match_id"],
                "season_key": mctx["season_key"],
                "source_team_id": str(r["tid"] or ""),
                "canonical_team_id": ctid,
                "team_side": side,
                "source_player_id": pid,
                "local_player_key": None,
                "player_name": str(r["pname"] or pr.get("name") or ""),
                "opta_id": None,
                "shirt_number": shirt,
                "position_raw": r["pos"],
                "position_group": pos_g,
                "is_starter": _to_bool(r["starter"]) if r["starter"] is not None else None,
                "is_unused_sub": _to_bool(r["unused"]) if r["unused"] is not None else None,
                "sub_in_minute": ev["sub_in_minute"],
                "sub_out_minute": ev["sub_out_minute"],
                "minutes_played": ev["minutes_played"],
                "goals": ev["goals"],
                "assists": ev["assists"],
                "own_goals": ev["own_goals"],
                "yellow_cards": 0,
                "red_cards": 0,
                "goal_minutes_json": json.dumps(sorted(ev["goal_minutes"])),
                "card_minutes_json": json.dumps(sorted(ev["card_minutes"])),
                "assist_minutes_json": json.dumps(sorted(ev["assist_minutes"])),
                "dob": pr.get("dob"),
                "dob_source_field": ("sofascore.date_of_birth" if pr.get("dob") else None),
                "birth_year": None,
                "age": None,
                "nationality_raw": pr.get("nat"),
                "gender": pr.get("gender") or mctx["gender"],
                "age_group": None,
                "stratum": _slot_stratum(mctx["stratum"], ctid, team_kind_map),
                "edge_case_tags_json": json.dumps(list(mctx["edge_case_tags"])),
                "match_date_utc": mctx["match_date_utc"],
            })

    # 2. FotMob (uses active view iceberg.silver.fotmob_match_lineups)
    fm_mids = mids_by_src.get("fotmob", [])
    if fm_mids:
        fm_l_rows = _query_batched(
            """
            SELECT match_id, team_id, side, player_id, local_player_key, opta_id,
                   player_name, shirt_number, position_id, usual_playing_position_id,
                   lineup_role, age, country_code, sub_in_minute, sub_out_minute
            FROM iceberg.silver.fotmob_match_lineups
            WHERE match_id IN {in_list}
            """,
            fm_mids,
            ["mid", "tid", "side", "pid", "lkey", "opta", "pname", "shirt", "posid", "uposid", "role", "age", "cc", "subin", "subout"],
            is_int=True,
        )
        fm_e_rows = _query_batched(
            """
            SELECT match_id, event_type, minute, player_id, assist_player_id, card
            FROM iceberg.silver.fotmob_match_events
            WHERE match_id IN {in_list}
            """,
            fm_mids,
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

        fm_pids = sorted({str(r["pid"]) for r in fm_l_rows if r["pid"] and str(r["pid"]) not in ("", "0")})
        fm_p_rows = _query_batched(
            """
            SELECT player_id, player_name, birth_date, gender, country_code
            FROM iceberg.silver.fotmob_players
            WHERE player_id IN {in_list}
            """,
            fm_pids,
            ["pid", "pname", "dob", "gender", "cc"],
            is_int=True,
            batch_size=1500,
        )
        fm_prof_map: dict[str, dict[str, Any]] = {}
        for r in fm_p_rows:
            pid = str(r["pid"])
            dob = str(r["dob"])[:10] if r["dob"] else None
            gender = str(r["gender"] or "").lower() or None
            if gender not in ("male", "female"):
                gender = None
            fm_prof_map[pid] = {"name": r["pname"], "dob": dob, "gender": gender, "nat": r["cc"]}
            _register_profile(
                "fotmob", pid, r["pname"] or "",
                dob=dob, dob_source_field=("fotmob.birth_date" if dob else None),
                nationality_raw=r["cc"], gender=gender,
            )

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
            all_lineups.append({
                "source_system": "fotmob",
                "source_match_id": mid,
                "canonical_match_id": mctx["canonical_match_id"],
                "season_key": mctx["season_key"],
                "source_team_id": str(r["tid"] or ""),
                "canonical_team_id": ctid,
                "team_side": side,
                "source_player_id": pid,
                "local_player_key": str(r["lkey"] or "") or None,
                "player_name": str(r["pname"] or pr.get("name") or ""),
                "opta_id": opta,
                "shirt_number": _safe_int(r["shirt"]),
                "position_raw": str(r["posid"] or ""),
                "position_group": pos_g,
                "is_starter": is_starter,
                "is_unused_sub": None,
                "sub_in_minute": _safe_int(r["subin"]),
                "sub_out_minute": _safe_int(r["subout"]),
                "minutes_played": None,
                "goals": ev["goals"],
                "assists": ev["assists"],
                "own_goals": ev["own_goals"],
                "yellow_cards": 0,
                "red_cards": 0,
                "goal_minutes_json": json.dumps(sorted(ev["goal_minutes"])),
                "card_minutes_json": json.dumps(sorted(ev["card_minutes"])),
                "assist_minutes_json": json.dumps(sorted(ev["assist_minutes"])),
                "dob": pr.get("dob"),
                "dob_source_field": ("fotmob.birth_date" if pr.get("dob") else None),
                "birth_year": None,
                "age": _safe_int(r["age"]),
                "nationality_raw": r["cc"] or pr.get("nat"),
                "gender": pr.get("gender") or mctx["gender"],
                "age_group": None,
                "stratum": _slot_stratum(mctx["stratum"], ctid, team_kind_map),
                "edge_case_tags_json": json.dumps(list(mctx["edge_case_tags"])),
                "match_date_utc": mctx["match_date_utc"],
            })

    # 3. WhoScored
    ws_mids = mids_by_src.get("whoscored", [])
    if ws_mids:
        ws_l_rows = _query_batched(
            """
            SELECT game_id, team_id, side, player_id, player_name, player_position,
                   shirt_no, is_starter, subbed_in_expanded_minute, subbed_out_expanded_minute,
                   minutes_played, age
            FROM iceberg.silver.whoscored_match_lineups
            WHERE game_id IN {in_list}
            """,
            ws_mids,
            ["mid", "tid", "side", "pid", "pname", "pos", "shirt", "starter", "subin", "subout", "mins", "age"],
            is_int=True,
        )
        ws_i_rows = _query_batched(
            """
            SELECT game_id, incident_type, incident_minute, expanded_minute, player_id
            FROM iceberg.silver.whoscored_match_incidents
            WHERE game_id IN {in_list}
            """,
            ws_mids,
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

        ws_pids = sorted({str(r["pid"]) for r in ws_l_rows if r["pid"] and str(r["pid"]) != "0"})
        ws_p_rows = _query_batched(
            """
            SELECT player_id, player_name, date_of_birth, country_code, nationality
            FROM iceberg.silver.whoscored_player_profiles
            WHERE player_id IN {in_list}
            """,
            ws_pids,
            ["pid", "pname", "dob", "cc", "nat"],
            is_int=True,
            batch_size=1500,
        )
        ws_prof_map: dict[str, dict[str, Any]] = {}
        for r in ws_p_rows:
            pid = str(r["pid"])
            dob = str(r["dob"])[:10] if r["dob"] else None
            cc = r["cc"] or r["nat"]
            ws_prof_map[pid] = {"name": r["pname"], "dob": dob, "nat": cc}
            _register_profile(
                "whoscored", pid, r["pname"] or "",
                dob=dob, dob_source_field=("whoscored.date_of_birth" if dob else None),
                nationality_raw=cc,
            )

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
            all_lineups.append({
                "source_system": "whoscored",
                "source_match_id": mid,
                "canonical_match_id": mctx["canonical_match_id"],
                "season_key": mctx["season_key"],
                "source_team_id": str(r["tid"] or ""),
                "canonical_team_id": ctid,
                "team_side": side,
                "source_player_id": pid,
                "local_player_key": None,
                "player_name": str(r["pname"] or pr.get("name") or ""),
                "opta_id": None,
                "shirt_number": _safe_int(r["shirt"]),
                "position_raw": r["pos"],
                "position_group": normalize_position_group("whoscored", r["pos"]),
                "is_starter": _to_bool(r["starter"]) if r["starter"] is not None else None,
                "is_unused_sub": None,
                "sub_in_minute": _safe_int(r["subin"]),
                "sub_out_minute": _safe_int(r["subout"]),
                "minutes_played": _safe_int(r["mins"]),
                "goals": ev["goals"],
                "assists": 0,
                "own_goals": 0,
                "yellow_cards": 0,
                "red_cards": 0,
                "goal_minutes_json": json.dumps(sorted(ev["goal_minutes"])),
                "card_minutes_json": json.dumps(sorted(ev["card_minutes"])),
                "assist_minutes_json": json.dumps([]),
                "dob": pr.get("dob"),
                "dob_source_field": ("whoscored.date_of_birth" if pr.get("dob") else None),
                "birth_year": None,
                "age": _safe_int(r["age"]),
                "nationality_raw": pr.get("nat"),
                "gender": mctx["gender"],
                "age_group": None,
                "stratum": _slot_stratum(mctx["stratum"], ctid, team_kind_map),
                "edge_case_tags_json": json.dumps(list(mctx["edge_case_tags"])),
                "match_date_utc": mctx["match_date_utc"],
            })

    # 4. ESPN
    es_mids = mids_by_src.get("espn", [])
    if es_mids:
        es_l_rows = _query_batched(
            """
            SELECT event_id, team_id, side, athlete_id, player_name, jersey_number,
                   position, starter, subbed_in, subbed_out, sub_in_minute, sub_out_minute,
                   total_goals, goal_assists, own_goals, yellow_cards, red_cards
            FROM iceberg.silver.espn_match_lineups
            WHERE season_year IN (2024, 2025, 2026)
              AND event_id IN {in_list}
            """,
            es_mids,
            ["mid", "tid", "side", "pid", "pname", "shirt", "pos", "starter", "subin_f", "subout_f", "subin", "subout", "goals", "assists", "og", "yc", "rc"],
            is_int=True,
        )
        es_e_rows = _query_batched(
            """
            SELECT event_id, minute, primary_athlete_id, secondary_athlete_id,
                   scoring_play, red_card, yellow_card
            FROM iceberg.silver.espn_match_events
            WHERE season_year IN (2024, 2025, 2026)
              AND event_id IN {in_list}
              AND (scoring_play = true OR red_card = true OR yellow_card = true)
            """,
            es_mids,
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
            all_lineups.append({
                "source_system": "espn",
                "source_match_id": mid,
                "canonical_match_id": mctx["canonical_match_id"],
                "season_key": mctx["season_key"],
                "source_team_id": str(r["tid"] or ""),
                "canonical_team_id": ctid,
                "team_side": side,
                "source_player_id": pid,
                "local_player_key": None,
                "player_name": str(r["pname"] or ""),
                "opta_id": None,
                "shirt_number": _safe_int(r["shirt"]),
                "position_raw": r["pos"],
                "position_group": normalize_position_group("espn", r["pos"]),
                "is_starter": _to_bool(r["starter"]) if r["starter"] is not None else None,
                "is_unused_sub": None,
                "sub_in_minute": _safe_int(r["subin"]),
                "sub_out_minute": _safe_int(r["subout"]),
                "minutes_played": None,
                "goals": _safe_int(r["goals"]) or 0,
                "assists": _safe_int(r["assists"]) or 0,
                "own_goals": _safe_int(r["og"]) or 0,
                "yellow_cards": _safe_int(r["yc"]) or 0,
                "red_cards": _safe_int(r["rc"]) or 0,
                "goal_minutes_json": json.dumps(sorted(ev["goal_minutes"])),
                "card_minutes_json": json.dumps(sorted(ev["card_minutes"])),
                "assist_minutes_json": json.dumps(sorted(ev["assist_minutes"])),
                "dob": None,
                "dob_source_field": None,
                "birth_year": None,
                "age": None,
                "nationality_raw": None,
                "gender": mctx["gender"],
                "age_group": None,
                "stratum": _slot_stratum(mctx["stratum"], ctid, team_kind_map),
                "edge_case_tags_json": json.dumps(list(mctx["edge_case_tags"])),
                "match_date_utc": mctx["match_date_utc"],
            })

    # 5. FBref (lineups + match_player_stats for team_side/minutes/nation + season birth_year as SOFT ONLY)
    fb_mids = mids_by_src.get("fbref", [])
    if fb_mids:
        fb_l_rows = _query_batched(
            """
            SELECT match_id, team, player_key, player_id, player_name, is_starter, position, shirt_number
            FROM iceberg.silver.fbref_match_lineups
            WHERE match_id IN {in_list}
            """,
            fb_mids,
            ["mid", "team", "pkey", "pid", "pname", "starter", "pos", "shirt"],
            is_int=False,
        )
        fb_s_rows = _query_batched(
            """
            SELECT match_id, team_side, player_id, player_key, nation_code, minutes, goals, assists, yellow_cards, red_cards, own_goals
            FROM iceberg.silver.fbref_match_player_stats
            WHERE match_id IN {in_list}
            """,
            fb_mids,
            ["mid", "side", "pid", "pkey", "nat", "mins", "goals", "assists", "yc", "rc", "og"],
            is_int=False,
        )
        fb_e_rows = _query_batched(
            """
            SELECT match_id, minute, event_type, player_id, secondary_player_id
            FROM iceberg.silver.fbref_match_events
            WHERE match_id IN {in_list}
            """,
            fb_mids,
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

        fb_pids = sorted({str(r["pid"]) for r in fb_l_rows if r["pid"] and str(r["pid"]).strip()})
        fb_by_rows = _query_batched(
            """
            SELECT DISTINCT player_id, birth_year, nation_code
            FROM iceberg.silver.fbref_player_season_stats
            WHERE player_id IN {in_list}
              AND birth_year IS NOT NULL
            """,
            fb_pids,
            ["pid", "byear", "nat"],
            is_int=False,
            batch_size=1200,
        )
        fb_by_map: dict[str, dict[str, Any]] = {}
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

        # Fallback side via fbref_matches home/away team name
        fb_match_names = _query_batched(
            """
            SELECT match_id, home_team, away_team, home_team_id, away_team_id
            FROM iceberg.silver.fbref_matches
            WHERE match_id IN {in_list}
            """,
            fb_mids,
            ["mid", "hteam", "ateam", "htid", "atid"],
            is_int=False,
        )
        fb_m_meta = {str(r["mid"]): r for r in fb_match_names}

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
                _register_profile("fbref", pid, str(r["pname"] or ""), birth_year=byear, dob_source_field=("fbref.birth_year" if byear else None), nationality_raw=nat)
            ctid = _canon_team_for_slot("fbref", raw_tid, side, mctx)
            all_lineups.append({
                "source_system": "fbref",
                "source_match_id": mid,
                "canonical_match_id": mctx["canonical_match_id"],
                "season_key": mctx["season_key"],
                "source_team_id": raw_tid or team_name,
                "canonical_team_id": ctid,
                "team_side": side,
                "source_player_id": pid,
                "local_player_key": pkey if not pid else None,
                "player_name": str(r["pname"] or ""),
                "opta_id": None,
                "shirt_number": _safe_int(r["shirt"]),
                "position_raw": r["pos"],
                "position_group": normalize_position_group("fbref", r["pos"]),
                "is_starter": _to_bool(r["starter"]) if r["starter"] is not None else None,
                "is_unused_sub": None,
                "sub_in_minute": ev["sub_in_minute"],
                "sub_out_minute": ev["sub_out_minute"],
                "minutes_played": _safe_int(st.get("mins")),
                "goals": _safe_int(st.get("goals")) or 0,
                "assists": _safe_int(st.get("assists")) or 0,
                "own_goals": _safe_int(st.get("og")) or 0,
                "yellow_cards": _safe_int(st.get("yc")) or 0,
                "red_cards": _safe_int(st.get("rc")) or 0,
                "goal_minutes_json": json.dumps(sorted(ev["goal_minutes"])),
                "card_minutes_json": json.dumps(sorted(ev["card_minutes"])),
                "assist_minutes_json": json.dumps(sorted(ev["assist_minutes"])),
                "dob": None,
                "dob_source_field": ("fbref.birth_year" if byear else None),
                "birth_year": byear,
                "age": None,
                "nationality_raw": nat,
                "gender": mctx["gender"],
                "age_group": None,
                "stratum": _slot_stratum(mctx["stratum"], ctid, team_kind_map),
                "edge_case_tags_json": json.dumps(list(mctx["edge_case_tags"])),
                "match_date_utc": mctx["match_date_utc"],
            })

    profiles_out = [all_profiles[k] for k in sorted(all_profiles)]
    _write_parquet(all_lineups, out_dir / "lineups.parquet")
    _write_parquet(profiles_out, out_dir / "player_profiles.parquet")

    manifest = InputSliceManifest(
        identity_version="p2-dev",
        run_id=run_id,
        policy_version="2026-12-26.1",
        algorithm_version="identity-p2-players-0.1.0",
        created_at=datetime.now(timezone.utc).isoformat(),
        tables={
            "lineups": build_table_slice_entry(
                "lineups",
                [f"{r['source_system']}:{r['source_match_id']}:{r['source_player_id'] or r['local_player_key'] or r['player_name']}" for r in all_lineups],
                parquet_path=str(out_dir / "lineups.parquet"),
            ),
            "player_profiles": build_table_slice_entry(
                "player_profiles",
                [f"{r['source_system']}:{r['source_player_id']}" for r in profiles_out],
                parquet_path=str(out_dir / "player_profiles.parquet"),
            ),
        },
    )
    save_manifest_json(manifest, out_dir / "identity_manifest.json")

    by_src: dict[str, int] = defaultdict(int)
    for r in all_lineups:
        by_src[r["source_system"]] += 1

    meta = {
        "extracted_at_utc": datetime.now(timezone.utc).isoformat(),
        "extracted_at_msk": now_msk.isoformat(),
        "fotmob_switchover_target_msk": FOTMOB_SWITCHOVER_MSK.isoformat(),
        "fotmob_post_switchover": bool(now_msk >= FOTMOB_SWITCHOVER_MSK or str(reader_state.get("active_slot")) == "b"),
        "fotmob_reader_state": reader_state,
        "p1_db_path": str(p1_db_path),
        "only_multi_source_matches": only_multi_source_matches,
        "counts": {
            "lineup_slots": len(all_lineups),
            "player_profiles": len(profiles_out),
            "by_source": dict(sorted(by_src.items())),
        },
    }
    (out_dir / "slice_meta.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    return meta


def _row_to_slot(r: dict[str, Any]) -> LineupSlotInput:
    return LineupSlotInput(
        source_system=str(r["source_system"]),
        source_match_id=str(r["source_match_id"]),
        canonical_match_id=str(r["canonical_match_id"]),
        season_key=str(r["season_key"]),
        source_team_id=str(r.get("source_team_id") or ""),
        canonical_team_id=(str(r["canonical_team_id"]) if r.get("canonical_team_id") else None),
        team_side=str(r.get("team_side") or ""),
        source_player_id=(str(r["source_player_id"]) if r.get("source_player_id") else None),
        local_player_key=(str(r["local_player_key"]) if r.get("local_player_key") else None),
        player_name=str(r.get("player_name") or ""),
        opta_id=(str(r["opta_id"]) if r.get("opta_id") else None),
        shirt_number=_safe_int(r.get("shirt_number")),
        position_raw=(str(r["position_raw"]) if r.get("position_raw") is not None else None),
        position_group=(str(r["position_group"]) if r.get("position_group") else None),
        is_starter=(None if r.get("is_starter") is None else bool(r["is_starter"])),
        is_unused_sub=(None if r.get("is_unused_sub") is None else bool(r["is_unused_sub"])),
        sub_in_minute=_safe_int(r.get("sub_in_minute")),
        sub_out_minute=_safe_int(r.get("sub_out_minute")),
        minutes_played=_safe_int(r.get("minutes_played")),
        goals=_safe_int(r.get("goals")) or 0,
        assists=_safe_int(r.get("assists")) or 0,
        own_goals=_safe_int(r.get("own_goals")) or 0,
        yellow_cards=_safe_int(r.get("yellow_cards")) or 0,
        red_cards=_safe_int(r.get("red_cards")) or 0,
        goal_minutes=tuple(int(x) for x in json.loads(r["goal_minutes_json"])) if r.get("goal_minutes_json") else (),
        card_minutes=tuple(int(x) for x in json.loads(r["card_minutes_json"])) if r.get("card_minutes_json") else (),
        assist_minutes=tuple(int(x) for x in json.loads(r["assist_minutes_json"])) if r.get("assist_minutes_json") else (),
        dob=(str(r["dob"])[:10] if r.get("dob") else None),
        dob_source_field=(str(r["dob_source_field"]) if r.get("dob_source_field") else None),
        birth_year=_safe_int(r.get("birth_year")),
        age=_safe_int(r.get("age")),
        nationality_raw=(str(r["nationality_raw"]) if r.get("nationality_raw") else None),
        gender=(str(r["gender"]) if r.get("gender") else None),
        age_group=(str(r["age_group"]) if r.get("age_group") else None),
        stratum=str(r.get("stratum") or "unknown"),
        edge_case_tags=tuple(json.loads(r["edge_case_tags_json"])) if r.get("edge_case_tags_json") else (),
        match_date_utc=(str(r["match_date_utc"])[:10] if r.get("match_date_utc") else None),
    )


def load_player_profiles(slice_dir: Path) -> dict[SourceRefKey, PlayerProfileSummary]:
    """Load standardized Parquet player_profiles into a dict keyed by SourceRefKey."""
    con = duckdb.connect(":memory:")
    try:
        p_path = slice_dir / "player_profiles.parquet"
        profiles: dict[SourceRefKey, PlayerProfileSummary] = {}
        if p_path.is_file():
            cur = con.execute("SELECT * FROM read_parquet(?)", [str(p_path)])
            cols = [d[0] for d in cur.description]
            for raw in cur.fetchall():
                r = dict(zip(cols, raw))
                rk = player_ref_key(str(r["source_system"]), str(r["source_player_id"]))
                profiles[rk] = PlayerProfileSummary(
                    key=rk,
                    canonical_name=str(r.get("player_name") or ""),
                    dob=(str(r["dob"])[:10] if r.get("dob") else None),
                    dob_source_field=(str(r["dob_source_field"]) if r.get("dob_source_field") else None),
                    birth_year=_safe_int(r.get("birth_year")),
                    nationality_code=(normalize_country_code(r.get("nationality_raw")) if r.get("nationality_raw") else None),
                    gender=(str(r["gender"]) if r.get("gender") else None),
                    age_group=(str(r["age_group"]) if r.get("age_group") else None),
                    position_group=(str(r["position_group"]) if r.get("position_group") else None),
                    opta_id=(str(r["opta_id"]) if r.get("opta_id") else None),
                )
        return profiles
    finally:
        con.close()


def iter_player_slice_by_season(slice_dir: Path):
    """Yield (season_key, list[LineupSlotInput]) one season at a time for bounded RSS."""
    l_path = slice_dir / "lineups.parquet"
    if not l_path.is_file():
        return
    con = duckdb.connect(":memory:")
    try:
        season_keys = [
            str(r[0])
            for r in con.execute(
                "SELECT DISTINCT season_key FROM read_parquet(?) ORDER BY season_key",
                [str(l_path)],
            ).fetchall()
        ]
        for sk in season_keys:
            cur = con.execute(
                "SELECT * FROM read_parquet(?) WHERE season_key = ?",
                [str(l_path), sk],
            )
            cols = [d[0] for d in cur.description]
            batch = [_row_to_slot(dict(zip(cols, raw))) for raw in cur.fetchall()]
            yield sk, batch
    finally:
        con.close()


def load_player_slice(
    slice_dir: Path,
) -> tuple[list[LineupSlotInput], dict[SourceRefKey, PlayerProfileSummary]]:
    """Load standardized Parquet P2 player slice into typed dataclasses."""
    slots: list[LineupSlotInput] = []
    for _sk, batch in iter_player_slice_by_season(slice_dir):
        slots.extend(batch)
    return slots, load_player_profiles(slice_dir)


def main() -> None:
    parser = argparse.ArgumentParser(description="Extract read-only Silver slice for P2 player resolution.")
    parser.add_argument("--p1-db", type=Path, required=True)
    parser.add_argument("--out-dir", type=Path, required=True)
    parser.add_argument("--run-id", default="p2_live_slice")
    parser.add_argument("--include-single-source", action="store_true")
    args = parser.parse_args()
    meta = extract_live_player_slice(
        args.p1_db,
        args.out_dir,
        run_id=args.run_id,
        only_multi_source_matches=not args.include_single_source,
    )
    print(json.dumps(meta, indent=2))


if __name__ == "__main__":
    main()
