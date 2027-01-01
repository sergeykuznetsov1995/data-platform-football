"""Read-only Silver slice extractor for P1 upper backbone (#2885).

Uses flat SELECT queries via /root/.claude/bin/trino-ro.sh (zero graph queries in Trino).
All joining, matching, and clustering run locally in Python + DuckDB.
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import re
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from identity.backbone_models import (
    _WOMEN_WORD_RE,
    CompetitionInput,
    MatchInput,
    SeasonInput,
    TeamInput,
    normalize_espn_scores,
    normalize_sofascore_scores,
)
from identity.snapshot import (
    InputSliceManifest,
    build_table_slice_entry,
    save_manifest_json,
)

TRINO_RO = "/root/.claude/bin/trino-ro.sh"
MSK = ZoneInfo("Europe/Moscow")
FOTMOB_SWITCHOVER_MSK = datetime(2026, 12, 27, 0, 35, tzinfo=MSK)


def _run_trino_csv(sql: str) -> list[dict[str, str]]:
    """Execute a read-only Trino SELECT via trino-ro.sh (CSV output without headers via TSV/CSV wrapper)."""
    proc = subprocess.run(
        [TRINO_RO, sql],
        check=True,
        capture_output=True,
        text=True,
    )
    rows: list[dict[str, str]] = []
    # trino-ro.sh outputs quoted CSV lines without header; callers pass explicit column lists.
    for line in proc.stdout.splitlines():
        if not line.strip():
            continue
        parsed = next(csv.reader([line]))
        rows.append({"__cols__": parsed})  # type: ignore[dict-item]
    return rows


def _query_tuples(sql: str, cols: list[str]) -> list[dict[str, Any]]:
    proc = subprocess.run(
        [TRINO_RO, sql],
        check=True,
        capture_output=True,
        text=True,
    )
    out: list[dict[str, Any]] = []
    for line in proc.stdout.splitlines():
        if not line.strip():
            continue
        vals = next(csv.reader([line]))
        if len(vals) != len(cols):
            continue
        row = {c: (None if v == "" else v) for c, v in zip(cols, vals)}
        out.append(row)
    return out


def _to_int(val: Any) -> int | None:
    if val is None or str(val).strip() == "":
        return None
    try:
        return int(float(str(val)))
    except ValueError:
        return None


def _to_bool(val: Any) -> bool:
    return str(val or "").strip().lower() in ("true", "1", "t", "yes")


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


def _write_parquet(rows: list[dict[str, Any]], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        pq.write_table(pa.table({}), path)
        return
    table = pa.Table.from_pylist(rows)
    pq.write_table(table, path)


def load_backbone_slice(
    slice_dir: Path,
    *,
    date_cutoff: str | None = None,
) -> tuple[list[CompetitionInput], list[SeasonInput], list[TeamInput], list[MatchInput]]:
    """Load standardized Parquet backbone slice from disk into typed dataclasses."""
    con = duckdb.connect(":memory:")

    def _read(name: str) -> list[dict[str, Any]]:
        p = slice_dir / f"{name}.parquet"
        if not p.is_file():
            return []
        cur = con.execute("SELECT * FROM read_parquet(?)", [str(p)])
        cols = [d[0] for d in cur.description]
        return [dict(zip(cols, r)) for r in cur.fetchall()]

    comp_rows = _read("competitions")
    sea_rows = _read("seasons")
    team_rows = _read("teams")
    match_rows = _read("matches")
    con.close()

    comps = [
        CompetitionInput(
            source_system=str(r["source_system"]),
            source_competition_id=str(r["source_competition_id"]),
            competition_name=str(r.get("competition_name") or ""),
            country_raw=r.get("country_raw"),
            gender_raw=r.get("gender_raw"),
            age_group_raw=r.get("age_group_raw"),
            competition_type_raw=r.get("competition_type_raw"),
            tier_raw=_to_int(r.get("tier_raw")),
            canonical_competition_id_hint=r.get("canonical_competition_id_hint"),
            is_youth_by_name=bool(r.get("is_youth_by_name") or False),
        )
        for r in comp_rows
    ]
    seasons = [
        SeasonInput(
            source_system=str(r["source_system"]),
            source_competition_id=str(r["source_competition_id"]),
            source_season_id=str(r["source_season_id"]),
            raw_season=str(r.get("raw_season") or r["source_season_id"]),
            parent_season_key=r.get("parent_season_key"),
            season_part=r.get("season_part"),
            season_format_hint=r.get("season_format_hint"),
            season_year=_to_int(r.get("season_year")),
            start_date=r.get("start_date"),
            end_date=r.get("end_date"),
            is_duplicate_edition=bool(r.get("is_duplicate_edition") or False),
            duplicate_of=r.get("duplicate_of"),
        )
        for r in sea_rows
    ]
    teams = [
        TeamInput(
            source_system=str(r["source_system"]),
            source_team_id=str(r["source_team_id"]),
            team_name=str(r.get("team_name") or ""),
            country_raw=r.get("country_raw"),
            gender_raw=r.get("gender_raw"),
            team_type_raw=r.get("team_type_raw"),
            is_national_team=bool(r.get("is_national_team") or False),
            parent_team_id=r.get("parent_team_id"),
            parent_team_name=r.get("parent_team_name"),
            competition_ids=tuple(json.loads(r["competition_ids_json"])) if r.get("competition_ids_json") else (),
            season_refs=tuple(tuple(x) for x in json.loads(r["season_refs_json"])) if r.get("season_refs_json") else (),
        )
        for r in team_rows
    ]
    matches: list[MatchInput] = []
    for r in match_rows:
        md = str(r.get("match_date_utc") or "")[:10]
        if date_cutoff and md and md > date_cutoff:
            continue
        matches.append(
            MatchInput(
                source_system=str(r["source_system"]),
                source_match_id=str(r["source_match_id"]),
                source_competition_id=str(r["source_competition_id"]),
                source_season_id=str(r["source_season_id"]),
                home_team_id=str(r["home_team_id"]),
                home_team_name=str(r.get("home_team_name") or ""),
                away_team_id=str(r["away_team_id"]),
                away_team_name=str(r.get("away_team_name") or ""),
                match_date_utc=md,
                kickoff_utc=r.get("kickoff_utc"),
                home_score_regular=_to_int(r.get("home_score_regular")),
                away_score_regular=_to_int(r.get("away_score_regular")),
                home_score_extra_time=_to_int(r.get("home_score_extra_time")),
                away_score_extra_time=_to_int(r.get("away_score_extra_time")),
                home_score_penalties=_to_int(r.get("home_score_penalties")),
                away_score_penalties=_to_int(r.get("away_score_penalties")),
                raw_status=r.get("raw_status"),
                raw_status_detail=r.get("raw_status_detail"),
                score_raw=r.get("score_raw"),
                is_postponed_flag=bool(r.get("is_postponed_flag") or False),
                is_completed_flag=(None if r.get("is_completed_flag") is None else bool(r.get("is_completed_flag"))),
                is_neutral_venue=bool(r.get("is_neutral_venue") or False),
                is_duplicate_edition=bool(r.get("is_duplicate_edition") or False),
                duplicate_of=r.get("duplicate_of"),
                season_year=_to_int(r.get("season_year")),
                season_slug=r.get("season_slug"),
                parent_season_key=r.get("parent_season_key"),
                gender_raw=r.get("gender_raw"),
                age_group_raw=r.get("age_group_raw"),
                competition_type_raw=r.get("competition_type_raw"),
                competition_name=r.get("competition_name"),
                tier_raw=_to_int(r.get("tier_raw")),
                venue_name=r.get("venue_name"),
            )
        )
    return comps, seasons, teams, matches


def extract_live_slice(
    out_dir: Path,
    *,
    run_id: str = "p1_live_slice",
    date_cutoff: str | None = None,
) -> dict[str, Any]:
    """Extract read-only P1 backbone slice across 5 match sources + Transfermarkt."""
    out_dir.mkdir(parents=True, exist_ok=True)
    now_msk = datetime.now(MSK)
    fotmob_post_switchover = now_msk >= FOTMOB_SWITCHOVER_MSK
    date_cond_ss = f"AND CAST(match_date AS DATE) <= DATE '{date_cutoff}'" if date_cutoff else ""
    date_cond_fm = f"AND CAST(kickoff_utc AS DATE) <= DATE '{date_cutoff}'" if date_cutoff else ""
    date_cond_es = f"AND CAST(match_date AS DATE) <= DATE '{date_cutoff}'" if date_cutoff else ""
    date_cond_fb = f"AND CAST(match_date AS DATE) <= DATE '{date_cutoff}'" if date_cutoff else ""

    comps: list[dict[str, Any]] = []
    seasons: list[dict[str, Any]] = []
    teams_map: dict[tuple[str, str], dict[str, Any]] = {}
    matches: list[dict[str, Any]] = []

    def _add_team(src: str, tid: str, name: str, **kw: Any) -> None:
        key = (src, str(tid))
        rec = teams_map.get(key)
        if rec is None:
            rec = {
                "source_system": src,
                "source_team_id": str(tid),
                "team_name": name or str(tid),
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
                rec["team_name"] = name
            for f in ("country_raw", "gender_raw", "team_type_raw", "parent_team_id", "parent_team_name"):
                if not rec.get(f) and kw.get(f):
                    rec[f] = kw[f]
            if kw.get("is_national_team"):
                rec["is_national_team"] = True
        if kw.get("comp_id"):
            rec["competition_ids"].add(str(kw["comp_id"]))
        if kw.get("comp_id") and kw.get("season_id"):
            rec["season_refs"].add((str(kw["comp_id"]), str(kw["season_id"])))

    # 1. SofaScore (men's top/lower/cups/UCL/UEL/youth + Russia in 2025-26 & 2026-27)
    ss_tids = "('17','8','35','23','34','37','238','18','24','25','44','491','53','54','182','131','7','679','17015','19','21','16','20058','20367','203','204','91','397','10783','11402','135','170','172','173','183','185','186','20','202','205','206','207','209','210','213','215','216','217','22','229','239','281','282','29','307','314','326','327','328','329','330','331','335','336','338','339','340','341','345','346','347','36','375','38','39','399','40','445','45','46','465','47','505','511','515','52','65','76','799','80','9','96','98','101','1024','10756','11454','11536','11539','11611','11612','11620','11621','11705','1238','1281','1335','13362','13363','1347','13783','14602','155','1596','1618','18436','18641','18877','1908','196','19841','2058','2103','2120','22382','2293','23674','242','278','323','325','357','372','373','377','379','384','390','402','463','480','490','495','498','668','703','92','955')"
    ss_rows = _query_tuples(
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
        WHERE bronze_season IN ('2025', '2026', '2526', '2627')
          AND source_tournament_id IN {ss_tids}
          AND CAST(match_date AS DATE) >= DATE '2025-03-01'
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
        if _is_female_row(r["hgender"], r["tname"], r["hname"], r["aname"]):
            continue
        tid, sid = r["tid"], r["sid"] or r["season_slug"]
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
                "source_season_id": sid, "raw_season": r["season_slug"] or r["season_name"] or sid,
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
            "source_system": "sofascore", "source_match_id": r["match_id"],
            "source_competition_id": tid, "source_season_id": sid,
            "home_team_id": r["hid"], "home_team_name": r["hname"],
            "away_team_id": r["aid"], "away_team_name": r["aname"],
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

    # SofaScore parent_team_id enrichment for reserve teams (e.g. Jong Ajax -> AFC Ajax)
    ss_parent_rows = _query_tuples(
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
            if r["ptid"]:
                teams_map[key]["parent_team_id"] = r["ptid"]
                teams_map[key]["parent_team_name"] = r["ptname"]
            if _to_bool(r["nat"]):
                teams_map[key]["is_national_team"] = True
            if r["cc3"] and not teams_map[key]["country_raw"]:
                teams_map[key]["country_raw"] = r["cc3"]

    # 2. FotMob (competitions + split seasons + matches across men's top/lower/youth/cups/friendlies + Russia)
    fm_cids = "('47','87','54','55','53','57','61','48','108','109','146','208','86','140','110','111','42','73','10216','132','133','489','114','288','112','10282','63','9333','338','193','195','10195','10215','10611','10613','10615','117','119','122','123','124','125','134','135','137','138','139','141','145','149','151','163','164','165','166','168','171','179','180','181','182','183','185','186','187','188','196','197','198','200','203','206','207','209','222','235','237','239','242','252','253','254','264','266','275','278','38','40','41','46','58','59','60','64','67','68','69','71','74','85','8815','8924','8935','8970','9081','9195','9666','9734','10043','10053','10077','10244','10272','10273','10274','10342','10343','10654','10703','10721','10832','11039','11536','130','161','223','224','230','268','274','297','299','45','491','525','536','78','8814','8965','8971','8972','8974','8976','9011','9067','9122','9125','9136','9296','9305','9381','9429','9441','9469','9490','9875','9942')"
    fm_comp_rows = _query_tuples(
        f"""
        SELECT competition_id, competition_name, country_code, gender, competition_type, age_group
        FROM iceberg.silver.fotmob_competitions
        WHERE CAST(competition_id AS VARCHAR) IN {fm_cids}
        """,
        ["cid", "cname", "cc", "gender", "ctype", "age"],
    )
    fm_skipped_cids: set[str] = set()
    for r in fm_comp_rows:
        if _is_female_row(r["gender"], r["cname"]):
            fm_skipped_cids.add(str(r["cid"]))
            continue
        comps.append({
            "source_system": "fotmob", "source_competition_id": r["cid"],
            "competition_name": r["cname"] or r["cid"], "country_raw": r["cc"],
            "gender_raw": r["gender"], "age_group_raw": r["age"],
            "competition_type_raw": r["ctype"], "tier_raw": None,
            "canonical_competition_id_hint": None, "is_youth_by_name": False,
        })
    fm_sea_rows = _query_tuples(
        f"""
        SELECT competition_id, source_season_key, parent_season_key, season_part
        FROM iceberg.silver.fotmob_competition_seasons
        WHERE CAST(competition_id AS VARCHAR) IN {fm_cids}
        """,
        ["cid", "skey", "pkey", "part"],
    )
    fm_seen_s = set()
    for r in fm_sea_rows:
        if str(r["cid"]) in fm_skipped_cids:
            continue
        key = (r["cid"], r["skey"])
        if key not in fm_seen_s:
            fm_seen_s.add(key)
            seasons.append({
                "source_system": "fotmob", "source_competition_id": r["cid"],
                "source_season_id": r["skey"], "raw_season": r["skey"],
                "parent_season_key": r["pkey"], "season_part": r["part"],
                "season_format_hint": None, "season_year": None,
                "start_date": None, "end_date": None,
                "is_duplicate_edition": False, "duplicate_of": None,
            })
    fm_m_rows = _query_tuples(
        f"""
        SELECT match_id, competition_id, source_season_key, parent_season_key,
               kickoff_utc, country_code, gender,
               home_team_id, home_team_name, away_team_id, away_team_name,
               home_score, away_score, home_penalty_score, away_penalty_score,
               postponed, status_short_key, venue_name
        FROM iceberg.silver.fotmob_matches
        WHERE CAST(competition_id AS VARCHAR) IN {fm_cids}
          AND CAST(kickoff_utc AS DATE) >= DATE '2025-03-01'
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
        cid, skey = r["cid"], r["skey"]
        if str(cid) in fm_skipped_cids:
            continue
        if _is_female_row(r["gender"], r["hname"], r["aname"]):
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
            "source_system": "fotmob", "source_match_id": r["mid"],
            "source_competition_id": cid, "source_season_id": skey,
            "home_team_id": r["hid"], "home_team_name": r["hname"],
            "away_team_id": r["aid"], "away_team_name": r["aname"],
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

    # 3. WhoScored (all pilot Silver rows + schedule dates)
    ws_cids = "('ENG-Premier League','FRA-Ligue 1','WS-252-7')"
    ws_comp_rows = _query_tuples(
        f"""
        SELECT competition_id, region_code, tournament_name
        FROM iceberg.silver.whoscored_competitions
        WHERE competition_id IN {ws_cids}
        """,
        ["cid", "rc", "tname"],
    )
    for r in ws_comp_rows:
        comps.append({
            "source_system": "whoscored", "source_competition_id": r["cid"],
            "competition_name": r["tname"] or r["cid"], "country_raw": r["rc"],
            "gender_raw": "male", "age_group_raw": "senior",
            "competition_type_raw": "league", "tier_raw": None,
            "canonical_competition_id_hint": r["cid"], "is_youth_by_name": False,
        })
    ws_sched_rows = _query_tuples(
        """
        SELECT game_id, match_date, kickoff_at_utc
        FROM iceberg.silver.whoscored_schedule
        """,
        ["gid", "mdate", "kickoff"],
    )
    ws_dates = {r["gid"]: (r["mdate"], r["kickoff"]) for r in ws_sched_rows}
    ws_m_rows = _query_tuples(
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
        mdate, ko = ws_dates.get(r["gid"], (None, None))
        if not mdate:
            continue
        md = str(mdate)[:10]
        if md < "2025-03-01":
            continue
        if date_cutoff and md > date_cutoff:
            continue
        cid = r["league"] or "ENG-Premier League"
        sid = r["sid"] or r["season"]
        if (cid, sid) not in ws_seen_s:
            ws_seen_s.add((cid, sid))
            seasons.append({
                "source_system": "whoscored", "source_competition_id": cid,
                "source_season_id": sid, "raw_season": r["season"] or sid,
                "parent_season_key": None, "season_part": None,
                "season_format_hint": None, "season_year": None,
                "start_date": None, "end_date": None,
                "is_duplicate_edition": False, "duplicate_of": None,
            })
        _add_team("whoscored", r["hid"], r["hname"], comp_id=cid, season_id=sid, gender_raw="male")
        _add_team("whoscored", r["aid"], r["aname"], comp_id=cid, season_id=sid, gender_raw="male")
        matches.append({
            "source_system": "whoscored", "source_match_id": r["gid"],
            "source_competition_id": cid, "source_season_id": sid,
            "home_team_id": r["hid"], "home_team_name": r["hname"],
            "away_team_id": r["aid"], "away_team_name": r["aname"],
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

    # 4. ESPN (top/lower/cups/UCL/UEL/WC/Nations/Russia in 2025-2026)
    espn_slugs = "('eng.1','esp.1','ger.1','ita.1','fra.1','ned.1','por.1','eng.2','eng.3','eng.4','ger.2','ita.2','esp.2','fra.2','uefa.champions','uefa.europa','uefa.europa.conf','eng.fa','eng.league_cup','esp.copa_del_rey','ger.dfb_pokal','ita.coppa_italia','fra.coupe_de_france','fifa.worldq.uefa','uefa.nations','rus.1','rus.1.promotion.relegation','aut.1','bel.1','bel.promotion.relegation','den.1','eng.5','eng.charity','esp.super_cup','fra.1.promotion.relegation','fra.super_cup','ger.2.promotion.relegation','ger.playoff.relegation','ger.super_cup','gre.1','ita.super_cup','ned.cup','ned.playoff.relegation','ned.supercup','nor.1','nor.1.promotion.relegation','por.1.promotion.relegation','por.taca.portugal','sco.1','sco.1.promotion.relegation','sco.2','sco.challenge','sco.cis','sco.tennents','swe.1','swe.1.promotion.relegation','tur.1','uefa.champions_qual','uefa.europa.conf_qual','uefa.europa_qual','uefa.super_cup','afc.champions','afc.cup','arg.1','arg.2','arg.3','arg.copa','arg.supercopa','arg.supercopa.internacional','arg.trofeo_de_la_campeones','bra.1','bra.2','bra.camp.carioca','bra.camp.gaucho','bra.camp.mineiro','bra.camp.paulista','bra.copa_do_brazil','bra.supercopa_do_brazil','campeones.cup','col.1','col.copa','col.superliga','concacaf.champions','concacaf.leagues.cup','conmebol.libertadores','conmebol.recopa','conmebol.sudamericana','fifa.cwc','fifa.intercontinental_cup','jpn.1','ksa.1','ksa.kings.cup','mex.1','mex.2','mex.campeon','uru.1','usa.1','usa.open','usa.usl.1','usa.usl.l1','usa.usl.l1.cup')"
    espn_rows = _query_tuples(
        f"""
        SELECT event_id, competition_slug, season_year, season_slug,
               match_date, kickoff_utc, home_team_id, home_team_name,
               away_team_id, away_team_name, status, home_score, away_score,
               home_score_et, away_score_et, is_duplicate_edition, duplicate_of, venue_name
        FROM iceberg.silver.espn_matches
        WHERE season_year IN (2025, 2026)
          AND competition_slug IN {espn_slugs}
          AND CAST(match_date AS DATE) >= DATE '2025-03-01'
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
        slug = r["slug"]
        if _is_female_row(None, slug, r["hname"], r["aname"]):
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
                "source_season_id": sid, "raw_season": r["sslug"] or str(r["syear"]),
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
            "source_system": "espn", "source_match_id": r["eid"],
            "source_competition_id": slug, "source_season_id": sid,
            "home_team_id": r["hid"], "home_team_name": r["hname"],
            "away_team_id": r["aid"], "away_team_name": r["aname"],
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

    # 5. FBref (top/lower/youth/UCL/UEL/WCQ/Russia in 2526 & 2627 + Big5 aggregate metadata)
    fb_cids = "('9','12','20','11','13','23','32','10','15','16','33','18','17','60','51','8','19','882','514','852','850','851','1','6','Big5','30','122','26','27','28','29','34','36','37','40','48','50','518','521','529','54','56','569','57','59','602','604','606','612','63','646','66','677','69','690','72','133','137','14','205','21','22','24','25','31','38','41','45','49','577','70','719','73','939')"
    fb_comp_rows = _query_tuples(
        f"""
        SELECT DISTINCT source_competition_id, league, competition_name, is_youth_by_name
        FROM iceberg.silver.fbref_competition_seasons
        WHERE source_competition_id IN {fb_cids}
        """,
        ["cid", "league", "cname", "youth"],
    )
    fb_skipped_cids: set[str] = set()
    for r in fb_comp_rows:
        if _is_female_row(None, r["cname"], r["league"]):
            fb_skipped_cids.add(str(r["cid"]))
            continue
        comps.append({
            "source_system": "fbref", "source_competition_id": r["cid"],
            "competition_name": r["cname"] or r["league"] or r["cid"], "country_raw": None,
            "gender_raw": None, "age_group_raw": None,
            "competition_type_raw": None, "tier_raw": None,
            "canonical_competition_id_hint": None, "is_youth_by_name": _to_bool(r["youth"]),
        })
    fb_m_rows = _query_tuples(
        f"""
        SELECT match_id, source_competition_id, source_season_id, league, season,
               match_date, home_team_id, home_team, away_team_id, away_team,
               home_goals, away_goals, score_raw, is_completed, is_youth_by_name, venue
        FROM iceberg.silver.fbref_matches
        WHERE season IN ('2025', '2026', '2526', '2627')
          AND source_competition_id IN {fb_cids}
          AND CAST(match_date AS DATE) >= DATE '2025-03-01'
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
        cid, sid = r["cid"], r["sid"] or r["season"]
        if str(cid) in fb_skipped_cids:
            continue
        if _is_female_row(None, r["league"], r["hname"], r["aname"]):
            continue
        if (cid, sid) not in fb_seen_s:
            fb_seen_s.add((cid, sid))
            seasons.append({
                "source_system": "fbref", "source_competition_id": cid,
                "source_season_id": sid, "raw_season": r["season"] or sid,
                "parent_season_key": None, "season_part": None,
                "season_format_hint": None, "season_year": None,
                "start_date": None, "end_date": None,
                "is_duplicate_edition": False, "duplicate_of": None,
            })
        _add_team("fbref", r["hid"], r["hname"], comp_id=cid, season_id=sid)
        _add_team("fbref", r["aid"], r["aname"], comp_id=cid, season_id=sid)
        matches.append({
            "source_system": "fbref", "source_match_id": r["mid"],
            "source_competition_id": cid, "source_season_id": sid,
            "home_team_id": r["hid"], "home_team_name": r["hname"],
            "away_team_id": r["aid"], "away_team_name": r["aname"],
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

    # 6. Transfermarkt competitions, editions & clubs (context via squad_memberships; NO TM players)
    tm_cids = "('GB1','ES1','L1','IT1','FR1','NL1','PO1','GB2','GB3','GB4','L2','L3','IT2','ES2','FR2','NL2','CL','EL','UCOL','FAC','CGB','GB21','WM26','RU1','RUSR','RU2','RUP','RUSS','A1','A2','BE1','BE2','BESC','BPO4','C1','C2','CCB','CDR','CIT','CLQ','CNAT','DFB','DFL','DK1','DK2','DK3O','DKP','ECLQ','ELQ','FR3','FRC','FRCH','FRR1','GBCS','GR1','GRP','GRS2','KR1','KRC','L1PO','L2PO','NLP','NLSC','NO1','NO2','NOPO','NTD','OFB','PL1','PL2','PL2L','PLSC','PO2','POCP','PON2','POPO','POPU','POSU','PTRL','RESE','RTIP','SC1','SC2','SC3','SC4','SCC','SCI','SCP','SCPA','SE1','SE2','SEC','SER1','SERP','SFA','SSC','TR1','TR2','TRP','TRS','TS1','TS2','TSP','UNLA','USC','ACL2','ACLE','ARCA','ARG1','ARG2','BCP1','BRA1','BRA2','BRA3','BRC','BRCG','BRCM','BRNE','BRRS','CAMC','CCL','CLI','CO2T','COL1','COLP','COPO','COSP','CS','JAP1','JAP2','JAP3','JAPC','JEMP','MEX1','MEX2','MEXA','MEXB','MLS1','MLSP','MNP3','MXSC','RECO','SA1','SA2L','SAKC','SCBR','TDCS','URL3','URP1','URSC','URU1','URU2','USC3','USL','USLC','USMX')"
    tm_comp_rows = _query_tuples(
        f"""
        SELECT competition_id, name, country, competition_type, gender, team_type, age_category, canonical_competition_id
        FROM iceberg.silver.transfermarkt_competitions
        WHERE competition_id IN {tm_cids}
        """,
        ["cid", "name", "country", "ctype", "gender", "ttype", "age", "canon"],
    )
    tm_skipped_cids: set[str] = set()
    for r in tm_comp_rows:
        if _is_female_row(r["gender"], r["name"]):
            tm_skipped_cids.add(str(r["cid"]))
            continue
        comps.append({
            "source_system": "transfermarkt", "source_competition_id": r["cid"],
            "competition_name": r["name"] or r["cid"], "country_raw": r["country"],
            "gender_raw": r["gender"], "age_group_raw": r["age"],
            "competition_type_raw": r["ctype"], "tier_raw": None,
            "canonical_competition_id_hint": r["canon"], "is_youth_by_name": False,
        })
    tm_ed_rows = _query_tuples(
        f"""
        SELECT competition_id, edition_id, season_slug, season_format, start_date, end_date
        FROM iceberg.silver.transfermarkt_competition_editions
        WHERE competition_id IN {tm_cids}
          AND CAST(edition_id AS VARCHAR) IN ('2025', '2026')
        """,
        ["cid", "eid", "slug", "fmt", "sdate", "edate"],
    )
    for r in tm_ed_rows:
        if str(r["cid"]) in tm_skipped_cids:
            continue
        seasons.append({
            "source_system": "transfermarkt", "source_competition_id": r["cid"],
            "source_season_id": r["eid"], "raw_season": r["slug"] or r["eid"],
            "parent_season_key": None, "season_part": None,
            "season_format_hint": r["fmt"], "season_year": None,
            "start_date": r["sdate"], "end_date": r["edate"],
            "is_duplicate_edition": False, "duplicate_of": None,
        })
    tm_sq_rows = _query_tuples(
        f"""
        SELECT DISTINCT competition_id, edition_id, club_id, club_name
        FROM iceberg.silver.transfermarkt_squad_memberships
        WHERE competition_id IN {tm_cids}
          AND CAST(edition_id AS VARCHAR) IN ('2025', '2026')
        """,
        ["cid", "eid", "club_id", "club_name"],
    )
    tm_club_rows = _query_tuples(
        """
        SELECT club_id, name, country_id, is_national_team
        FROM iceberg.silver.transfermarkt_clubs
        """,
        ["club_id", "name", "cc", "is_nat"],
    )
    tm_club_meta = {r["club_id"]: r for r in tm_club_rows}
    for r in tm_sq_rows:
        if str(r["cid"]) in tm_skipped_cids:
            continue
        cm = tm_club_meta.get(r["club_id"], {})
        _add_team(
            "transfermarkt",
            r["club_id"],
            cm.get("name") or r["club_name"] or r["club_id"],
            country_raw=cm.get("cc"),
            is_national_team=_to_bool(cm.get("is_nat")),
            comp_id=r["cid"],
            season_id=r["eid"],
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

    _write_parquet(comps, out_dir / "competitions.parquet")
    _write_parquet(seasons, out_dir / "seasons.parquet")
    _write_parquet(teams_out, out_dir / "teams.parquet")
    _write_parquet(matches, out_dir / "matches.parquet")

    manifest = InputSliceManifest(
        identity_version="p1-dev",
        run_id=run_id,
        policy_version="2026-12-26.1",
        algorithm_version="identity-p1-backbone-0.1.0",
        created_at=datetime.now(timezone.utc).isoformat(),
        tables={
            "competitions": build_table_slice_entry(
                "competitions",
                [f"{c['source_system']}:{c['source_competition_id']}" for c in comps],
                parquet_path=str(out_dir / "competitions.parquet"),
            ),
            "seasons": build_table_slice_entry(
                "seasons",
                [f"{s['source_system']}:{s['source_competition_id']}:{s['source_season_id']}" for s in seasons],
                parquet_path=str(out_dir / "seasons.parquet"),
            ),
            "teams": build_table_slice_entry(
                "teams",
                [f"{t['source_system']}:{t['source_team_id']}" for t in teams_out],
                parquet_path=str(out_dir / "teams.parquet"),
            ),
            "matches": build_table_slice_entry(
                "matches",
                [f"{m['source_system']}:{m['source_match_id']}" for m in matches],
                parquet_path=str(out_dir / "matches.parquet"),
            ),
        },
    )
    save_manifest_json(manifest, out_dir / "identity_manifest.json")

    meta = {
        "extracted_at_utc": datetime.now(timezone.utc).isoformat(),
        "extracted_at_msk": now_msk.isoformat(),
        "fotmob_switchover_target_msk": FOTMOB_SWITCHOVER_MSK.isoformat(),
        "fotmob_post_switchover": fotmob_post_switchover,
        "date_cutoff": date_cutoff,
        "counts": {
            "competitions": len(comps),
            "seasons": len(seasons),
            "teams": len(teams_out),
            "matches": len(matches),
        },
    }
    (out_dir / "slice_meta.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    return meta


def main() -> None:
    parser = argparse.ArgumentParser(description="Extract read-only P1 backbone Silver slice")
    parser.add_argument("--out-dir", type=Path, required=True)
    parser.add_argument("--run-id", default="p1_live_slice")
    parser.add_argument("--date-cutoff", default=None)
    args = parser.parse_args()
    meta = extract_live_slice(args.out_dir, run_id=args.run_id, date_cutoff=args.date_cutoff)
    print(json.dumps(meta, indent=2))


if __name__ == "__main__":
    main()
