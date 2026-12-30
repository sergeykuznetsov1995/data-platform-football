"""Read-only Silver extractor & loaders for P3 asymmetric sources (ClubElo & TM players, #2886).

Uses flat read-only Trino queries via `/root/.claude/bin/trino-ro.sh`.
Strictly checks `iceberg.ops.fotmob_reader_state` and records `post_switchover` metadata.
"""

from __future__ import annotations

import argparse
import csv
import json
from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import duckdb

from identity.backbone_extract import _query_tuples, _to_bool, _to_int, _write_parquet
from identity.backbone_models import normalize_country_code, parse_iso_date
from identity.clubelo import (
    ClubEloClubInput,
    ClubEloMatchInput,
    club_match_row_to_input,
    result_row_to_input,
)
from identity.player_extract import _query_batched, _read_fotmob_reader_state, _sql_in_int, _sql_in_str
from identity.snapshot import InputSliceManifest, build_table_slice_entry, save_manifest_json
from identity.tm_intervals import (
    TMEditionWindow,
    TMSquadMembershipInput,
    TMTransferEventInput,
    derive_edition_window,
)
from identity.tm_players import TMPlayerInput

MSK = ZoneInfo("Europe/Moscow")
FOTMOB_SWITCHOVER_MSK = datetime(2026, 12, 27, 0, 35, tzinfo=MSK)


def _read_p1_p2_scope(
    p1_db_path: Path,
    p2_db_path: Path,
) -> dict[str, Any]:
    con1 = duckdb.connect(str(p1_db_path), read_only=True)
    try:
        min_date_row = con1.execute(
            """
            SELECT MIN(cm.match_date_utc), MAX(cm.match_date_utc)
            FROM canonical_match cm
            JOIN entity e ON e.entity_id = cm.match_entity_id
            WHERE e.status IN ('active', 'provisional')
            """
        ).fetchone()
        tm_club_ids = sorted(
            {
                int(r[0])
                for r in con1.execute(
                    """
                    SELECT DISTINCT source_id FROM source_ref_current
                    WHERE source_system = 'transfermarkt' AND entity_type IN ('team', 'club')
                    """
                ).fetchall()
                if str(r[0]).isdigit()
            }
        )
    finally:
        con1.close()

    con2 = duckdb.connect(str(p2_db_path), read_only=True)
    try:
        p2_ids_by_src: dict[str, list[str]] = defaultdict(list)
        for ss, sid in con2.execute(
            """
            SELECT DISTINCT source_system, source_id
            FROM source_ref_current
            WHERE entity_type = 'player' AND source_system IN ('sofascore', 'fotmob', 'whoscored')
            """
        ).fetchall():
            p2_ids_by_src[str(ss).lower()].append(str(sid))
    finally:
        con2.close()

    return {
        "min_canonical_match_date": parse_iso_date(min_date_row[0]) if min_date_row else None,
        "max_canonical_match_date": parse_iso_date(min_date_row[1]) if min_date_row else None,
        "tm_club_ids": tm_club_ids,
        "p2_ids_by_src": dict(p2_ids_by_src),
    }


def extract_p3_silver_slice(
    *,
    p1_db_path: Path,
    p2_db_path: Path,
    p2_slice_dir: Path,
    out_dir: Path,
    run_id: str = "p3_live_slice",
    fpl_csv_path: Path | None = None,
) -> dict[str, Any]:
    """Extract read-only ClubElo + Transfermarkt + P2 heights slice to Parquet files."""
    out_dir.mkdir(parents=True, exist_ok=True)
    now_msk = datetime.now(MSK)
    fm_state = _read_fotmob_reader_state()
    post_switchover = now_msk >= FOTMOB_SWITCHOVER_MSK and str(fm_state.get("active_slot", "a")) != "a"

    scope = _read_p1_p2_scope(p1_db_path, p2_db_path)
    min_dt = scope["min_canonical_match_date"]
    clubelo_since = (min_dt - timedelta(days=7)).isoformat() if min_dt else "2025-03-01"
    tm_club_ids: list[int] = scope["tm_club_ids"]

    # 1. ClubElo tables (global, small enough for single flat read-only SELECTs)
    ce_clubs = _query_tuples(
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
    ce_club_matches = _query_tuples(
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
    ce_results = _query_tuples(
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

    # 2. Transfermarkt editions
    tm_editions = _query_tuples(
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

    # 3. Extract Transfermarkt core tables in single flat read-only SELECTs (faster & cleaner
    #    than 600+ sequential Trino CLI batches: 222k players / 357k squads / 84k transfers).
    #    Then filter locally in DuckDB to the exact P1/P2/DOB/duplicate/FPL scope.
    print("[extract] fetching clubelo + tm_editions done; fetching tm_players/squads/transfers...", flush=True)
    all_tm_players = _query_tuples(
        """
        SELECT player_id, player_slug, player_name, position, dob, age, height_cm,
               nationality, latest_competition_id, latest_edition_id, latest_season_slug,
               latest_club_id, latest_club_name
        FROM iceberg.silver.transfermarkt_players
        """,
        [
            "player_id", "player_slug", "player_name", "position", "dob", "age",
            "height_cm", "nationality", "latest_competition_id", "latest_edition_id",
            "latest_season_slug", "latest_club_id", "latest_club_name",
        ],
    )
    print(f"[extract] tm_players={len(all_tm_players)}", flush=True)
    all_tm_squads = _query_tuples(
        """
        SELECT competition_id, edition_id, club_id, player_id, season_slug, club_name,
               player_name, shirt_number, joined_at, signed_from_club_id, is_on_loan,
               loan_from_club_id, loan_from_club_name, loan_until, nationality_secondary
        FROM iceberg.silver.transfermarkt_squad_memberships
        """,
        [
            "competition_id", "edition_id", "club_id", "player_id", "season_slug",
            "club_name", "player_name", "shirt_number", "joined_at",
            "signed_from_club_id", "is_on_loan", "loan_from_club_id",
            "loan_from_club_name", "loan_until", "nationality_secondary",
        ],
    )
    print(f"[extract] tm_squads={len(all_tm_squads)}", flush=True)
    all_tm_transfers = _query_tuples(
        """
        SELECT transfer_id, player_id, transfer_date, event_season, from_club_id,
               from_club_name, from_is_special, to_club_id, to_club_name,
               to_is_special, fee_kind, is_loan_end, is_upcoming
        FROM iceberg.silver.transfermarkt_transfer_events
        """,
        [
            "transfer_id", "player_id", "transfer_date", "event_season", "from_club_id",
            "from_club_name", "from_is_special", "to_club_id", "to_club_name",
            "to_is_special", "fee_kind", "is_loan_end", "is_upcoming",
        ],
    )
    print(f"[extract] tm_transfers={len(all_tm_transfers)}", flush=True)

    # Scope locally in Python:
    # (a) players in squad_memberships touching any P1-linked TM club
    # (b) players in transfer_events touching any P1-linked TM club
    # (c) players sharing BOTH exact non-Jan1 DOB AND normalized surname token with a P2 canonical player
    # (d) within-source TM duplicate groups (same lower(name) + non-Jan1 DOB)
    # (e) TM IDs in local FPL-ID-Map (if supplied)
    tm_club_set = set(tm_club_ids)
    scoped_tm_pids: set[int] = set()
    for r in all_tm_squads:
        cid = _to_int(r.get("club_id"))
        pid = _to_int(r.get("player_id"))
        if cid in tm_club_set and pid is not None:
            scoped_tm_pids.add(pid)
    for r in all_tm_transfers:
        fc = _to_int(r.get("from_club_id"))
        tc = _to_int(r.get("to_club_id"))
        pid = _to_int(r.get("player_id"))
        if pid is not None and (fc in tm_club_set or tc in tm_club_set):
            scoped_tm_pids.add(pid)

    # (c) DOB + surname blocking against P2 canonical players (prevents pulling 160k unrelated distractors)
    from identity.player_models import parse_person_name

    con_tmp = duckdb.connect(":memory:")
    try:
        p2_dob_surnames: set[tuple[str, str]] = set()
        for dob_v, pname_v in con_tmp.execute(
            f"""
            SELECT DISTINCT substring(dob, 1, 10), player_name
            FROM read_parquet('{p2_slice_dir}/player_profiles.parquet')
            WHERE dob IS NOT NULL AND length(dob) >= 10 AND substring(dob, 6, 5) <> '01-01'
              AND dob_source_field <> 'fbref.birth_year' AND player_name IS NOT NULL
            """
        ).fetchall():
            toks = parse_person_name(str(pname_v)).core_tokens
            if toks:
                p2_dob_surnames.add((str(dob_v), toks[-1]))
    finally:
        con_tmp.close()

    # (d) Within-source TM duplicates
    tm_dup_groups: dict[tuple[str, str], list[int]] = defaultdict(list)
    for r in all_tm_players:
        pid = _to_int(r.get("player_id"))
        dob_s = str(r.get("dob") or "")[:10]
        nm_s = str(r.get("player_name") or "").strip().lower()
        if pid is None or len(dob_s) < 10 or dob_s.endswith("-01-01") or not nm_s:
            continue
        tm_dup_groups[(nm_s, dob_s)].append(pid)
        toks = parse_person_name(nm_s).core_tokens
        if toks and (dob_s, toks[-1]) in p2_dob_surnames:
            scoped_tm_pids.add(pid)
    for pids_g in tm_dup_groups.values():
        if len(pids_g) > 1:
            scoped_tm_pids.update(pids_g)

    # (e) Local FPL-ID-Map TM IDs
    if fpl_csv_path and fpl_csv_path.is_file():
        with fpl_csv_path.open("r", encoding="utf-8-sig", newline="") as fh:
            for r in csv.DictReader(fh):
                tm_v = (r.get("transfermarkt") or "").strip()
                if tm_v.isdigit():
                    scoped_tm_pids.add(int(tm_v))

    tm_players = [r for r in all_tm_players if _to_int(r.get("player_id")) in scoped_tm_pids]
    tm_squads = [r for r in all_tm_squads if _to_int(r.get("player_id")) in scoped_tm_pids]
    tm_transfers = [r for r in all_tm_transfers if _to_int(r.get("player_id")) in scoped_tm_pids]
    print(f"[extract] scoped tm_players={len(tm_players)} squads={len(tm_squads)} transfers={len(tm_transfers)}", flush=True)

    # 4. P2 player height_cm enrichment (single flat SELECT per source, filtered locally in Python)
    heights: list[dict[str, Any]] = []
    ss_set = set(scope["p2_ids_by_src"].get("sofascore", []))
    if ss_set:
        for r in _query_tuples(
            "SELECT player_id, height_cm FROM iceberg.silver.sofascore_player_profiles WHERE height_cm IS NOT NULL",
            ["player_id", "height_cm"],
        ):
            sid = str(r["player_id"])
            if sid in ss_set:
                heights.append({"source_system": "sofascore", "source_player_id": sid, "height_cm": _to_int(r["height_cm"])})
    fm_set = set(scope["p2_ids_by_src"].get("fotmob", []))
    if fm_set:
        for r in _query_tuples(
            "SELECT player_id, height_cm FROM iceberg.silver.fotmob_players WHERE height_cm IS NOT NULL",
            ["player_id", "height_cm"],
        ):
            sid = str(r["player_id"])
            if sid in fm_set:
                heights.append({"source_system": "fotmob", "source_player_id": sid, "height_cm": _to_int(r["height_cm"])})
    ws_set = set(scope["p2_ids_by_src"].get("whoscored", []))
    if ws_set:
        for r in _query_tuples(
            "SELECT player_id, height_cm FROM iceberg.silver.whoscored_player_profiles WHERE height_cm IS NOT NULL",
            ["player_id", "height_cm"],
        ):
            sid = str(r["player_id"])
            if sid in ws_set:
                heights.append({"source_system": "whoscored", "source_player_id": sid, "height_cm": _to_int(r["height_cm"])})
    print(f"[extract] p2_heights={len(heights)}", flush=True)

    # Write Parquet files + InputSliceManifest
    paths = {
        "clubelo_clubs": (ce_clubs, "club_key"),
        "clubelo_club_matches": (ce_club_matches, "slug"),
        "clubelo_results": (ce_results, "home_key"),
        "tm_editions": (tm_editions, "edition_id"),
        "tm_players": (tm_players, "player_id"),
        "tm_squad_memberships": (tm_squads, "player_id"),
        "tm_transfer_events": (tm_transfers, "transfer_id"),
        "p2_player_heights": (heights, "source_player_id"),
    }

    entries: dict[str, Any] = {}
    for name, (rows, key_col) in paths.items():
        pq_path = out_dir / f"{name}.parquet"
        _write_parquet(rows, pq_path)
        keys = [str(r.get(key_col) or "") for r in rows]
        entries[name] = build_table_slice_entry(
            name,
            keys,
            snapshot_id=run_id,
            parquet_path=str(pq_path),
        )

    from identity.contracts import load_policy
    policy_ver = str(load_policy()["policy_version"])
    manifest = InputSliceManifest(
        identity_version="p3_asymmetric_v1",
        run_id=run_id,
        policy_version=policy_ver,
        algorithm_version="identity-p3-asymmetric-0.1.0",
        created_at=now_msk.isoformat(),
        tables=entries,
    )
    save_manifest_json(manifest, out_dir / "input_manifest.json")

    meta = {
        "run_id": run_id,
        "extracted_at_msk": now_msk.isoformat(),
        "fotmob_switchover_target_msk": FOTMOB_SWITCHOVER_MSK.isoformat(),
        "fotmob_reader_state": fm_state,
        "post_switchover": post_switchover,
        "clubelo_since": clubelo_since,
        "counts": {k: len(v[0]) for k, v in paths.items()},
        "scoped_tm_player_ids": len(scoped_tm_pids),
    }
    (out_dir / "slice_meta.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    return meta


def load_clubelo_slice(slice_dir: Path) -> tuple[list[ClubEloClubInput], list[ClubEloMatchInput]]:
    """Load extracted ClubElo Parquet slice into typed dataclasses."""
    con = duckdb.connect(":memory:")
    try:
        c_rows = con.execute(f"SELECT * FROM read_parquet('{slice_dir}/clubelo_clubs.parquet')").fetchall()
        c_cols = [d[0] for d in con.description]
        clubs: list[ClubEloClubInput] = []
        club_by_slug: dict[str, ClubEloClubInput] = {}
        for r in c_rows:
            d = dict(zip(c_cols, r))
            club = ClubEloClubInput(
                club_key=str(d["club_key"] or ""),
                slug=str(d["slug"]).strip() if d.get("slug") else None,
                name=str(d["name"] or d["club_key"] or ""),
                manifest_club_name=str(d["manifest_club_name"]).strip() if d.get("manifest_club_name") else None,
                country=str(d["country"]).strip() if d.get("country") else None,
                level=_to_int(d.get("level")),
                level_group=str(d["level_group"]).strip() if d.get("level_group") else None,
                level_section=str(d["level_section"]).strip() if d.get("level_section") else None,
                is_provisional=_to_bool(d.get("is_provisional")),
                has_history=_to_bool(d.get("has_history")),
                first_rating_date=parse_iso_date(d.get("first_rating_date")),
                last_rating_date=parse_iso_date(d.get("last_rating_date")),
                rating_days_count=_to_int(d.get("rating_days_count")) or 0,
            )
            clubs.append(club)
            if club.slug and not club.is_tilde_quarantined:
                club_by_slug[club.slug] = club

        matches: list[ClubEloMatchInput] = []
        cm_rows = con.execute(f"SELECT * FROM read_parquet('{slice_dir}/clubelo_club_matches.parquet')").fetchall()
        cm_cols = [d[0] for d in con.description]
        for r in cm_rows:
            d = dict(zip(cm_cols, r))
            d["has_result"] = _to_bool(d.get("has_result"))
            mi = club_match_row_to_input(d, club_by_slug=club_by_slug)
            if mi is not None:
                matches.append(mi)

        res_rows = con.execute(f"SELECT * FROM read_parquet('{slice_dir}/clubelo_results.parquet')").fetchall()
        res_cols = [d[0] for d in con.description]
        for r in res_rows:
            d = dict(zip(res_cols, r))
            d["is_final"] = _to_bool(d.get("is_final"))
            mi = result_row_to_input(d)
            if mi is not None:
                matches.append(mi)
        return clubs, matches
    finally:
        con.close()


def load_tm_slice(
    slice_dir: Path,
) -> tuple[
    dict[tuple[str, str], TMEditionWindow],
    list[TMPlayerInput],
    list[TMSquadMembershipInput],
    list[TMTransferEventInput],
    dict[tuple[str, str], int],
]:
    """Load extracted Transfermarkt + P2 heights Parquet slice into typed dataclasses."""
    con = duckdb.connect(":memory:")
    try:
        # Editions
        ed_rows = con.execute(f"SELECT * FROM read_parquet('{slice_dir}/tm_editions.parquet')").fetchall()
        ed_cols = [d[0] for d in con.description]
        editions: dict[tuple[str, str], TMEditionWindow] = {}
        for r in ed_rows:
            d = dict(zip(ed_cols, r))
            win = derive_edition_window(
                str(d["competition_id"] or ""),
                str(d["edition_id"] or ""),
                str(d["season_slug"] or ""),
                str(d["season_format"] or "split_year"),
                d.get("start_date"),
                d.get("end_date"),
                d.get("edition_end_date"),
            )
            editions[(win.competition_id, win.edition_id)] = win

        # Squad memberships (also collect nationality_secondary per player)
        sm_rows = con.execute(f"SELECT * FROM read_parquet('{slice_dir}/tm_squad_memberships.parquet')").fetchall()
        sm_cols = [d[0] for d in con.description]
        squads: list[TMSquadMembershipInput] = []
        sec_nat_by_pid: dict[int, str] = {}
        for r in sm_rows:
            d = dict(zip(sm_cols, r))
            pid = _to_int(d.get("player_id"))
            cid = _to_int(d.get("club_id"))
            if pid is None or cid is None:
                continue
            sec_nat = str(d["nationality_secondary"]).strip() if d.get("nationality_secondary") else None
            if sec_nat and pid not in sec_nat_by_pid:
                sec_nat_by_pid[pid] = sec_nat
            squads.append(
                TMSquadMembershipInput(
                    competition_id=str(d["competition_id"] or ""),
                    edition_id=str(d["edition_id"] or ""),
                    season_slug=str(d["season_slug"] or ""),
                    club_id=cid,
                    player_id=pid,
                    club_name=str(d["club_name"]).strip() if d.get("club_name") else None,
                    player_name=str(d["player_name"]).strip() if d.get("player_name") else None,
                    shirt_number=_to_int(d.get("shirt_number")),
                    joined_at=parse_iso_date(d.get("joined_at")),
                    signed_from_club_id=_to_int(d.get("signed_from_club_id")),
                    is_on_loan=_to_bool(d.get("is_on_loan")),
                    loan_from_club_id=_to_int(d.get("loan_from_club_id")),
                    loan_from_club_name=str(d["loan_from_club_name"]).strip() if d.get("loan_from_club_name") else None,
                    loan_until=parse_iso_date(d.get("loan_until")),
                    nationality_secondary=sec_nat,
                )
            )

        # Players
        p_rows = con.execute(f"SELECT * FROM read_parquet('{slice_dir}/tm_players.parquet')").fetchall()
        p_cols = [d[0] for d in con.description]
        players: list[TMPlayerInput] = []
        for r in p_rows:
            d = dict(zip(p_cols, r))
            pid = _to_int(d.get("player_id"))
            if pid is None:
                continue
            players.append(
                TMPlayerInput(
                    player_id=pid,
                    player_name=str(d["player_name"] or d["player_slug"] or pid),
                    dob=parse_iso_date(d.get("dob")),
                    nationality=str(d["nationality"]).strip() if d.get("nationality") else None,
                    nationality_secondary=sec_nat_by_pid.get(pid),
                    position=str(d["position"]).strip() if d.get("position") else None,
                    height_cm=_to_int(d.get("height_cm")),
                    gender="male",
                    latest_club_id=_to_int(d.get("latest_club_id")),
                    latest_season_slug=str(d["latest_season_slug"]).strip() if d.get("latest_season_slug") else None,
                    latest_competition_id=str(d["latest_competition_id"]).strip() if d.get("latest_competition_id") else None,
                    player_slug=str(d["player_slug"]).strip() if d.get("player_slug") else None,
                )
            )

        # Transfers
        t_rows = con.execute(f"SELECT * FROM read_parquet('{slice_dir}/tm_transfer_events.parquet')").fetchall()
        t_cols = [d[0] for d in con.description]
        transfers: list[TMTransferEventInput] = []
        for r in t_rows:
            d = dict(zip(t_cols, r))
            pid = _to_int(d.get("player_id"))
            if pid is None:
                continue
            transfers.append(
                TMTransferEventInput(
                    transfer_id=str(d["transfer_id"] or ""),
                    player_id=pid,
                    transfer_date=parse_iso_date(d.get("transfer_date")),
                    event_season=str(d["event_season"]).strip() if d.get("event_season") else None,
                    from_club_id=_to_int(d.get("from_club_id")),
                    to_club_id=_to_int(d.get("to_club_id")),
                    fee_kind=str(d["fee_kind"] or "unknown").strip().lower(),
                    is_loan_end=_to_bool(d.get("is_loan_end")),
                    is_upcoming=_to_bool(d.get("is_upcoming")),
                    from_club_name=str(d["from_club_name"]).strip() if d.get("from_club_name") else None,
                    to_club_name=str(d["to_club_name"]).strip() if d.get("to_club_name") else None,
                    from_is_special=_to_bool(d.get("from_is_special")),
                    to_is_special=_to_bool(d.get("to_is_special")),
                )
            )

        # P2 Heights
        heights: dict[tuple[str, str], int] = {}
        h_path = slice_dir / "p2_player_heights.parquet"
        if h_path.is_file():
            for ss, sid, h in con.execute(f"SELECT source_system, source_player_id, height_cm FROM read_parquet('{h_path}')").fetchall():
                hi = _to_int(h)
                if hi is not None:
                    heights[(str(ss).lower(), str(sid))] = hi

        return editions, players, squads, transfers, heights
    finally:
        con.close()


def build_canon_player_clusters_from_slice(
    store: duckdb.DuckDBPyConnection | Any,
    p2_slice_dir: Path,
    p2_heights_by_ref: dict[tuple[str, str], int] | None = None,
) -> list[Any]:
    """Build full CanonicalPlayerClusterInput objects from P2 store + P2 Parquet slice.

    Populates team_seasons, club_seasons, shirt_by_team_season, appearances, confirmed DOBs,
    birth_years, nationalities, positions, heights, gender, age_group, and dominant stratum.
    """
    from identity.contracts import normalize_season
    from identity.ids import SourceRefKey
    from identity.player_models import normalize_position_group
    from identity.tm_players import CanonicalPlayerClusterInput

    con_s = store.con if hasattr(store, "con") else store
    heights_map = p2_heights_by_ref or {}

    # Map team_entity_id -> club_entity_id from P1 club_team
    team_to_club: dict[str, str] = {}
    for tid, cid in con_s.execute(
        "SELECT team_entity_id, club_entity_id FROM club_team WHERE club_entity_id IS NOT NULL"
    ).fetchall():
        team_to_club[str(tid)] = str(cid)

    # Map canonical player entity_id -> active non-TM SourceRefKeys
    ref_to_eid: dict[tuple[str, str], str] = {}
    members_by_eid: dict[str, list[SourceRefKey]] = defaultdict(list)
    meta_by_eid: dict[str, tuple[str, str, str]] = {}
    for eid, ss, sit, scp, sid, cname, gender, age_group in con_s.execute(
        """
        SELECT r.entity_id, r.source_system, r.source_id_type, r.source_scope, r.source_id,
               e.canonical_name, COALESCE(e.gender, 'unknown'), COALESCE(e.age_group, 'unknown')
        FROM source_ref_current r
        JOIN entity e ON e.entity_id = r.entity_id
        WHERE r.entity_type = 'player' AND r.source_system <> 'transfermarkt'
        ORDER BY r.entity_id, r.source_system, r.source_id
        """
    ).fetchall():
        eid_s = str(eid)
        rk = SourceRefKey(str(ss), str(sit), str(scp), str(sid))
        members_by_eid[eid_s].append(rk)
        ref_to_eid[(str(ss).lower(), str(sid))] = eid_s
        if eid_s not in meta_by_eid:
            meta_by_eid[eid_s] = (str(cname or ""), str(gender), str(age_group))

    # Load P2 profiles via DuckDB
    names_by_eid: dict[str, set[str]] = defaultdict(set)
    dobs_by_eid: dict[str, set[str]] = defaultdict(set)
    bys_by_eid: dict[str, set[int]] = defaultdict(set)
    nats_by_eid: dict[str, set[str]] = defaultdict(set)
    pos_by_eid: dict[str, set[str]] = defaultdict(set)
    heights_by_eid: dict[str, list[int]] = defaultdict(list)
    genders_by_eid: dict[str, set[str]] = defaultdict(set)
    dob_fields_by_eid: dict[str, set[str]] = defaultdict(set)

    for eid, refs in members_by_eid.items():
        cname_e, gender_e, _ = meta_by_eid[eid]
        if cname_e:
            names_by_eid[eid].add(cname_e)
        if gender_e in ("male", "female"):
            genders_by_eid[eid].add(gender_e)
        for rk in refs:
            h = heights_map.get((rk.source_system.lower(), str(rk.source_id)))
            if h is not None and 140 <= int(h) <= 220:
                heights_by_eid[eid].append(int(h))

    con_pq = duckdb.connect(":memory:")
    try:
        prof_path = p2_slice_dir / "player_profiles.parquet"
        if prof_path.is_file():
            for ss, sid, pname, dob, dob_f, by, nat_raw, gender, pos_g in con_pq.execute(
                f"""
                SELECT source_system, source_player_id, player_name, dob, dob_source_field,
                       birth_year, nationality_raw, gender, position_group
                FROM read_parquet('{prof_path}')
                """
            ).fetchall():
                eid = ref_to_eid.get((str(ss).lower(), str(sid)))
                if not eid:
                    continue
                if pname:
                    names_by_eid[eid].add(str(pname))
                df_s = str(dob_f or "").strip()
                if df_s:
                    dob_fields_by_eid[eid].add(df_s)
                if dob and df_s.lower() != "fbref.birth_year":
                    ds = str(dob).strip()[:10]
                    if len(ds) == 10 and not ds.endswith("-01-01"):
                        dobs_by_eid[eid].add(ds)
                        if ds[:4].isdigit():
                            bys_by_eid[eid].add(int(ds[:4]))
                if by is not None:
                    bys_by_eid[eid].add(int(by))
                if nat_raw:
                    nc = normalize_country_code(str(nat_raw))
                    if nc:
                        nats_by_eid[eid].add(nc)
                if gender and str(gender).lower() in ("male", "female"):
                    genders_by_eid[eid].add(str(gender).lower())
                if pos_g:
                    pg = normalize_position_group(str(ss), pos_g)
                    if pg not in ("UNKNOWN", "SUB"):
                        pos_by_eid[eid].add(pg)

        # Load lineups appearance context (team_seasons, club_seasons, shirts, dates, stratum)
        team_seasons_by_eid: dict[str, set[tuple[str, str]]] = defaultdict(set)
        club_seasons_by_eid: dict[str, set[tuple[str, str]]] = defaultdict(set)
        shirts_by_eid: dict[str, dict[tuple[str, str], set[int]]] = defaultdict(lambda: defaultdict(set))
        apps_by_eid: dict[str, set[tuple[str | None, str | None, Any]]] = defaultdict(set)
        stratum_counts_by_eid: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))

        season_norm_cache: dict[str, str] = {}
        def _norm_skey(mdate_obj: Any) -> str:
            # Map match date to canonical split-year season key AND calendar-year season key
            y, mo = mdate_obj.year, mdate_obj.month
            if mo >= 7:
                return f"{y}-{(y + 1) % 100:02d}"
            return f"{y - 1}-{y % 100:02d}"

        lin_path = p2_slice_dir / "lineups.parquet"
        if lin_path.is_file():
            cur = con_pq.execute(
                f"""
                SELECT source_system, source_player_id, player_name, canonical_team_id,
                       match_date_utc, shirt_number, position_group, stratum
                FROM read_parquet('{lin_path}')
                """
            )
            while True:
                batch = cur.fetchmany(50_000)
                if not batch:
                    break
                for ss, sid, pname, ctid, mdate_raw, shirt, pos_g, stratum in batch:
                    eid = ref_to_eid.get((str(ss).lower(), str(sid)))
                    if not eid:
                        continue
                    if pname and len(names_by_eid[eid]) < 6:
                        names_by_eid[eid].add(str(pname))
                    if stratum:
                        stratum_counts_by_eid[eid][str(stratum)] += 1
                    if pos_g:
                        pg = normalize_position_group(str(ss), pos_g)
                        if pg not in ("UNKNOWN", "SUB"):
                            pos_by_eid[eid].add(pg)
                    md = parse_iso_date(mdate_raw)
                    ctid_s = str(ctid) if ctid else None
                    cid_s = team_to_club.get(ctid_s) if ctid_s else None
                    if md is not None and (ctid_s or cid_s):
                        apps_by_eid[eid].add((ctid_s, cid_s, md))
                        sp_key = _norm_skey(md)
                        cy_key = str(md.year)
                        if ctid_s:
                            team_seasons_by_eid[eid].add((ctid_s, sp_key))
                            team_seasons_by_eid[eid].add((ctid_s, cy_key))
                            sh_i = _to_int(shirt)
                            if sh_i is not None and sh_i > 0:
                                shirts_by_eid[eid][(ctid_s, sp_key)].add(sh_i)
                                shirts_by_eid[eid][(ctid_s, cy_key)].add(sh_i)
                        if cid_s:
                            club_seasons_by_eid[eid].add((cid_s, sp_key))
                            club_seasons_by_eid[eid].add((cid_s, cy_key))
    finally:
        con_pq.close()

    # Determine dominant stratum (preferring women > top_leagues > youth_reserves > lower_leagues tie-break)
    def _pick_stratum(counts: dict[str, int]) -> str:
        if not counts:
            return "lower_leagues"
        if counts.get("women", 0) > 0:
            return "women"
        return max(counts.items(), key=lambda kv: (kv[1], 1 if kv[0] == "top_leagues" else 0, kv[0]))[0]

    clusters: list[CanonicalPlayerClusterInput] = []
    for eid in sorted(members_by_eid):
        refs = sorted(members_by_eid[eid])
        cname_e, gender_e, age_e = meta_by_eid[eid]
        gs = genders_by_eid[eid]
        resolved_gender = next(iter(gs)) if len(gs) == 1 else (gender_e or "unknown")
        canonical_name = cname_e or (sorted(names_by_eid[eid])[0] if names_by_eid[eid] else refs[0].source_id)
        clusters.append(
            CanonicalPlayerClusterInput(
                entity_id=eid,
                anchor_ref=refs[0],
                member_refs=tuple(refs),
                names=tuple(sorted(names_by_eid[eid])),
                canonical_name=canonical_name,
                confirmed_dobs=tuple(sorted(dobs_by_eid[eid])),
                birth_years=tuple(sorted(bys_by_eid[eid])),
                nationality_codes=tuple(sorted(nats_by_eid[eid])),
                position_groups=tuple(sorted(pos_by_eid[eid])),
                heights_cm=tuple(sorted(heights_by_eid[eid])),
                gender=resolved_gender,
                age_group=age_e or "unknown",
                stratum=_pick_stratum(stratum_counts_by_eid[eid]),
                team_seasons=tuple(sorted(team_seasons_by_eid[eid])),
                club_seasons=tuple(sorted(club_seasons_by_eid[eid])),
                shirt_by_team_season={
                    k: frozenset(v) for k, v in shirts_by_eid[eid].items()
                },
                appearances=tuple(sorted(apps_by_eid[eid], key=lambda x: (x[2], x[0] or "", x[1] or ""))),
                dob_source_fields=tuple(sorted(dob_fields_by_eid[eid])),
            )
        )
    return clusters


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--p1-db", type=Path, required=True)
    ap.add_argument("--p2-db", type=Path, required=True)
    ap.add_argument("--p2-slice-dir", type=Path, required=True)
    ap.add_argument("--out-dir", type=Path, required=True)
    ap.add_argument("--run-id", default="p3_live_slice")
    ap.add_argument("--fpl-csv", type=Path, default=None)
    args = ap.parse_args()
    meta = extract_p3_silver_slice(
        p1_db_path=args.p1_db,
        p2_db_path=args.p2_db,
        p2_slice_dir=args.p2_slice_dir,
        out_dir=args.out_dir,
        run_id=args.run_id,
        fpl_csv_path=args.fpl_csv,
    )
    print(json.dumps(meta, indent=2))


if __name__ == "__main__":
    main()
