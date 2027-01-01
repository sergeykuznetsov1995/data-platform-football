"""Incremental multi-stage resolver orchestrating P1 -> P2 -> P3 -> P4a (P4b Stage 3, #2888).

Supports both:
  - Live mode (``client`` provided): extracts fresh Silver slices over Trino HTTPS 8443
    into ``<slice_dir>/{p1,p2,p3,p4a}/`` and resolves strictly new/touched matches & players.
  - Offline Parquet mode (``client is None``): resolves pre-extracted Parquet files from
    ``<slice_dir>`` (either nested ``p1/p2/p3/p4a`` subdirectories or flat directory).
"""

from __future__ import annotations

import gc
import os
import shutil
import time
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Callable

import duckdb

from identity.asymmetric_extract import (
    build_canon_player_clusters_from_slice,
    load_clubelo_slice,
    load_tm_slice,
)
from identity.backbone import run_backbone_resolution
from identity.backbone_extract import load_backbone_slice
from identity.backbone_models import load_reep_bridge_index, parse_iso_date
from identity.clubelo import run_clubelo_resolution
from identity.daily_extract import (
    DailySliceConfig,
    extract_p1_backbone_live,
    extract_p2_players_live,
    extract_p3_asymmetric_live,
    extract_p4a_staff_venues_live,
)
from identity.lifecycle import (
    dismiss_superseded_open_reviews,
    has_active_female_scope,
    retire_female_scope,
)
from identity.managers import run_manager_resolution
from identity.p4a_extract import load_p4a_slice, load_player_candidates_for_role_link
from identity.pipeline import (
    _input_manifest_differs,
    _latest_store_algorithm_version,
    _read_latest_store_input_manifest,
)
from identity.player_extract import iter_player_slice_by_season, load_player_profiles
from identity.player_models import load_reep_player_bridge_index
from identity.players import run_player_resolution
from identity.referees import run_referee_resolution
from identity.snapshot import InputSliceManifest
from identity.staff_models import load_reep_staff_bridge, verify_p4a_invariants
from identity.store import IdentityStore
from identity.tm_players import run_tm_player_resolution
from identity.trino_client import TrinoQueryClient
from identity.venues import run_venue_resolution

_SLICE_MARKER_FILES: tuple[str, ...] = (
    "competitions.parquet",
    "matches.parquet",
    "lineups.parquet",
    "clubelo_clubs.parquet",
    "tm_players.parquet",
    "match_referees.parquet",
    "match_managers.parquet",
    "match_venues.parquet",
)


@dataclass
class IncrementalResolveSummary:
    mode: str
    skipped_unchanged: bool = False
    full_window_run: bool = False
    touched_matches: int | None = None
    touched_teams: int | None = None
    extracted_counts: dict[str, dict[str, int]] = field(default_factory=dict)
    stages: dict[str, dict[str, Any]] = field(default_factory=dict)
    wall_seconds: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "mode": self.mode,
            "skipped_unchanged": self.skipped_unchanged,
            "full_window_run": self.full_window_run,
            "touched_matches": self.touched_matches,
            "touched_teams": self.touched_teams,
            "extracted_counts": self.extracted_counts,
            "stages": self.stages,
            "wall_seconds": round(self.wall_seconds, 3),
        }


def slice_dir_has_parquet_data(slice_dir: Path) -> bool:
    """Return True if ``slice_dir`` contains stage Parquet files (flat or nested)."""
    if not slice_dir.is_dir():
        return False
    for name in _SLICE_MARKER_FILES:
        if (slice_dir / name).is_file():
            return True
    for sub in ("p1", "p2", "p3", "p4a"):
        sub_dir = slice_dir / sub
        if sub_dir.is_dir():
            for name in _SLICE_MARKER_FILES:
                if (sub_dir / name).is_file():
                    return True
    return False


def _resolve_stage_dir(slice_dir: Path, stage_sub: str, marker_files: tuple[str, ...]) -> Path:
    nested = slice_dir / stage_sub
    if nested.is_dir() and any((nested / m).is_file() for m in marker_files):
        return nested
    return slice_dir


def _parquet_row_count(path: Path) -> int:
    if not path.is_file():
        return 0
    con = duckdb.connect(":memory:")
    try:
        row = con.execute("SELECT COUNT(*) FROM read_parquet(?)", [str(path)]).fetchone()
        return int(row[0]) if row else 0
    finally:
        con.close()


def _merge_p2_cache_parquet(
    *,
    prev_cache_dir: Path | None,
    curr_p2_dir: Path,
    merged_dir: Path,
    exclude_female_scope: bool = True,
    spill_dir: Path | None = None,
) -> Path:
    """Merge rolling P2 profile & lineup attributes without mutating ``prev_cache_dir``.

    Ensures incremental TM matching and P4a player-manager role links retain full DOB,
    team-season, shirt, and appearance history for canonical players whose last match
    predates ``incremental_lookback_days``.
    """
    merged_dir.mkdir(parents=True, exist_ok=True)
    prof_filter = (
        "AND LOWER(COALESCE(CAST(gender AS VARCHAR), '')) NOT IN ('female', 'f', 'w', 'women', 'woman')"
        if exclude_female_scope
        else ""
    )
    lin_filter = (
        "AND LOWER(COALESCE(CAST(gender AS VARCHAR), '')) NOT IN ('female', 'f', 'w', 'women', 'woman') "
        "AND LOWER(COALESCE(CAST(stratum AS VARCHAR), '')) <> 'women'"
        if exclude_female_scope
        else ""
    )
    tmp_spill_base = spill_dir if spill_dir is not None else merged_dir
    tmp_spill_dir = tmp_spill_base / f".p2_merge_spill_{os.getpid()}"
    tmp_spill_dir.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(":memory:")
    try:
        con.execute("SET memory_limit = '1GB'")
        con.execute("SET threads = 2")
        con.execute("SET preserve_insertion_order = false")
        safe_spill = str(tmp_spill_dir).replace("'", "''")
        con.execute(f"SET temp_directory = '{safe_spill}'")
        # 1. player_profiles.parquet deduped by (source_system, source_player_id), preferring latest row.
        prof_sources: list[str] = []
        if prev_cache_dir is not None and (prev_cache_dir / "player_profiles.parquet").is_file():
            prof_sources.append(str(prev_cache_dir / "player_profiles.parquet"))
        if (curr_p2_dir / "player_profiles.parquet").is_file():
            prof_sources.append(str(curr_p2_dir / "player_profiles.parquet"))

        if prof_sources:
            out_prof = merged_dir / "player_profiles.parquet"
            safe_out = str(out_prof).replace("'", "''")
            union_sql = " UNION ALL BY NAME ".join(
                f"SELECT *, {idx} AS _dpf_ord FROM read_parquet('{p.replace(chr(39), chr(39) * 2)}')"
                for idx, p in enumerate(prof_sources)
            )
            con.execute(
                f"""
                COPY (
                    SELECT * EXCLUDE (_dpf_ord, _dpf_rn)
                    FROM (
                        SELECT *,
                               ROW_NUMBER() OVER (
                                   PARTITION BY CAST(source_system AS VARCHAR),
                                                CAST(source_player_id AS VARCHAR)
                                   ORDER BY _dpf_ord DESC
                               ) AS _dpf_rn
                        FROM ({union_sql})
                    )
                    WHERE _dpf_rn = 1
                      {prof_filter}
                    ORDER BY source_system, source_player_id
                ) TO '{safe_out}' (FORMAT PARQUET)
                """
            )

        # 2. lineups.parquet deduped by (source_system, source_match_id, player_key), preferring latest row.
        lin_sources: list[str] = []
        if prev_cache_dir is not None and (prev_cache_dir / "lineups.parquet").is_file():
            lin_sources.append(str(prev_cache_dir / "lineups.parquet"))
        if (curr_p2_dir / "lineups.parquet").is_file():
            lin_sources.append(str(curr_p2_dir / "lineups.parquet"))

        if lin_sources:
            out_lin = merged_dir / "lineups.parquet"
            safe_out = str(out_lin).replace("'", "''")
            union_sql = " UNION ALL BY NAME ".join(
                f"SELECT *, {idx} AS _dpf_ord FROM read_parquet('{p.replace(chr(39), chr(39) * 2)}')"
                for idx, p in enumerate(lin_sources)
            )
            con.execute(
                f"""
                COPY (
                    SELECT * EXCLUDE (_dpf_ord, _dpf_rn)
                    FROM (
                        SELECT *,
                               ROW_NUMBER() OVER (
                                   PARTITION BY CAST(source_system AS VARCHAR),
                                                CAST(source_match_id AS VARCHAR),
                                                COALESCE(CAST(source_player_id AS VARCHAR), ''),
                                                COALESCE(CAST(local_player_key AS VARCHAR), ''),
                                                COALESCE(CAST(player_name AS VARCHAR), '')
                                   ORDER BY _dpf_ord DESC
                               ) AS _dpf_rn
                        FROM ({union_sql})
                    )
                    WHERE _dpf_rn = 1
                      {lin_filter}
                    ORDER BY season_key, source_system, source_match_id
                ) TO '{safe_out}' (FORMAT PARQUET)
                """
            )
    finally:
        con.close()
        shutil.rmtree(tmp_spill_dir, ignore_errors=True)
    return merged_dir


def commit_p2_cache_dir(merged_dir: Path, cache_dir: Path) -> None:
    """Atomically promote staged ``merged_dir`` Parquet files into durable ``cache_dir``."""
    cache_dir.mkdir(parents=True, exist_ok=True)
    for fname in ("player_profiles.parquet", "lineups.parquet"):
        src = merged_dir / fname
        if not src.is_file():
            continue
        dst = cache_dir / fname
        tmp = cache_dir / f".{fname}.tmp.{os.getpid()}"
        shutil.copy2(src, tmp)
        os.replace(tmp, dst)


def _compute_touched_scope(
    store: IdentityStore,
    p1_run_id: str,
    *,
    had_existing_players: bool,
    config: DailySliceConfig,
) -> tuple[set[str] | None, set[str] | None]:
    """Compute canonical matches & teams touched by P1 or within the rolling lookback window."""
    if config.full_window or not had_existing_players:
        return None, None

    con = store.con
    touched_matches: set[str] = {
        str(r[0])
        for r in con.execute(
            """
            SELECT DISTINCT entity_id
            FROM source_ref_assertion
            WHERE run_id = ? AND entity_type = 'match' AND status = 'active'
            """,
            [p1_run_id],
        ).fetchall()
    }

    max_row = con.execute(
        """
        SELECT MAX(cm.match_date_utc)
        FROM canonical_match cm
        JOIN entity e ON e.entity_id = cm.match_entity_id
        WHERE e.status IN ('active', 'provisional')
        """
    ).fetchone()
    max_dt: date | None = parse_iso_date(max_row[0]) if max_row and max_row[0] else None
    if max_dt is not None and config.incremental_lookback_days > 0:
        cutoff = max_dt - timedelta(days=int(config.incremental_lookback_days))
        for r in con.execute(
            """
            SELECT cm.match_entity_id
            FROM canonical_match cm
            JOIN entity e ON e.entity_id = cm.match_entity_id
            WHERE e.status IN ('active', 'provisional')
              AND cm.match_date_utc >= ?
            """,
            [cutoff],
        ).fetchall():
            touched_matches.add(str(r[0]))

    touched_teams: set[str] = set()
    if touched_matches:
        match_list = sorted(touched_matches)
        for i in range(0, len(match_list), 500):
            chunk = match_list[i : i + 500]
            placeholders = ", ".join("?" for _ in chunk)
            for h_tid, a_tid in con.execute(
                f"SELECT home_team_entity_id, away_team_entity_id "
                f"FROM canonical_match WHERE match_entity_id IN ({placeholders})",
                chunk,
            ).fetchall():
                if h_tid:
                    touched_teams.add(str(h_tid))
                if a_tid:
                    touched_teams.add(str(a_tid))

    return touched_matches, touched_teams


def _filter_tm_players_incremental(
    store: IdentityStore,
    tm_players: list[Any],
    squads: list[Any],
    transfers: list[Any],
    touched_team_entity_ids: set[str] | None,
) -> tuple[list[Any], list[Any], list[Any]]:
    """Select only new TM players plus provisional TM players on touched teams."""
    if touched_team_entity_ids is None:
        return tm_players, squads, transfers

    con = store.con
    existing_status: dict[int, bool] = {}
    for sid, is_prov in con.execute(
        """
        SELECT r.source_id, e.is_provisional
        FROM source_ref_current r
        JOIN entity e ON e.entity_id = r.entity_id
        WHERE r.source_system = 'transfermarkt' AND r.entity_type = 'player'
        """
    ).fetchall():
        if str(sid).isdigit():
            existing_status[int(sid)] = bool(is_prov)

    touched_tm_clubs: set[int] = set()
    if touched_team_entity_ids:
        team_list = sorted(touched_team_entity_ids)
        for i in range(0, len(team_list), 500):
            chunk = team_list[i : i + 500]
            placeholders = ", ".join("?" for _ in chunk)
            for (sid,) in con.execute(
                f"""
                SELECT DISTINCT source_id
                FROM source_ref_current
                WHERE source_system = 'transfermarkt'
                  AND entity_type IN ('team', 'club')
                  AND entity_id IN ({placeholders})
                """,
                chunk,
            ).fetchall():
                if str(sid).isdigit():
                    touched_tm_clubs.add(int(sid))

    pids_on_touched_clubs: set[int] = set()
    if touched_tm_clubs:
        for sq in squads:
            if sq.club_id in touched_tm_clubs:
                pids_on_touched_clubs.add(int(sq.player_id))
        for tr in transfers:
            if tr.from_club_id in touched_tm_clubs or tr.to_club_id in touched_tm_clubs:
                pids_on_touched_clubs.add(int(tr.player_id))

    selected_pids: set[int] = set()
    for p in tm_players:
        pid = int(p.player_id)
        if pid not in existing_status:
            selected_pids.add(pid)
        elif existing_status[pid] and pid in pids_on_touched_clubs:
            selected_pids.add(pid)

    if not selected_pids:
        return [], [], []

    sel_players = [p for p in tm_players if int(p.player_id) in selected_pids]
    sel_squads = [s for s in squads if int(s.player_id) in selected_pids]
    sel_transfers = [t for t in transfers if int(t.player_id) in selected_pids]
    return sel_players, sel_squads, sel_transfers


def build_incremental_resolve_fn(
    *,
    client: TrinoQueryClient | None,
    slice_dir: Path,
    input_manifest: InputSliceManifest,
    config: DailySliceConfig | None = None,
    spill_dir: Path | None = None,
    p2_cache_dir: Path | None = None,
    skip_if_unchanged: bool = True,
    force_resolve: bool = False,
    summary_holder: dict[str, Any] | None = None,
) -> Callable[[IdentityStore, str], IncrementalResolveSummary]:
    """Build the ``resolve_fn`` callback consumed by ``run_incremental_pipeline``."""
    cfg = config or DailySliceConfig()
    mode = "live_trino" if client is not None else "offline_parquet"

    def _resolve(store: IdentityStore, run_id: str) -> IncrementalResolveSummary:
        t0 = time.monotonic()
        summary = IncrementalResolveSummary(mode=mode)

        existing_entities = int(
            store.con.execute(
                "SELECT COUNT(*) FROM entity WHERE status IN ('active', 'provisional')"
            ).fetchone()[0]
        )
        if skip_if_unchanged and not force_resolve and existing_entities > 0:
            prev_manifest = _read_latest_store_input_manifest(store)
            prev_algo = _latest_store_algorithm_version(store)
            if (
                prev_manifest
                and not _input_manifest_differs(prev_manifest, input_manifest, prev_algorithm_version=prev_algo)
                and not (cfg.exclude_female_scope and has_active_female_scope(store))
            ):
                summary.skipped_unchanged = True
                summary.wall_seconds = time.monotonic() - t0
                if summary_holder is not None:
                    summary_holder["summary"] = summary.to_dict()
                return summary

        had_existing_players = int(
            store.con.execute(
                "SELECT COUNT(*) FROM entity WHERE entity_type = 'player' AND status IN ('active', 'provisional')"
            ).fetchone()[0]
        ) > 0
        prev_algo_for_upgrade = _latest_store_algorithm_version(store)
        algo_upgraded = (
            prev_algo_for_upgrade is not None
            and prev_algo_for_upgrade != input_manifest.algorithm_version
        )
        summary.full_window_run = bool(cfg.full_window or not had_existing_players)

        # ------------------------------------------------------------------
        # Stage 1: P1 Backbone
        # ------------------------------------------------------------------
        if client is not None:
            p1_dir = slice_dir / "p1"
            summary.extracted_counts["p1"] = extract_p1_backbone_live(client, p1_dir, cfg)
        else:
            p1_dir = _resolve_stage_dir(slice_dir, "p1", ("competitions.parquet", "matches.parquet"))

        touched_matches: set[str] | None = None
        touched_teams: set[str] | None = None
        if (p1_dir / "matches.parquet").is_file() or (p1_dir / "competitions.parquet").is_file():
            comps, seasons, teams, matches = load_backbone_slice(p1_dir, date_cutoff=cfg.date_cutoff)
            if comps or seasons or teams or matches:
                p1_run_id = f"{run_id}:p1"
                reep_p1 = (
                    load_reep_bridge_index(store.con, release_id=cfg.reep_release_id)
                    if cfg.use_reep_evidence
                    else None
                )
                p1_res = run_backbone_resolution(
                    store,
                    competitions=comps,
                    seasons=seasons,
                    teams=teams,
                    matches=matches,
                    reep_index=reep_p1,
                    use_reep_evidence=cfg.use_reep_evidence,
                    run_id=p1_run_id,
                    verify_invariants=True,
                )
                summary.stages["p1"] = {
                    "competition_clusters": p1_res.competition_clusters,
                    "season_clusters": p1_res.season_clusters,
                    "club_clusters": p1_res.club_clusters,
                    "team_clusters": p1_res.team_clusters,
                    "match_clusters": p1_res.match_clusters,
                    "review_items_created": p1_res.review_items_created,
                    "wall_seconds": p1_res.wall_seconds,
                }
                touched_matches, touched_teams = _compute_touched_scope(
                    store,
                    p1_run_id,
                    had_existing_players=had_existing_players,
                    config=cfg,
                )
                del comps, seasons, teams, matches, p1_res
                store.trim_memory()
            else:
                summary.stages["p1"] = {"skipped": True, "reason": "empty_backbone_slice"}
                touched_matches, touched_teams = (None, None) if summary.full_window_run else (set(), set())
        else:
            summary.stages["p1"] = {"skipped": True, "reason": "no_p1_parquet"}
            touched_matches, touched_teams = (None, None) if summary.full_window_run else (set(), set())

        summary.touched_matches = None if touched_matches is None else len(touched_matches)
        summary.touched_teams = None if touched_teams is None else len(touched_teams)

        # ------------------------------------------------------------------
        # Stage 2: P2 Players
        # ------------------------------------------------------------------
        if client is not None:
            p2_dir = slice_dir / "p2"
            summary.extracted_counts["p2"] = extract_p2_players_live(
                client,
                store,
                p2_dir,
                cfg,
                target_canonical_match_ids=touched_matches,
            )
        else:
            p2_dir = _resolve_stage_dir(slice_dir, "p2", ("lineups.parquet", "player_profiles.parquet"))

        # Build a non-mutating merged P2 enrichment dir so incremental TM matching & P4a role links
        # still see full DOB / team-season / shirt history for players older than lookback_days.
        # On algorithm_version upgrade runs, pass the merged history back into run_player_resolution
        # so existing players outside lookback_days are re-evaluated under the updated DOB shift rules.
        p2_profiles = load_player_profiles(p2_dir) if (p2_dir / "player_profiles.parquet").is_file() else {}
        p2_enrich_dir = p2_dir
        if client is not None and p2_cache_dir is not None:
            merged_candidate = slice_dir / "p2_merged"
            p2_enrich_dir = _merge_p2_cache_parquet(
                prev_cache_dir=p2_cache_dir,
                curr_p2_dir=p2_dir,
                merged_dir=merged_candidate,
                exclude_female_scope=cfg.exclude_female_scope,
                spill_dir=spill_dir,
            )
            if summary_holder is not None:
                summary_holder["p2_merged_dir"] = str(merged_candidate)
            if (p2_enrich_dir / "player_profiles.parquet").is_file():
                p2_profiles = load_player_profiles(p2_enrich_dir)

        store.trim_memory()
        p2_resolve_dir = p2_enrich_dir if (algo_upgraded and (p2_enrich_dir / "lineups.parquet").is_file()) else p2_dir
        lineups_path = p2_resolve_dir / "lineups.parquet"
        if _parquet_row_count(lineups_path) > 0:
            reep_p2 = (
                load_reep_player_bridge_index(
                    store.con,
                    release_id=cfg.reep_release_id,
                    allowed_refs={(k.source_system, k.source_id) for k in p2_profiles} if p2_profiles else None,
                )
                if cfg.use_reep_evidence
                else None
            )
            p2_res = run_player_resolution(
                store,
                season_batches=iter_player_slice_by_season(p2_resolve_dir),
                profiles=p2_profiles,
                reep=reep_p2,
                use_reep_evidence=cfg.use_reep_evidence,
                run_id=f"{run_id}:p2",
                verify_invariants=True,
            )
            summary.stages["p2"] = {
                "accepted_edges": p2_res.accepted_edges,
                "review_edges": p2_res.review_edges,
                "rejected_edges": p2_res.rejected_edges,
                "wall_seconds": p2_res.wall_seconds,
                "used_merged_cache": bool(p2_resolve_dir == p2_enrich_dir and algo_upgraded),
            }
            del p2_res
            store.trim_memory()
        else:
            summary.stages["p2"] = {"skipped": True, "reason": "no_lineup_rows"}

        # ------------------------------------------------------------------
        # Stage 3: P3 Asymmetric (ClubElo + Transfermarkt players)
        # ------------------------------------------------------------------
        if client is not None and (cfg.include_clubelo or cfg.include_tm_players):
            p3_dir = slice_dir / "p3"
            summary.extracted_counts["p3"] = extract_p3_asymmetric_live(
                client,
                store,
                p2_enrich_dir,
                p3_dir,
                cfg,
            )
        else:
            p3_dir = _resolve_stage_dir(slice_dir, "p3", ("clubelo_clubs.parquet", "tm_players.parquet"))

        if cfg.include_clubelo and _parquet_row_count(p3_dir / "clubelo_clubs.parquet") > 0:
            ce_clubs, ce_matches = load_clubelo_slice(p3_dir)
            if ce_clubs:
                ce_res = run_clubelo_resolution(
                    store,
                    ce_clubs,
                    ce_matches,
                    run_id=f"{run_id}:p3_clubelo",
                    verify_invariants=True,
                )
                if not ce_res.invariants.get("all_ok", False):
                    raise RuntimeError(f"P3 ClubElo invariants failed during incremental run: {ce_res.invariants}")
                summary.stages["p3_clubelo"] = {
                    "clubs_seen": ce_res.clubs_seen,
                    "clubs_linked": ce_res.clubs_linked_to_canonical,
                    "matches_linked": ce_res.matches_linked_to_canonical,
                    "wall_seconds": ce_res.wall_seconds,
                }
                del ce_clubs, ce_matches, ce_res
                store.trim_memory()
        else:
            summary.stages["p3_clubelo"] = {"skipped": True}

        if cfg.include_tm_players and _parquet_row_count(p3_dir / "tm_players.parquet") > 0:
            editions, tm_players, squads, transfers, heights = load_tm_slice(p3_dir)
            sel_players, sel_squads, sel_transfers = _filter_tm_players_incremental(
                store,
                tm_players,
                squads,
                transfers,
                None if algo_upgraded else touched_teams,
            )
            if sel_players:
                canon_clusters = build_canon_player_clusters_from_slice(store, p2_enrich_dir, heights)
                store.trim_memory()
                reep_p3 = None
                if cfg.use_reep_evidence:
                    allowed_refs = {("transfermarkt", str(p.player_id)) for p in sel_players}
                    for cl in canon_clusters:
                        for rk in cl.member_refs:
                            allowed_refs.add((rk.source_system.lower(), str(rk.source_id)))
                    reep_p3 = load_reep_player_bridge_index(
                        store.con,
                        release_id=cfg.reep_release_id,
                        allowed_refs=allowed_refs,
                    )
                tm_res = run_tm_player_resolution(
                    store,
                    sel_players,
                    sel_squads,
                    sel_transfers,
                    editions=editions,
                    canon_players=canon_clusters,
                    p2_profiles=p2_profiles,
                    p2_heights_by_ref=heights,
                    reep=reep_p3,
                    use_reep_evidence=cfg.use_reep_evidence,
                    run_id=f"{run_id}:p3_tm",
                    enable_splink_tail=cfg.enable_splink_tail,
                    spill_dir=spill_dir,
                    verify_invariants=True,
                    create_standalone_for_unmatched=True,
                )
                if not tm_res.invariants.get("all_ok", False):
                    raise RuntimeError(f"P3 Transfermarkt invariants failed during incremental run: {tm_res.invariants}")
                summary.stages["p3_tm"] = {
                    "tm_players_selected": len(sel_players),
                    "tm_players_total": len(tm_players),
                    "accepted_total": tm_res.accepted_total,
                    "review_routed": tm_res.review_routed,
                    "rejected_hard_veto": tm_res.rejected_hard_veto,
                    "wall_seconds": tm_res.wall_seconds,
                }
                del canon_clusters, tm_res
            else:
                summary.stages["p3_tm"] = {
                    "skipped": True,
                    "reason": "no_new_or_touched_tm_players",
                    "tm_players_total": len(tm_players),
                }
            del editions, tm_players, squads, transfers, heights, p2_profiles
            store.trim_memory()
        else:
            summary.stages["p3_tm"] = {"skipped": True}

        # ------------------------------------------------------------------
        # Stage 4: P4a Staff & Venues
        # ------------------------------------------------------------------
        if client is not None and cfg.include_p4a:
            p4a_dir = slice_dir / "p4a"
            summary.extracted_counts["p4a"] = extract_p4a_staff_venues_live(
                client,
                store,
                p4a_dir,
                cfg,
                target_canonical_match_ids=touched_matches,
            )
        else:
            p4a_dir = _resolve_stage_dir(
                slice_dir,
                "p4a",
                ("match_referees.parquet", "match_managers.parquet", "match_venues.parquet"),
            )

        if cfg.include_p4a and any(
            _parquet_row_count(p4a_dir / fname) > 0
            for fname in (
                "match_referees.parquet",
                "match_managers.parquet",
                "match_venues.parquet",
                "tm_coach_stints.parquet",
                "tm_referee_aggregates.parquet",
            )
        ):
            p4a_data = load_p4a_slice(p4a_dir)
            role_players = load_player_candidates_for_role_link(
                store,
                p2_slice_dir=p2_enrich_dir if p2_enrich_dir.is_dir() else None,
                p3_slice_dir=p3_dir if p3_dir.is_dir() else None,
            )
            reep_ref = (
                load_reep_staff_bridge(store.con, entity_type="referee", release_id=cfg.reep_release_id)
                if cfg.use_reep_evidence
                else None
            )
            reep_coach = (
                load_reep_staff_bridge(store.con, entity_type="coach", release_id=cfg.reep_release_id)
                if cfg.use_reep_evidence
                else None
            )
            reep_ven = (
                load_reep_staff_bridge(store.con, entity_type="venue", release_id=cfg.reep_release_id)
                if cfg.use_reep_evidence
                else None
            )
            r_res = run_referee_resolution(
                store,
                p4a_data["match_referees"],
                profiles=p4a_data["referee_profiles"],
                tm_aggregates=p4a_data["tm_referee_aggregates"],
                reep=reep_ref,
                use_reep_evidence=cfg.use_reep_evidence,
                run_id=f"{run_id}:p4a_ref",
                verify_invariants=False,
            )
            m_res = run_manager_resolution(
                store,
                p4a_data["match_managers"],
                tm_stints=p4a_data["tm_coach_stints"],
                player_candidates=role_players,
                source_role_hints=p4a_data["source_role_hints"],
                reep=reep_coach,
                use_reep_evidence=cfg.use_reep_evidence,
                run_id=f"{run_id}:p4a_mgr",
                verify_invariants=False,
            )
            v_res = run_venue_resolution(
                store,
                p4a_data["match_venues"],
                team_home_venues=p4a_data["team_home_venues"],
                reep=reep_ven,
                use_reep_evidence=cfg.use_reep_evidence,
                run_id=f"{run_id}:p4a_ven",
                verify_invariants=False,
            )
            p4a_inv = verify_p4a_invariants(store)
            if not p4a_inv.get("all_ok", False):
                raise RuntimeError(f"P4a invariants failed during incremental run: {p4a_inv}")
            summary.stages["p4a"] = {
                "referee_clusters": r_res.global_clusters,
                "manager_clusters": m_res.global_clusters,
                "venue_clusters": v_res.global_clusters,
                "player_manager_links": m_res.player_manager_links_accepted,
                "invariants_ok": True,
                "wall_seconds": round(r_res.wall_seconds + m_res.wall_seconds + v_res.wall_seconds, 3),
            }
            del p4a_data, role_players, r_res, m_res, v_res
            store.trim_memory()
        else:
            summary.stages["p4a"] = {"skipped": True}

        if cfg.exclude_female_scope:
            summary.stages["retire_female"] = retire_female_scope(
                store,
                f"{run_id}:retire_female",
                policy_version=input_manifest.policy_version,
                algorithm_version=input_manifest.algorithm_version,
            )
        else:
            summary.stages["retire_female"] = {"skipped": True}

        summary.stages["dismiss_superseded"] = dismiss_superseded_open_reviews(
            store,
            f"{run_id}:dismiss_superseded",
            policy_version=input_manifest.policy_version,
            algorithm_version=input_manifest.algorithm_version,
        )

        summary.wall_seconds = time.monotonic() - t0
        if summary_holder is not None:
            summary_holder["summary"] = summary.to_dict()
        return summary

    return _resolve
