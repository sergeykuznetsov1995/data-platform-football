"""End-to-end offline tests for Stage 3 live Silver extraction & incremental resolver (#2888)."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest

from identity.daily_extract import DailySliceConfig, extract_p1_backbone_live
from identity.daily_runner import main as runner_main
from identity.ids import EntityType, SourceRefKey
from identity.lifecycle import apply_manual_override
from identity.snapshot import InputCompletenessError, SilverRebuildInProgressError
from identity.store import IdentityStore
from identity.trino_client import TrinoQueryClient

pytestmark = pytest.mark.unit


@dataclass
class _World:
    """Realistic mini multi-source Silver warehouse covering all 7 cores."""

    active_slot: str = "b"
    revision: str = "2"
    runtime_queries: list[tuple[str, str]] = field(default_factory=list)
    snapshot_ids: dict[str, str] = field(
        default_factory=lambda: {
            "sofascore_matches": "1001",
            "whoscored_matches": "2001",
            "espn_matches": "3001",
            "fbref_matches": "4001",
            "clubelo_club": "5001",
            "transfermarkt_clubs": "6001",
        }
    )
    # Minimal 20-match FotMob pool so dropping 1 match is exactly 5% (<= threshold),
    # while dropping 5 matches is 25% (> threshold).
    fotmob_match_ids: list[str] = field(default_factory=lambda: [str(9000 + i) for i in range(20)])
    extra_match_day2: bool = False
    extra_player_day2: bool = False


def _match_in_list(sql: str) -> set[str] | None:
    m = re.search(r"IN \(([^)]+)\)", sql)
    if not m:
        return None
    raw = m.group(1)
    return {tok.strip().strip("'") for tok in raw.split(",") if tok.strip()}


def _make_fake_trino_conn(world: _World):
    class _Cursor:
        def __init__(self) -> None:
            self._rows: list[tuple[Any, ...]] = []
            self._pos = 0

        def execute(self, sql: str) -> None:
            self._rows = list(_route(sql))
            self._pos = 0

        def fetchmany(self, size: int) -> list[tuple[Any, ...]]:
            chunk = self._rows[self._pos : self._pos + size]
            self._pos += len(chunk)
            return chunk

        def fetchall(self) -> list[tuple[Any, ...]]:
            chunk = self._rows[self._pos :]
            self._pos = len(self._rows)
            return chunk

        def fetchone(self):
            if self._pos >= len(self._rows):
                return None
            r = self._rows[self._pos]
            self._pos += 1
            return r

        def close(self) -> None:
            pass

    class _Conn:
        def cursor(self) -> _Cursor:
            return _Cursor()

        def close(self) -> None:
            pass

    def _route(sql: str) -> list[tuple[Any, ...]]:
        s = " ".join(sql.split())

        if "system.runtime.queries" in s:
            return list(world.runtime_queries)
        if "iceberg.ops.fotmob_reader_state" in s:
            return [(world.active_slot, world.revision, "2026-12-27 01:20:41.000000")]
        if "$snapshots" in s:
            for tbl, snap in world.snapshot_ids.items():
                if f'"{tbl}$snapshots"' in s:
                    return [(snap,)]
            return []

        # --- Completeness manifest single-column probes ---
        if s == "SELECT CAST(match_id AS VARCHAR) FROM iceberg.silver.fotmob_matches":
            return [(mid,) for mid in world.fotmob_match_ids]
        if s == "SELECT CAST(competition_id AS VARCHAR) FROM iceberg.silver.fotmob_competitions":
            return [("47",)]
        if s == "SELECT CAST(player_id AS VARCHAR) FROM iceberg.silver.fotmob_players":
            rows = [("5001",), ("5002",)]
            if world.extra_player_day2:
                rows.append(("5003",))
            return rows
        if s.startswith("SELECT CAST(match_id AS VARCHAR) FROM iceberg.silver.sofascore_matches"):
            ids = ["10001", "10003", "10004"]
            if world.extra_match_day2:
                ids.append("10002")
            return [(i,) for i in ids]
        if s == "SELECT CAST(game_id AS VARCHAR) FROM iceberg.silver.whoscored_matches":
            ids = ["70001", "70003", "70004"]
            if world.extra_match_day2:
                ids.append("70002")
            return [(i,) for i in ids]
        if s.startswith("SELECT CAST(event_id AS VARCHAR) FROM iceberg.silver.espn_matches"):
            return [("80001",), ("80003",), ("80004",)]
        if s.startswith("SELECT CAST(match_id AS VARCHAR) FROM iceberg.silver.fbref_matches"):
            return [("fb001",), ("fb003",), ("fb004",)]
        if s == "SELECT CAST(club_key AS VARCHAR) FROM iceberg.silver.clubelo_club":
            return [("arsenal",), ("chelsea",)]
        if s == "SELECT CAST(club_id AS VARCHAR) FROM iceberg.silver.transfermarkt_clubs":
            return [("11",), ("631",)]

        # --- P1 Backbone (3 fixtures on Day 1 so teams hit >=3 match signatures) ---
        if "FROM iceberg.silver.sofascore_matches" in s and "referee_id" not in s:
            rows = [
                ("10001", "17", "2526", "25/26", "Premier League 25/26", "Premier League", "GB",
                 "2026-12-01", "2026-12-01T15:00:00Z", "42", "Arsenal", "M", "38", "Chelsea",
                 2, 1, 2, 1, None, None, None, None, "finished", "Ended", "Emirates Stadium"),
                ("10003", "17", "2526", "25/26", "Premier League 25/26", "Premier League", "GB",
                 "2026-12-10", "2026-12-10T20:00:00Z", "38", "Chelsea", "M", "42", "Arsenal",
                 0, 2, 0, 2, None, None, None, None, "finished", "Ended", "Stamford Bridge"),
                ("10004", "17", "2526", "25/26", "Premier League 25/26", "Premier League", "GB",
                 "2026-12-20", "2026-12-20T15:00:00Z", "42", "Arsenal", "M", "38", "Chelsea",
                 3, 0, 3, 0, None, None, None, None, "finished", "Ended", "Emirates Stadium"),
            ]
            if world.extra_match_day2:
                rows.append(
                    ("10002", "17", "2526", "25/26", "Premier League 25/26", "Premier League", "GB",
                     "2026-12-27", "2026-12-27T17:30:00Z", "38", "Chelsea", "M", "42", "Arsenal",
                     1, 1, 1, 1, None, None, None, None, "finished", "Ended", "Stamford Bridge")
                )
            return rows
        if "FROM iceberg.silver.sofascore_match_teams" in s and "parent_team_id" in s:
            return []
        if "FROM iceberg.silver.fotmob_competitions" in s:
            return [("47", "Premier League", "ENG", "male", "league", "senior")]
        if "FROM iceberg.silver.fotmob_competition_seasons" in s:
            return [("47", "2025/2026", "2025/2026", None)]
        if "FROM iceberg.silver.fotmob_matches" in s and "home_team_id" in s:
            rows = [
                ("9000", "47", "2025/2026", "2025/2026", "2026-12-01T15:00:00Z", "ENG", "male",
                 "9825", "Arsenal", "8455", "Chelsea", 2, 1, None, None, False, "FT", "Emirates Stadium"),
                ("9003", "47", "2025/2026", "2025/2026", "2026-12-10T20:00:00Z", "ENG", "male",
                 "8455", "Chelsea", "9825", "Arsenal", 0, 2, None, None, False, "FT", "Stamford Bridge"),
                ("9004", "47", "2025/2026", "2025/2026", "2026-12-20T15:00:00Z", "ENG", "male",
                 "9825", "Arsenal", "8455", "Chelsea", 3, 0, None, None, False, "FT", "Emirates Stadium"),
            ]
            if world.extra_match_day2:
                rows.append(
                    ("9001", "47", "2025/2026", "2025/2026", "2026-12-27T17:30:00Z", "ENG", "male",
                     "8455", "Chelsea", "9825", "Arsenal", 1, 1, None, None, False, "FT", "Stamford Bridge")
                )
            return rows
        if "FROM iceberg.silver.whoscored_competitions" in s:
            return [("ENG-Premier League", "ENG", "Premier League")]
        if "FROM iceberg.silver.whoscored_schedule" in s:
            rows = [
                ("70001", "2026-12-01", "2026-12-01T15:00:00Z"),
                ("70003", "2026-12-10", "2026-12-10T20:00:00Z"),
                ("70004", "2026-12-20", "2026-12-20T15:00:00Z"),
            ]
            if world.extra_match_day2:
                rows.append(("70002", "2026-12-27", "2026-12-27T17:30:00Z"))
            return rows
        if "FROM iceberg.silver.whoscored_matches" in s and "home_team_id" in s:
            rows = [
                ("70001", "ENG-Premier League", "2025/2026", "ws2526",
                 "13", "Arsenal", "15", "Chelsea", 2, 1, "FT", "6", "Emirates Stadium"),
                ("70003", "ENG-Premier League", "2025/2026", "ws2526",
                 "15", "Chelsea", "13", "Arsenal", 0, 2, "FT", "6", "Stamford Bridge"),
                ("70004", "ENG-Premier League", "2025/2026", "ws2526",
                 "13", "Arsenal", "15", "Chelsea", 3, 0, "FT", "6", "Emirates Stadium"),
            ]
            if world.extra_match_day2:
                rows.append(
                    ("70002", "ENG-Premier League", "2025/2026", "ws2526",
                     "15", "Chelsea", "13", "Arsenal", 1, 1, "FT", "6", "Stamford Bridge")
                )
            return rows
        if "FROM iceberg.silver.espn_matches" in s and "home_team_id" in s:
            return [
                ("80001", "eng.1", 2025, "2025-26", "2026-12-01", "2026-12-01T15:00:00Z",
                 "359", "Arsenal", "363", "Chelsea", "STATUS_FULL_TIME", 2, 1, None, None, False, None, "Emirates Stadium"),
                ("80003", "eng.1", 2025, "2025-26", "2026-12-10", "2026-12-10T20:00:00Z",
                 "363", "Chelsea", "359", "Arsenal", "STATUS_FULL_TIME", 0, 2, None, None, False, None, "Stamford Bridge"),
                ("80004", "eng.1", 2025, "2025-26", "2026-12-20", "2026-12-20T15:00:00Z",
                 "359", "Arsenal", "363", "Chelsea", "STATUS_FULL_TIME", 3, 0, None, None, False, None, "Emirates Stadium"),
            ]
        if "FROM iceberg.silver.fbref_competition_seasons" in s:
            return [("9", "Premier League", "Premier League", False)]
        if "FROM iceberg.silver.fbref_matches" in s and "home_goals" in s:
            return [
                ("fb001", "9", "fb2526", "Premier League", "2526", "2026-12-01",
                 "18bb7c10", "Arsenal", "cff3d9bb", "Chelsea", 2, 1, "2-1", True, False, "Emirates Stadium"),
                ("fb003", "9", "fb2526", "Premier League", "2526", "2026-12-10",
                 "cff3d9bb", "Chelsea", "18bb7c10", "Arsenal", 0, 2, "0-2", True, False, "Stamford Bridge"),
                ("fb004", "9", "fb2526", "Premier League", "2526", "2026-12-20",
                 "18bb7c10", "Arsenal", "cff3d9bb", "Chelsea", 3, 0, "3-0", True, False, "Emirates Stadium"),
            ]
        if "FROM iceberg.silver.transfermarkt_competitions" in s:
            return [("GB1", "Premier League", "England", "league", "male", "club", "senior", "ENG-Premier League")]
        if "FROM iceberg.silver.transfermarkt_competition_editions" in s and "edition_label" not in s:
            return [("GB1", "2025", "2025-26", "split_year", "2025-08-01", "2026-05-31")]
        if "SELECT DISTINCT competition_id, edition_id, club_id, club_name FROM iceberg.silver.transfermarkt_squad_memberships" in s:
            return [("GB1", "2025", "11", "Arsenal FC"), ("GB1", "2025", "631", "Chelsea FC")]
        if "SELECT club_id, name, country_id, is_national_team FROM iceberg.silver.transfermarkt_clubs" in s:
            return [("11", "Arsenal FC", "ENG", False), ("631", "Chelsea FC", "ENG", False)]

        # --- P2 Players ---
        if "FROM iceberg.silver.sofascore_match_lineups" in s:
            rows = [
                ("10001", "42", "home", "90101", "Bukayo Saka", "F", 7, 7, True, False, False, "started"),
            ]
            if world.extra_match_day2:
                rows.append(("10002", "42", "away", "90101", "Bukayo Saka", "F", 7, 7, True, False, False, "started"))
                if world.extra_player_day2:
                    rows.append(("10002", "38", "home", "90102", "Cole Palmer", "M", 20, 20, True, False, False, "started"))
            return rows
        if "FROM iceberg.silver.sofascore_match_player_stats" in s:
            return [("10001", "90101", 90, 1, 0, 0)]
        if "FROM iceberg.silver.sofascore_match_incidents" in s:
            return []
        if "FROM iceberg.silver.sofascore_player_profiles" in s and "manager_id" not in s and "height_cm" not in s:
            rows = [("90101", "Bukayo Saka", "2001-09-05", "M", "ENG", "GB")]
            if world.extra_player_day2:
                rows.append(("90102", "Cole Palmer", "2002-05-06", "M", "ENG", "GB"))
            return rows
        if "FROM iceberg.silver.fotmob_match_lineups" in s:
            rows = [
                ("9000", "9825", "home", "5001", None, "223340", "Bukayo Saka", 7, "87", 87, "starter", 25, "ENG", None, None),
            ]
            if world.extra_match_day2:
                rows.append(("9001", "9825", "away", "5001", None, "223340", "Bukayo Saka", 7, "87", 87, "starter", 25, "ENG", None, None))
                if world.extra_player_day2:
                    rows.append(("9001", "8455", "home", "5003", None, "244851", "Cole Palmer", 20, "75", 75, "starter", 24, "ENG", None, None))
            return rows
        if "FROM iceberg.silver.fotmob_match_events" in s:
            return []
        if "FROM iceberg.silver.fotmob_players" in s and "height_cm" not in s:
            rows = [("5001", "Bukayo Saka", "2001-09-05", "male", "ENG")]
            if world.extra_player_day2:
                rows.append(("5003", "Cole Palmer", "2002-05-06", "male", "ENG"))
            return rows
        if "FROM iceberg.silver.whoscored_match_lineups" in s:
            return []
        if "FROM iceberg.silver.espn_match_lineups" in s:
            return []
        if "FROM iceberg.silver.fbref_match_lineups" in s:
            return []

        # --- P3 ClubElo & TM ---
        if "FROM iceberg.silver.clubelo_club_match" in s:
            return []
        if "FROM iceberg.silver.clubelo_club" in s and "slug" in s:
            return [
                ("arsenal", "Arsenal", "Arsenal", "Arsenal", "ENG", 1, "top", "tier1", False, True, "2020-01-01", "2026-12-27", 2000),
                ("chelsea", "Chelsea", "Chelsea", "Chelsea", "ENG", 1, "top", "tier1", False, True, "2020-01-01", "2026-12-27", 2000),
            ]
        if "FROM iceberg.silver.clubelo_result" in s:
            return []
        if "FROM iceberg.silver.transfermarkt_competition_editions" in s and "edition_label" in s:
            return [("GB1", "2025", "25/26", "2025-26", "split_year", "2025-08-01", "2026-05-31", "2026-05-31")]
        if "FROM iceberg.silver.transfermarkt_players" in s:
            return [
                (433177, "bukayo-saka", "Bukayo Saka", "Right Winger", "2001-09-05", 25, 178, "England", "GB1", "2025", "2025-26", 11, "Arsenal FC"),
            ]
        if "FROM iceberg.silver.transfermarkt_squad_memberships" in s and "shirt_number" in s:
            return [
                ("GB1", "2025", 11, 433177, "2025-26", "Arsenal FC", "Bukayo Saka", 7, "2019-07-01", None, False, None, None, None, None),
            ]
        if "FROM iceberg.silver.transfermarkt_transfer_events" in s:
            return []
        if "height_cm FROM iceberg.silver." in s:
            return [("90101", 178)] if "sofascore" in s else []

        # --- P4a Staff & Venues ---
        if "FROM iceberg.silver.sofascore_matches" in s and "referee_id" in s:
            return [
                ("10001", "555", "Michael Oliver", "GB", "777", "Mikel Arteta", "888", "Enzo Maresca",
                 "999", "Emirates Stadium", "Emirates Stadium", "London", "GB", 51.5549, -0.1084, 60704),
            ]
        if "FROM iceberg.silver.sofascore_match_teams" in s and "home_venue_id" in s:
            return []
        if "FROM iceberg.silver.sofascore_match_venues" in s:
            return []
        if "FROM iceberg.silver.sofascore_referee_profiles" in s:
            return [("555", "555", "Michael Oliver", "GB", "1985-02-20")]
        if "FROM iceberg.silver.fotmob_matches" in s and "referee_id" in s:
            return [
                ("9000", "444", "Michael Oliver", "ENG", "Emirates Stadium", "London", "ENG", 60704, 51.5549, -0.1084, "grass"),
            ]
        if "FROM iceberg.silver.fotmob_match_teams" in s:
            return [("9000", "home", "9825", "666", "Mikel Arteta", "ESP")]
        if "FROM iceberg.silver.whoscored_matches" in s and "referee_id" in s:
            return [("70001", "111", "Michael Oliver", "Mikel Arteta", "Enzo Maresca", "Emirates Stadium")]
        if "FROM iceberg.silver.espn_matches" in s and "referee_name" in s:
            return [("80001", "Michael Oliver", "v100", "Emirates Stadium")]
        if "FROM iceberg.silver.fbref_matches" in s and "referee" in s:
            return [("fb001", "Michael Oliver", "Emirates Stadium")]
        if "FROM iceberg.silver.fbref_match_teams" in s:
            return []
        if "manager_id IS NOT NULL" in s:
            return []
        if "FROM iceberg.silver.transfermarkt_coach_stints" in s:
            return []
        if "FROM iceberg.silver.transfermarkt_referee_aggregates" in s:
            return []

        return []

    return _Conn()


def _base_cli_args(tmp_path: Path, run_id: str, version: str, *extra: str) -> list[str]:
    return [
        "run",
        "--run-id", run_id,
        "--identity-version", version,
        "--state-db", str(tmp_path / "state" / "identity.duckdb"),
        "--spill-dir", str(tmp_path / "spill"),
        "--human-backup-dir", str(tmp_path / "human_backup"),
        "--monitoring-out", str(tmp_path / "monitoring" / "latest.json"),
        "--slices-dir", str(tmp_path / "slices"),
        "--local-warehouse", str(tmp_path / "local_wh"),
        "--disable-splink-tail",
        *extra,
    ]


def test_live_incremental_lifecycle_replay_stale_guards_and_override(tmp_path: Path, capsys):
    world = _World()

    with patch("identity.daily_runner.open_identity_trino_connection", side_effect=lambda **kw: _make_fake_trino_conn(world)):
        # 1. Day 1 live run: builds 9-table manifest & resolves P1 -> P2 -> P3 -> P4a
        assert runner_main(_base_cli_args(tmp_path, "day1", "v1", "--live-extract")) == 0
        r1 = json.loads(capsys.readouterr().out)
        assert r1["publish_summary"]["manifest_published"] is True
        assert r1["circuit_breaker"]["ok"] is True
        assert r1["view_invariants"]["all_ok"] is True
        assert r1["resolver"]["mode"] == "live_trino"
        assert r1["resolver"]["skipped_unchanged"] is False
        assert r1["resolver"]["stages"]["p1"]["match_clusters"] >= 1
        assert r1["resolver"]["stages"]["p4a"]["invariants_ok"] is True

        state_db = tmp_path / "state" / "identity.duckdb"
        with IdentityStore(state_db) as st:
            day1_match_eid = st.con.execute(
                "SELECT entity_id FROM source_ref_current WHERE source_system='fotmob' AND source_id='9000'"
            ).fetchone()[0]
            day1_player_eid = st.con.execute(
                "SELECT entity_id FROM source_ref_current WHERE source_system='sofascore' AND source_id='90101'"
            ).fetchone()[0]

        # 2. Same-day replay (unchanged Silver) -> fast-path skip, 0 diff, 0 new Iceberg snapshots
        assert runner_main(_base_cli_args(tmp_path, "day1_replay", "v1b", "--live-extract")) == 0
        r2 = json.loads(capsys.readouterr().out)
        assert r2["zero_diff"] is True
        assert r2["publish_summary"]["snapshots_created"] == 0
        assert r2["publish_summary"]["total_rows_written"] == 0
        assert r2["publish_summary"]["manifest_published"] is False
        assert r2["resolver"]["skipped_unchanged"] is True

        # 3. Forced re-resolve on unchanged Silver -> executes stages again, still 0 diff & 0 snapshots
        assert runner_main(_base_cli_args(tmp_path, "day1_force", "v1c", "--live-extract", "--force-resolve")) == 0
        r3 = json.loads(capsys.readouterr().out)
        assert r3["resolver"]["skipped_unchanged"] is False
        assert r3["zero_diff"] is True
        assert r3["publish_summary"]["snapshots_created"] == 0

        # Record a human manual override after pure replay checks, verifying survival across Day 2
        with IdentityStore(state_db) as st:
            ov = apply_manual_override(
                st,
                action="link",
                entity_type=EntityType.PLAYER,
                reason="verified_manual_link",
                reviewer="owner",
                key=SourceRefKey("sofascore", "player_id", "global", "90101"),
                target_entity_id=day1_player_eid,
                run_id="human_fix",
            )
            assert ov.decision_id

        # 4. Day 2 incremental update: +1 match, +1 player, -1 fotmob match (5% <= threshold)
        world.snapshot_ids["sofascore_matches"] = "1002"
        world.snapshot_ids["whoscored_matches"] = "2002"
        world.fotmob_match_ids = [m for m in world.fotmob_match_ids if m != "9000"]
        world.extra_match_day2 = True
        world.extra_player_day2 = True
        assert runner_main(_base_cli_args(tmp_path, "day2", "v2", "--live-extract")) == 0
        r4 = json.loads(capsys.readouterr().out)
        assert r4["circuit_breaker"]["ok"] is True
        assert r4["view_invariants"]["all_ok"] is True
        assert r4["staled_missing_refs"] == 1

        with IdentityStore(state_db) as st:
            # Disappeared fotmob match 9000 is stale, entity is NOT deleted
            assert st.con.execute("SELECT COUNT(*) FROM entity WHERE entity_id = ?", [day1_match_eid]).fetchone()[0] == 1
            assert st.con.execute(
                "SELECT COUNT(*) FROM source_ref_current WHERE source_system='fotmob' AND source_id='9000'"
            ).fetchone()[0] == 0
            # Existing player ULID stayed identical & manual override survived
            cur_player_eid = st.con.execute(
                "SELECT entity_id FROM source_ref_current WHERE source_system='sofascore' AND source_id='90101'"
            ).fetchone()[0]
            assert cur_player_eid == day1_player_eid
            assert st.con.execute("SELECT COUNT(*) FROM manual_override").fetchone()[0] == 1
            # New Day 2 player ingested
            new_p = st.con.execute(
                "SELECT entity_id FROM source_ref_current WHERE source_system='sofascore' AND source_id='90102'"
            ).fetchone()
            assert new_p is not None

        # 5. Completeness guard: shrink fotmob_matches by 25% (>5%) -> abort without mutation
        world.fotmob_match_ids = world.fotmob_match_ids[:14]
        with pytest.raises(InputCompletenessError):
            runner_main(_base_cli_args(tmp_path, "day3_shrink", "v3", "--live-extract"))

        # 6. Active Silver rebuild guard: running src_fotmob write -> abort before extraction
        world.runtime_queries = [
            ("src_fotmob", "CREATE OR REPLACE TABLE iceberg.silver.fotmob_matches AS SELECT 1")
        ]
        with pytest.raises(SilverRebuildInProgressError, match="fotmob"):
            runner_main(_base_cli_args(tmp_path, "day3_busy", "v3", "--live-extract"))


def test_offline_slice_dir_parquet_resolution_without_trino(tmp_path: Path, capsys):
    world = _World()
    slice_dir = tmp_path / "offline_slice"
    with TrinoQueryClient(_make_fake_trino_conn(world)) as client:
        extract_p1_backbone_live(client, slice_dir / "p1", DailySliceConfig())

    manifest = {
        "identity_version": "off-v1",
        "run_id": "off_r1",
        "policy_version": "2026-12-26.1",
        "algorithm_version": "identity-p4b-0.1.0",
        "created_at": "2026-12-28T05:00:00+00:00",
        "tables": {
            "sofascore_matches_2526_2627": {
                "table_name": "sofascore_matches_2526_2627",
                "snapshot_id": "1001",
                "row_count": 1,
                "key_hash": "abc123",
                "parquet_path": None,
            }
        },
    }
    (slice_dir / "input_manifest.json").write_text(json.dumps(manifest), encoding="utf-8")

    # Never calls open_identity_trino_connection
    with patch("identity.daily_runner.open_identity_trino_connection", side_effect=AssertionError("must not connect")):
        assert runner_main(_base_cli_args(tmp_path, "off_r1", "off-v1", "--slice-dir", str(slice_dir), "--dry-run")) == 0
    res = json.loads(capsys.readouterr().out)
    assert res["resolver"]["mode"] == "offline_parquet"
    assert res["resolver"]["stages"]["p1"]["match_clusters"] >= 1
    assert res["view_invariants"]["all_ok"] is True
