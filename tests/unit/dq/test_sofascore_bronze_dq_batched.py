"""Equivalence and scan-count proofs for batched Bronze DQ and manifest batching (#2127)."""
from __future__ import annotations

import re
from collections import Counter

import pytest

from dags.utils import sofascore_dq as dq
from dags.utils.sofascore_dq import ActiveRegistryPartition
from scrapers.sofascore import pipeline as ss_pipeline
from tests.unit.dq import test_sofascore_dq_shared_season as shared


class _SQLiteTrinoCursor:
    def __init__(self, model: shared.Partition):
        self.model = model
        self.rows: list[tuple] = []
        self.closed = False

    def execute(self, sql: str, params=None):
        translated = self.model.sqlite_sql(sql)
        cur = self.model.sqlite.execute(translated)
        self.rows = cur.fetchall()
        cur.close()
        return self

    def fetchone(self):
        return self.rows[0] if self.rows else None

    def fetchall(self):
        return list(self.rows)

    def close(self):
        self.closed = True


class _SQLiteTrinoConnection:
    def __init__(self, model: shared.Partition):
        self.model = model
        self.cursors: list[_SQLiteTrinoCursor] = []

    def cursor(self):
        cur = _SQLiteTrinoCursor(self.model)
        self.cursors.append(cur)
        return cur


def _assert_equivalent(
    model: shared.Partition,
    partition: ActiveRegistryPartition,
    *,
    require_complete: bool = True,
    require_player_universe: bool = True,
    verify_unstarted_season: bool = False,
    verify_no_source_players: bool = False,
):
    conn_plain = _SQLiteTrinoConnection(model)
    conn_batched = _SQLiteTrinoConnection(model)
    plain = dq.run_bronze_partition_dq(
        partition,
        conn_plain,
        require_complete=require_complete,
        require_player_universe=require_player_universe,
        verify_unstarted_season=verify_unstarted_season,
        verify_no_source_players=verify_no_source_players,
        batched=False,
    )
    batched = dq.run_bronze_partition_dq(
        partition,
        conn_batched,
        require_complete=require_complete,
        require_player_universe=require_player_universe,
        verify_unstarted_season=verify_unstarted_season,
        verify_no_source_players=verify_no_source_players,
        batched=True,
    )
    assert batched == plain
    assert all(c.closed for c in conn_batched.cursors)
    assert len(conn_batched.cursors) < len(conn_plain.cursors) // 2
    return batched


def test_batched_bronze_dq_physical_scan_budget():
    batches = dq.build_batched_bronze_partition_dq_queries(
        "SS-7", "2627", 7, 96518, require_complete=True, require_player_universe=True
    )
    canonical = dq.build_bronze_partition_dq_queries(
        "SS-7", "2627", 7, 96518, require_complete=True, require_player_universe=True
    )
    assert len(canonical) == 66
    assert len(batches) <= 19

    # Count physical FROM/JOIN references to each iceberg.(bronze|ops).sofascore_* table.
    scans = Counter()
    for batch in batches:
        for tbl in re.findall(r"iceberg\.(?:bronze|ops)\.sofascore_[a-z0-9_]+", batch.sql):
            scans[tbl] += 1

    assert scans["iceberg.bronze.sofascore_schedule"] == 1
    assert scans["iceberg.ops.sofascore_capture_manifest"] == 1
    assert scans["iceberg.bronze.sofascore_rejected_rows"] == 1
    manifest_batch = next(
        b for b in batches if b.name == "batch[cross_table_schedule_children_manifest]"
    )
    assert (
        "FROM iceberg.ops.sofascore_capture_manifest "
        "WHERE source_tournament_id = '7' AND source_season_id = '96518'"
        in manifest_batch.sql
    )
    for child in (
        "iceberg.bronze.sofascore_player_ratings",
        "iceberg.bronze.sofascore_event_player_stats",
        "iceberg.bronze.sofascore_match_stats",
        "iceberg.bronze.sofascore_event_shotmap",
    ):
        assert scans[child] == 2
    for tbl, count in scans.items():
        if tbl not in (
            "iceberg.bronze.sofascore_player_ratings",
            "iceberg.bronze.sofascore_event_player_stats",
            "iceberg.bronze.sofascore_match_stats",
            "iceberg.bronze.sofascore_event_shotmap",
        ):
            assert count == 1, f"{tbl} scanned {count} times"

    # Partial refresh mode (require_complete=False) also keeps schedule=1 and manifest=1
    partial_batches = dq.build_batched_bronze_partition_dq_queries(
        "SS-7", "2627", 7, 96518, require_complete=False, require_player_universe=False
    )
    partial_scans = Counter()
    for batch in partial_batches:
        for tbl in re.findall(r"iceberg\.(?:bronze|ops)\.sofascore_[a-z0-9_]+", batch.sql):
            partial_scans[tbl] += 1
    assert partial_scans["iceberg.bronze.sofascore_schedule"] == 1
    assert partial_scans["iceberg.ops.sofascore_capture_manifest"] == 1
    assert partial_scans["iceberg.bronze.sofascore_rejected_rows"] == 0


def test_batched_equivalence_clean_shared_season_and_flags():
    model = shared._shared_partition(first_matches=4, second_matches=2)
    part = ActiveRegistryPartition(
        shared.LEAGUE, shared.SEASON, shared.TOURNAMENT, shared.FIRST, (shared.SECOND,)
    )
    report = _assert_equivalent(model, part)
    assert report["status"] == "success"
    assert report["checks"] == 66

    # Partial + no player universe + unstarted season (detects finished matches)
    _assert_equivalent(model, part, require_complete=False, require_player_universe=False)
    unstarted_rep = _assert_equivalent(
        model, part, require_complete=False, require_player_universe=False, verify_unstarted_season=True
    )
    assert unstarted_rep["status"] == "failed"
    assert any(v["name"] == "unstarted_season_has_no_finished_matches" for v in unstarted_rep["violations"])


def test_batched_equivalence_no_source_players_detects_observed_bronze_actors():
    part = ActiveRegistryPartition(
        shared.LEAGUE, shared.SEASON, shared.TOURNAMENT, shared.FIRST, (shared.SECOND,)
    )
    queries = dq.build_bronze_partition_dq_queries(
        shared.LEAGUE,
        shared.SEASON,
        shared.TOURNAMENT,
        shared.FIRST,
        require_complete=False,
        require_player_universe=False,
        verify_no_source_players=True,
        shared_source_season_ids=(shared.SECOND,),
    )
    for table, row in (
        ("iceberg_bronze_sofascore_player_ratings", {"league": shared.LEAGUE, "season": shared.SEASON, "player_id": "42"}),
        ("iceberg_bronze_sofascore_incidents", {"league": shared.LEAGUE, "season": shared.SEASON, "player_in_id": "99"}),
    ):
        model = shared.Partition()
        model.prepare(shared._bronze_queries() + queries)
        model.add(table, [row])
        rep = _assert_equivalent(
            model,
            part,
            require_complete=False,
            require_player_universe=False,
            verify_no_source_players=True,
        )
        assert rep["status"] == "failed"
        assert any(
            v["name"] == "no_source_players_has_zero_bronze_players"
            for v in rep["violations"]
        )


def test_batched_equivalence_empty_partition():
    model = shared.Partition()
    model.prepare(shared._bronze_queries())
    model._ensure(
        "iceberg_ops_sofascore_capture_manifest",
        [
            "source_tournament_id",
            "source_season_id",
            "target_type",
            "target_id",
            "endpoint",
            "freshness_key",
            "status",
            "updated_at",
            "attempts",
        ],
    )
    model._ensure("iceberg_bronze_sofascore_schedule", ["status_type"])
    model._ensure("iceberg_bronze_sofascore_player_ratings", ["player_id"])
    model._ensure(
        "iceberg_bronze_sofascore_incidents",
        ["player_id", "player_in_id", "player_out_id", "assist1_id"],
    )
    part = ActiveRegistryPartition(
        shared.LEAGUE, shared.SEASON, shared.TOURNAMENT, shared.FIRST, (shared.SECOND,)
    )
    # In Trino, COUNT_IF over 0 rows returns 0 (sqlglot's SQLite translation of
    # COUNT_IF emits bare SUM(...) which yields NULL on empty input).
    rep_with_universe = dq.run_bronze_partition_dq(
        part, _SQLiteTrinoConnection(model), require_complete=True, require_player_universe=True, batched=True
    )
    assert rep_with_universe["status"] == "failed"
    assert [v["name"] for v in rep_with_universe["violations"]] == [
        "player_profile_expected_universe_nonempty"
    ]
    rep_unstarted = _assert_equivalent(
        model, part, require_complete=False, require_player_universe=False, verify_unstarted_season=True
    )
    assert rep_unstarted["status"] == "success"
    rep_no_players = _assert_equivalent(
        model, part, require_complete=False, require_player_universe=False, verify_no_source_players=True
    )
    assert rep_no_players["status"] == "success"


def test_batched_equivalence_all_defect_classes():
    model = shared._shared_partition(first_matches=3, second_matches=1)
    part = ActiveRegistryPartition(
        shared.LEAGUE, shared.SEASON, shared.TOURNAMENT, shared.FIRST, (shared.SECOND,)
    )
    existing_matches = [
        int(r[0])
        for r in model.sqlite.execute(
            "SELECT DISTINCT game_id FROM iceberg_bronze_sofascore_schedule "
            f"WHERE season_id = {shared.FIRST} ORDER BY game_id"
        ).fetchall()
    ]
    assert len(existing_matches) == 3
    m1, m2, m3 = existing_matches

    # 1. Duplicate natural key + skeleton + season mismatch + cross-season game_id conflict in schedule
    dup_sched = shared._schedule_row(m1, shared.FIRST)
    model.add("iceberg_bronze_sofascore_schedule", [dup_sched])
    model.add(
        "iceberg_bronze_sofascore_schedule",
        [
            shared._schedule_row(9991, shared.FIRST, home_team_name="", home_team=""),
            shared._schedule_row(9992, 777777),
            dict(shared._schedule_row(m1, shared.FIRST), season="2025"),
        ],
    )

    # 2. League table compatibility fallback duplicate + null
    lt_row = shared._natural_row("sofascore_league_table", 0, m1, shared.FIRST)
    model.add("iceberg_bronze_sofascore_league_table", [lt_row])
    bad_lt = dict(lt_row, team_id=None, team="")
    model.add("iceberg_bronze_sofascore_league_table", [bad_lt])

    # 3. Adult men gender tripwire + event season mismatch + lineage mismatch
    ep = shared._natural_row("sofascore_event_participants", 99, m1, shared.FIRST)
    ep["gender"] = "F"
    model.add("iceberg_bronze_sofascore_event_participants", [ep])
    model.add("iceberg_bronze_sofascore_events", [shared._event_row(9993, 777777)])
    bad_lineup = shared._natural_row("sofascore_lineups", 99, m1, 777777)
    model.add("iceberg_bronze_sofascore_lineups", [bad_lineup])

    # 4. Child orphan match_ids (including NULL match_id) across all 4 child tables
    for idx, child_tbl in enumerate(
        (
            "sofascore_player_ratings",
            "sofascore_event_player_stats",
            "sofascore_match_stats",
            "sofascore_event_shotmap",
        )
    ):
        orphan = shared._natural_row(child_tbl, 80 + idx, 555000 + idx, shared.FIRST)
        null_orphan = shared._natural_row(child_tbl, 90 + idx, 555100 + idx, shared.FIRST)
        null_orphan["match_id"] = None
        model.add(f"iceberg_bronze_{child_tbl}", [orphan, null_orphan])

    # 5. Scoped ops.sofascore_capture_manifest duplicates (in-scope counted, out-of-scope ignored)
    #    plus schema_error quarantined (with bare NaN) vs unquarantined!
    in_scope_dup = {
        "source_tournament_id": str(shared.TOURNAMENT),
        "source_season_id": str(shared.FIRST),
        "target_type": "event",
        "target_id": str(m1),
        "endpoint": "event",
        "freshness_key": "final",
        "status": "success",
        "updated_at": "2026-11-28T09:00:00.000000Z",
        "attempts": 1,
    }
    out_of_scope_dup = {
        "source_tournament_id": "999999",
        "source_season_id": "888888",
        "target_type": "event",
        "target_id": "42",
        "endpoint": "event",
        "freshness_key": "final",
        "status": "success",
        "updated_at": "2026-11-28T09:00:00.000000Z",
        "attempts": 1,
    }
    model.add(
        "iceberg_ops_sofascore_capture_manifest",
        [in_scope_dup, out_of_scope_dup, dict(out_of_scope_dup)],
    )
    # Mark match m2 lineups as schema_error and quarantine with legacy bare NaN
    model.sqlite.execute(
        "UPDATE iceberg_ops_sofascore_capture_manifest SET status = 'schema_error' "
        f"WHERE target_id = '{m2}' AND endpoint = 'lineups'"
    )
    model.add(
        "iceberg_bronze_sofascore_rejected_rows",
        [
            {
                "league": shared.LEAGUE,
                "season": shared.SEASON,
                "row_json": f'{{"match_id": "{m2}", "rating": NaN}}',
            }
        ],
    )
    # Mark match m3 shotmap as unquarantined schema_error (must count as violation!)
    model.sqlite.execute(
        "UPDATE iceberg_ops_sofascore_capture_manifest SET status = 'schema_error' "
        f"WHERE target_id = '{m3}' AND endpoint = 'shotmap'"
    )

    rep = _assert_equivalent(model, part, require_complete=True, require_player_universe=True)
    assert rep["status"] == "failed"
    viol_map = {v["name"]: v["observed"] for v in rep["violations"]}
    assert viol_map["duplicate_natural_key[ops.sofascore_capture_manifest]"] == 1
    assert viol_map["duplicate_natural_key[bronze.sofascore_schedule]"] >= 1
    assert viol_map["schedule_game_id_season_conflicts"] == 1
    assert viol_map["adult_men_gender_tripwire"] == 1
    assert viol_map["player_ratings_season_mismatches"] == 2
    assert viol_map["event_player_stats_season_mismatches"] == 2
    assert viol_map["match_stats_season_mismatches"] == 2
    assert viol_map["event_shotmap_season_mismatches"] == 2
    # m2 quarantined -> 0; m3 unquarantined -> 1; 9991 missing 5 endpoints -> total 6
    assert viol_map["required_endpoint_completeness"] == 6


def test_batched_fails_closed_on_wrong_column_count_or_exception():
    class BadColCursor:
        def __init__(self, mode):
            self.mode = mode
            self.closed = False

        def execute(self, sql):
            if self.mode == "exc":
                raise RuntimeError("boom")

        def fetchall(self):
            return [(0,)]  # wrong column count for multi-column batch

        def close(self):
            self.closed = True

    class BadConn:
        def __init__(self, mode):
            self.mode = mode
            self.cursors = []

        def cursor(self):
            c = BadColCursor(self.mode)
            self.cursors.append(c)
            return c

    part = ActiveRegistryPartition("SS-17", "2526", 17, 76986)
    for mode in ("cols", "exc"):
        conn = BadConn(mode)
        rep = dq.run_bronze_partition_dq(part, conn, batched=True)
        assert rep["status"] == "failed"
        assert rep["errors"]
        assert all(c.closed for c in conn.cursors)


def test_manifest_batch_size_default_is_2000_and_env_overridable(monkeypatch, tmp_path):
    pytest.importorskip("pyiceberg")
    from pyiceberg.catalog.sql import SqlCatalog
    from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter
    from scrapers.sofascore import iceberg_writer
    from scrapers.sofascore.adapters import PyIcebergManifestStore

    warehouse = tmp_path / "warehouse"
    warehouse.mkdir(parents=True, exist_ok=True)
    db_path = tmp_path / "catalog.db"
    pywriter = PyIcebergBronzeWriter(
        catalog_factory=lambda: SqlCatalog(
            "dq_manifest_batch_test",
            uri=f"sqlite:///{db_path}",
            warehouse=warehouse.as_uri(),
        )
    )
    monkeypatch.setattr(
        iceberg_writer,
        "get_sofascore_pyiceberg_writer",
        lambda **kwargs: pywriter,
    )
    monkeypatch.setattr(
        "scrapers.base.trino_manager.TrinoTableManager.__init__",
        lambda *a, **kw: (_ for _ in ()).throw(AssertionError("Trino must not be used")),
    )

    monkeypatch.delenv("SOFASCORE_MANIFEST_BATCH_SIZE", raising=False)
    store = ss_pipeline.build_manifest_store("trino")
    assert store.max_pending == 2000
    assert isinstance(store.inner, PyIcebergManifestStore)

    monkeypatch.setenv("SOFASCORE_MANIFEST_BATCH_SIZE", "1")
    store_one = ss_pipeline.build_manifest_store("trino")
    assert store_one.max_pending == 1
    assert isinstance(store_one.inner, PyIcebergManifestStore)


def test_out_of_scope_manifest_duplicate_does_not_poison_clean_scope():
    model = shared._shared_partition(first_matches=3, second_matches=1)
    part = ActiveRegistryPartition(
        shared.LEAGUE, shared.SEASON, shared.TOURNAMENT, shared.FIRST, (shared.SECOND,)
    )
    foreign_dup = {
        "source_tournament_id": "999999",
        "source_season_id": "888888",
        "target_type": "event",
        "target_id": "42",
        "endpoint": "event",
        "freshness_key": "final",
        "status": "success",
        "updated_at": "2026-11-28T09:00:00.000000Z",
        "attempts": 1,
    }
    model.add("iceberg_ops_sofascore_capture_manifest", [foreign_dup, dict(foreign_dup)])
    rep = _assert_equivalent(model, part, require_complete=True, require_player_universe=True)
    assert rep["status"] == "success"
    assert rep["violations"] == []
