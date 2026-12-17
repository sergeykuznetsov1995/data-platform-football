"""Offline unit tests for scripts/backfill_sofascore_lineups_fields.py (#1367)."""

from __future__ import annotations

from contextlib import contextmanager
import gzip
import hashlib
import json
from pathlib import Path
from typing import Any

import pyarrow.fs as pa_fs
import pytest
import sqlglot

from deploy.sofascore import trino_load_meter
from scrapers.sofascore.raw_store import (
    RawPayloadCorrupt,
    RawPayloadSchemaError,
    RawPayloadStore,
)
from scrapers.sofascore.writer_lock import WRITER_LOCK_TIMEOUT_ENV, bronze_writer_lock
from scripts import backfill_sofascore_lineups_fields as backfill


def _write_blob(store: RawPayloadStore, payload: object) -> tuple[str, str]:
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    digest = hashlib.sha256(body).hexdigest()
    blob_key = store.blob_key(digest)
    store._write_bytes(blob_key, gzip.compress(body))
    return blob_key, digest


def _sample_lineup_payload(
    *,
    home_name: str | None = "Lamine Yamal",
    away_name: str | None = "Bukayo Saka",
    home_formation: str | None = "4-3-3",
) -> dict[str, Any]:
    return {
        "home": {
            "formation": home_formation,
            "missingPlayers": [{"player": {"id": 999, "name": "Injured"}, "type": "missing"}],
            "supportStaff": [{"name": "Coach A"}],
            "players": [
                {
                    "player": {"id": 101, "name": home_name, "position": "F"},
                    "substitute": False,
                    "statistics": {"rating": 8.1},
                }
            ],
        },
        "away": {
            "formation": "4-2-3-1",
            "missingPlayers": [],
            "supportStaff": [],
            "players": [
                {
                    "player": {"id": 202, "name": away_name, "position": "M"},
                    "substitute": True,
                    "statistics": {},
                }
            ],
        },
    }


def test_raw_store_load_blob_json_verifies_hash_and_key(tmp_path: Path) -> None:
    store = RawPayloadStore(pa_fs.LocalFileSystem(), str(tmp_path))
    blob_key, digest = _write_blob(store, _sample_lineup_payload())

    loaded = store.load_blob_json(blob_key, expected_hash=digest)
    assert isinstance(loaded, dict)
    assert loaded["home"]["formation"] == "4-3-3"

    with pytest.raises(RawPayloadCorrupt):
        store.load_blob_json(blob_key, expected_hash="0" * 64)

    with pytest.raises(RawPayloadCorrupt):
        store.load_blob_json("../escape.json.gz")

    store._write_bytes(blob_key, gzip.compress(b'{"tampered":true}'))
    with pytest.raises(RawPayloadCorrupt):
        store.load_blob_json(blob_key, expected_hash=digest)

    bad_body = b"not-json"
    bad_hash = hashlib.sha256(bad_body).hexdigest()
    bad_key = store.blob_key(bad_hash)
    store._write_bytes(bad_key, gzip.compress(bad_body))
    with pytest.raises(RawPayloadSchemaError):
        store.load_blob_json(bad_key, expected_hash=bad_hash)


def test_group_partition_batches_respects_row_and_partition_caps() -> None:
    work = [
        backfill.PartitionWork("SS-1", "2324", 120_000, 3000),
        backfill.PartitionWork("SS-1", "2425", 90_000, 2200),
        backfill.PartitionWork("SS-2", "2425", 10_000, 250),
        backfill.PartitionWork("SS-3", "2425", 10_000, 250),
        backfill.PartitionWork("SS-4", "2425", 300_000, 7500),
    ]
    batches = backfill.group_partition_batches(
        work, batch_rows=200_000, batch_partitions=2
    )
    assert [[(w.league, w.season) for w in b] for b in batches] == [
        [("SS-1", "2324")],
        [("SS-1", "2425"), ("SS-2", "2425")],
        [("SS-3", "2425")],
        [("SS-4", "2425")],
    ]


def test_parse_lineup_blobs_extracts_fields_skips_noop_and_detects_conflicts(
    tmp_path: Path,
) -> None:
    store = RawPayloadStore(pa_fs.LocalFileSystem(), str(tmp_path))
    blob1, hash1 = _write_blob(store, _sample_lineup_payload())
    blob_empty, hash_empty = _write_blob(
        store, _sample_lineup_payload(home_name="", away_name="Valid Name")
    )

    df, stats = backfill.parse_lineup_blobs(
        [
            backfill.BlobRef("SS-8", "2425", "5001", blob1, hash1, needs_other_fields=True),
            backfill.BlobRef("ESP-La Liga", "2425", "5001", blob1, hash1, needs_other_fields=True),
            backfill.BlobRef("SS-8", "2425", "5002", blob_empty, hash_empty, needs_other_fields=False),
        ],
        raw_store=store,
        workers=4,
    )
    assert stats["unique_blobs"] == 2
    # Match 5002 home row has empty source name AND needs_other_fields=False -> skipped!
    assert stats["parsed_rows"] == 5
    assert stats["named_rows"] == 5
    assert stats["empty_source_name_rows"] == 1
    assert stats["empty_source_name_samples"][0]["match_id"] == "5002"
    assert set(df.columns) == set(backfill.STAGE_COLUMNS)
    row = df[(df["league"] == "SS-8") & (df["match_id"] == "5001") & (df["player_id"] == "101")].iloc[0]
    assert row["player_name"] == "Lamine Yamal"
    assert row["formation"] == "4-3-3"
    assert "Injured" in row["missing_players_json"]
    assert "Coach A" in row["support_staff_json"]

    # Source-empty names with needs_other_fields=False yield an empty DataFrame (no-op batch).
    blob_all_empty, hash_all_empty = _write_blob(
        store, _sample_lineup_payload(home_name=None, away_name="")
    )
    noop_df, noop_stats = backfill.parse_lineup_blobs(
        [backfill.BlobRef("SS-8", "2425", "5003", blob_all_empty, hash_all_empty, needs_other_fields=False)],
        raw_store=store,
        workers=1,
    )
    assert noop_df.empty
    assert noop_stats["empty_source_name_rows"] == 2

    # Conflicting player_name for same natural key must fail closed.
    blob_conflict, hash_conflict = _write_blob(
        store, _sample_lineup_payload(home_name="Different Player")
    )
    with pytest.raises(ValueError, match="Conflicting player_name"):
        backfill.parse_lineup_blobs(
            [
                backfill.BlobRef("SS-8", "2425", "5001", blob1, hash1),
                backfill.BlobRef("SS-8", "2425", "5001", blob_conflict, hash_conflict),
            ],
            raw_store=store,
            workers=1,
        )


def test_generated_sql_uses_scalar_partition_pruning_and_passes_trino_load_meter() -> None:
    partitions = [("SS-8", "2425"), ("O'Higgins", "2024")]
    plan_sql = backfill.build_plan_sql(
        catalog="iceberg",
        league="O'Higgins",
        season="2024",
        after_league="SS-1",
        after_season="2324",
    )
    blobs_sql = backfill.build_batch_blobs_sql(partitions, catalog="iceberg")
    create_sql = backfill.build_create_stage_sql("iceberg", "sofascore_lineups__stg_deadbeef1234")
    merge_sql = backfill.build_update_merge_sql(
        "iceberg", "sofascore_lineups__stg_deadbeef1234", partitions
    )

    for sql in (plan_sql, blobs_sql, create_sql, merge_sql):
        sqlglot.parse_one(sql, read="trino")

    # Verify scalar IN + pair disjunction (no ROW tuple IN that breaks Iceberg pruning #1836).
    assert "(league, season) IN" not in blobs_sql
    assert "(t.league, t.season) IN" not in merge_sql
    assert "t.league IN ('SS-8', 'O''Higgins')" in merge_sql
    assert "t.season IN ('2425', '2024')" in merge_sql
    assert "(t.league = 'O''Higgins' AND t.season = '2024')" in merge_sql
    assert "WHEN NOT MATCHED" not in merge_sql
    assert "DELETE" not in merge_sql
    assert "ELSE t.player_name END" in merge_sql
    assert "(league > 'SS-1' OR (league = 'SS-1' AND season > '2324'))" in plan_sql

    merge_event = {
        "metadata": {"query": merge_sql, "queryState": "FINISHED"},
        "context": {"user": "src_sofascore"},
        "ioMetadata": {
            "inputs": [
                {"catalogName": "iceberg", "schema": "bronze", "table": "sofascore_lineups"},
                {"catalogName": "iceberg", "schema": "bronze", "table": "sofascore_lineups__stg_deadbeef1234"},
            ],
            "output": {"catalogName": "iceberg", "schema": "bronze", "table": "sofascore_lineups"},
        },
        "statistics": {"outputRows": 100},
    }
    facts = trino_load_meter.classify(merge_event, "trino_monitor")
    assert facts is not None
    assert facts["actor"] == "source"
    assert facts["uncertain"] is False
    assert facts["reads"] == {"bronze.sofascore_lineups": 1}
    assert facts["outputs"] == ["bronze.sofascore_lineups"]


def test_run_backfill_stages_outside_lock_verifies_user_count_and_drops_stage(
    tmp_path: Path,
) -> None:
    store = RawPayloadStore(pa_fs.LocalFileSystem(), str(tmp_path))
    blob1, hash1 = _write_blob(store, _sample_lineup_payload())

    events: list[str] = []
    seen_lock_envs: list[dict[str, str]] = []

    class FakeTrino:
        catalog = "iceberg"

        def __init__(
            self,
            *,
            user: str = "src_sofascore",
            bad_readback: bool = False,
            fail_merge: bool = False,
        ):
            self.user = user
            self.bad_readback = bad_readback
            self.fail_merge = fail_merge
            self.staged_rows = 0

        def execute_query(self, sql: str) -> list[list[Any]]:
            if "HAVING COUNT(*)" in sql:
                return [["SS-8", "2425", 2, 1]]
            if "needs_other_fields" in sql:
                return [["SS-8", "2425", "5001", blob1, hash1, 1]]
            if sql.startswith("SELECT count(*) FROM iceberg.bronze.sofascore_lineups__stg_"):
                events.append("verify_stage")
                return [[999 if self.bad_readback else self.staged_rows]]
            raise AssertionError(f"Unexpected query: {sql}")

        def insert_dataframe(self, schema, table, df, batch_size=5000, column_types=None):
            assert schema == "bronze"
            assert table.startswith("sofascore_lineups__stg_")
            assert column_types == backfill.STAGE_COLUMN_TYPES
            events.append("insert_stage")
            self.staged_rows = len(df)
            return len(df)

        def _execute(self, sql: str) -> None:
            if sql.startswith("CREATE TABLE"):
                events.append("create_stage")
            elif sql.startswith("DROP TABLE IF EXISTS"):
                events.append("drop_stage")
            else:
                raise AssertionError(f"Unexpected _execute: {sql}")

        def _execute_committing(self, sql: str) -> None:
            assert sql.startswith("MERGE INTO")
            events.append("merge_committing")
            if self.fail_merge:
                raise RuntimeError("trino merge boom")

    @contextmanager
    def fake_lock(env=None):
        seen_lock_envs.append(dict(env or {}))
        events.append("lock_enter")
        try:
            yield True
        finally:
            events.append("lock_exit")

    # 0. Non-src_sofascore user fails closed BEFORE any query (even on dry-run).
    with pytest.raises(RuntimeError, match="src_sofascore"):
        backfill.run_backfill(
            trino_manager=FakeTrino(user="airflow"),
            raw_store=store,
            dry_run=True,
            writer_lock_factory=fake_lock,
        )

    # 1. Dry-run never stages or acquires lock.
    events.clear()
    dry = backfill.run_backfill(
        trino_manager=FakeTrino(),
        raw_store=store,
        dry_run=True,
        writer_lock_factory=fake_lock,
    )
    assert dry["merged_batches"] == 0
    assert dry["total_named_rows"] == 2
    assert dry["resume_cursor"] == {"after_league": "SS-8", "after_season": "2425"}
    assert events == []

    # 2. Normal execution stages & verifies BEFORE acquiring writer_lock, then merges & drops.
    events.clear()
    seen_lock_envs.clear()
    res = backfill.run_backfill(
        trino_manager=FakeTrino(),
        raw_store=store,
        lock_timeout_s=75.2,
        writer_lock_factory=fake_lock,
        environ={"EXISTING": "1"},
    )
    assert res["merged_batches"] == 1
    assert res["source_request_count"] == 0
    assert seen_lock_envs == [{"EXISTING": "1", WRITER_LOCK_TIMEOUT_ENV: "76"}]
    assert events == [
        "create_stage",
        "insert_stage",
        "verify_stage",
        "lock_enter",
        "merge_committing",
        "lock_exit",
        "drop_stage",
    ]

    # 3. Real bronze_writer_lock signature compatibility (with SOFASCORE_WRITER_LOCK=0).
    events.clear()
    real_lock_res = backfill.run_backfill(
        trino_manager=FakeTrino(),
        raw_store=store,
        writer_lock_factory=bronze_writer_lock,
        environ={"SOFASCORE_WRITER_LOCK": "0"},
    )
    assert real_lock_res["merged_batches"] == 1
    assert events == [
        "create_stage",
        "insert_stage",
        "verify_stage",
        "merge_committing",
        "drop_stage",
    ]

    # 4. Stage readback mismatch fails closed WITHOUT acquiring lock or merging, and still drops stage.
    events.clear()
    with pytest.raises(RuntimeError, match="Staged readback count mismatch"):
        backfill.run_backfill(
            trino_manager=FakeTrino(bad_readback=True),
            raw_store=store,
            writer_lock_factory=fake_lock,
        )
    assert events == ["create_stage", "insert_stage", "verify_stage", "drop_stage"]

    # 5. MERGE failure still releases lock and drops stage table.
    events.clear()
    with pytest.raises(RuntimeError, match="trino merge boom"):
        backfill.run_backfill(
            trino_manager=FakeTrino(fail_merge=True),
            raw_store=store,
            writer_lock_factory=fake_lock,
        )
    assert events == [
        "create_stage",
        "insert_stage",
        "verify_stage",
        "lock_enter",
        "merge_committing",
        "lock_exit",
        "drop_stage",
    ]


def test_build_trino_manager_reads_host_and_enforces_src_sofascore(monkeypatch) -> None:
    seen: dict[str, Any] = {}

    class StubManager:
        def __init__(self, host="trino", port=None):
            seen["host"] = host
            seen["port"] = port
            self.user = seen.get("user", "src_sofascore")

    monkeypatch.setattr(backfill, "TrinoTableManager", StubManager)
    monkeypatch.setenv("TRINO_HOST", "127.0.0.1")
    monkeypatch.setenv("TRINO_PORT", "8443")
    seen["user"] = "src_sofascore"
    mgr = backfill._build_trino_manager()
    assert mgr.user == "src_sofascore"
    assert seen["host"] == "127.0.0.1" and seen["port"] == 8443

    seen["user"] = "airflow"
    with pytest.raises(RuntimeError, match="src_sofascore"):
        backfill._build_trino_manager()
