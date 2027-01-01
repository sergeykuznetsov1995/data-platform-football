"""Unit and real PyIceberg SqlCatalog rollback tests for dedup_fbref_bronze_batches."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime
import json
from pathlib import Path
from typing import Iterator

import pytest

pa = pytest.importorskip("pyarrow")
SqlCatalog = pytest.importorskip("pyiceberg.catalog.sql").SqlCatalog
_partitioning = pytest.importorskip("pyiceberg.partitioning")
PartitionField = _partitioning.PartitionField
PartitionSpec = _partitioning.PartitionSpec
IdentityTransform = pytest.importorskip("pyiceberg.transforms").IdentityTransform

from scripts import dedup_fbref_bronze_batches as dedup  # noqa: E402

pytestmark = pytest.mark.unit


class _LocalCatalogWriter:
    def __init__(self, tmp_path: Path) -> None:
        warehouse = tmp_path / "warehouse"
        warehouse.mkdir(parents=True, exist_ok=True)
        self.catalog = SqlCatalog(
            "test_fbref_dedup",
            **{
                "uri": f"sqlite:///{tmp_path / 'catalog.db'}",
                "warehouse": warehouse.as_uri(),
            },
        )
        self.catalog.create_namespace_if_not_exists("bronze")

    def load_table(self, database: str, table: str):
        return self.catalog.load_table(f"{database}.{table}")

    def create_table(self, table: str, schema: pa.Schema):
        from pyiceberg.schema import Schema
        from pyiceberg.types import LongType, NestedField, StringType, TimestampType

        type_map = {
            pa.string(): StringType(),
            pa.int64(): LongType(),
            pa.timestamp("us"): TimestampType(),
        }
        ice_schema = Schema(
            *(
                NestedField(
                    field_id=idx + 1,
                    name=field.name,
                    field_type=type_map[field.type],
                    required=False,
                )
                for idx, field in enumerate(schema)
            )
        )
        league_id = ice_schema.find_field("league").field_id
        season_id = ice_schema.find_field("season").field_id
        spec = PartitionSpec(
            PartitionField(
                source_id=league_id,
                field_id=1000,
                transform=IdentityTransform(),
                name="league",
            ),
            PartitionField(
                source_id=season_id,
                field_id=1001,
                transform=IdentityTransform(),
                name="season",
            ),
        )
        return self.catalog.create_table(
            f"bronze.{table}", schema=ice_schema, partition_spec=spec
        )


@contextmanager
def _fake_lock_factory(_purpose: str) -> Iterator[tuple[str, object]]:
    calls: list[int] = []
    yield "00000000-0000-4000-8000-000000002097", lambda: calls.append(1)


def _player_misc_schema() -> pa.Schema:
    return pa.schema(
        [
            pa.field("player", pa.string()),
            pa.field("league", pa.string()),
            pa.field("season", pa.int64()),
            pa.field("source_competition_id", pa.string()),
            pa.field("source_season_id", pa.string()),
            pa.field("_batch_id", pa.string()),
            pa.field("_ingested_at", pa.timestamp("us")),
        ]
    )


def _schedule_schema() -> pa.Schema:
    return pa.schema(
        [
            pa.field("home", pa.string()),
            pa.field("match_url", pa.string()),
            pa.field("league", pa.string()),
            pa.field("season", pa.int64()),
            pa.field("source_competition_id", pa.string()),
            pa.field("source_season_id", pa.string()),
            pa.field("_batch_id", pa.string()),
            pa.field("_ingested_at", pa.timestamp("us")),
        ]
    )


def _rows_by_key(arrow_table: pa.Table) -> list[tuple]:
    return sorted(zip(*(arrow_table[col].to_pylist() for col in arrow_table.column_names)))


def test_dedup_multi_batch_and_legacy_null_preservation_and_snapshot_rollback(
    tmp_path: Path,
):
    writer = _LocalCatalogWriter(tmp_path)
    schema = _player_misc_schema()
    tbl = writer.create_table("fbref_player_misc", schema)

    # Clean partition (written in its own separate data file).
    clean = pa.table(
        {
            "player": ["Ligue1-P1"],
            "league": ["FRA-Ligue 1"],
            "season": pa.array([2025], type=pa.int64()),
            "source_competition_id": ["13"],
            "source_season_id": ["2025-2026"],
            "_batch_id": ["clean-batch"],
            "_ingested_at": pa.array([datetime(2026, 8, 1, 10, 0)], type=pa.timestamp("us")),
        }
    )
    tbl.append(clean)
    clean_files_before = {
        task.file.file_path
        for task in tbl.scan(row_filter="league == 'FRA-Ligue 1'").plan_files()
    }

    # Affected partitions:
    # 1) BRA-Serie A 2026: 3 batches (keep only b3)
    # 2) ENG-Premier League 2025: superseded NULL-source + 2 non-NULL batches (keep only e2)
    # 3) ENG-Premier League 2016: NULL-only historical season (preserve 100%)
    mixed = pa.table(
        {
            "player": [
                "Bra-old1",
                "Bra-old2",
                "Bra-new",
                "Epl25-null",
                "Epl25-old",
                "Epl25-new",
                "Epl16-hist1",
                "Epl16-hist2",
            ],
            "league": [
                "BRA-Serie A",
                "BRA-Serie A",
                "BRA-Serie A",
                "ENG-Premier League",
                "ENG-Premier League",
                "ENG-Premier League",
                "ENG-Premier League",
                "ENG-Premier League",
            ],
            "season": pa.array(
                [2026, 2026, 2026, 2025, 2025, 2025, 2016, 2016], type=pa.int64()
            ),
            "source_competition_id": ["24", "24", "24", None, "9", "9", None, None],
            "source_season_id": ["2026", "2026", "2026", None, "2025-2026", "2025-2026", None, None],
            "_batch_id": ["b1", "b2", "b3", "null25", "e1", "e2", "hist16", "hist16"],
            "_ingested_at": pa.array(
                [
                    datetime(2026, 12, 1, 10, 0),
                    datetime(2026, 12, 2, 10, 0),
                    datetime(2026, 12, 3, 10, 0),
                    datetime(2026, 7, 1, 10, 0),
                    datetime(2026, 8, 1, 10, 0),
                    datetime(2026, 8, 2, 10, 0),
                    datetime(2026, 7, 10, 10, 0),
                    datetime(2026, 7, 10, 10, 0),
                ],
                type=pa.timestamp("us"),
            ),
        }
    )
    tbl.append(mixed)
    before_snap = tbl.current_snapshot().snapshot_id
    before_rows = _rows_by_key(tbl.scan().to_arrow())
    assert len(before_rows) == 9

    # Dry run: zero snapshot changes.
    dry = dedup.run_dedup(
        writer,
        tables=("fbref_player_misc",),
        apply=False,
        lock_factory=_fake_lock_factory,
    )
    assert tbl.current_snapshot().snapshot_id == before_snap
    assert dry["totals"] == {
        "before_rows": 9,
        "after_rows": 5,
        "removed_rows": 4,
        "changed_tables": 0,
    }

    # Apply under fake lock.
    receipt_path = tmp_path / "receipt.json"
    applied = dedup.run_dedup(
        writer,
        tables=("fbref_player_misc",),
        apply=True,
        receipt_path=receipt_path,
        lock_factory=_fake_lock_factory,
    )
    assert applied["totals"]["changed_tables"] == 1
    assert applied["totals"]["removed_rows"] == 4
    tbl_after = writer.load_table("bronze", "fbref_player_misc")
    after_players = sorted(tbl_after.scan().to_arrow()["player"].to_pylist())
    assert after_players == [
        "Bra-new",
        "Epl16-hist1",
        "Epl16-hist2",
        "Epl25-new",
        "Ligue1-P1",
    ]
    clean_files_after = {
        task.file.file_path
        for task in tbl_after.scan(row_filter="league == 'FRA-Ligue 1'").plan_files()
    }
    assert clean_files_after == clean_files_before

    # Refuse rollback if a newer post-cleanup snapshot exists (checked before rollback).
    receipt_data = json.loads(receipt_path.read_text(encoding="utf-8"))
    receipt_data["tables"][0]["after_snapshot_id"] = 999999999
    stale_receipt = tmp_path / "stale_receipt.json"
    stale_receipt.write_text(json.dumps(receipt_data), encoding="utf-8")
    with pytest.raises(RuntimeError, match="differs from receipt after_snapshot_id"):
        dedup.rollback_from_receipt(
            writer, stale_receipt, lock_factory=_fake_lock_factory
        )

    # Rollback from real receipt restores exact before snapshot and all original rows.
    rolled = dedup.rollback_from_receipt(
        writer, receipt_path, lock_factory=_fake_lock_factory
    )
    assert rolled["restored_count"] == 1
    tbl_rolled = writer.load_table("bronze", "fbref_player_misc")
    assert tbl_rolled.current_snapshot().snapshot_id == before_snap
    assert _rows_by_key(tbl_rolled.scan().to_arrow()) == before_rows


def test_schedule_rollover_redirect_protection_rename_cleanup_and_match_id_guard(
    tmp_path: Path,
):
    writer = _LocalCatalogWriter(tmp_path)
    tbl = writer.create_table("fbref_schedule", _schedule_schema())

    tbl.append(
        pa.table(
            {
                "home": [
                    "GRE-old-1",
                    "GRE-old-2",
                    "GRE-old-3",
                    "GRE-redir-1",
                    "COL-old-1",
                    "COL-old-2",
                    "COL-new-1",
                    "COL-new-2",
                    "COL-new-3",
                ],
                "match_url": [
                    "/en/matches/11111111/a",
                    "/en/matches/22222222/b",
                    "/en/matches/33333333/c",
                    None,
                    "/en/matches/44444444/d",
                    "/en/matches/55555555/e",
                    "/en/matches/44444444/d",
                    "/en/matches/55555555/e",
                    "/en/matches/66666666/f",
                ],
                "league": [
                    "Super League Greece",
                    "Super League Greece",
                    "Super League Greece",
                    "Super League Greece",
                    "Categoría Primera A",
                    "Categoría Primera A",
                    "Liga DIMAYOR",
                    "Liga DIMAYOR",
                    "Liga DIMAYOR",
                ],
                "season": pa.array(
                    [2025, 2025, 2025, 2025, 2026, 2026, 2026, 2026, 2026],
                    type=pa.int64(),
                ),
                "source_competition_id": ["27", "27", "27", "27", "41", "41", "41", "41", "41"],
                "source_season_id": [
                    "2025-2026",
                    "2025-2026",
                    "2025-2026",
                    "2025-2026",
                    "2026",
                    "2026",
                    "2026",
                    "2026",
                    "2026",
                ],
                "_batch_id": [
                    "gre-full",
                    "gre-full",
                    "gre-full",
                    "gre-redirect",
                    "col-old",
                    "col-old",
                    "col-new",
                    "col-new",
                    "col-new",
                ],
                "_ingested_at": pa.array(
                    [
                        datetime(2026, 8, 5, 10, 0),
                        datetime(2026, 8, 5, 10, 0),
                        datetime(2026, 8, 5, 10, 0),
                        datetime(2026, 8, 12, 10, 0),
                        datetime(2026, 12, 29, 7, 0),
                        datetime(2026, 12, 29, 7, 0),
                        datetime(2026, 12, 29, 18, 0),
                        datetime(2026, 12, 29, 18, 0),
                        datetime(2026, 12, 29, 18, 0),
                    ],
                    type=pa.timestamp("us"),
                ),
            }
        )
    )

    receipt_path = tmp_path / "sched_receipt.json"
    res = dedup.run_dedup(
        writer,
        tables=("fbref_schedule",),
        apply=True,
        receipt_path=receipt_path,
        lock_factory=_fake_lock_factory,
    )
    assert res["totals"]["removed_rows"] == 3
    tbl_after = writer.load_table("bronze", "fbref_schedule")
    assert sorted(tbl_after.scan().to_arrow()["home"].to_pylist()) == [
        "COL-new-1",
        "COL-new-2",
        "COL-new-3",
        "GRE-old-1",
        "GRE-old-2",
        "GRE-old-3",
    ]

    # Fail-closed guard: older batch has unique match_id deadbeef not in larger newer batch.
    tbl_bad = writer.create_table("fbref_schedule_bad", _schedule_schema())
    tbl_bad.append(
        pa.table(
            {
                "home": ["OldOnly", "New1", "New2"],
                "match_url": [
                    "/en/matches/deadbeef/old",
                    "/en/matches/aaaaaaaa/n1",
                    "/en/matches/bbbbbbbb/n2",
                ],
                "league": ["X", "X", "X"],
                "season": pa.array([2025, 2025, 2025], type=pa.int64()),
                "source_competition_id": ["99", "99", "99"],
                "source_season_id": ["2025", "2025", "2025"],
                "_batch_id": ["old", "new", "new"],
                "_ingested_at": pa.array(
                    [
                        datetime(2026, 8, 1, 10, 0),
                        datetime(2026, 8, 2, 10, 0),
                        datetime(2026, 8, 2, 10, 0),
                    ],
                    type=pa.timestamp("us"),
                ),
            }
        )
    )
    with pytest.raises(RuntimeError, match="Refusing fbref_schedule dedup: would lose 1 distinct match_id"):
        dedup.plan_table_dedup(tbl_bad, "fbref_schedule")


def test_balanced_partition_filter_handles_over_500_partitions(tmp_path: Path):
    from pyiceberg.expressions.visitors import bind
    from pyiceberg.io.pyarrow import _expression_to_complementary_pyarrow

    writer = _LocalCatalogWriter(tmp_path)
    tbl = writer.create_table("fbref_many_parts", _player_misc_schema())
    partitions = [(f"League-{idx}", 2026) for idx in range(550)]
    expr = dedup._partition_filter_expression(partitions)
    bound = bind(tbl.schema(), expr, case_sensitive=True)
    pa_expr = _expression_to_complementary_pyarrow(bound, tbl.schema())
    assert pa_expr is not None


def test_write_ahead_receipt_saved_even_when_post_commit_verification_fails(
    tmp_path: Path, monkeypatch
):
    writer = _LocalCatalogWriter(tmp_path)
    tbl = writer.create_table("fbref_player_misc", _player_misc_schema())
    tbl.append(
        pa.table(
            {
                "player": ["p1", "p2"],
                "league": ["L", "L"],
                "season": pa.array([2026, 2026], type=pa.int64()),
                "source_competition_id": ["1", "1"],
                "source_season_id": ["2026", "2026"],
                "_batch_id": ["b1", "b2"],
                "_ingested_at": pa.array(
                    [datetime(2026, 8, 1, 10, 0), datetime(2026, 8, 2, 10, 0)],
                    type=pa.timestamp("us"),
                ),
            }
        )
    )
    before_snap = tbl.current_snapshot().snapshot_id
    receipt_path = tmp_path / "wal_receipt.json"
    monkeypatch.setattr(dedup, "_table_row_count", lambda _tbl: 999)

    with pytest.raises(RuntimeError, match="post-commit row count mismatch"):
        dedup.run_dedup(
            writer,
            tables=("fbref_player_misc",),
            apply=True,
            receipt_path=receipt_path,
            lock_factory=_fake_lock_factory,
        )

    assert receipt_path.is_file()
    data = json.loads(receipt_path.read_text(encoding="utf-8"))
    entry = data["tables"][0]
    assert entry["changed"] is True
    assert entry["before_snapshot_id"] == before_snap
    assert entry["after_snapshot_id"] is not None
    assert entry["status"] == "verification_failed"

    monkeypatch.undo()
    rolled = dedup.rollback_from_receipt(
        writer, receipt_path, lock_factory=_fake_lock_factory
    )
    assert rolled["restored_count"] == 1
    assert writer.load_table("bronze", "fbref_player_misc").current_snapshot().snapshot_id == before_snap
    # Retrying rollback is idempotent once already at before_snapshot_id.
    rolled_again = dedup.rollback_from_receipt(
        writer, receipt_path, lock_factory=_fake_lock_factory
    )
    assert rolled_again["restored"][0]["already_restored"] is True


def test_rollback_guards_missing_after_snapshot_and_partial_null_source_rejected(
    tmp_path: Path,
):
    writer = _LocalCatalogWriter(tmp_path)
    tbl = writer.create_table("fbref_player_misc", _player_misc_schema())
    tbl.append(
        pa.table(
            {
                "player": ["bad"],
                "league": ["L"],
                "season": pa.array([2026], type=pa.int64()),
                "source_competition_id": ["1"],
                "source_season_id": pa.array([None], type=pa.string()),
                "_batch_id": ["b1"],
                "_ingested_at": pa.array([datetime(2026, 8, 1, 10, 0)], type=pa.timestamp("us")),
            }
        )
    )
    with pytest.raises(RuntimeError, match="partial NULL source IDs"):
        dedup.plan_table_dedup(tbl, "fbref_player_misc")

    bad_receipt = tmp_path / "no_after.json"
    bad_receipt.write_text(
        json.dumps(
            {
                "operation": "dedup-legacy-batches-2097",
                "database": "bronze",
                "tables": [
                    {
                        "table": "fbref_player_misc",
                        "changed": True,
                        "before_snapshot_id": 123,
                        "after_snapshot_id": None,
                        "before_rows": 1,
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(RuntimeError, match="lacks after_snapshot_id"):
        dedup.rollback_from_receipt(
            writer, bad_receipt, lock_factory=_fake_lock_factory
        )
