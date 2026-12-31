"""Offline typed Bronze compatibility coverage for discovered FBref pages."""

from __future__ import annotations

import gzip
import inspect
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pytest

import scrapers.fbref.typed_bronze as typed
import scrapers.fbref.match_parser as match_parser
from scrapers.base.pyiceberg_writer import (
    WriteResult,
    WriteSpec,
    _canonical_arrow_rows,
    _normalize_scalar,
    deduplicate_rows,
    rows_to_aligned_arrow,
)
from scrapers.fbref.bronze import columns_map_to_arrow_schema
from scrapers.fbref.match_parser import (
    DatasetParseResult,
    DatasetStatus,
    MatchPageParseError,
    MatchParseResult,
)


MATCH_FIXTURE = (
    Path(__file__).parents[2]
    / "fixtures"
    / "fbref"
    / "matches"
    / "0701e218.html.gz"
)

SCHEDULE_HTML = """
<html><body>
<!--
<table id="sched_all">
  <thead><tr>
    <th data-stat="gameweek">Wk</th>
    <th data-stat="date">Date</th>
    <th data-stat="home_team">Home</th>
    <th data-stat="away_team">Away</th>
    <th data-stat="score">Score</th>
    <th data-stat="match_report">Match Report</th>
  </tr></thead>
  <tbody><tr>
    <th data-stat="gameweek">1</th>
    <td data-stat="date">2025-08-16</td>
    <td data-stat="home_team">Alpha</td>
    <td data-stat="away_team">Beta</td>
    <td data-stat="score">2–1</td>
    <td data-stat="match_report">
      <a href="/en/matches/abcdef12/Alpha-Beta">Match Report</a>
    </td>
  </tr></tbody>
</table>
-->
</body></html>
"""

SEASON_STATS_HTML = """
<html><body>
<table id="stats_squads_standard_for">
  <thead><tr><th>Squad</th><th>MP</th></tr></thead>
  <tbody><tr>
    <th data-stat="squad">
      <a href="/en/squads/11111111/Alpha">Alpha</a>
    </th>
    <td data-stat="games">1</td>
  </tr></tbody>
</table>
<!--
<table id="stats_standard">
  <thead><tr><th>Player</th><th>Squad</th><th>MP</th></tr></thead>
  <tbody><tr>
    <th data-stat="player">
      <a href="/en/players/22222222/A-Player">1 A Player</a>
    </th>
    <td data-stat="squad">Alpha</td>
    <td data-stat="games">1</td>
  </tr></tbody>
</table>
-->
</body></html>
"""


# A relegation play-off page as FBref actually ships it: the event columns and
# the player summary tables are published but carry no rows, while the team
# stats are complete.  Bronze must read that as a source gap, not schema drift.
EMPTY_PLAYOFF_MATCH_HTML = """
<html><body>
<div class="scorebox">
  <div><strong><a href="/en/squads/11111111/Alpha">Alpha</a></strong></div>
  <div><strong><a href="/en/squads/22222222/Beta">Beta</a></strong></div>
</div>
<div class="event a" id="a"></div>
<div class="event b" id="b"></div>
<div id="team_stats">
  <table>
    <tr><th colspan="2">Possession</th></tr>
    <tr><td><strong>55%</strong></td><td><strong>45%</strong></td></tr>
  </table>
</div>
<table id="stats_11111111_summary">
  <thead><tr><th data-stat="player">Player</th></tr></thead>
  <tbody></tbody>
</table>
<table id="stats_22222222_summary">
  <thead><tr><th data-stat="player">Player</th></tr></thead>
  <tbody></tbody>
</table>
</body></html>
"""

SCORED_EVENT_MATCH_HTML = """
<html><body>
<div class="scorebox">
  <div><strong><a href="/en/squads/11111111/Alpha">Alpha</a></strong></div>
  <div><strong><a href="/en/squads/22222222/Beta">Beta</a></strong></div>
</div>
<div id="events_wrap">
  <div class="event a">
    <div>34&#x2bc; &mdash; 1:0</div>
    <div><a href="/en/players/33333333/A-Scorer">A Scorer</a></div>
  </div>
</div>
</body></html>
"""


class RecordingManager:
    """In-memory PyIcebergBronzeWriter double; performs zero external/Trino I/O."""

    def __init__(self, *, fail_table: str | None = None) -> None:
        self.columns: dict[str, dict[str, str]] = {}
        self.tables: dict[tuple[str, str], pa.Table] = {}
        self.writes: list[dict] = []
        self.fail_table = fail_table
        self.table_exists_calls: list[str] = []
        self.get_columns_calls: list[str] = []
        self.create_calls: list[str] = []
        self.add_calls: list[tuple[str, str, str]] = []
        self.fail_create_count = 0
        self.fail_describe_count = 0
        self.fail_add_count = 0
        self._snapshot_seq = 1000

    def table_exists(self, schema: str, table: str) -> bool:
        assert schema == "bronze"
        self.table_exists_calls.append(table)
        return table in self.columns

    def arrow_schema_to_trino(self, arrow_schema: pa.Schema) -> dict[str, str]:
        columns = {}
        for field in arrow_schema:
            if pa.types.is_boolean(field.type):
                columns[field.name] = "BOOLEAN"
            elif pa.types.is_integer(field.type):
                columns[field.name] = "BIGINT"
            elif pa.types.is_floating(field.type):
                columns[field.name] = "DOUBLE"
            elif pa.types.is_timestamp(field.type):
                columns[field.name] = "TIMESTAMP"
            else:
                columns[field.name] = "VARCHAR"
        return columns

    def create_iceberg_table(
        self,
        schema: str,
        table: str,
        columns: dict[str, str],
        partition_columns=None,
    ) -> None:
        assert schema == "bronze"
        assert list(partition_columns or []) == ["league", "season"]
        self.create_calls.append(table)
        if self.fail_create_count:
            self.fail_create_count -= 1
            raise RuntimeError(f"injected CREATE failure for {table}")
        self.columns[table] = dict(columns)

    def get_table_columns(self, schema: str, table: str) -> dict[str, str]:
        assert schema == "bronze"
        self.get_columns_calls.append(table)
        if self.fail_describe_count:
            self.fail_describe_count -= 1
            raise RuntimeError(f"injected DESCRIBE failure for {table}")
        return dict(self.columns[table])

    def add_column(
        self, schema: str, table: str, column: str, column_type: str
    ) -> None:
        assert schema == "bronze"
        self.add_calls.append((table, column, column_type))
        if self.fail_add_count:
            self.fail_add_count -= 1
            raise RuntimeError(f"injected ALTER failure for {table}.{column}")
        self.columns[table][column] = column_type

    def _ensure_backing_table(self, database: str, table: str) -> pa.Schema:
        target_schema = columns_map_to_arrow_schema(self.columns[table])
        key = (database, table)
        if key not in self.tables:
            self.tables[key] = pa.Table.from_pylist([], schema=target_schema)
            return target_schema
        cur_tbl = self.tables[key]
        if cur_tbl.schema != target_schema:
            existing_by_lower = {
                f.name.casefold(): f.name for f in cur_tbl.schema
            }
            arrays = []
            for field in target_schema:
                src = existing_by_lower.get(field.name.casefold())
                if src is not None:
                    arrays.append(cur_tbl[src].cast(field.type, safe=False))
                else:
                    arrays.append(pa.nulls(cur_tbl.num_rows, type=field.type))
            self.tables[key] = pa.Table.from_arrays(arrays, schema=target_schema)
        return target_schema

    @staticmethod
    def _arrow_to_recording_dataframe(incoming: pa.Table) -> pd.DataFrame:
        series_map: dict[str, pd.Series] = {}
        for field in incoming.schema:
            values = incoming[field.name].to_pylist()
            if pa.types.is_boolean(field.type):
                series_map[field.name] = pd.Series(values, dtype="boolean")
            elif pa.types.is_integer(field.type):
                series_map[field.name] = pd.Series(values, dtype="Int64")
            elif pa.types.is_floating(field.type):
                series_map[field.name] = pd.Series(values, dtype="Float64")
            elif pa.types.is_timestamp(field.type):
                series_map[field.name] = pd.to_datetime(
                    pd.Series(values, dtype="object")
                )
            else:
                series_map[field.name] = pd.Series(values, dtype="string")
        return pd.DataFrame(series_map)

    def probe_table_schema(self, database: str, table: str) -> pa.Schema | None:
        if not self.table_exists(database, table):
            return None
        described = self.get_table_columns(database, table)
        self._ensure_backing_table(database, table)
        return columns_map_to_arrow_schema(described)

    def ensure_and_evolve_table(
        self,
        database: str,
        table: str,
        desired_schema: pa.Schema,
        *,
        partition_columns: tuple[str, ...] = (),
        known_existing: bool = False,
    ) -> pa.Schema:
        desired_cols = self.arrow_schema_to_trino(desired_schema)
        if not known_existing:
            exists = self.table_exists(database, table)
            if not exists:
                self.create_iceberg_table(
                    database, table, desired_cols, list(partition_columns)
                )
            actual_cols = self.get_table_columns(database, table)
        else:
            actual_cols = dict(self.columns[table])

        existing_lower = {c.casefold() for c in actual_cols}
        for field in desired_schema:
            if field.name.casefold() not in existing_lower:
                col_type = desired_cols[field.name]
                self.add_column(database, table, field.name, col_type)
                actual_cols[field.name] = col_type
                existing_lower.add(field.name.casefold())

        self._ensure_backing_table(database, table)
        return columns_map_to_arrow_schema(actual_cols)

    @staticmethod
    def _filter_mask(tbl: pa.Table, row_filter: dict | None) -> list[int]:
        if not row_filter or tbl.num_rows == 0:
            return list(range(tbl.num_rows))
        expected = {k: _normalize_scalar(v) for k, v in row_filter.items()}
        cols = {k: tbl[k].to_pylist() for k in expected}
        return [
            idx
            for idx in range(tbl.num_rows)
            if all(
                _normalize_scalar(cols[k][idx]) == exp_v
                for k, exp_v in expected.items()
            )
        ]

    def scan_table(
        self,
        database: str,
        table: str,
        *,
        row_filter: dict | None = None,
        selected_fields: tuple[str, ...] = ("*",),
    ) -> pa.Table:
        self._ensure_backing_table(database, table)
        tbl = self.tables[(database, table)]
        indices = self._filter_mask(tbl, row_filter)
        sliced = (
            tbl.take(pa.array(indices, type=pa.int64()))
            if len(indices) != tbl.num_rows
            else tbl
        )
        if selected_fields != ("*",):
            return sliced.select(list(selected_fields))
        return sliced

    def scan_keys(
        self,
        database: str,
        table: str,
        columns: tuple[str, ...] | list[str],
        scope_filter: dict | None = None,
    ) -> pa.Table:
        return self.scan_table(
            database,
            table,
            row_filter=scope_filter,
            selected_fields=tuple(columns),
        )

    def scan_keys_in(
        self,
        database: str,
        table: str,
        columns: tuple[str, ...] | list[str],
        *,
        in_filters: dict[str, list],
    ) -> pa.Table:
        self._ensure_backing_table(database, table)
        tbl = self.tables[(database, table)]
        if tbl.num_rows == 0:
            return tbl.select(list(columns))
        allowed = {
            col: {_normalize_scalar(v) for v in vals}
            for col, vals in in_filters.items()
        }
        col_data = {col: tbl[col].to_pylist() for col in allowed}
        indices = [
            idx
            for idx in range(tbl.num_rows)
            if all(
                _normalize_scalar(col_data[col][idx]) in allowed_set
                for col, allowed_set in allowed.items()
            )
        ]
        sliced = (
            tbl.take(pa.array(indices, type=pa.int64()))
            if indices
            else pa.Table.from_pylist([], schema=tbl.schema)
        )
        return sliced.select(list(columns))

    def commit_batch(self, rows: list[dict], spec: WriteSpec) -> WriteResult:
        assert spec.database == "bronze"
        if spec.table == self.fail_table:
            raise RuntimeError(f"injected failure for {spec.table}")
        schema = self._ensure_backing_table(spec.database, spec.table)
        key = (spec.database, spec.table)
        cur_tbl = self.tables[key]
        deduped = deduplicate_rows(
            rows,
            spec.natural_key,
            policy=spec.dedup_policy,
            ignore_columns=spec.compare_ignore_columns,
        )
        incoming = rows_to_aligned_arrow(deduped, schema)
        batch_id = spec.batch_id or "rec-batch"
        fqn = f"iceberg.{spec.database}.{spec.table}"

        self.writes.append(
            {
                "table": spec.table,
                "frame": self._arrow_to_recording_dataframe(incoming),
                "mode": spec.mode,
                "natural_key": tuple(spec.natural_key),
                "scope_filter": dict(spec.scope_filter),
                "batch_id": batch_id,
                "allow_empty_replace": spec.allow_empty_replace,
                "target_column_types": dict(self.columns.get(spec.table, {})),
            }
        )

        if spec.mode == "append":
            if incoming.num_rows == 0:
                return WriteResult(
                    fqn, spec.mode, len(rows), 0, 0, 0, True, self._snapshot_seq, batch_id
                )
            self.tables[key] = (
                pa.concat_tables([cur_tbl, incoming])
                if cur_tbl.num_rows > 0
                else incoming
            )
            self._snapshot_seq += 1
            return WriteResult(
                fqn,
                spec.mode,
                len(rows),
                len(deduped),
                incoming.num_rows,
                0,
                False,
                self._snapshot_seq,
                batch_id,
            )

        scope_indices = set(self._filter_mask(cur_tbl, dict(spec.scope_filter)))
        kept_indices = [i for i in range(cur_tbl.num_rows) if i not in scope_indices]
        scope_existing = (
            cur_tbl.take(pa.array(sorted(scope_indices), type=pa.int64()))
            if scope_indices
            else pa.Table.from_pylist([], schema=schema)
        )
        outside = (
            cur_tbl.take(pa.array(kept_indices, type=pa.int64()))
            if kept_indices
            else pa.Table.from_pylist([], schema=schema)
        )

        if spec.mode == "replace_scope":
            if (
                scope_existing.num_rows == incoming.num_rows
                and _canonical_arrow_rows(
                    scope_existing, ignore_columns=spec.compare_ignore_columns
                )
                == _canonical_arrow_rows(
                    incoming, ignore_columns=spec.compare_ignore_columns
                )
            ):
                return WriteResult(
                    fqn,
                    spec.mode,
                    len(rows),
                    len(deduped),
                    0,
                    scope_existing.num_rows,
                    True,
                    self._snapshot_seq,
                    batch_id,
                )
            parts = [t for t in (outside, incoming) if t.num_rows > 0]
            self.tables[key] = (
                pa.concat_tables(parts)
                if parts
                else pa.Table.from_pylist([], schema=schema)
            )
            self._snapshot_seq += 1
            return WriteResult(
                fqn,
                spec.mode,
                len(rows),
                len(deduped),
                incoming.num_rows,
                scope_existing.num_rows,
                False,
                self._snapshot_seq,
                batch_id,
            )

        incoming_keys = {
            tuple(
                _normalize_scalar(incoming[col][i].as_py())
                for col in spec.natural_key
            )
            for i in range(incoming.num_rows)
        }
        keep_scope_idx = []
        replace_scope_idx = []
        for i in range(scope_existing.num_rows):
            rk = tuple(
                _normalize_scalar(scope_existing[col][i].as_py())
                for col in spec.natural_key
            )
            if rk in incoming_keys:
                replace_scope_idx.append(i)
            else:
                keep_scope_idx.append(i)
        if len(replace_scope_idx) == incoming.num_rows:
            replaced_sub = (
                scope_existing.take(pa.array(replace_scope_idx, type=pa.int64()))
                if replace_scope_idx
                else pa.Table.from_pylist([], schema=schema)
            )
            if _canonical_arrow_rows(
                replaced_sub, ignore_columns=spec.compare_ignore_columns
            ) == _canonical_arrow_rows(
                incoming, ignore_columns=spec.compare_ignore_columns
            ):
                return WriteResult(
                    fqn,
                    spec.mode,
                    len(rows),
                    len(deduped),
                    0,
                    scope_existing.num_rows,
                    True,
                    self._snapshot_seq,
                    batch_id,
                )
        kept_scope = (
            scope_existing.take(pa.array(keep_scope_idx, type=pa.int64()))
            if keep_scope_idx
            else pa.Table.from_pylist([], schema=schema)
        )
        parts = [t for t in (outside, kept_scope, incoming) if t.num_rows > 0]
        self.tables[key] = (
            pa.concat_tables(parts)
            if parts
            else pa.Table.from_pylist([], schema=schema)
        )
        self._snapshot_seq += 1
        return WriteResult(
            fqn,
            spec.mode,
            len(rows),
            len(deduped),
            incoming.num_rows,
            scope_existing.num_rows,
            False,
            self._snapshot_seq,
            batch_id,
        )


def _match_item(
    match_id: str,
    datasets: dict[str, DatasetParseResult] | None = None,
    *,
    target_identity: str | None = None,
) -> typed.TypedMatchPersistItem:
    resolved = datasets or {
        "match_events": DatasetParseResult(
            "match_events",
            DatasetStatus.AVAILABLE,
            frame=pd.DataFrame({"match_id": [match_id], "minute": [1]}),
        ),
        "match_player_stats": DatasetParseResult(
            "match_player_stats", DatasetStatus.EMPTY
        ),
    }
    return typed.TypedMatchPersistItem(
        parsed=MatchParseResult(
            parser_version="test",
            parsed_at="2026-08-08T00:00:00+00:00",
            status=DatasetStatus.AVAILABLE,
            datasets=resolved,
        ),
        match_id=match_id,
        context=typed.TypedSourceContext("9", "2025-2026"),
        run_id=f"run-{match_id}",
        target_identity=target_identity or f"match:{match_id}",
    )


@pytest.mark.unit
def test_availability_review_uses_source_fetch_even_on_later_replay() -> None:
    manager = RecordingManager()
    writer = typed.FBrefTypedBronzeWriter(manager)
    item = _match_item("aged-match")
    item.parsed.datasets["shot_events"] = DatasetParseResult(
        "shot_events", DatasetStatus.RESTRICTED, reason="source_shots_restricted"
    )
    item.parsed.source_observed_at = datetime(2026, 7, 2, 8, tzinfo=timezone.utc)
    writer.persist_matches([item])
    first = manager.writes[-1]["frame"].set_index("dataset")
    assert first.at["match_events", "source_observed_at"] == pd.Timestamp("2026-07-02 08:00")
    assert pd.isna(first.at["match_events", "review_after"])
    assert first.at["match_player_stats", "review_after"] == pd.Timestamp("2026-07-09 08:00")
    assert first.at["shot_events", "review_after"] == pd.Timestamp("2026-08-01 08:00")
    item.parsed.parsed_at = "2026-09-20T11:20:00+00:00"
    writer.persist_matches([item])
    replay = manager.writes[-1]["frame"].set_index("dataset")
    pd.testing.assert_series_equal(first["review_after"], replay["review_after"])

    undated = _match_item("unverified-fetch-time")
    writer.persist_matches([undated])
    legacy = manager.writes[-1]["frame"]
    assert legacy["source_observed_at"].isna().all()
    assert legacy["review_after"].isna().all()
    assert manager.columns[typed.MATCH_AVAILABILITY_TABLE]["review_after"] == "TIMESTAMP"


@pytest.mark.unit
def test_persist_matches_writes_each_table_once_and_aligns_item_counts() -> None:
    manager = RecordingManager()
    writer = typed.FBrefTypedBronzeWriter(manager)

    counts = writer.persist_matches(
        [_match_item("match-a"), _match_item("match-b")]
    )

    assert counts == [
        {"match_events": 1, "match_player_stats": 0},
        {"match_events": 1, "match_player_stats": 0},
    ]
    assert [call["table"] for call in manager.writes] == [
        "fbref_match_events",
        "fbref_dataset_availability",
    ]
    assert len(manager.writes[0]["frame"]) == 2
    assert manager.writes[-1]["table"] == typed.MATCH_AVAILABILITY_TABLE


@pytest.mark.unit
@pytest.mark.parametrize(
    "items",
    [
        [_match_item("match-a"), _match_item("match-a")],
        [
            _match_item("match-a", target_identity="duplicate-target"),
            _match_item("match-b", target_identity="duplicate-target"),
        ],
    ],
)
def test_persist_matches_rejects_duplicate_match_or_target_identity_before_ddl(
    items,
) -> None:
    manager = RecordingManager()

    with pytest.raises(typed.TypedBronzeBatchUnsupported, match="duplicate"):
        typed.FBrefTypedBronzeWriter(manager).persist_matches(items)

    assert manager.writes == []
    assert manager.table_exists_calls == []
    assert manager.create_calls == []


@pytest.mark.unit
def test_persist_matches_mixed_write_clear_skip_uses_only_exact_table_scope() -> None:
    manager = RecordingManager()
    manager.columns["fbref_lineups"] = {
        "league": "VARCHAR",
        "season": "BIGINT",
        "match_id": "VARCHAR",
    }
    # Seed match-clear so clearing exercises replace_scope; new empty matches skip redundant deletes.
    manager.tables[("bronze", "fbref_lineups")] = pa.Table.from_pylist(
        [
            {
                "league": "ENG-Premier League",
                "season": 2025,
                "match_id": "match-clear",
            }
        ],
        schema=columns_map_to_arrow_schema(manager.columns["fbref_lineups"]),
    )
    items = [
        _match_item(
            "match-write",
            {
                "lineups": DatasetParseResult(
                    "lineups",
                    DatasetStatus.AVAILABLE,
                    frame=pd.DataFrame({"match_id": ["match-write"]}),
                )
            },
        ),
        _match_item(
            "match-clear",
            {"lineups": DatasetParseResult("lineups", DatasetStatus.EMPTY)},
        ),
        _match_item(
            "match-skip",
            {
                "lineups": DatasetParseResult(
                    "lineups",
                    DatasetStatus.NOT_APPLICABLE,
                    reason="dataset_not_requested",
                ),
                "match_player_stats": DatasetParseResult(
                    "match_player_stats",
                    DatasetStatus.NOT_APPLICABLE,
                    reason="source_container_not_published",
                ),
            },
        ),
    ]

    counts = typed.FBrefTypedBronzeWriter(manager).persist_matches(items)

    assert counts == [{"lineups": 1}, {"lineups": 0}, {}]
    lineup_calls = [
        call for call in manager.writes if call["table"] == "fbref_lineups"
    ]
    assert len(lineup_calls) == 2
    assert lineup_calls[0]["mode"] == "append"
    assert set(lineup_calls[0]["frame"]["match_id"]) == {"match-write"}
    assert lineup_calls[1]["mode"] == "replace_scope"
    assert lineup_calls[1]["scope_filter"] == {
        "league": "ENG-Premier League",
        "season": 2025,
        "match_id": "match-clear",
    }
    assert lineup_calls[1]["frame"].empty
    assert all(
        call["scope_filter"].get("match_id") != "match-skip"
        for call in lineup_calls
    )


@pytest.mark.unit
def test_persist_matches_availability_delete_is_exact_pair_disjunction() -> None:
    manager = RecordingManager()
    writer = typed.FBrefTypedBronzeWriter(manager)
    # Seed prior observations so partial replay exercises upsert_scope on exact (match_id, dataset) pairs.
    writer.persist_matches(
        [
            _match_item(
                "match-a",
                {
                    "lineups": DatasetParseResult("lineups", DatasetStatus.EMPTY),
                    "match_events": DatasetParseResult("match_events", DatasetStatus.EMPTY),
                },
            ),
            _match_item(
                "match-b",
                {
                    "lineups": DatasetParseResult("lineups", DatasetStatus.EMPTY),
                    "match_events": DatasetParseResult("match_events", DatasetStatus.EMPTY),
                },
            ),
        ]
    )
    manager.writes.clear()

    items = [
        _match_item(
            "match-a",
            {"lineups": DatasetParseResult("lineups", DatasetStatus.RESTRICTED)},
        ),
        _match_item(
            "match-b",
            {
                "match_events": DatasetParseResult(
                    "match_events", DatasetStatus.RESTRICTED
                )
            },
        ),
    ]
    writer.persist_matches(items)

    avail_calls = [
        c for c in manager.writes if c["table"] == typed.MATCH_AVAILABILITY_TABLE
    ]
    assert len(avail_calls) == 2
    assert all(
        c["mode"] == "upsert_scope"
        and c["natural_key"] == ("match_id", "dataset")
        for c in avail_calls
    )
    stored = {
        (r["match_id"], r["dataset"]): r["availability"]
        for r in manager.tables[("bronze", typed.MATCH_AVAILABILITY_TABLE)].to_pylist()
    }
    assert stored[("match-a", "lineups")] == "restricted"
    assert stored[("match-a", "match_events")] == "empty"
    assert stored[("match-b", "lineups")] == "empty"
    assert stored[("match-b", "match_events")] == "restricted"


@pytest.mark.unit
def test_persist_matches_preserves_disjoint_nullable_extension_dtypes() -> None:
    manager = RecordingManager()
    first = pd.DataFrame(
        {
            "match_id": ["match-a"],
            "nullable_metric": pd.Series([7], dtype="Int64"),
        }
    )
    second = pd.DataFrame(
        {
            "match_id": ["match-b"],
            "nullable_label": pd.Series(["value"], dtype="string"),
        }
    )

    typed.FBrefTypedBronzeWriter(manager).persist_matches(
        [
            _match_item(
                "match-a",
                {
                    "match_events": DatasetParseResult(
                        "match_events", DatasetStatus.AVAILABLE, frame=first
                    )
                },
            ),
            _match_item(
                "match-b",
                {
                    "match_events": DatasetParseResult(
                        "match_events", DatasetStatus.AVAILABLE, frame=second
                    )
                },
            ),
        ]
    )

    frame = manager.writes[0]["frame"]
    assert str(frame["nullable_metric"].dtype) == "Int64"
    assert str(frame["nullable_label"].dtype) == "string"
    assert frame["nullable_metric"].isna().tolist() == [False, True]
    assert frame["nullable_label"].isna().tolist() == [True, False]


@pytest.mark.unit
def test_persist_matches_all_clear_batches_replace_each_table_only_once() -> None:
    manager = RecordingManager()
    manager.columns["fbref_match_events"] = {"match_id": "VARCHAR"}
    manager.tables[("bronze", "fbref_match_events")] = pa.Table.from_pylist(
        [{"match_id": "match-a"}, {"match_id": "match-b"}],
        schema=columns_map_to_arrow_schema({"match_id": "VARCHAR"}),
    )

    counts = typed.FBrefTypedBronzeWriter(manager).persist_matches(
        [
            _match_item(
                match_id,
                {
                    "match_events": DatasetParseResult(
                        "match_events", DatasetStatus.EMPTY
                    )
                },
            )
            for match_id in ("match-a", "match-b")
        ]
    )

    assert counts == [{"match_events": 0}, {"match_events": 0}]
    event_calls = [
        call for call in manager.writes if call["table"] == "fbref_match_events"
    ]
    assert len(event_calls) == 2
    assert all(
        call["mode"] == "replace_scope" and call["frame"].empty
        for call in event_calls
    )
    assert [call["scope_filter"] for call in event_calls] == [
        {"match_id": "match-a"},
        {"match_id": "match-b"},
    ]
    assert manager.writes[-1]["table"] == "fbref_dataset_availability"


@pytest.mark.unit
def test_persist_matches_validates_late_item_before_first_write() -> None:
    manager = RecordingManager()
    unsafe = _match_item(
        "unsafe-match",
        {
            "match_events": DatasetParseResult(
                "match_events", DatasetStatus.ERROR
            )
        },
    )

    with pytest.raises(MatchPageParseError):
        typed.FBrefTypedBronzeWriter(manager).persist_matches(
            [_match_item("valid-match"), unsafe]
        )

    assert manager.writes == []
    assert manager.table_exists_calls == []
    assert manager.create_calls == []


@pytest.mark.unit
def test_persist_matches_materializes_late_dataset_before_first_write(
    monkeypatch,
) -> None:
    manager = RecordingManager()
    writer = typed.FBrefTypedBronzeWriter(manager)
    original_decorate = writer._decorate

    def fail_late_decorate(frame, *, dataset, **kwargs):
        if dataset == "match_player_stats":
            raise TypeError("injected late dtype failure")
        return original_decorate(frame, dataset=dataset, **kwargs)

    monkeypatch.setattr(writer, "_decorate", fail_late_decorate)
    item = _match_item(
        "materialize-first",
        {
            "match_events": DatasetParseResult(
                "match_events",
                DatasetStatus.AVAILABLE,
                frame=pd.DataFrame({"match_id": ["materialize-first"]}),
            ),
            "match_player_stats": DatasetParseResult(
                "match_player_stats",
                DatasetStatus.AVAILABLE,
                frame=pd.DataFrame({"match_id": ["materialize-first"]}),
            ),
        },
    )

    with pytest.raises(TypeError, match="late dtype failure"):
        writer.persist_matches([item])

    assert manager.writes == []
    assert manager.table_exists_calls == []
    assert manager.create_calls == []


@pytest.mark.unit
def test_persist_matches_preflights_late_arrow_schema_before_first_write() -> None:
    manager = RecordingManager()
    duplicate_columns = pd.DataFrame(
        [["materialize-first", "materialize-first"]],
        columns=["match_id", "match_id"],
    )
    item = _match_item(
        "materialize-first",
        {
            "match_events": DatasetParseResult(
                "match_events",
                DatasetStatus.AVAILABLE,
                frame=pd.DataFrame({"match_id": ["materialize-first"]}),
            ),
            "match_player_stats": DatasetParseResult(
                "match_player_stats",
                DatasetStatus.AVAILABLE,
                frame=duplicate_columns,
            ),
        },
    )

    with pytest.raises(ValueError, match="Duplicate column names"):
        typed.FBrefTypedBronzeWriter(manager).persist_matches([item])

    assert manager.writes == []
    assert manager.table_exists_calls == []
    assert manager.create_calls == []


@pytest.mark.unit
def test_persist_matches_preflights_all_target_schemas_before_live_write() -> None:
    class LateSchemaFailureManager(RecordingManager):
        def get_table_columns(self, schema, table):
            if table == "fbref_match_player_stats":
                raise RuntimeError("injected late DESCRIBE failure")
            return super().get_table_columns(schema, table)

    manager = LateSchemaFailureManager()
    item = _match_item(
        "schema-preflight",
        {
            "match_events": DatasetParseResult(
                "match_events",
                DatasetStatus.AVAILABLE,
                frame=pd.DataFrame({"match_id": ["schema-preflight"]}),
            ),
            "match_player_stats": DatasetParseResult(
                "match_player_stats",
                DatasetStatus.AVAILABLE,
                frame=pd.DataFrame({"match_id": ["schema-preflight"]}),
            ),
        },
    )

    with pytest.raises(RuntimeError, match="late DESCRIBE failure"):
        typed.FBrefTypedBronzeWriter(manager).persist_matches([item])

    assert manager.writes == []
    assert manager.create_calls == [
        "fbref_match_events",
        "fbref_match_player_stats",
    ]


@pytest.mark.unit
def test_persist_matches_preflights_late_target_value_coercion() -> None:
    manager = RecordingManager()
    secret = "secret-sentinel-do-not-expose"
    manager.columns["fbref_match_events"] = {"match_id": "VARCHAR"}
    manager.columns["fbref_match_player_stats"] = {
        "match_id": "VARCHAR",
        "numeric_metric": "BIGINT",
    }
    item = _match_item(
        "value-preflight",
        {
            "match_events": DatasetParseResult(
                "match_events",
                DatasetStatus.AVAILABLE,
                frame=pd.DataFrame({"match_id": ["value-preflight"]}),
            ),
            "match_player_stats": DatasetParseResult(
                "match_player_stats",
                DatasetStatus.AVAILABLE,
                frame=pd.DataFrame(
                    {
                        "match_id": ["value-preflight"],
                        "numeric_metric": [secret],
                    }
                ),
            ),
        },
    )

    with pytest.raises(ValueError) as captured:
        typed.FBrefTypedBronzeWriter(manager).persist_matches([item])

    assert "numeric_metric" in str(captured.value)
    assert "BIGINT" in str(captured.value)
    assert secret not in str(captured.value)
    assert manager.writes == []

    # Also reject Unicode non-ASCII digits (e.g. "²") and int64 overflow before any write.
    for bad_int in ("²", "2²", 1e25, "99999999999999999999999"):
        bad_item = _match_item(
            "value-preflight",
            {
                "match_events": DatasetParseResult(
                    "match_events",
                    DatasetStatus.AVAILABLE,
                    frame=pd.DataFrame({"match_id": ["value-preflight"]}),
                ),
                "match_player_stats": DatasetParseResult(
                    "match_player_stats",
                    DatasetStatus.AVAILABLE,
                    frame=pd.DataFrame(
                        {
                            "match_id": ["value-preflight"],
                            "numeric_metric": [bad_int],
                        }
                    ),
                ),
            },
        )
        with pytest.raises(ValueError) as bad_exc:
            typed.FBrefTypedBronzeWriter(manager).persist_matches([bad_item])
        assert "numeric_metric" in str(bad_exc.value)
        assert "BIGINT" in str(bad_exc.value)
        assert "²" not in str(bad_exc.value)
        assert manager.writes == []

    for overflow_int in (2**63, -(2**63) - 1):
        with pytest.raises(ValueError, match="out of range"):
            typed._validate_scalar_for_field(
                overflow_int, pa.field("numeric_metric", pa.int64())
            )


@pytest.mark.unit
@pytest.mark.parametrize(
    "clear_columns",
    [
        {},
        {"match_id": "BIGINT"},
    ],
    ids=["missing-match-id", "non-textual-match-id"],
)
def test_persist_matches_preflights_late_clear_delete_column_contract(
    clear_columns,
) -> None:
    manager = RecordingManager()
    manager.columns["fbref_match_events"] = {"match_id": "VARCHAR"}
    manager.columns["fbref_match_player_stats"] = dict(clear_columns)
    item = _match_item(
        "clear-preflight",
        {
            "match_events": DatasetParseResult(
                "match_events",
                DatasetStatus.AVAILABLE,
                frame=pd.DataFrame({"match_id": ["clear-preflight"]}),
            ),
            "match_player_stats": DatasetParseResult(
                "match_player_stats", DatasetStatus.EMPTY
            ),
        },
    )

    with pytest.raises(
        typed.TypedBronzePersistenceError,
        match="textual match_id",
    ):
        typed.FBrefTypedBronzeWriter(manager).persist_matches([item])

    assert manager.writes == []


@pytest.mark.unit
def test_persist_matches_requires_textual_availability_delete_columns() -> None:
    manager = RecordingManager()
    manager.columns["fbref_match_events"] = {"match_id": "VARCHAR"}
    manager.columns[typed.MATCH_AVAILABILITY_TABLE] = {
        "match_id": "VARCHAR",
        "dataset": "BIGINT",
    }

    with pytest.raises(
        typed.TypedBronzePersistenceError,
        match="textual dataset",
    ):
        typed.FBrefTypedBronzeWriter(manager).persist_matches(
            [_match_item("availability-contract")]
        )

    assert manager.writes == []


@pytest.mark.unit
def test_compatibility_alias_is_projection_not_an_allowlist() -> None:
    known = typed.TypedSourceContext(
        source_competition_id="9",
        source_season_id="2025-2026",
    )
    unknown = typed.TypedSourceContext(
        source_competition_id="opaque-cup-id",
        source_season_id="edition-final",
        competition_name="Source Cup",
    )

    assert known.league == "ENG-Premier League"
    assert known.season == 2025
    assert unknown.league == "Source Cup"
    assert unknown.season is None
    assert typed.compatibility_league_alias("not-configured") == (
        "FBREF-not-configured"
    )


@pytest.mark.unit
def test_schedule_parse_and_retry_are_source_idempotent() -> None:
    context = typed.TypedSourceContext(
        source_competition_id="new-cup",
        source_season_id="edition-42",
        competition_name="New Cup",
        compatibility_season=2025,
    )
    parsed = typed.parse_schedule_html(SCHEDULE_HTML.encode(), context=context)

    assert parsed.status == DatasetStatus.AVAILABLE
    assert parsed.frame is not None
    assert parsed.frame.loc[0, "match_url"] == (
        "/en/matches/abcdef12/Alpha-Beta"
    )
    assert parsed.frame.loc[0, "league"] == "New Cup"
    assert parsed.frame.loc[0, "source_competition_id"] == "new-cup"
    assert parsed.frame.loc[0, "source_season_id"] == "edition-42"

    manager = RecordingManager()
    writer = typed.FBrefTypedBronzeWriter(manager)
    first = writer.persist_schedule(
        parsed,
        context=context,
        run_id="run-1",
        target_identity="schedule:new-cup:edition-42",
    )
    second = writer.persist_schedule(
        parsed,
        context=context,
        run_id="run-1-retry",
        target_identity="schedule:new-cup:edition-42",
    )

    assert first == second == {"schedule": 1}
    assert [call["table"] for call in manager.writes] == [
        "fbref_schedule",
        "fbref_schedule",
    ]
    assert all(call["mode"] == "replace_scope" for call in manager.writes)
    assert (
        manager.writes[0]["scope_filter"]
        == manager.writes[1]["scope_filter"]
        == {
            "league": "New Cup",
            "season": 2025,
            "source_competition_id": "new-cup",
            "source_season_id": "edition-42",
        }
    )
    assert manager.writes[0]["batch_id"] != manager.writes[1]["batch_id"]
    assert manager.table_exists_calls == ["fbref_schedule"]
    assert manager.create_calls == ["fbref_schedule"]
    assert manager.get_columns_calls == ["fbref_schedule"]
    assert manager.writes[0]["target_column_types"] == manager.writes[1][
        "target_column_types"
    ]


@pytest.mark.unit
def test_typed_writer_caches_existing_schema_and_adds_new_columns() -> None:
    manager = RecordingManager()
    manager.columns["fbref_probe"] = {
        "league": "VARCHAR",
        "season": "BIGINT",
        "value": "BIGINT",
    }
    writer = typed.FBrefTypedBronzeWriter(manager)
    original = pd.DataFrame(
        {"league": ["L"], "season": [2025], "value": [1]}
    )

    first = writer._ensure_table("fbref_probe", original)
    second = writer._ensure_table("fbref_probe", original)

    assert first == second
    assert manager.table_exists_calls == ["fbref_probe"]
    assert manager.get_columns_calls == ["fbref_probe"]
    assert manager.add_calls == []

    expanded = original.assign(new_metric=2.5)
    evolved = writer._ensure_table("fbref_probe", expanded)
    writer._ensure_table("fbref_probe", expanded)

    assert manager.add_calls == [("fbref_probe", "new_metric", "DOUBLE")]
    assert evolved["new_metric"] == "DOUBLE"
    assert manager.get_columns_calls == ["fbref_probe"]


@pytest.mark.unit
def test_typed_writer_describes_after_masked_false_existence_probe() -> None:
    class MaskedFalseManager(RecordingManager):
        def table_exists(self, schema: str, table: str) -> bool:
            assert schema == "bronze"
            self.table_exists_calls.append(table)
            return False

        def create_iceberg_table(
            self,
            schema: str,
            table: str,
            columns: dict[str, str],
            partition_columns=None,
        ) -> None:
            assert schema == "bronze"
            self.create_calls.append(table)
            # Model CREATE IF NOT EXISTS against a table that was present even
            # though the preceding metadata query transiently failed.
            if table not in self.columns:
                self.columns[table] = dict(columns)

    manager = MaskedFalseManager()
    manager.columns["fbref_probe"] = {
        "league": "VARCHAR",
        "season": "VARCHAR",
        "value": "DOUBLE",
    }
    writer = typed.FBrefTypedBronzeWriter(manager)
    frame = pd.DataFrame(
        {"league": ["L"], "season": [2025], "value": [1]}
    )

    installed = writer._ensure_table("fbref_probe", frame)

    assert manager.create_calls == ["fbref_probe"]
    assert manager.get_columns_calls == ["fbref_probe"]
    assert installed["season"] == "VARCHAR"
    assert installed["value"] == "DOUBLE"
    assert manager.add_calls == []


@pytest.mark.unit
def test_typed_writer_does_not_cache_failed_create_or_add() -> None:
    manager = RecordingManager()
    manager.fail_create_count = 1
    writer = typed.FBrefTypedBronzeWriter(manager)
    frame = pd.DataFrame(
        {"league": ["L"], "season": [2025], "value": [1]}
    )

    with pytest.raises(RuntimeError, match="CREATE failure"):
        writer._ensure_table("fbref_retry", frame)
    writer._ensure_table("fbref_retry", frame)

    assert manager.table_exists_calls == ["fbref_retry", "fbref_retry"]
    assert manager.create_calls == ["fbref_retry", "fbref_retry"]

    manager.fail_add_count = 1
    expanded = frame.assign(new_metric=2)
    with pytest.raises(RuntimeError, match="ALTER failure"):
        writer._ensure_table("fbref_retry", expanded)
    writer._ensure_table("fbref_retry", expanded)

    assert manager.add_calls[-2:] == [
        ("fbref_retry", "new_metric", "BIGINT"),
        ("fbref_retry", "new_metric", "BIGINT"),
    ]


@pytest.mark.unit
def test_typed_writer_rechecks_existence_after_failed_describe() -> None:
    manager = RecordingManager()
    manager.columns["fbref_retry"] = {
        "league": "VARCHAR",
        "season": "BIGINT",
        "value": "BIGINT",
    }
    manager.fail_describe_count = 1
    writer = typed.FBrefTypedBronzeWriter(manager)
    frame = pd.DataFrame(
        {"league": ["L"], "season": [2025], "value": [1]}
    )

    with pytest.raises(RuntimeError, match="DESCRIBE failure"):
        writer._ensure_table("fbref_retry", frame)
    writer._ensure_table("fbref_retry", frame)

    assert manager.table_exists_calls == ["fbref_retry", "fbref_retry"]
    assert manager.get_columns_calls == ["fbref_retry", "fbref_retry"]


@pytest.mark.unit
def test_tournament_schedule_unions_group_and_knockout_tables() -> None:
    html = """
    <html><body>
      <table id="sched_group"><thead><tr>
        <th data-stat="date">Date</th><th data-stat="home_team">Home</th>
        <th data-stat="away_team">Away</th><th data-stat="match_report">Report</th>
      </tr></thead><tbody><tr>
        <th data-stat="date">2024-06-01</th><td data-stat="home_team">A</td>
        <td data-stat="away_team">B</td><td data-stat="match_report">
          <a href="/en/matches/aaaaaaaa/group">Match Report</a></td>
      </tr></tbody></table>
      <table id="sched_knockout"><thead><tr>
        <th data-stat="date">Date</th><th data-stat="home_team">Home</th>
        <th data-stat="away_team">Away</th><th data-stat="match_report">Report</th>
      </tr></thead><tbody><tr>
        <th data-stat="date">2024-06-15</th><td data-stat="home_team">C</td>
        <td data-stat="away_team">D</td><td data-stat="match_report">
          <a href="/en/matches/bbbbbbbb/final">Match Report</a></td>
      </tr></tbody></table>
    </body></html>
    """
    context = typed.TypedSourceContext("cup", "2024")

    parsed = typed.parse_schedule_html(html, context=context)

    assert parsed.status == DatasetStatus.AVAILABLE
    assert parsed.frame is not None
    assert set(parsed.frame["match_url"]) == {
        "/en/matches/aaaaaaaa/group",
        "/en/matches/bbbbbbbb/final",
    }


@pytest.mark.unit
@pytest.mark.parametrize(
    "status",
    [
        DatasetStatus.EMPTY,
        DatasetStatus.RESTRICTED,
        DatasetStatus.NOT_APPLICABLE,
    ],
)
def test_empty_like_schedule_replaces_source_partition_with_zero_rows(
    status,
) -> None:
    context = typed.TypedSourceContext("9", "2025-2026")
    manager = RecordingManager()
    manager.columns["fbref_schedule"] = {
        "league": "VARCHAR",
        "season": "BIGINT",
    }
    parsed = DatasetParseResult(dataset="schedule", status=status)

    counts = typed.FBrefTypedBronzeWriter(manager).persist_schedule(
        parsed,
        context=context,
        run_id="empty-schedule",
        target_identity="schedule:9:2025-2026",
    )

    assert counts == {"schedule": 0}
    assert len(manager.writes) == 1
    call = manager.writes[0]
    assert call["table"] == "fbref_schedule"
    assert call["frame"].empty
    assert call["mode"] == "replace_scope"
    assert call["scope_filter"] == {
        "league": "ENG-Premier League",
        "season": 2025,
        "source_competition_id": "9",
        "source_season_id": "2025-2026",
    }
    assert manager.columns["fbref_schedule"] == {
        "league": "VARCHAR",
        "season": "BIGINT",
        "source_competition_id": "VARCHAR",
        "source_season_id": "VARCHAR",
    }


@pytest.mark.unit
def test_empty_schedule_with_absent_table_is_successful_zero() -> None:
    context = typed.TypedSourceContext("9", "2025-2026")
    manager = RecordingManager()

    counts = typed.FBrefTypedBronzeWriter(manager).persist_schedule(
        DatasetParseResult("schedule", DatasetStatus.EMPTY),
        context=context,
        run_id="empty-schedule",
        target_identity="schedule:9:2025-2026",
    )

    assert counts == {"schedule": 0}
    assert manager.writes == []

    # Negative existence is cached per writer instance to avoid repeated 404 probes
    # for optional/absent tables such as fbref_shot_events across match batches.
    writer = typed.FBrefTypedBronzeWriter(manager)
    empty = DatasetParseResult("schedule", DatasetStatus.EMPTY)
    writer.persist_schedule(
        empty,
        context=context,
        run_id="empty-schedule-1",
        target_identity="schedule:9:2025-2026",
    )
    writer.persist_schedule(
        empty,
        context=context,
        run_id="empty-schedule-2",
        target_identity="schedule:9:2025-2026",
    )
    assert manager.table_exists_calls == [
        "fbref_schedule",
        "fbref_schedule",
    ]


@pytest.mark.unit
def test_empty_typed_replacement_caches_positive_table_metadata() -> None:
    context = typed.TypedSourceContext("9", "2025-2026")
    manager = RecordingManager()
    manager.columns["fbref_schedule"] = {
        "league": "VARCHAR",
        "season": "BIGINT",
        "source_competition_id": "VARCHAR",
        "source_season_id": "VARCHAR",
    }
    writer = typed.FBrefTypedBronzeWriter(manager)
    empty = DatasetParseResult("schedule", DatasetStatus.EMPTY)

    for run_id in ("empty-1", "empty-2"):
        writer.persist_schedule(
            empty,
            context=context,
            run_id=run_id,
            target_identity="schedule:9:2025-2026",
        )

    assert manager.table_exists_calls == ["fbref_schedule"]
    assert manager.get_columns_calls == ["fbref_schedule"]
    assert len(manager.writes) == 2


@pytest.mark.unit
@pytest.mark.parametrize("status", [DatasetStatus.ERROR, "unknown"])
def test_schedule_error_or_unknown_never_deletes_live_rows(status) -> None:
    context = typed.TypedSourceContext("9", "2025-2026")
    manager = RecordingManager()
    manager.columns["fbref_schedule"] = {"league": "VARCHAR"}

    with pytest.raises(typed.TypedBronzePersistenceError):
        typed.FBrefTypedBronzeWriter(manager).persist_schedule(
            DatasetParseResult("schedule", status),
            context=context,
            run_id="unsafe-schedule",
            target_identity="schedule:9:2025-2026",
        )

    assert manager.writes == []


@pytest.mark.unit
def test_opaque_season_keeps_nullable_bigint_legacy_contract() -> None:
    context = typed.TypedSourceContext("opaque-comp", "opaque-season")
    parsed = typed.parse_schedule_html(SCHEDULE_HTML, context=context)

    assert parsed.frame is not None
    assert str(parsed.frame["season"].dtype) == "Int64"
    assert parsed.frame["season"].isna().all()

    manager = RecordingManager()
    typed.FBrefTypedBronzeWriter(manager).persist_schedule(
        parsed,
        context=context,
        run_id="opaque-run",
        target_identity="opaque-target",
    )
    assert manager.columns["fbref_schedule"]["season"] == "BIGINT"


@pytest.mark.unit
def test_match_compatibility_tables_commit_availability_marker_last() -> None:
    html = gzip.decompress(MATCH_FIXTURE.read_bytes())
    context = typed.TypedSourceContext(
        source_competition_id="9",
        source_season_id="2025-2026",
    )
    enabled = {
        "match_events",
        "lineups",
        "match_team_stats",
        "match_player_stats",
    }
    parsed = typed.parse_match_html(
        html,
        match_id="0701e218",
        context=context,
        enabled_datasets=enabled,
    )

    assert not parsed.has_errors
    assert parsed.datasets["match_player_stats"].frame is not None
    player_frame = parsed.datasets["match_player_stats"].frame
    assert set(player_frame["source_competition_id"]) == {"9"}
    assert set(player_frame["source_season_id"]) == {"2025-2026"}

    manager = RecordingManager()
    writer = typed.FBrefTypedBronzeWriter(manager)
    counts = writer.persist_match(
        parsed,
        match_id="0701e218",
        context=context,
        run_id="match-run",
        target_identity="match:0701e218",
    )

    assert counts["match_player_stats"] == len(player_frame)
    assert manager.writes[-2]["table"] == "fbref_match_player_stats"
    assert manager.writes[-1]["table"] == "fbref_dataset_availability"
    assert all(
        call["mode"] == "append" and call["batch_id"] == "match-run"
        for call in manager.writes
    )

    manager.writes.clear()
    writer.persist_match(
        parsed,
        match_id="0701e218",
        context=context,
        run_id="match-run-replay",
        target_identity="match:0701e218",
    )
    assert all(
        call["scope_filter"]
        == {
            "league": "ENG-Premier League",
            "season": 2025,
            "match_id": "0701e218",
        }
        for call in manager.writes
    )
    assert manager.writes[-1]["mode"] == "upsert_scope"


@pytest.mark.unit
def test_match_parser_miss_preserves_all_live_match_tables(monkeypatch) -> None:
    html = gzip.decompress(MATCH_FIXTURE.read_bytes())
    context = typed.TypedSourceContext("9", "2025-2026")
    monkeypatch.setattr(match_parser, "parse_lineup_table", lambda *_a, **_k: None)

    parsed = typed.parse_match_html(
        html,
        match_id="0701e218",
        context=context,
        enabled_datasets={"lineups", "match_player_stats"},
        require_player_contract=False,
    )
    manager = RecordingManager()
    manager.columns["fbref_lineups"] = {"match_id": "VARCHAR"}
    manager.columns["fbref_match_player_stats"] = {"match_id": "VARCHAR"}

    assert parsed.datasets["lineups"].status == DatasetStatus.ERROR
    assert parsed.datasets["lineups"].reason == "scored_match_incomplete"
    with pytest.raises(MatchPageParseError):
        typed.FBrefTypedBronzeWriter(manager).persist_match(
            parsed,
            match_id="0701e218",
            context=context,
            run_id="schema-drift",
            target_identity="match:0701e218",
        )
    assert manager.writes == []


@pytest.mark.unit
def test_explicit_empty_events_container_is_safe_empty() -> None:
    parsed = match_parser.parse_match_html(
        "<html><body><div id='events_wrap'></div></body></html>",
        match_id="empty-events",
        league="ENG-Premier League",
        season=2025,
        enabled_datasets={"match_events"},
        require_player_contract=False,
    )

    assert parsed.status == DatasetStatus.AVAILABLE
    assert parsed.datasets["match_events"].status == DatasetStatus.EMPTY


@pytest.mark.unit
def test_empty_event_columns_are_a_source_gap_not_schema_drift() -> None:
    parsed = match_parser.parse_match_html(
        EMPTY_PLAYOFF_MATCH_HTML,
        match_id="5492b4b4",
        league="GER-Bundesliga",
        season=2017,
        enabled_datasets={"match_events"},
        require_player_contract=False,
    )

    assert parsed.status == DatasetStatus.AVAILABLE
    assert parsed.datasets["match_events"].status == DatasetStatus.EMPTY


@pytest.mark.unit
def test_populated_event_column_that_parses_to_nothing_is_still_drift() -> None:
    parsed = match_parser.parse_match_html(
        SCORED_EVENT_MATCH_HTML,
        match_id="scored-events",
        league="GER-Bundesliga",
        season=2017,
        enabled_datasets={"match_events"},
        require_player_contract=False,
        parser_overrides={"match_events": lambda *_a, **_k: None},
    )

    assert parsed.datasets["match_events"].status == DatasetStatus.ERROR
    assert parsed.datasets["match_events"].reason == "source_container_unparsed"


@pytest.mark.unit
def test_published_but_empty_player_tables_are_empty_not_a_contract_failure() -> None:
    parsed = match_parser.parse_match_html(
        EMPTY_PLAYOFF_MATCH_HTML,
        match_id="5492b4b4",
        league="GER-Bundesliga",
        season=2017,
        enabled_datasets={"match_player_stats", "match_team_stats"},
        require_player_contract=True,
    )

    assert not parsed.has_errors
    assert parsed.datasets["match_player_stats"].status == DatasetStatus.EMPTY
    assert parsed.datasets["match_team_stats"].status == DatasetStatus.AVAILABLE


@pytest.mark.unit
def test_unpublished_player_tables_still_fail_the_required_contract() -> None:
    parsed = match_parser.parse_match_html(
        "<html><body><div id='team_stats'>Possession</div></body></html>",
        match_id="no-player-tables",
        league="GER-Bundesliga",
        season=2017,
        enabled_datasets={"match_player_stats"},
        require_player_contract=True,
    )

    assert parsed.datasets["match_player_stats"].status == DatasetStatus.ERROR
    assert (
        parsed.datasets["match_player_stats"].reason
        == "required_dataset_contract_failed"
    )


@pytest.mark.unit
def test_populated_player_tables_that_parse_to_nothing_fail_the_contract() -> None:
    html = gzip.decompress(MATCH_FIXTURE.read_bytes())
    parsed = match_parser.parse_match_html(
        html,
        match_id="0701e218",
        league="ENG-Premier League",
        season=2025,
        enabled_datasets={"match_player_stats"},
        require_player_contract=True,
        parser_overrides={"match_player_stats": lambda *_a, **_k: None},
    )

    assert parsed.datasets["match_player_stats"].status == DatasetStatus.ERROR
    assert (
        parsed.datasets["match_player_stats"].reason
        == "required_dataset_contract_failed"
    )


@pytest.mark.unit
def test_persistence_failure_never_writes_player_completion_marker() -> None:
    html = gzip.decompress(MATCH_FIXTURE.read_bytes())
    context = typed.TypedSourceContext("9", "2025-2026")
    parsed = typed.parse_match_html(
        html,
        match_id="0701e218",
        context=context,
        enabled_datasets={
            "match_events",
            "lineups",
            "match_player_stats",
        },
    )
    manager = RecordingManager(fail_table="fbref_lineups")
    writer = typed.FBrefTypedBronzeWriter(manager)

    with pytest.raises(RuntimeError, match="injected failure"):
        writer.persist_match(
            parsed,
            match_id="0701e218",
            context=context,
            run_id="failed-run",
            target_identity="match:0701e218",
        )

    assert manager.writes
    assert manager.writes[-1]["table"] == "fbref_match_events"
    assert not any(
        call["table"] == "fbref_match_player_stats"
        for call in manager.writes
    )


@pytest.mark.unit
@pytest.mark.parametrize("unsafe_status", [DatasetStatus.ERROR, "unknown"])
def test_match_error_or_unknown_is_rejected_before_any_write(
    unsafe_status,
) -> None:
    context = typed.TypedSourceContext("9", "2025-2026")
    parsed = MatchParseResult(
        parser_version="test",
        parsed_at="2026-07-12T00:00:00+00:00",
        status=DatasetStatus.AVAILABLE,
        datasets={
            "lineups": DatasetParseResult(
                "lineups",
                DatasetStatus.AVAILABLE,
                frame=pd.DataFrame({"match_id": ["unsafe-match"]}),
            ),
            "match_events": DatasetParseResult(
                "match_events", unsafe_status
            ),
            "match_player_stats": DatasetParseResult(
                "match_player_stats", DatasetStatus.EMPTY
            ),
        },
    )
    manager = RecordingManager()
    for table in typed.MATCH_DATASET_TABLES.values():
        manager.columns[table] = {"match_id": "VARCHAR"}
    for table in ("fbref_lineups", "fbref_match_player_stats"):
        manager.tables[("bronze", table)] = pa.Table.from_pylist(
            [{"match_id": "scoped-match"}],
            schema=columns_map_to_arrow_schema({"match_id": "VARCHAR"}),
        )

    with pytest.raises(
        (MatchPageParseError, typed.TypedBronzePersistenceError)
    ):
        typed.FBrefTypedBronzeWriter(manager).persist_match(
            parsed,
            match_id="unsafe-match",
            context=context,
            run_id="unsafe-match-run",
            target_identity="match:unsafe-match",
        )

    assert manager.writes == []


@pytest.mark.unit
def test_empty_match_replaces_each_dataset_and_availability_last() -> None:
    context = typed.TypedSourceContext("9", "2025-2026")
    datasets = {
        name: DatasetParseResult(name, DatasetStatus.EMPTY)
        for name in typed.MATCH_DATASET_TABLES
    }
    parsed = MatchParseResult(
        parser_version="test",
        parsed_at="2026-07-12T00:00:00+00:00",
        status=DatasetStatus.AVAILABLE,
        datasets=datasets,
    )
    manager = RecordingManager()
    # One absent table proves that an already-empty dataset is also success.
    for name, table in typed.MATCH_DATASET_TABLES.items():
        if name != "match_officials":
            manager.columns[table] = {"match_id": "VARCHAR"}
            manager.tables[("bronze", table)] = pa.Table.from_pylist(
                [{"match_id": "empty-match"}],
                schema=columns_map_to_arrow_schema({"match_id": "VARCHAR"}),
            )

    counts = typed.FBrefTypedBronzeWriter(manager).persist_match(
        parsed,
        match_id="empty-match",
        context=context,
        run_id="empty-match-run",
        target_identity="match:empty-match",
    )

    assert counts == {name: 0 for name in typed.MATCH_DATASET_TABLES}
    assert all(
        call["scope_filter"] == {"match_id": "empty-match"}
        for call in manager.writes[:-1]
    )
    assert manager.writes[-1]["mode"] == "append"
    assert not any(
        call["table"] == "fbref_match_officials"
        for call in manager.writes
    )
    assert manager.writes[-2]["table"] == "fbref_match_player_stats"
    assert manager.writes[-1]["table"] == "fbref_dataset_availability"


@pytest.mark.unit
def test_available_lineup_and_empty_player_stats_commit_in_safe_order() -> None:
    context = typed.TypedSourceContext("9", "2025-2026")
    parsed = MatchParseResult(
        parser_version="test",
        parsed_at="2026-07-12T00:00:00+00:00",
        status=DatasetStatus.AVAILABLE,
        datasets={
            "lineups": DatasetParseResult(
                "lineups",
                DatasetStatus.AVAILABLE,
                frame=pd.DataFrame({"match_id": ["mixed-match"]}),
            ),
            "match_player_stats": DatasetParseResult(
                "match_player_stats", DatasetStatus.EMPTY
            ),
        },
    )
    manager = RecordingManager()
    manager.columns["fbref_lineups"] = {"match_id": "VARCHAR"}
    manager.columns["fbref_match_player_stats"] = {
        "match_id": "VARCHAR"
    }
    manager.tables[("bronze", "fbref_match_player_stats")] = pa.Table.from_pylist(
        [{"match_id": "mixed-match"}],
        schema=columns_map_to_arrow_schema({"match_id": "VARCHAR"}),
    )

    counts = typed.FBrefTypedBronzeWriter(manager).persist_match(
        parsed,
        match_id="mixed-match",
        context=context,
        run_id="mixed-match-run",
        target_identity="match:mixed-match",
    )

    assert counts == {"lineups": 1, "match_player_stats": 0}
    assert [call["table"] for call in manager.writes] == [
        "fbref_lineups",
        "fbref_match_player_stats",
        "fbref_dataset_availability",
    ]
    assert manager.writes[-2]["frame"].empty


@pytest.mark.unit
def test_match_does_not_clear_disabled_or_unparsed_datasets() -> None:
    context = typed.TypedSourceContext("9", "2025-2026")
    parsed = MatchParseResult(
        parser_version="test",
        parsed_at="2026-07-12T00:00:00+00:00",
        status=DatasetStatus.AVAILABLE,
        datasets={
            "lineups": DatasetParseResult("lineups", DatasetStatus.EMPTY),
            "match_managers": DatasetParseResult(
                "match_managers",
                DatasetStatus.NOT_APPLICABLE,
                reason="dataset_not_requested",
            ),
            "match_player_stats": DatasetParseResult(
                "match_player_stats", DatasetStatus.EMPTY
            ),
        },
    )
    manager = RecordingManager()
    for table in typed.MATCH_DATASET_TABLES.values():
        manager.columns[table] = {"match_id": "VARCHAR"}
    for table in ("fbref_lineups", "fbref_match_player_stats"):
        manager.tables[("bronze", table)] = pa.Table.from_pylist(
            [{"match_id": "scoped-match"}],
            schema=columns_map_to_arrow_schema({"match_id": "VARCHAR"}),
        )

    counts = typed.FBrefTypedBronzeWriter(manager).persist_match(
        parsed,
        match_id="scoped-match",
        context=context,
        run_id="scoped-match-run",
        target_identity="match:scoped-match",
    )

    assert counts == {"lineups": 0, "match_player_stats": 0}
    assert [call["table"] for call in manager.writes] == [
        "fbref_lineups",
        "fbref_match_player_stats",
        "fbref_dataset_availability",
    ]
    availability_call = manager.writes[-1]
    availability = availability_call["frame"]
    assert set(availability["dataset"]) == {
        "lineups", "match_player_stats"
    }
    assert availability_call["mode"] == "append"
    assert availability_call["natural_key"] == ()


@pytest.mark.unit
def test_missing_optional_player_stats_uses_independent_completion() -> None:
    context = typed.TypedSourceContext("9", "2025-2026")
    parsed = MatchParseResult(
        parser_version="test",
        parsed_at="2026-07-12T00:00:00+00:00",
        status=DatasetStatus.AVAILABLE,
        datasets={
            "match_events": DatasetParseResult(
                "match_events",
                DatasetStatus.NOT_APPLICABLE,
                reason="source_container_not_published",
            ),
            "match_player_stats": DatasetParseResult(
                "match_player_stats",
                DatasetStatus.NOT_APPLICABLE,
                reason="source_container_not_published",
            ),
        },
    )
    manager = RecordingManager()

    counts = typed.FBrefTypedBronzeWriter(manager).persist_match(
        parsed,
        match_id="optional-match",
        context=context,
        run_id="optional-run",
        target_identity="match:optional-match",
    )

    assert counts == {}
    assert [call["table"] for call in manager.writes] == [
        "fbref_dataset_availability"
    ]
    assert set(manager.writes[0]["frame"]["dataset"]) == {
        "match_events", "match_player_stats"
    }


@pytest.mark.unit
def test_empty_match_failure_propagates_before_completion_replacement() -> None:
    context = typed.TypedSourceContext("9", "2025-2026")
    datasets = {
        name: DatasetParseResult(name, DatasetStatus.EMPTY)
        for name in typed.MATCH_DATASET_TABLES
    }
    parsed = MatchParseResult(
        parser_version="test",
        parsed_at="2026-07-12T00:00:00+00:00",
        status=DatasetStatus.AVAILABLE,
        datasets=datasets,
    )
    manager = RecordingManager(fail_table="fbref_lineups")
    for table in typed.MATCH_DATASET_TABLES.values():
        manager.columns[table] = {"match_id": "VARCHAR"}
        manager.tables[("bronze", table)] = pa.Table.from_pylist(
            [{"match_id": "failed-empty-match"}],
            schema=columns_map_to_arrow_schema({"match_id": "VARCHAR"}),
        )

    with pytest.raises(RuntimeError, match="injected failure"):
        typed.FBrefTypedBronzeWriter(manager).persist_match(
            parsed,
            match_id="failed-empty-match",
            context=context,
            run_id="failed-empty-match-run",
            target_identity="match:failed-empty-match",
        )

    assert not any(
        call["table"] == "fbref_match_player_stats"
        for call in manager.writes
    )


@pytest.mark.unit
def test_season_standard_page_reuses_existing_pure_finders() -> None:
    context = typed.TypedSourceContext(
        source_competition_id="9",
        source_season_id="2025-2026",
    )
    parsed = typed.parse_season_stats_html(
        SEASON_STATS_HTML,
        context=context,
        stat_route="standard",
    )

    assert set(parsed) == {"player_stats", "team_stats"}
    assert all(
        result.status == DatasetStatus.AVAILABLE
        for result in parsed.values()
    )
    player = parsed["player_stats"].frame
    assert player is not None
    assert player.loc[0, "Player"] == "A Player"
    assert player.loc[0, "player_id"] == "22222222"
    assert player.loc[0, "source_season_id"] == "2025-2026"

    manager = RecordingManager()
    counts = typed.FBrefTypedBronzeWriter(manager).persist_season_stats(
        parsed,
        context=context,
        run_id="season-run",
        target_identity="season-stats:9:2025-2026:standard",
    )

    assert counts == {"player_stats": 1, "team_stats": 1}
    assert {call["table"] for call in manager.writes} == {
        "fbref_player_stats",
        "fbref_team_stats",
    }
    assert all(
        call["mode"] == "replace_scope"
        and call["scope_filter"]
        == {
            "league": "ENG-Premier League",
            "season": 2025,
            "source_competition_id": "9",
            "source_season_id": "2025-2026",
        }
        for call in manager.writes
    )


@pytest.mark.unit
def test_unpublished_optional_season_tables_skip_without_deleting_live() -> None:
    context = typed.TypedSourceContext("9", "2025-2026")
    parsed = typed.parse_season_stats_html(
        """
        <html><body><main><h1>2025-2026 Premier League Stats</h1>
          <a href="/en/comps/9/history/Premier-League-Seasons">Seasons</a>
        </main></body></html>
        """,
        context=context,
        stat_route="shooting",
    )
    manager = RecordingManager()
    manager.columns["fbref_player_shooting"] = {"league": "VARCHAR"}
    manager.columns["fbref_team_shooting"] = {"league": "VARCHAR"}

    assert all(
        result.status == DatasetStatus.NOT_APPLICABLE
        for result in parsed.values()
    )
    counts = typed.FBrefTypedBronzeWriter(manager).persist_season_stats(
        parsed,
        context=context,
        run_id="missing-season-tables",
        target_identity="season:9:2025-2026:shooting",
    )
    assert counts == {}
    assert manager.writes == []


@pytest.mark.unit
def test_zero_table_source_shell_is_a_typed_contract_error() -> None:
    context = typed.TypedSourceContext("9", "2025-2026")

    parsed = typed.parse_season_stats_html(
        "<html><body><p>temporary source shell</p></body></html>",
        context=context,
        stat_route="standard",
    )

    assert all(result.status == DatasetStatus.ERROR for result in parsed.values())
    assert {
        result.reason for result in parsed.values()
    } == {"zero_table_season_identity_missing"}
    with pytest.raises(
        typed.TypedBronzePersistenceError,
        match="Refusing season persistence; parser errors",
    ):
        typed.FBrefTypedBronzeWriter(RecordingManager()).persist_season_stats(
            parsed,
            context=context,
            run_id="invalid-zero-table-shell",
            target_identity="season:9:2025-2026:standard",
        )


@pytest.mark.unit
def test_present_but_empty_season_tables_clear_exact_partition() -> None:
    html = """
    <html><body>
      <table id="stats_shooting"><thead><tr><th>Player</th></tr></thead>
        <tbody></tbody></table>
      <table id="stats_squads_shooting_for"><thead><tr><th>Squad</th></tr></thead>
        <tbody></tbody></table>
    </body></html>
    """
    context = typed.TypedSourceContext("9", "2025-2026")
    parsed = typed.parse_season_stats_html(
        html,
        context=context,
        stat_route="shooting",
    )
    manager = RecordingManager()
    manager.columns["fbref_player_shooting"] = {"league": "VARCHAR"}
    manager.columns["fbref_team_shooting"] = {"league": "VARCHAR"}

    assert all(result.status == DatasetStatus.EMPTY for result in parsed.values())
    counts = typed.FBrefTypedBronzeWriter(manager).persist_season_stats(
        parsed,
        context=context,
        run_id="empty-season-tables",
        target_identity="season:9:2025-2026:shooting",
    )

    assert counts == {"player_shooting": 0, "team_shooting": 0}
    assert len(manager.writes) == 2


@pytest.mark.unit
def test_empty_season_route_clears_only_produced_datasets() -> None:
    context = typed.TypedSourceContext("9", "2025-2026")
    parsed = {
        "player_shooting": DatasetParseResult(
            "player_shooting", DatasetStatus.EMPTY
        ),
        "team_shooting": DatasetParseResult(
            "team_shooting", DatasetStatus.RESTRICTED
        ),
    }
    manager = RecordingManager()
    manager.columns["fbref_player_shooting"] = {
        "league": "VARCHAR",
        "season": "BIGINT",
    }
    manager.columns["fbref_team_shooting"] = {
        "league": "VARCHAR",
        "season": "BIGINT",
    }
    # This dataset belongs to another route and must remain untouched.
    manager.columns["fbref_player_passing"] = {"league": "VARCHAR"}

    counts = typed.FBrefTypedBronzeWriter(manager).persist_season_stats(
        parsed,
        context=context,
        run_id="empty-shooting",
        target_identity="season-stats:9:2025-2026:shooting",
    )

    assert counts == {"player_shooting": 0, "team_shooting": 0}
    assert {call["table"] for call in manager.writes} == {
        "fbref_player_shooting",
        "fbref_team_shooting",
    }
    for table in ("fbref_player_shooting", "fbref_team_shooting"):
        assert manager.columns[table]["source_competition_id"] == "VARCHAR"
        assert manager.columns[table]["source_season_id"] == "VARCHAR"


@pytest.mark.unit
@pytest.mark.parametrize("unsafe_status", [DatasetStatus.ERROR, "unknown"])
def test_season_error_or_unknown_is_rejected_before_any_write(
    unsafe_status,
) -> None:
    context = typed.TypedSourceContext("9", "2025-2026")
    parsed = {
        "player_shooting": DatasetParseResult(
            "player_shooting",
            DatasetStatus.AVAILABLE,
            frame=pd.DataFrame({"Player": ["A Player"]}),
        ),
        "team_shooting": DatasetParseResult(
            "team_shooting", unsafe_status
        ),
    }
    manager = RecordingManager()
    manager.columns["fbref_player_shooting"] = {"Player": "VARCHAR"}
    manager.columns["fbref_team_shooting"] = {"Squad": "VARCHAR"}

    with pytest.raises(typed.TypedBronzePersistenceError):
        typed.FBrefTypedBronzeWriter(manager).persist_season_stats(
            parsed,
            context=context,
            run_id="unsafe-shooting",
            target_identity="season-stats:9:2025-2026:shooting",
        )

    assert manager.writes == []


@pytest.mark.unit
def test_module_has_no_transport_or_url_construction_dependency() -> None:
    source = inspect.getsource(typed)

    assert "url_builder" not in source
    assert "requests" not in source
    assert "FBrefFetcher" not in source
    assert "_fetch_page" not in source


@pytest.mark.unit
@pytest.mark.parametrize(
    ("stat_route", "foreign_table_id"),
    [
        ("shooting", "stats_squads_shooting_against"),
        ("passing", "stats_squads_passing_types_for"),
    ],
)
def test_foreign_team_table_is_not_published_rather_than_schema_drift(
    stat_route, foreign_table_id
) -> None:
    """The finder and the source-table probe must share one table identity.

    ``find_team_stats_table`` refuses the opponent's ``*_against`` table and
    the neighbouring ``passing_types`` route.  If ``_season_source_tables``
    still claimed those as "the source table for this dataset", the page would
    be reported as ``SeasonPageSchemaDriftError`` and
    ``FBrefPipeline._parse_typed`` would raise ``TypedBronzeError`` for the
    whole page — turning a silently wrong value into a dead wave.
    """

    html = f"""
    <html><body>
    <table id="{foreign_table_id}">
      <thead><tr><th>Squad</th><th>Gls</th></tr></thead>
      <tbody><tr>
        <th data-stat="team"><a href="/en/squads/18bb7c10/Arsenal">Arsenal</a></th>
        <td data-stat="goals">99</td>
      </tr></tbody>
    </table>
    </body></html>
    """

    parsed = typed.parse_season_stats_html(
        html,
        context=typed.TypedSourceContext("9", "2025-2026"),
        stat_route=stat_route,
    )

    team = parsed[f"team_{stat_route}"]
    assert team.status == DatasetStatus.NOT_APPLICABLE
    assert team.reason == "typed_source_table_not_published"
    assert team.error_type is None
    assert not any(
        result.status == DatasetStatus.ERROR for result in parsed.values()
    )


@pytest.mark.parametrize("score", [(2, 1), (0, 0)])
@pytest.mark.parametrize("container", ["", '<div id="events_wrap"></div><div class="lineup"></div>'])
def test_scored_match_requires_events_and_lineups_before_typed_write(score, container):
    html = ('<div class="scorebox">'
            f'<div class="score">{score[0]}</div><div class="score">{score[1]}</div>'
            '</div>' + container)
    parsed = match_parser.parse_match_html(
        html, match_id="13351335", league="test", season=2026,
        enabled_datasets={"match_events", "lineups"}, require_player_contract=False,
    )
    assert parsed.status == DatasetStatus.ERROR
    for name in ("match_events", "lineups"):
        assert parsed.datasets[name].error_type == "IncompleteMatchPageError"
    manager = RecordingManager()
    with pytest.raises(MatchPageParseError):
        typed.FBrefTypedBronzeWriter(manager).persist_match(
            parsed, match_id="13351335", context=typed.TypedSourceContext("9", "2025-2026"),
            run_id="1335", target_identity="1335",
        )
    assert manager.writes == []


def test_unscored_match_still_allows_absent_events_and_lineups():
    parsed = match_parser.parse_match_html(
        '<div class="scorebox"></div>', match_id="13351335", league="test", season=2026,
        enabled_datasets={"match_events", "lineups"}, require_player_contract=False,
    )
    assert not parsed.has_errors
    assert not parsed.has_score
    assert all(d.status == DatasetStatus.NOT_APPLICABLE for d in parsed.datasets.values())


def test_competition_source_gap_is_not_an_incomplete_match_error():
    parsed = match_parser.parse_match_html(
        '<div class="scorebox"><div class="score">1</div>'
        '<div class="score">0</div></div>',
        match_id="13351335", league="test", season=2026,
        enabled_datasets={"match_events", "lineups"},
        require_player_contract=False,
        source_unavailable_datasets={"match_events", "lineups"},
    )

    assert not parsed.has_errors
    assert parsed.has_score
    for name in ("match_events", "lineups"):
        assert parsed.datasets[name].status == DatasetStatus.NOT_APPLICABLE
        assert parsed.datasets[name].reason == match_parser.COMPETITION_SOURCE_DATASET_UNAVAILABLE


def test_competition_coverage_does_not_hide_parser_schema_drift():
    parsed = match_parser.parse_match_html(
        SCORED_EVENT_MATCH_HTML,
        match_id="scored-events", league="GER-Bundesliga", season=2017,
        enabled_datasets={"match_events"}, require_player_contract=False,
        source_unavailable_datasets={"match_events"},
        parser_overrides={"match_events": lambda *_a, **_k: None},
    )

    assert parsed.has_errors
    assert parsed.datasets["match_events"].error_type == "MatchPageSchemaDriftError"
    assert parsed.datasets["match_events"].reason == "source_container_unparsed"


TWO_TABLE_COMMENT_MATCH_HTML = """
<html><body>
<div class="scorebox">
  <div><strong><a href="/en/squads/11111111/Alpha">Alpha</a></strong></div>
  <div><strong><a href="/en/squads/22222222/Beta">Beta</a></strong></div>
</div>
<!--
<table id="stats_11111111_summary">
  <thead><tr><th>Player</th><th>Min</th></tr></thead>
  <tbody><tr>
    <td data-stat="player"><a href="/en/players/aaaaaaaa/Alpha-Player">Alpha Player</a></td>
    <td data-stat="minutes">90</td>
  </tr></tbody>
</table>
<table id="stats_22222222_summary">
  <thead><tr><th>Player</th><th>Min</th></tr></thead>
  <tbody><tr>
    <td data-stat="player"><a href="/en/players/bbbbbbbb/Beta-Player">Beta Player</a></td>
    <td data-stat="minutes">88</td>
  </tr></tbody>
</table>
-->
</body></html>
"""


def test_both_summary_tables_from_one_comment_reach_typed_match_parser():
    parsed = typed.parse_match_html(
        TWO_TABLE_COMMENT_MATCH_HTML,
        match_id="12345678",
        context=typed.TypedSourceContext("9", "2025-2026"),
        enabled_datasets={"match_player_stats"},
        require_player_contract=True,
    )

    dataset = parsed.datasets["match_player_stats"]
    assert dataset.status == DatasetStatus.AVAILABLE
    assert dataset.frame is not None
    assert dataset.frame["Player"].tolist() == ["Alpha Player", "Beta Player"]
    assert dataset.frame["Min"].tolist() == [90, 88]
    assert set(dataset.frame["team_side"]) == {"home", "away"}
    assert parsed.parser_version == "fbref-match-parser-v5"
