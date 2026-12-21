"""Tournament-season batch writer of the ESPN bronze tables (#1503, #2730).

Each ``competition_slug`` and ``season_year`` has its own logical batch and stamp.
``write_ready_batches`` publishes ready editions while holding their edition locks.
The children publish before ``espn_match``, which declares their states and is
committed only after all three child tables succeed (#1504). If a child write
fails, the old match row remains available for the next wave.

In zero-Trino mode (#2730), child tables commit per ``(competition_slug, season_year)``
via ``PyIcebergBronzeWriter`` ``replace_scope`` (preserving untouched sibling matches
in the partition) and ``espn_match`` commits via ``upsert_scope``.
``first_published_at`` of a match the batch publishes first is the moment
just before the match commit, after the children (#1505).
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import dataclass
from datetime import datetime, timezone
import re
from typing import Any, Sequence
import uuid

import pandas as pd
import pyarrow as pa

from scrapers.base.pyiceberg_writer import WriteSpec, deduplicate_rows

from .bronze_rows import BatchStamp, MatchPayload, batch_rows
from .bronze_schema import (
    BRONZE_DATABASE,
    EVENTS_TABLE,
    LINEUP_TABLE,
    MATCH_TABLE,
    NATURAL_KEYS,
    PARTITION_SPEC,
    TABLES,
    TEAM_STATS_TABLE,
)
from .trino_manager import (
    combine_or_expressions,
    ensure_pyiceberg_table,
    extract_pyiceberg_writer,
    replace_partition_events,
    replace_partitions_events,
    scan_pyiceberg_rows,
)

# Children first, the match row (the completion marker) last.
WRITE_ORDER = (LINEUP_TABLE, TEAM_STATS_TABLE, EVENTS_TABLE, MATCH_TABLE)
_PRIOR_TABLES = (MATCH_TABLE, LINEUP_TABLE, TEAM_STATS_TABLE)
_PARTITION_COLS = tuple(col for col, _ in PARTITION_SPEC)
FULL_NATURAL_KEYS: dict[str, tuple[str, ...]] = {
    table: ("competition_slug", "season_year", *keys)
    for table, keys in NATURAL_KEYS.items()
}
_DELETE_CLAUSE_RE = re.compile(
    r"^competition_slug = '((?:[^']|'')*)' AND season_year = (-?\d+) "
    r"AND event_id IN \(([\d, ]+)\)$"
)


class BronzeBatchError(RuntimeError):
    """The target did not receive exactly the rows of the batch."""


@dataclass(frozen=True, slots=True)
class TournamentBatch:
    competition_slug: str
    season_year: int
    matches: Sequence[MatchPayload]


@dataclass(frozen=True, slots=True)
class BatchReceipt:
    batch_id: str
    ingested_at: datetime
    rows_per_table: dict[str, int]


def _validate(batch: TournamentBatch) -> list[int]:
    if type(batch.season_year) is not int:
        raise TypeError("season_year must be int")
    event_ids: list[int] = []
    for payload in batch.matches:
        schedule = payload.schedule
        if (
            schedule.competition_slug != batch.competition_slug
            or schedule.source_season_year != batch.season_year
        ):
            raise ValueError(
                f"event {schedule.event_id} of {schedule.competition_slug}:"
                f"{schedule.source_season_year} in batch "
                f"{batch.competition_slug}:{batch.season_year}"
            )
        event_ids.append(schedule.event_id)
    if len(set(event_ids)) != len(event_ids):
        raise ValueError("a batch carries every match once")
    return event_ids


def delete_filter(
    competition_slug: str, season_year: int, event_ids: Sequence[int]
) -> str:
    slug = competition_slug.replace("'", "''")
    ids = ", ".join(str(int(event_id)) for event_id in sorted(event_ids))
    return (
        f"competition_slug = '{slug}' AND season_year = {int(season_year)} "
        f"AND event_id IN ({ids})"
    )


def _parse_delete_filter(scope: str) -> list[tuple[str, int, set[int]]]:
    clauses = (
        scope[1:-1].split(") OR (")
        if scope.startswith("(") and scope.endswith(")")
        else [scope]
    )
    parsed: list[tuple[str, int, set[int]]] = []
    for clause in clauses:
        match = _DELETE_CLAUSE_RE.fullmatch(clause.strip())
        if match is None:
            raise ValueError(f"Unsupported scope filter expression: {scope!r}")
        slug = match.group(1).replace("''", "'")
        year = int(match.group(2))
        ids = {int(token.strip()) for token in match.group(3).split(",") if token.strip()}
        parsed.append((slug, year, ids))
    return parsed


def _new_stamp() -> BatchStamp:
    return BatchStamp(
        batch_id=uuid.uuid4().hex,
        ingested_at=datetime.now(timezone.utc).replace(tzinfo=None),
    )


def _check_types(rows):
    for table, schema in TABLES.items():
        pa.Table.from_pylist(rows[table], schema=schema)


def preflight_tournament_batch(batch: TournamentBatch) -> None:
    """Validate a logical batch and its typed source rows without accessing storage."""
    if _validate(batch):
        _check_types(batch_rows(batch.matches, stamp=_new_stamp()))


def _ready_scopes(batches):
    ready = {}
    seen = set()
    for batch in batches:
        event_ids = _validate(batch)
        key = (batch.competition_slug, batch.season_year)
        if key in seen:
            raise ValueError(f"duplicate edition {key}")
        seen.add(key)
        if event_ids:
            ready[key] = (batch, delete_filter(*key, event_ids))
    return ready


def _prior_by_edition(trino, scope, editions):
    prior = {key: {table: [] for table in _PRIOR_TABLES} for key in editions}
    for row in stored_rows(trino, MATCH_TABLE, scope):
        prior[row["competition_slug"], row["season_year"]][MATCH_TABLE].append(row)
    # Only a previously published match can hold deep child statistics
    # (publish_deep requires first_published_at IS NOT NULL, and carry_deep_rows
    # never clears first_published_at even if a later schedule turns non-final).
    has_prior_published = any(
        row.get("first_published_at") is not None
        for before in prior.values()
        for row in before[MATCH_TABLE]
    )
    if not has_prior_published:
        return prior
    for table in (LINEUP_TABLE, TEAM_STATS_TABLE):
        for row in stored_rows(trino, table, scope):
            prior[row["competition_slug"], row["season_year"]][table].append(row)
    return prior


def _publish_ready_pyiceberg(ready, *, pywriter) -> dict[tuple[str, int], BatchReceipt]:
    """Publish validated editions directly to Iceberg via PyIcebergBronzeWriter."""
    from pyiceberg.exceptions import NoSuchTableError
    from pyiceberg.expressions import And, EqualTo, In

    if not ready:
        return {}

    stamps = {key: _new_stamp() for key in ready}
    edition_rows: dict[tuple[str, int], dict[str, list[dict[str, Any]]]] = {}
    edition_eids: dict[tuple[str, int], set[int]] = {
        key: {payload.schedule.event_id for payload in batch.matches}
        for key, (batch, _) in ready.items()
    }
    first_published_by_edition: dict[tuple[str, int], list[dict[str, Any]]] = {}
    receipts: dict[tuple[str, int], BatchReceipt] = {}

    all_match_expr = combine_or_expressions(
        [
            And(
                EqualTo("competition_slug", slug),
                EqualTo("season_year", int(year)),
                In("event_id", sorted(eids)),
            )
            for (slug, year), eids in edition_eids.items()
        ]
    )
    all_prior_matches = scan_pyiceberg_rows(
        pywriter,
        BRONZE_DATABASE,
        MATCH_TABLE,
        columns=TABLES[MATCH_TABLE].names,
        row_filter_expr=all_match_expr,
        missing_ok=True,
    )
    prior_matches_by_key: dict[tuple[str, int], list[dict[str, Any]]] = {
        key: [] for key in ready
    }
    for row in all_prior_matches:
        key = (row["competition_slug"], int(row["season_year"]))
        if key in edition_eids and int(row["event_id"]) in edition_eids[key]:
            prior_matches_by_key[key].append(row)

    published_keys = [
        key
        for key in ready
        if any(row.get("first_published_at") is not None for row in prior_matches_by_key[key])
    ]
    prior_children_by_table: dict[str, dict[tuple[str, int], list[dict[str, Any]]]] = {
        LINEUP_TABLE: {key: [] for key in ready},
        TEAM_STATS_TABLE: {key: [] for key in ready},
    }
    if published_keys:
        published_expr = combine_or_expressions(
            [
                And(
                    EqualTo("competition_slug", slug),
                    EqualTo("season_year", int(year)),
                    In("event_id", sorted(edition_eids[(slug, year)])),
                )
                for slug, year in published_keys
            ]
        )
        published_set = set(published_keys)
        for child_tbl in (LINEUP_TABLE, TEAM_STATS_TABLE):
            child_rows = scan_pyiceberg_rows(
                pywriter,
                BRONZE_DATABASE,
                child_tbl,
                columns=TABLES[child_tbl].names,
                row_filter_expr=published_expr,
                missing_ok=True,
            )
            for row in child_rows:
                key = (row["competition_slug"], int(row["season_year"]))
                if key in published_set and int(row["event_id"]) in edition_eids[key]:
                    prior_children_by_table[child_tbl][key].append(row)

    for key, (batch, _) in ready.items():
        stamp = stamps[key]
        prior_matches = prior_matches_by_key[key]
        before: dict[str, list[dict[str, Any]]] = {
            MATCH_TABLE: prior_matches,
            LINEUP_TABLE: prior_children_by_table[LINEUP_TABLE][key],
            TEAM_STATS_TABLE: prior_children_by_table[TEAM_STATS_TABLE][key],
        }

        rows = batch_rows(batch.matches, stamp=stamp)
        carry_deep_rows(before, rows)
        _check_types(rows)

        deduped_tables = {
            table: deduplicate_rows(
                rows[table],
                FULL_NATURAL_KEYS[table],
                policy="keep_last",
            )
            for table in WRITE_ORDER
        }
        _check_types(deduped_tables)

        published_ids = {
            int(row["event_id"])
            for row in prior_matches
            if row.get("first_published_at") is not None
        }
        payload_by_eid = {
            payload.schedule.event_id: payload for payload in batch.matches
        }
        first_published_by_edition[key] = [
            row
            for row in deduped_tables[MATCH_TABLE]
            if (payload := payload_by_eid.get(int(row["event_id"]))) is not None
            and payload.first_published_at is None
            and row["first_published_at"] == stamp.ingested_at
            and int(row["event_id"]) not in published_ids
        ]
        counts = {table: len(deduped_tables[table]) for table in WRITE_ORDER}
        receipts[key] = BatchReceipt(stamp.batch_id, stamp.ingested_at, counts)
        edition_rows[key] = deduped_tables

    physical_id = (
        next(iter(stamps.values())).batch_id if len(ready) == 1 else uuid.uuid4().hex
    )

    # 1. Commit child tables first across all ready editions (#1504 fencing invariant).
    children = WRITE_ORDER[:-1]

    def write_child(child_table: str) -> None:
        partitions = [
            (slug, year, edition_eids[(slug, year)], edition_rows[(slug, year)][child_table])
            for slug, year in ready
        ]
        replace_partitions_events(
            pywriter,
            database=BRONZE_DATABASE,
            table=child_table,
            arrow_schema=TABLES[child_table],
            natural_key=FULL_NATURAL_KEYS[child_table],
            partitions=partitions,
            batch_id=physical_id,
        )

    if len(children) > 1 and getattr(pywriter, "_catalog_factory", None) is None:
        with ThreadPoolExecutor(max_workers=len(children)) as pool:
            futures = [pool.submit(write_child, child_table) for child_table in children]
            errors: list[Exception] = []
            for future in futures:
                try:
                    future.result()
                except Exception as exc:
                    errors.append(exc)
        if len(errors) == 1:
            raise errors[0]
        if errors:
            first = errors[0]
            raise ExceptionGroup(f"{type(first).__name__}: {first}", errors)
    else:
        for child_table in children:
            write_child(child_table)

    # 2. Stamp first_published_at right after child commits succeed (#1505).
    if any(first_published_by_edition.values()):
        published_at = datetime.now(timezone.utc).replace(tzinfo=None)
        for rows_to_stamp in first_published_by_edition.values():
            for row in rows_to_stamp:
                row["first_published_at"] = published_at

    # 3. Commit espn_match marker rows last via atomic multi-scope upsert.
    scopes = [
        (
            {"competition_slug": slug, "season_year": int(year)},
            edition_rows[(slug, year)][MATCH_TABLE],
        )
        for slug, year in ready
    ]
    try:
        pywriter.commit_upsert_scopes(
            scopes,
            database=BRONZE_DATABASE,
            table=MATCH_TABLE,
            natural_key=FULL_NATURAL_KEYS[MATCH_TABLE],
            source="espn",
            batch_id=physical_id,
            dedup_policy="keep_last",
        )
    except NoSuchTableError:
        ensure_pyiceberg_table(
            pywriter,
            BRONZE_DATABASE,
            MATCH_TABLE,
            TABLES[MATCH_TABLE],
            partition_columns=_PARTITION_COLS,
        )
        pywriter.commit_upsert_scopes(
            scopes,
            database=BRONZE_DATABASE,
            table=MATCH_TABLE,
            natural_key=FULL_NATURAL_KEYS[MATCH_TABLE],
            source="espn",
            batch_id=physical_id,
            dedup_policy="keep_last",
        )

    return receipts


def _publish_ready(ready, *, trino, child_trino_factory=None, replace_frame=None):
    """Publish validated scopes while the caller holds their edition locks."""
    if not ready:
        return {}
    pywriter = extract_pyiceberg_writer(trino)
    if pywriter is not None:
        return _publish_ready_pyiceberg(ready, pywriter=pywriter)

    clauses = [clause for _, clause in ready.values()]
    scope = clauses[0] if len(clauses) == 1 else " OR ".join(f"({clause})" for clause in clauses)
    # As in single-edition publication, stamp the input before the prior reads.
    stamps = {key: _new_stamp() for key in ready}
    prior = _prior_by_edition(trino, scope, ready)
    receipts = {}
    combined = {table: [] for table in WRITE_ORDER}
    first_published = []
    for key, (batch, _) in ready.items():
        stamp = stamps[key]
        rows = batch_rows(batch.matches, stamp=stamp)
        before = prior[key]
        carry_deep_rows(before, rows)
        published_ids = {row["event_id"] for row in before[MATCH_TABLE]
                         if row["first_published_at"] is not None}
        first_published.extend(
            row for row, payload in zip(rows[MATCH_TABLE], batch.matches)
            if payload.first_published_at is None
            and row["first_published_at"] == stamp.ingested_at
            and row["event_id"] not in published_ids
        )
        counts = {table: len(rows[table]) for table in WRITE_ORDER}
        receipts[key] = BatchReceipt(stamp.batch_id, stamp.ingested_at, counts)
        for table in WRITE_ORDER:
            combined[table].extend(rows[table])

    _check_types(combined)
    # Keep nullable integers at full precision for the grouped literal formatter.
    frame_dtype = object if replace_frame is not None else None
    frames = {
        table: pd.DataFrame(combined[table], columns=schema.names, dtype=frame_dtype)
        for table, schema in TABLES.items()
    }
    physical_id = next(iter(stamps.values())).batch_id if len(ready) == 1 else uuid.uuid4().hex
    staging_id = f"b{physical_id}"
    if replace_frame is not None:
        match_keys = tuple(
            (slug, year, payload.schedule.event_id)
            for (slug, year), (batch, _) in ready.items()
            for payload in batch.matches
        )

    def write(manager, table):
        frame = frames[table]
        if replace_frame is None:
            inserted = manager.insert_dataframe_atomic(
                BRONZE_DATABASE,
                table,
                frame,
                delete_filter=scope,
                staging_id=staging_id,
                single_statement_replace=True,
                target_column_types=manager.arrow_schema_to_trino(TABLES[table]),
            )
        else:
            inserted = replace_frame(
                manager, table, frame, match_keys=match_keys,
                delete_filter=scope, staging_id=staging_id,
            )
        if inserted != len(frame):
            raise BronzeBatchError(f"{table}: inserted {inserted}, expected {len(frame)}")

    children = WRITE_ORDER[:-1]
    if child_trino_factory is None:
        for table in children:
            write(trino, table)
    else:
        def write_child(table):
            with child_trino_factory() as manager:
                write(manager, table)

        with ThreadPoolExecutor(max_workers=len(children)) as pool:
            futures = [pool.submit(write_child, table) for table in children]
            errors = []
            for future in futures:
                try:
                    future.result()
                except Exception as exc:
                    errors.append(exc)
        if len(errors) == 1:
            raise errors[0]
        if errors:
            first = errors[0]
            raise ExceptionGroup(f"{type(first).__name__}: {first}", errors)

    if first_published:
        published_at = datetime.now(timezone.utc).replace(tzinfo=None)
        for row in first_published:
            row["first_published_at"] = published_at
        frames[MATCH_TABLE] = pd.DataFrame(
            combined[MATCH_TABLE], columns=TABLES[MATCH_TABLE].names, dtype=frame_dtype
        )
    write(trino, MATCH_TABLE)
    return receipts


def _write_tournament_batch(batch: TournamentBatch, *, trino) -> BatchReceipt | None:
    """Publish one edition with its lock already held."""
    receipts = _publish_ready(_ready_scopes([batch]), trino=trino)
    return receipts.get((batch.competition_slug, batch.season_year))


def write_ready_batches(
    batches: Sequence[TournamentBatch], *, trino, state_dir=None, child_trino_factory=None,
    replace_frame=None,
) -> dict[tuple[str, int], BatchReceipt]:
    """Publish ready editions. Pass ready_replace.replace_ready_frame for inline MERGE."""
    from .deep_store import edition_lock

    ready = _ready_scopes(batches)
    lock_keys = sorted(ready)
    # Offline edition_lock uses the same process-wide lock for every edition.
    if state_dir is None:
        lock_keys = lock_keys[:1]
    with ExitStack() as locks:
        for slug, year in lock_keys:
            locks.enter_context(edition_lock(slug, year, state_dir))
        return _publish_ready(
            ready, trino=trino, child_trino_factory=child_trino_factory,
            replace_frame=replace_frame,
        )


def stored_rows(trino, table, scope):
    schema = TABLES[table]
    pywriter = extract_pyiceberg_writer(trino)
    if pywriter is not None:
        from pyiceberg.expressions import And, EqualTo, In

        clauses = _parse_delete_filter(scope)
        predicates = [
            And(
                EqualTo("competition_slug", slug),
                EqualTo("season_year", year),
                In("event_id", sorted(ids)),
            )
            for slug, year, ids in clauses
            if ids
        ]
        if not predicates:
            return []
        expr = combine_or_expressions(predicates)
        return scan_pyiceberg_rows(
            pywriter,
            BRONZE_DATABASE,
            table,
            columns=schema.names,
            row_filter_expr=expr,
            missing_ok=True,
        )

    values = trino.execute_query(
        f"SELECT {', '.join(schema.names)} FROM iceberg.bronze.{table} WHERE {scope}"
    )
    return [dict(zip(schema.names, row)) for row in values]


def _carry_deep(trino, batch, rows):
    """Re-read under edition_lock: every Summary path retains deep children."""
    scope = delete_filter(batch.competition_slug, batch.season_year,
                          [payload.schedule.event_id for payload in batch.matches])
    key = (batch.competition_slug, batch.season_year)
    carry_deep_rows(_prior_by_edition(trino, scope, [key])[key], rows)


def carry_deep_rows(before, rows):
    """Apply the same retained deep cells to previews and actual writes."""
    stored = {row["event_id"]: row for row in before[MATCH_TABLE]}
    for row in rows[MATCH_TABLE]:
        old = stored.get(row["event_id"])
        if old is not None:
            row["deep_state"] = old["deep_state"]
            if old["first_published_at"] is not None:
                row["first_published_at"] = old["first_published_at"]
    for table in (LINEUP_TABLE, TEAM_STATS_TABLE):
        keys = ("event_id", "team_id", "athlete_id") if table == LINEUP_TABLE else ("event_id", "team_id")
        old = {tuple(row[key] for key in keys): row for row in before[table]
               if row["deep_stats_json"] is not None}
        for row in rows[table]:
            previous = old.pop(tuple(row[key] for key in keys), None)
            if previous is not None:
                row["deep_stats_json"] = previous["deep_stats_json"]
        # A poorer Summary cannot delete already captured deep statistics.
        rows[table].extend(old.values())


def write_tournament_batch(batch: TournamentBatch, *, trino, state_dir=None) -> BatchReceipt | None:
    from .deep_store import edition_lock

    event_ids = _validate(batch)
    if not event_ids:
        return None
    with edition_lock(batch.competition_slug, batch.season_year, state_dir):
        return _write_tournament_batch(batch, trino=trino)
