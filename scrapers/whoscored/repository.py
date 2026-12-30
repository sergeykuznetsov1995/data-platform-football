"""Iceberg persistence for idempotent WhoScored ingestion.

The repository deliberately treats the match manifest as the commit point.
Event and lineup rows may be appended independently, but downstream readers
only expose the batch referenced by the latest successful manifest row.  This
keeps a task crash from replacing a previously complete game with a partial
one and makes Airflow retries network-free when the raw payload is cached.
Preview rows use the same append-then-manifest protocol; a successful zero-row
manifest hides an older non-empty injury snapshot without an Iceberg DELETE.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import pickle
import random
import re
import sqlite3
import tempfile
import time
import warnings
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from datetime import date, datetime, timedelta, timezone
from functools import wraps
from pathlib import Path
from types import MappingProxyType
from typing import Any, Callable, Iterable, Iterator, Mapping, Optional, Sequence

import fcntl
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc

from scrapers.base.iceberg_writer import IcebergWriter
from scrapers.base.pyiceberg_writer import (
    DedupPolicy,
    PyIcebergBronzeWriter,
    WriteMode,
    scope_filter_expression,
)
from scrapers.base.trino_manager import TrinoTableManager
from scrapers.whoscored.trino import (
    BRONZE_WRITER_TRINO,
    WhoScoredTrinoManager,
    WhoScoredWriter,
    _write_definitely_rejected,
    shared_budget,
)
from scrapers.whoscored.trino_budget import TrinoBudget
from scrapers.whoscored.catalog import WhoScoredCatalog
from scrapers.whoscored.domain import WhoScoredScope
from scrapers.whoscored.parsers import (
    CATALOG_AND_STAGE_FEED_PARSER_VERSIONS,
    MATCH_AVAILABILITY_VERSION,
    PARSER_VERSION,
    WhoScoredParseError,
    canonical_json,
    schema_fingerprint,
)
from scrapers.whoscored.profile_policy import MAX_DAILY_PROFILE_CANDIDATES

logger = logging.getLogger(__name__)


# #1600: owner-approved source correction, backed by the two raw responses
# and their complete parsed-row diff. This authorizes only this exact transition.
_APPROVED_MATCH_SOURCE_REVISION = MappingProxyType(
    {
        "issue": 1600,
        "identity": ("INT-World Cup", "2026", 1998901),
        "game": "2026-07-11 Norway-England",
        "old_batch_id": "ws2-d05c934bd74ed165236afeb178c78d2a13b3a6e945a076e9b72cfe185e17e1aa",
        "old_payload_sha256": "dd504a4987566ea4500beba6ea519eb6d66454cf1b9cfe3343c341bce0df81a1",
        "old_raw_uri": "s3://football/raw/whoscored/blobs/sha256/dd/dd504a4987566ea4500beba6ea519eb6d66454cf1b9cfe3343c341bce0df81a1.raw.gz",
        "old_parser_version": "whoscored-parser-v7",
        "old_counts": MappingProxyType(
            {
                "matches": 1,
                "events": 1901,
                "lineups": 51,
                "substitutions": 24,
                "formations": 15,
                "team_match_stats": 2132,
                "player_match_stats": 5839,
            }
        ),
        "new_batch_id": "ws2-v3-62e682e7f43da0bcec27dda100da6ef02e982949c72bde2ce407d8c70bf0bb52",
        "new_payload_sha256": "b5ebec31ee1b68364e76c25ca2c155867a5bf8d21d7696375f92132f10697d3b",
        "new_raw_uri": "s3://football/raw/whoscored/blobs/sha256/b5/b5ebec31ee1b68364e76c25ca2c155867a5bf8d21d7696375f92132f10697d3b.raw.gz",
        "new_parser_version": "whoscored-parser-v8",
        "new_counts": MappingProxyType(
            {
                "matches": 1,
                "events": 1900,
                "lineups": 51,
                "substitutions": 24,
                "formations": 15,
                "team_match_stats": 2131,
                "player_match_stats": 5837,
            }
        ),
        # Parsed by the running parser (v9 since #1483: header and substitution
        # columns). The transition itself is published, and a v9 commit never
        # matches ``new_parser_version``, so this pin only guards replays of
        # the exact v8 identity.
        "rows_sha256": "dbe1eaaad316e29f5040e347f79e6c22b9d3fd5109ce99d2b8af7250e1626051",
    }
)

# #2473: owner-approved source correction for one season dataset, backed by the
# published snapshot and the per-game diff of the new one. WhoScored dropped the
# four incidents of match 2040137 (played 2026-11-25, 2:1; its match page keeps
# every event) from the playoff schedule on 2026-11-28 and kept it dropped. This
# authorizes only that transition of the snapshot published in ``old_batch_id``:
# every other game must keep at least its published rows, and once the smaller
# snapshot is published the pin matches nothing.
_APPROVED_SCOPE_SOURCE_REVISION = MappingProxyType(
    {
        "issue": 2473,
        "identity": ("WS-233-85", "2026", "whoscored_match_incidents"),
        "old_batch_id": "wss2-8543ab75bb379088d8439e5e1a2288baf4d1d3b4026c05be8050b770129656fb",
        "old_count": 1774,
        "game_id": 2040137,
        "game_before": 4,
        "game_after": 0,
    }
)


MATCH_MANIFEST_TABLE = "whoscored_match_ingest_manifest"
PREVIEW_MANIFEST_TABLE = "whoscored_preview_ingest_manifest"
_LEGACY_SCOPE_TABLE_BATCH_COLUMNS: Mapping[str, str] = MappingProxyType(
    {
        "whoscored_events": "_game_batch_id",
        "whoscored_lineups": "_game_batch_id",
        "whoscored_missing_players": "_preview_batch_id",
    }
)
PROFILE_VERSIONS_TABLE = "whoscored_player_profile_versions"
EVENT_TYPE_DICTIONARY_TABLE = "whoscored_event_type_dictionary"
PROFILE_MANIFEST_TABLE = "whoscored_profile_ingest_manifest"
CATALOG_MANIFEST_TABLE = "whoscored_catalog_manifest"
SCOPE_MANIFEST_TABLE = "whoscored_scope_ingest_manifest"
MATCH_COMPLETION_GRACE = timedelta(hours=3)
MATCH_REFRESH_DAYS = 7
# A match that keeps failing transiently stays a daily candidate while it is
# ``retryable`` and under this attempt cap.  The cap bounds retry churn on a
# permanently-stuck match (there is no attempt->terminal transition); once
# exhausted it leaves the daily run and the frozen history plan alike (#1476);
# only an explicit forced replay re-attempts it.
DAILY_RETRYABLE_MAX_ATTEMPTS = 8
# #1484: a final match whose page stays truncated after this many fetches is a
# terminal source fact (``terminal/truncated``), not endless retry churn.
TRUNCATED_MAX_ATTEMPTS = 3
# A declared ``expanded_max_minute`` outside this range is source garbage
# (e.g. 5302); the completeness gate then assumes a regular 90 minutes.
MAX_DECLARED_MATCH_MINUTES = 150
# #1474: one re-probe of a "not available" match in an available stage, and one
# probe of an unknown/unavailable stage per this period.
NOT_AVAILABLE_REPROBE_HOURS = 72
STAGE_REPROBE_DAYS = 30
PREVIEW_REFRESH_HOURS = 6
PROFILE_REFRESH_DAYS = 90

# Parser v7 catalog manifests predate the canonical row-order fingerprint used
# by v8. Their physical rows no longer retain enough ordering information to
# recompute that legacy digest, but an explicit full-history v8 migration still
# needs the last committed catalog for loss detection. This narrow allowlist is
# accepted only when the caller opts into the migration path below; normal
# reads remain pinned to the current parser and its reproducible fingerprint.
_LEGACY_CATALOG_MIGRATION_PARSERS = frozenset({"whoscored-parser-v7"})

# Source business datasets.  Operational manifests and request telemetry are
# intentionally not counted here.
WHOSCORED_BUSINESS_TABLES = (
    "whoscored_competitions",
    "whoscored_seasons",
    "whoscored_stages",
    "whoscored_schedule",
    "whoscored_match_incidents",
    "whoscored_match_bets",
    "whoscored_stage_standings",
    "whoscored_stage_forms",
    "whoscored_stage_streaks",
    "whoscored_stage_performance",
    "whoscored_matches",
    "whoscored_events",
    "whoscored_lineups",
    "whoscored_substitutions",
    "whoscored_formations",
    "whoscored_team_match_stats",
    "whoscored_player_match_stats",
    "whoscored_team_stage_stats",
    "whoscored_player_stage_stats",
    "whoscored_referee_stage_stats",
    "whoscored_preview_lineups",
    "whoscored_missing_players",
    "whoscored_preview_sections",
    PROFILE_VERSIONS_TABLE,
    "whoscored_player_stage_participations",
    "whoscored_player_characteristics",
    "whoscored_event_type_dictionary",
)

MATCH_DATASET_TABLES = {
    "matches": "whoscored_matches",
    "events": "whoscored_events",
    "lineups": "whoscored_lineups",
    "substitutions": "whoscored_substitutions",
    "formations": "whoscored_formations",
    "team_match_stats": "whoscored_team_match_stats",
    "player_match_stats": "whoscored_player_match_stats",
}

# PyIceberg optimistic-commit retry for match tables (same schedule as
# TrinoTableManager._execute_committing: 0.5s * 2^n + jitter, capped at 8s).
MATCH_COMMIT_RETRIES = 5
MATCH_COMMIT_BACKOFF_BASE_SECONDS = 0.5
MATCH_COMMIT_BACKOFF_CAP_SECONDS = 8.0

PREVIEW_DATASET_TABLES = {
    "missing_players": "whoscored_missing_players",
    "preview_lineups": "whoscored_preview_lineups",
    "preview_sections": "whoscored_preview_sections",
}

SCOPE_DATASET_TABLES = {
    "whoscored_schedule",
    "whoscored_match_incidents",
    "whoscored_match_bets",
    "whoscored_stage_standings",
    "whoscored_stage_forms",
    "whoscored_stage_streaks",
    "whoscored_stage_performance",
    "whoscored_team_stage_stats",
    "whoscored_player_stage_stats",
    "whoscored_referee_stage_stats",
}

# #1474: the stage-statistics feeds moved from the daily "season" bundle to
# their own weekly "stages" bundle.  Their current snapshot (view and
# no-shrink guard) is the latest successful bundle of the scope that published
# the table, whatever its entity group, so the pre-split season snapshot stays
# visible until the first "stages" bundle replaces it.
SCOPE_STAGE_FEED_TABLES = frozenset(
    {
        "whoscored_team_stage_stats",
        "whoscored_player_stage_stats",
        "whoscored_referee_stage_stats",
    }
)

STAGE_XG_CATEGORIES = MappingProxyType(
    {
        "whoscored_team_stage_stats": "xg-teamstats",
        "whoscored_player_stage_stats": "xg-stats",
    }
)
STAGE_XG_FEED_POLICY = "xg-only-v1"
_STAGE_XG_READ_PAGE_ROWS = 20_000
_STAGE_XG_STAGE_CHUNK = 100


def _checked_schedule_stage_ids(payload: Optional[str]) -> tuple[int, ...]:
    """A missing or damaged stage marker leaves the stage open for inspection."""
    if not payload:
        return ()
    try:
        states = json.loads(payload)
    except (TypeError, ValueError):
        return ()
    ids = states.get("__checked_stage_ids__") if isinstance(states, dict) else None
    if not isinstance(ids, list):
        return ()
    checked = []
    for value in ids:
        if (
            isinstance(value, str)
            and len(value) <= 19
            and value.isascii()
            and value.isdecimal()
        ):
            value = int(value)
        if type(value) is int and 0 < value < 2**63:
            checked.append(value)
    return tuple(checked)


def _scope_published_table_sql(table: str) -> str:
    return f"json_extract_scalar(entity_counts_json, '$.{table}') IS NOT NULL"


# Betting offers are an expiring source snapshot: WhoScored removes providers
# and prices after a match starts or finishes.  The physical Iceberg batches
# remain append-only, while the current manifest is allowed to publish the
# smaller source snapshot.  Other scope datasets retain the strict no-shrink
# completeness guard.
SCOPE_SHRINKABLE_DATASET_TABLES = {"whoscored_match_bets"}

# #2473: scope datasets with one row per game event. When the no-shrink guard
# rejects their new snapshot, the error names the games whose row count dropped.
SCOPE_GAME_ROW_TABLES = frozenset({"whoscored_match_incidents"})

# #WS-81-6: the Turkish BTK/Spor Toto censoring proxy answered the pool egress
# with its own block page for these payloads. They were stored as match pages
# and committed as parse_failed, bricking the games without a source fact. The
# transport now recognises the page (kind=PROXY, never cached); these payloads
# stay re-selectable so the affected matches recover without a parser bump.
_ISP_BLOCK_PAYLOAD_SHA256S = frozenset(
    {"f6e85b469fac044f7fdf0d9bca91d79f5cfdb873144bb7ed5ffd6fb17cbb5a30"}
)
# #2473: when whoscored_flaresolverr's /tmp tmpfs filled up on 2026-12-01,
# Chromium aborted navigation and FlareSolverr returned its internal New Tab
# page as HTTP 200; 12 matches (including 7 in WS-22-18=2627) were committed
# as parse_failed with this payload. The transport now classifies it as a
# retryable local browser fault (never cached); keep the SHA re-selectable so
# those games recover without a parser bump.
_BROWSER_INTERNAL_PAGE_PAYLOAD_SHA256S = frozenset(
    {"7c3f5ccbb467cbb89d9d063c4aa934ff1060f7bc878a1f42dada8084813880af"}
)
# #2177: WhoScored's HTTP 200 maintenance shell ("We are unable to respond to
# you at the moment...", <1KiB) was stored as match pages of 9 WS-233-85=2025
# games (Sep-Nov 2026) and committed as parse_failed before the transport
# learned to classify it as retryable.  Keep these payloads re-selectable so
# the games recover from the source without a parser bump.
_MAINTENANCE_SHELL_PAYLOAD_SHA256S = frozenset(
    {
        "0bb1ae59e90fe3def3ba22839afaf200841505901670dedcf4aa824bdc3ee78b",
        "1a31ff2f5a789eb37073d2fdac11dc68cfbd92b6ad6f2e9a6a0e291e1a3853ae",
        "3dfadd5aff7c27f4362ce38884095bec118b357d02cf3cf973614af96548ab1f",
        "b3e3bbaae8c342513058c5db900a6676e56c0411f0f78405d1c8c0cc12ab1156",
        "d046e9592f9bd87c7fa523418d09463d247e3446ca47ea78ae1cc7353c19d431",
    }
)
_RECOVERABLE_PARSE_FAILED_SHA256S = (
    _ISP_BLOCK_PAYLOAD_SHA256S
    | _BROWSER_INTERNAL_PAGE_PAYLOAD_SHA256S
    | _MAINTENANCE_SHELL_PAYLOAD_SHA256S
)
# Historical feeds (e.g. 2017/18) emit synthetic OffsideGiven markers with
# fractional Opta id ``<base>.1`` (omitted ``eventId``); allow previously stored
# ``parse_failed`` rows with that exact parser error to recover without bumping
# PARSER_VERSION across already-parsed matches.
_RECOVERABLE_FRACTIONAL_EVENT_ID_ERROR_RE = re.compile(
    r"events\[\d+\]\.id is not an exactly representable integer: [1-9]\d*\.[1-4]\b"
)
_RECOVERABLE_FRACTIONAL_EVENT_ID_SQL_LIKE = (
    "%].id is not an exactly representable integer: %.1%"
)


def _is_recoverable_parse_failed_error(error: Any) -> bool:
    return isinstance(error, str) and bool(
        _RECOVERABLE_FRACTIONAL_EVENT_ID_ERROR_RE.search(error)
    )

# Scope tables written through one PyIceberg Parquet append per batch instead
# of chunked Trino VALUES inserts (a 10-minutes-per-scope Trino sleep on the
# __stg_ tables and a 2-hour discover_catalog timeout do not buy correctness).
_SCOPE_BULK_ARROW_TABLES = frozenset(
    {
        "whoscored_player_stage_stats",
        "whoscored_team_stage_stats",
        "whoscored_referee_stage_stats",
        "whoscored_schedule",
        "whoscored_match_incidents",
        "whoscored_match_bets",
    }
)

DEFAULT_SCOPE_WRITE_CHUNK_ROWS = 20_000
MAX_SCOPE_WRITE_CHUNK_ROWS = 100_000
_SPOOL_INSERT_BATCH_ROWS = 256
# ``sync_schedule`` opens exactly these three SQLite spools at once.  Player
# and team stage statistics are the two high-cardinality datasets: a complete
# World Cup season can legitimately exceed 1 GiB before the rows are streamed
# to Iceberg (1,659,822 measured player rows project to about 1.7 GiB).  The
# table-specific ceilings keep that workload bounded to
# 7 GiB of main databases per task (28 GiB at the hard four-task pool limit).
# DELETE journals can temporarily require about 56 GiB for four tasks, plus
# small SQLite/filesystem framing overhead, and every task removes its private
# spool tree during cleanup.
_SCOPE_SPOOL_DB_DEFAULT_MAX_BYTES = 1024**3
_SCOPE_SPOOL_DB_MAX_BYTES_BY_TABLE = MappingProxyType(
    {
        "whoscored_team_stage_stats": 2 * 1024**3,
        "whoscored_player_stage_stats": 4 * 1024**3,
        "whoscored_referee_stage_stats": 1024**3,
    }
)


def scope_write_chunk_rows_from_env(
    environ: Mapping[str, str] = os.environ,
) -> int:
    """Return the bounded number of scope rows materialised for one write."""

    raw = environ.get(
        "WHOSCORED_SCOPE_WRITE_CHUNK_ROWS",
        str(DEFAULT_SCOPE_WRITE_CHUNK_ROWS),
    )
    try:
        value = int(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(
            "WHOSCORED_SCOPE_WRITE_CHUNK_ROWS must be an integer in 1..100000"
        ) from exc
    if str(raw).strip() != str(value) or not 1 <= value <= MAX_SCOPE_WRITE_CHUNK_ROWS:
        raise ValueError(
            "WHOSCORED_SCOPE_WRITE_CHUNK_ROWS must be an integer in 1..100000"
        )
    return value


class WhoScoredScopeRowSpool:
    """Disk-backed, re-iterable set of entity-keyed scope rows.

    Stage statistics expand compact source documents into millions of long-form
    rows.  Keeping those Python dictionaries for every stage made two
    LocalExecutor tasks capable of exhausting the 16 GiB worker.  This spool
    preserves the exact row dictionaries in a private SQLite file, enforces the
    same SHA-256 entity-key deduplication as the former in-memory helper, and
    materialises only a small fetch batch while iterating.

    A stage savepoint lets the service discard a partially parsed stage if the
    source proves that its statistics UI is unavailable after an earlier feed
    batch succeeded.  The file is ephemeral staging only; raw S3 objects and
    the Iceberg manifest remain the durable sources of truth.
    """

    def __init__(
        self,
        *,
        table: str,
        league: str,
        season: str,
        directory: Optional[str] = None,
    ) -> None:
        if table not in SCOPE_DATASET_TABLES:
            raise ValueError(f"unsupported WhoScored scope spool table {table!r}")
        self.table = table
        self.league = str(league)
        self.season = str(season)
        configured_root = (
            directory or os.environ.get("WHOSCORED_SCOPE_SPOOL_DIR", "").strip() or None
        )
        if configured_root is not None:
            spool_root = Path(configured_root).expanduser()
            spool_root.mkdir(mode=0o700, parents=True, exist_ok=True)
            if not spool_root.is_dir():
                raise ValueError("WhoScored scope spool root must be a directory")
            configured_root = str(spool_root)
        self._temporary = tempfile.TemporaryDirectory(
            prefix="whoscored-scope-",
            dir=configured_root,
        )
        self._connection: Optional[sqlite3.Connection] = None
        self._count = 0
        self._columns: set[str] = set()
        self._stage_snapshot: Optional[tuple[int, set[str]]] = None
        self._closed = False
        try:
            os.chmod(self._temporary.name, 0o700)
            self.path = Path(self._temporary.name) / "rows.sqlite3"
            self._connection = sqlite3.connect(str(self.path))
            page_size = int(
                self._connection.execute("PRAGMA page_size").fetchone()[0]
            )
            max_bytes = _SCOPE_SPOOL_DB_MAX_BYTES_BY_TABLE.get(
                table, _SCOPE_SPOOL_DB_DEFAULT_MAX_BYTES
            )
            max_page_count = max_bytes // page_size
            applied_max = int(
                self._connection.execute(
                    f"PRAGMA max_page_count={max_page_count}"
                ).fetchone()[0]
            )
            if applied_max != max_page_count:
                raise RuntimeError("WhoScored scope spool disk ceiling was not applied")
            # A disk journal keeps per-stage rollback bounded by disk rather than
            # retaining the undo log in Python/SQLite heap memory.
            self._connection.execute("PRAGMA journal_mode=DELETE")
            self._connection.execute("PRAGMA synchronous=OFF")
            self._connection.execute("PRAGMA temp_store=FILE")
            self._connection.execute("PRAGMA cache_size=-2048")
            self._connection.execute(
                "CREATE TABLE rows ("
                "ordinal INTEGER PRIMARY KEY AUTOINCREMENT, "
                "entity_key TEXT NOT NULL UNIQUE, payload BLOB NOT NULL)"
            )
            self._connection.commit()
        except BaseException:
            self.close()
            raise

    @staticmethod
    def _entity_key(row: Mapping[str, Any]) -> str:
        payload = json.dumps(
            dict(row),
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            default=str,
        )
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()

    def begin_stage(self) -> None:
        if self._stage_snapshot is not None:
            raise RuntimeError(f"{self.table} already has an open stage savepoint")
        self._connection.execute("SAVEPOINT source_stage")
        self._stage_snapshot = (self._count, set(self._columns))

    def commit_stage(self) -> None:
        if self._stage_snapshot is None:
            raise RuntimeError(f"{self.table} has no open stage savepoint")
        self._connection.execute("RELEASE SAVEPOINT source_stage")
        self._stage_snapshot = None

    def rollback_stage(self) -> None:
        if self._stage_snapshot is None:
            return
        count, columns = self._stage_snapshot
        # SQLITE_FULL/IOERR can roll back the whole transaction itself.  In
        # that case the savepoint is already gone even though our Python
        # snapshot still exists; attempting ROLLBACK TO would replace the
        # useful primary error with ``no such savepoint``.
        if self._connection.in_transaction:
            self._connection.execute("ROLLBACK TO SAVEPOINT source_stage")
            self._connection.execute("RELEASE SAVEPOINT source_stage")
        self._count = count
        self._columns = columns
        self._stage_snapshot = None

    def append_entity_rows(self, rows: Iterable[Mapping[str, Any]]) -> None:
        """Append rows with stable entity keys without retaining the iterable."""
        self._append_rows(rows, published=False)

    def append_published_rows(self, rows: Iterable[Mapping[str, Any]]) -> None:
        """Retain published business rows with their exact original identity.

        Storage fills absent business columns with nulls, so hashing a read row
        again would change its identity even when the source observation is
        unchanged. Only validated keys from the published row are accepted.
        """
        self._append_rows(rows, published=True)

    def _append_rows(
        self, rows: Iterable[Mapping[str, Any]], *, published: bool
    ) -> None:
        pending: list[tuple[str, sqlite3.Binary]] = []

        def flush() -> None:
            if not pending:
                return
            before = self._connection.total_changes
            self._connection.executemany(
                "INSERT OR IGNORE INTO rows(entity_key, payload) VALUES (?, ?)",
                pending,
            )
            self._count += self._connection.total_changes - before
            pending.clear()

        for source in rows:
            row = dict(source)
            if published:
                key = row.get("entity_key")
                if (
                    not isinstance(key, str)
                    or re.fullmatch(r"[0-9a-f]{64}", key) is None
                ):
                    raise ValueError(
                        f"{self.table} published row requires a 64-lowerhex entity_key"
                    )
            elif "entity_key" in row:
                raise ValueError(f"{self.table} source row already has entity_key")
            for column, expected in (
                ("league", self.league),
                ("season", self.season),
            ):
                value = row.get(column)
                if value is not None and str(value) != expected:
                    raise ValueError(
                        f"{self.table} contains {column}={value!r} outside {expected!r}"
                    )
            if not published:
                key = self._entity_key(row)
            row["entity_key"] = key
            self._columns.update(str(column) for column in row)
            pending.append(
                (
                    key,
                    sqlite3.Binary(pickle.dumps(row, protocol=pickle.HIGHEST_PROTOCOL)),
                )
            )
            if len(pending) >= _SPOOL_INSERT_BATCH_ROWS:
                flush()
        flush()
        if self._stage_snapshot is None:
            self._connection.commit()

    @property
    def columns(self) -> frozenset[str]:
        return frozenset(self._columns)

    @property
    def on_disk_bytes(self) -> int:
        return self.path.stat().st_size if self.path.exists() else 0

    def content_fingerprint(self) -> str:
        """Hash exact row identities without deserializing the row payloads."""

        digest = hashlib.sha256(b"whoscored-scope-spool-v1\0")
        cursor = self._connection.execute(
            "SELECT entity_key FROM rows ORDER BY ordinal"
        )
        try:
            while True:
                batch = cursor.fetchmany(_SPOOL_INSERT_BATCH_ROWS)
                if not batch:
                    return digest.hexdigest()
                for (entity_key,) in batch:
                    digest.update(str(entity_key).encode("ascii"))
                    digest.update(b"\n")
        finally:
            cursor.close()

    def __len__(self) -> int:
        return self._count

    def __enter__(self) -> "WhoScoredScopeRowSpool":
        return self

    def __exit__(self, _exc_type, _exc_value, _traceback) -> None:
        self.close()

    def __iter__(self):
        cursor = self._connection.execute("SELECT payload FROM rows ORDER BY ordinal")
        try:
            while True:
                batch = cursor.fetchmany(_SPOOL_INSERT_BATCH_ROWS)
                if not batch:
                    return
                for (payload,) in batch:
                    row = pickle.loads(payload)
                    if not isinstance(row, dict):  # pragma: no cover - internal DB
                        raise RuntimeError(f"{self.table} spool payload is invalid")
                    yield row
        finally:
            cursor.close()

    def close(self) -> None:
        if self._closed:
            return
        try:
            try:
                if self._connection is not None:
                    self.rollback_stage()
            finally:
                if self._connection is not None:
                    self._connection.close()
        finally:
            self._closed = True
            if self._temporary is not None:
                self._temporary.cleanup()


# The physical schema of every source business table is a source contract, not
# an observation about whichever DataFrame happened to be written first.  Keep
# operational manifests out of this mapping: their schemas are declared next
# to the commit protocol that owns them.
_METADATA_COLUMNS = {
    "_source": "VARCHAR",
    "_entity_type": "VARCHAR",
    "_ingested_at": "TIMESTAMP(6)",
    "_batch_id": "VARCHAR",
}
_SOURCE_METADATA_COLUMNS = {
    "source_raw_json": "VARCHAR",
    "source_schema_fingerprint": "VARCHAR",
}
_CATALOG_STORAGE_COLUMNS = {
    "record_key": "VARCHAR",
    "payload_json": "VARCHAR",
    "_catalog_batch_id": "VARCHAR",
    **_METADATA_COLUMNS,
}
_SCOPE_STORAGE_COLUMNS = {
    "batch_schema_fingerprint": "VARCHAR",
    "_scope_batch_id": "VARCHAR",
    "_payload_sha256": "VARCHAR",
    "_parser_version": "VARCHAR",
    **_METADATA_COLUMNS,
}
_MATCH_STORAGE_COLUMNS = {
    "batch_schema_fingerprint": "VARCHAR",
    "_game_batch_id": "VARCHAR",
    "_payload_sha256": "VARCHAR",
    "_parser_version": "VARCHAR",
    **_METADATA_COLUMNS,
}
_PREVIEW_STORAGE_COLUMNS = {
    "batch_schema_fingerprint": "VARCHAR",
    "_preview_batch_id": "VARCHAR",
    "_payload_sha256": "VARCHAR",
    "_parser_version": "VARCHAR",
    **_METADATA_COLUMNS,
}
_MATCH_IDENTITY_COLUMNS = {
    "league": "VARCHAR",
    "season": "VARCHAR",
    "game": "VARCHAR",
    "game_id": "BIGINT",
}
_STAT_LEAF_COLUMNS = {
    "category": "VARCHAR",
    "subcategory": "VARCHAR",
    "stat": "VARCHAR",
    "filter": "VARCHAR",
    "minute": "BIGINT",
    "numeric_value": "DOUBLE",
    "text_value": "VARCHAR",
    "boolean_value": "BOOLEAN",
    "value_json": "VARCHAR",
    "source_path": "VARCHAR",
}
_SEASON_TABLE_COLUMNS = {
    "entity_key": "VARCHAR",
    "league": "VARCHAR",
    "season": "VARCHAR",
    "source_season_id": "BIGINT",
    "table_index": "BIGINT",
    "block_index": "BIGINT",
    "row_index": "BIGINT",
    "table_type": "VARCHAR",
    "source_path": "VARCHAR",
    "stage_id": "BIGINT",
    "start_date": "VARCHAR",
    "end_date": "VARCHAR",
    "team_id": "BIGINT",
    "team": "VARCHAR",
    "rank": "BIGINT",
    "played": "BIGINT",
    "points": "BIGINT",
    "group_name": "VARCHAR",
    "source_values_json": "VARCHAR",
    **_SOURCE_METADATA_COLUMNS,
    "table_raw_json": "VARCHAR",
    "table_schema_fingerprint": "VARCHAR",
    **_SCOPE_STORAGE_COLUMNS,
}
_STAGE_STAT_COLUMNS = {
    "entity_key": "VARCHAR",
    "league": "VARCHAR",
    "season": "VARCHAR",
    "source_season_id": "BIGINT",
    "stage_id": "BIGINT",
    "row_index": "BIGINT",
    "entity_type": "VARCHAR",
    "source_category": "VARCHAR",
    "source_subcategory": "VARCHAR",
    "team_id": "BIGINT",
    "team": "VARCHAR",
    "player_id": "BIGINT",
    "player": "VARCHAR",
    "referee_id": "BIGINT",
    "referee": "VARCHAR",
    "rank": "BIGINT",
    **_STAT_LEAF_COLUMNS,
    "record_schema_fingerprint": "VARCHAR",
    "document_schema_fingerprint": "VARCHAR",
    **_SCOPE_STORAGE_COLUMNS,
}

WHOSCORED_BUSINESS_COLUMN_CONTRACTS: dict[str, dict[str, str]] = {
    "whoscored_competitions": {
        "competition_id": "VARCHAR",
        "region_id": "BIGINT",
        "region_name": "VARCHAR",
        "region_code": "VARCHAR",
        "region_flag": "VARCHAR",
        "tournament_id": "BIGINT",
        "tournament_name": "VARCHAR",
        "tournament_url": "VARCHAR",
        "sort_order": "BIGINT",
        "source_sex": "BIGINT",
        "eligibility": "VARCHAR",
        "classification_reason": "VARCHAR",
        "classifier_version": "VARCHAR",
        "override_version": "VARCHAR",
        **_SOURCE_METADATA_COLUMNS,
        **_CATALOG_STORAGE_COLUMNS,
    },
    "whoscored_seasons": {
        "competition_id": "VARCHAR",
        "region_id": "BIGINT",
        "tournament_id": "BIGINT",
        "season_id": "VARCHAR",
        "source_season_id": "BIGINT",
        "source_label": "VARCHAR",
        "season_format": "VARCHAR",
        "source_url": "VARCHAR",
        "start": "DATE",
        "end": "DATE",
        "source_selected": "BOOLEAN",
        "is_active": "BOOLEAN",
        "eligibility": "VARCHAR",
        "classification_reason": "VARCHAR",
        **_SOURCE_METADATA_COLUMNS,
        **_CATALOG_STORAGE_COLUMNS,
    },
    "whoscored_stages": {
        "competition_id": "VARCHAR",
        "league": "VARCHAR",
        "season": "VARCHAR",
        "region_id": "BIGINT",
        "tournament_id": "BIGINT",
        "league_id": "BIGINT",
        "source_season_id": "BIGINT",
        "season_id": "BIGINT",
        "stage_id": "BIGINT",
        "stage": "VARCHAR",
        "source_url": "VARCHAR",
        "eligibility": "VARCHAR",
        "classification_reason": "VARCHAR",
        **_SOURCE_METADATA_COLUMNS,
        **_CATALOG_STORAGE_COLUMNS,
    },
    "whoscored_schedule": {
        "league": "VARCHAR",
        "season": "VARCHAR",
        "region_id": "BIGINT",
        "region_code": "VARCHAR",
        "region_name": "VARCHAR",
        "tournament_id": "BIGINT",
        "tournament_name": "VARCHAR",
        "source_season_id": "BIGINT",
        "source_season_name": "VARCHAR",
        "source_sex": "BIGINT",
        "game": "VARCHAR",
        "game_id": "BIGINT",
        "date": "TIMESTAMP(6)",
        "home_team": "VARCHAR",
        "away_team": "VARCHAR",
        "home_team_id": "BIGINT",
        "away_team_id": "BIGINT",
        "home_score": "BIGINT",
        "away_score": "BIGINT",
        "status": "BIGINT",
        "match_is_opta": "BOOLEAN",
        "has_preview": "BOOLEAN",
        "stage_id": "BIGINT",
        "stage": "VARCHAR",
        "aggregate_winner_field": "VARCHAR",
        "extra_result_field": "VARCHAR",
        # These source fields have historically mixed numbers, empty strings
        # and textual aggregate markers.  Production Bronze already exposes
        # them as VARCHAR; keep the additive V3 contract write-compatible.
        "home_extratime_score": "VARCHAR",
        "away_extratime_score": "VARCHAR",
        "home_penalty_score": "VARCHAR",
        "away_penalty_score": "VARCHAR",
        "home_red_cards": "BIGINT",
        "away_red_cards": "BIGINT",
        "home_yellow_cards": "BIGINT",
        "away_yellow_cards": "BIGINT",
        "home_team_country_code": "VARCHAR",
        "away_team_country_code": "VARCHAR",
        "home_team_country_name": "VARCHAR",
        "away_team_country_name": "VARCHAR",
        "bets": "VARCHAR",
        "incidents": "VARCHAR",
        "comment_count": "BIGINT",
        "elapsed": "VARCHAR",
        "first_half_ended_at_utc": "VARCHAR",
        "has_incidents_summary": "BOOLEAN",
        "is_lineup_confirmed": "BOOLEAN",
        "is_stream_available": "BOOLEAN",
        "is_top_match": "BOOLEAN",
        "last_scorer": "DOUBLE",
        "period": "BIGINT",
        "score_changed_at": "VARCHAR",
        "second_half_started_at_utc": "VARCHAR",
        "start_time": "VARCHAR",
        "started_at_utc": "VARCHAR",
        "winner_field": "DOUBLE",
        **_SOURCE_METADATA_COLUMNS,
        **_SCOPE_STORAGE_COLUMNS,
    },
    "whoscored_match_incidents": {
        "entity_key": "VARCHAR",
        "league": "VARCHAR",
        "season": "VARCHAR",
        "game_id": "BIGINT",
        "game": "VARCHAR",
        "stage_id": "BIGINT",
        "stage": "VARCHAR",
        "match_is_opta": "BOOLEAN",
        "source_ordinal": "BIGINT",
        "source_path": "VARCHAR",
        "source_incident_id": "VARCHAR",
        "incident_type": "VARCHAR",
        "incident_subtype": "VARCHAR",
        "minute": "BIGINT",
        "expanded_minute": "BIGINT",
        "period": "VARCHAR",
        "field": "VARCHAR",
        "team_id": "BIGINT",
        "team": "VARCHAR",
        "player_id": "BIGINT",
        "player": "VARCHAR",
        "participating_player_id": "BIGINT",
        "participating_player": "VARCHAR",
        **_SOURCE_METADATA_COLUMNS,
        **_SCOPE_STORAGE_COLUMNS,
    },
    "whoscored_match_bets": {
        "entity_key": "VARCHAR",
        "league": "VARCHAR",
        "season": "VARCHAR",
        "game_id": "BIGINT",
        "game": "VARCHAR",
        "stage_id": "BIGINT",
        "stage": "VARCHAR",
        "source_outcome": "VARCHAR",
        "source_bet_id": "VARCHAR",
        "bet_name": "VARCHAR",
        "source_offer_ordinal": "BIGINT",
        "provider_id": "BIGINT",
        "betting_provider": "VARCHAR",
        "odds_decimal": "DOUBLE",
        "odds_fractional": "VARCHAR",
        "odds_us": "VARCHAR",
        "clickout_url": "VARCHAR",
        "source_path": "VARCHAR",
        **_SOURCE_METADATA_COLUMNS,
        **_SCOPE_STORAGE_COLUMNS,
    },
    "whoscored_stage_standings": dict(_SEASON_TABLE_COLUMNS),
    "whoscored_stage_forms": dict(_SEASON_TABLE_COLUMNS),
    "whoscored_stage_streaks": dict(_SEASON_TABLE_COLUMNS),
    "whoscored_stage_performance": dict(_SEASON_TABLE_COLUMNS),
    "whoscored_matches": {
        **_MATCH_IDENTITY_COLUMNS,
        "home_team_id": "BIGINT",
        "home_team": "VARCHAR",
        "away_team_id": "BIGINT",
        "away_team": "VARCHAR",
        "home_score": "BIGINT",
        "away_score": "BIGINT",
        "status": "VARCHAR",
        "period": "VARCHAR",
        "status_code": "BIGINT",
        "period_code": "BIGINT",
        "expanded_max_minute": "BIGINT",
        "attendance": "BIGINT",
        "venue_name": "VARCHAR",
        "referee_id": "BIGINT",
        "referee_name": "VARCHAR",
        "weather": "VARCHAR",
        "start_time": "VARCHAR",
        "home_manager": "VARCHAR",
        "away_manager": "VARCHAR",
        **_SOURCE_METADATA_COLUMNS,
        **_MATCH_STORAGE_COLUMNS,
    },
    "whoscored_events": {
        **_MATCH_IDENTITY_COLUMNS,
        "source_event_id": "BIGINT",
        "opta_event_id": "BIGINT",
        "team_event_id": "BIGINT",
        "period": "VARCHAR",
        "minute": "BIGINT",
        # Legacy Bronze inferred this nullable clock component as DOUBLE.
        # Normalise every V3 batch to the same explicit physical type.
        "second": "DOUBLE",
        "expanded_minute": "BIGINT",
        "type": "VARCHAR",
        "outcome_type": "VARCHAR",
        "team_id": "BIGINT",
        "team": "VARCHAR",
        "player_id": "BIGINT",
        "player": "VARCHAR",
        "x": "DOUBLE",
        "y": "DOUBLE",
        "end_x": "DOUBLE",
        "end_y": "DOUBLE",
        "goal_mouth_y": "DOUBLE",
        "goal_mouth_z": "DOUBLE",
        "blocked_x": "DOUBLE",
        "blocked_y": "DOUBLE",
        "qualifiers": "VARCHAR",
        "is_touch": "BOOLEAN",
        "is_shot": "BOOLEAN",
        "is_goal": "BOOLEAN",
        "card_type": "VARCHAR",
        "related_team_event_id": "BIGINT",
        "related_player_id": "BIGINT",
        "satisfied_events_types": "VARCHAR",
        **_SOURCE_METADATA_COLUMNS,
        **_MATCH_STORAGE_COLUMNS,
    },
    "whoscored_lineups": {
        **_MATCH_IDENTITY_COLUMNS,
        "team_id": "BIGINT",
        "team": "VARCHAR",
        "side": "VARCHAR",
        "player_id": "BIGINT",
        "player": "VARCHAR",
        "shirt_no": "DOUBLE",
        "position": "VARCHAR",
        "is_starter": "BOOLEAN",
        "is_man_of_the_match": "BOOLEAN",
        "subbed_in_expanded_minute": "DOUBLE",
        "subbed_out_expanded_minute": "DOUBLE",
        "minutes_played": "DOUBLE",
        "rating": "DOUBLE",
        "height": "DOUBLE",
        "weight": "DOUBLE",
        "age": "DOUBLE",
        **_SOURCE_METADATA_COLUMNS,
        **_MATCH_STORAGE_COLUMNS,
    },
    "whoscored_substitutions": {
        **_MATCH_IDENTITY_COLUMNS,
        "side": "VARCHAR",
        "team_id": "BIGINT",
        "team": "VARCHAR",
        "player_id": "BIGINT",
        "player": "VARCHAR",
        "action": "VARCHAR",
        "expanded_minute": "BIGINT",
        "related_player_id": "BIGINT",
        **_SOURCE_METADATA_COLUMNS,
        **_MATCH_STORAGE_COLUMNS,
    },
    "whoscored_formations": {
        **_MATCH_IDENTITY_COLUMNS,
        "side": "VARCHAR",
        "team_id": "BIGINT",
        "team": "VARCHAR",
        "formation_index": "BIGINT",
        "formation_id": "BIGINT",
        "formation_name": "VARCHAR",
        "start_expanded_minute": "BIGINT",
        "end_expanded_minute": "BIGINT",
        "captain_player_id": "BIGINT",
        "player_ids": "VARCHAR",
        "formation_slots": "VARCHAR",
        "formation_positions": "VARCHAR",
        "jersey_numbers": "VARCHAR",
        **_SOURCE_METADATA_COLUMNS,
        **_MATCH_STORAGE_COLUMNS,
    },
    "whoscored_team_match_stats": {
        **_MATCH_IDENTITY_COLUMNS,
        "side": "VARCHAR",
        "team_id": "BIGINT",
        "team": "VARCHAR",
        "player_id": "BIGINT",
        "player": "VARCHAR",
        **_STAT_LEAF_COLUMNS,
        "source_schema_fingerprint": "VARCHAR",
        **_MATCH_STORAGE_COLUMNS,
    },
    "whoscored_player_match_stats": {
        **_MATCH_IDENTITY_COLUMNS,
        "side": "VARCHAR",
        "team_id": "BIGINT",
        "team": "VARCHAR",
        "player_id": "BIGINT",
        "player": "VARCHAR",
        **_STAT_LEAF_COLUMNS,
        "source_schema_fingerprint": "VARCHAR",
        **_MATCH_STORAGE_COLUMNS,
    },
    "whoscored_team_stage_stats": {
        **_STAGE_STAT_COLUMNS,
        # Positional stagestatfeed rows retain their complete source tuple;
        # summary/Detailed rows share the record/document fingerprints below.
        **_SOURCE_METADATA_COLUMNS,
    },
    "whoscored_player_stage_stats": dict(_STAGE_STAT_COLUMNS),
    "whoscored_referee_stage_stats": dict(_STAGE_STAT_COLUMNS),
    "whoscored_preview_lineups": {
        **_MATCH_IDENTITY_COLUMNS,
        "side": "VARCHAR",
        "team": "VARCHAR",
        "player_id": "BIGINT",
        "player": "VARCHAR",
        "position": "VARCHAR",
        "formation": "VARCHAR",
        "rating": "DOUBLE",
        "source_path": "VARCHAR",
        **_SOURCE_METADATA_COLUMNS,
        **_PREVIEW_STORAGE_COLUMNS,
    },
    "whoscored_missing_players": {
        **_MATCH_IDENTITY_COLUMNS,
        "team": "VARCHAR",
        "player": "VARCHAR",
        "player_id": "BIGINT",
        "reason": "VARCHAR",
        "status": "VARCHAR",
        **_SOURCE_METADATA_COLUMNS,
        **_PREVIEW_STORAGE_COLUMNS,
    },
    "whoscored_preview_sections": {
        **_MATCH_IDENTITY_COLUMNS,
        "section_type": "VARCHAR",
        "source": "VARCHAR",
        "heading": "VARCHAR",
        "text": "VARCHAR",
        **_SOURCE_METADATA_COLUMNS,
        **_PREVIEW_STORAGE_COLUMNS,
    },
    PROFILE_VERSIONS_TABLE: {
        "player_id": "BIGINT",
        "name": "VARCHAR",
        "current_team_id": "BIGINT",
        "current_team_name": "VARCHAR",
        "shirt_number": "INTEGER",
        "age": "INTEGER",
        "date_of_birth": "DATE",
        "height_cm": "INTEGER",
        "nationality": "VARCHAR",
        "country_code": "VARCHAR",
        "positions": "VARCHAR",
        **_SOURCE_METADATA_COLUMNS,
        "payload_sha256": "VARCHAR",
        "raw_uri": "VARCHAR",
        "parser_version": "VARCHAR",
        "fetched_at": "TIMESTAMP(6)",
        "_profile_batch_id": "VARCHAR",
        **_METADATA_COLUMNS,
    },
    "whoscored_player_stage_participations": {
        "player_id": "BIGINT",
        "record_type": "VARCHAR",
        "region_id": "BIGINT",
        "tournament_id": "BIGINT",
        "source_season_id": "BIGINT",
        "stage_id": "BIGINT",
        "game_id": "BIGINT",
        "tournament": "VARCHAR",
        "season": "VARCHAR",
        "stage": "VARCHAR",
        "team_id": "BIGINT",
        "team": "VARCHAR",
        "position": "VARCHAR",
        "source_path": "VARCHAR",
        **_SOURCE_METADATA_COLUMNS,
        "payload_json": "VARCHAR",
        "_profile_batch_id": "VARCHAR",
        "_payload_sha256": "VARCHAR",
        "_parser_version": "VARCHAR",
        **_METADATA_COLUMNS,
    },
    "whoscored_player_characteristics": {
        "player_id": "BIGINT",
        "kind": "VARCHAR",
        "name": "VARCHAR",
        "category": "VARCHAR",
        "level": "VARCHAR",
        "level_class": "VARCHAR",
        "position": "BIGINT",
        **_SOURCE_METADATA_COLUMNS,
        "_profile_batch_id": "VARCHAR",
        "_payload_sha256": "VARCHAR",
        "_parser_version": "VARCHAR",
        **_METADATA_COLUMNS,
    },
    EVENT_TYPE_DICTIONARY_TABLE: {
        "dictionary_sha256": "VARCHAR",
        "event_type_code": "BIGINT",
        "event_type_name": "VARCHAR",
        "first_seen_game_id": "BIGINT",
        "parser_version": "VARCHAR",
        **_SOURCE_METADATA_COLUMNS,
        **_METADATA_COLUMNS,
    },
}

if set(WHOSCORED_BUSINESS_COLUMN_CONTRACTS) != set(WHOSCORED_BUSINESS_TABLES):
    missing = sorted(
        set(WHOSCORED_BUSINESS_TABLES) - set(WHOSCORED_BUSINESS_COLUMN_CONTRACTS)
    )
    extra = sorted(
        set(WHOSCORED_BUSINESS_COLUMN_CONTRACTS) - set(WHOSCORED_BUSINESS_TABLES)
    )
    raise RuntimeError(
        f"invalid WhoScored business schema contracts: missing={missing}, extra={extra}"
    )

CATALOG_MANIFEST_COLUMNS: dict[str, str] = {
    "batch_id": "VARCHAR",
    "payload_sha256": "VARCHAR",
    "raw_uri": "VARCHAR",
    "raw_inputs_json": "VARCHAR",
    "raw_provenance_sha256": "VARCHAR",
    "discovery_mode": "VARCHAR",
    "as_of_date": "DATE",
    "parent_catalog_batch_id": "VARCHAR",
    "parent_catalog_payload_sha256": "VARCHAR",
    "parent_catalog_raw_provenance_sha256": "VARCHAR",
    "parser_version": "VARCHAR",
    "state": "VARCHAR",
    "competitions_count": "BIGINT",
    "seasons_count": "BIGINT",
    "stages_count": "BIGINT",
    "quarantined_count": "BIGINT",
    "schema_fingerprint": "VARCHAR",
    "started_at": "TIMESTAMP(6)",
    "completed_at": "TIMESTAMP(6)",
    "error": "VARCHAR",
    **_METADATA_COLUMNS,
}

SCOPE_MANIFEST_COLUMNS: dict[str, str] = {
    "league": "VARCHAR",
    "season": "VARCHAR",
    "entity_group": "VARCHAR",
    "batch_id": "VARCHAR",
    "payload_sha256": "VARCHAR",
    "raw_uris_json": "VARCHAR",
    "parser_version": "VARCHAR",
    "state": "VARCHAR",
    "entity_counts_json": "VARCHAR",
    "dataset_states_json": "VARCHAR",
    "schema_fingerprint": "VARCHAR",
    "started_at": "TIMESTAMP(6)",
    "completed_at": "TIMESTAMP(6)",
    "error": "VARCHAR",
    **_METADATA_COLUMNS,
}

MATCH_MANIFEST_COLUMNS: dict[str, str] = {
    "league": "VARCHAR",
    "season": "VARCHAR",
    "game_id": "BIGINT",
    "game": "VARCHAR",
    "kickoff": "TIMESTAMP(6)",
    "batch_id": "VARCHAR",
    "payload_sha256": "VARCHAR",
    "raw_uri": "VARCHAR",
    "parser_version": "VARCHAR",
    "availability_version": "VARCHAR",
    "state": "VARCHAR",
    "is_final": "BOOLEAN",
    "is_opta": "BOOLEAN",
    "events_count": "BIGINT",
    "lineups_count": "BIGINT",
    "lineups_available": "BOOLEAN",
    "transport_mode": "VARCHAR",
    "proxy_mode": "VARCHAR",
    "http_status": "INTEGER",
    "failure_code": "VARCHAR",
    "error": "VARCHAR",
    "attempt_no": "INTEGER",
    "retry_after": "TIMESTAMP(6)",
    "fetched_at": "TIMESTAMP(6)",
    "completed_at": "TIMESTAMP(6)",
    "direct_bytes": "BIGINT",
    "paid_bytes": "BIGINT",
    "entity_counts_json": "VARCHAR",
    "dataset_statuses_json": "VARCHAR",
    "schema_fingerprint": "VARCHAR",
    **_METADATA_COLUMNS,
}

PREVIEW_MANIFEST_COLUMNS: dict[str, str] = {
    "league": "VARCHAR",
    "season": "VARCHAR",
    "game_id": "BIGINT",
    "game": "VARCHAR",
    "kickoff": "TIMESTAMP(6)",
    "batch_id": "VARCHAR",
    "payload_sha256": "VARCHAR",
    "raw_uri": "VARCHAR",
    "parser_version": "VARCHAR",
    "availability_version": "VARCHAR",
    "state": "VARCHAR",
    "missing_players_count": "BIGINT",
    "entity_counts_json": "VARCHAR",
    "dataset_statuses_json": "VARCHAR",
    "schema_fingerprint": "VARCHAR",
    "transport_mode": "VARCHAR",
    "proxy_mode": "VARCHAR",
    "http_status": "INTEGER",
    "failure_code": "VARCHAR",
    "error": "VARCHAR",
    "attempt_no": "INTEGER",
    "retry_after": "TIMESTAMP(6)",
    "fetched_at": "TIMESTAMP(6)",
    "completed_at": "TIMESTAMP(6)",
    "direct_bytes": "BIGINT",
    "paid_bytes": "BIGINT",
    **_METADATA_COLUMNS,
}

PROFILE_MANIFEST_COLUMNS: dict[str, str] = {
    "player_id": "BIGINT",
    "payload_sha256": "VARCHAR",
    "raw_uri": "VARCHAR",
    "parser_version": "VARCHAR",
    "availability_version": "VARCHAR",
    "state": "VARCHAR",
    "http_status": "INTEGER",
    "failure_code": "VARCHAR",
    "error": "VARCHAR",
    "attempt_no": "INTEGER",
    "retry_after": "TIMESTAMP(6)",
    "transport_mode": "VARCHAR",
    "proxy_mode": "VARCHAR",
    "direct_bytes": "BIGINT",
    "paid_bytes": "BIGINT",
    "fetched_at": "TIMESTAMP(6)",
    "completed_at": "TIMESTAMP(6)",
    "participations_count": "BIGINT",
    "_profile_batch_id": "VARCHAR",
    **_METADATA_COLUMNS,
}

WHOSCORED_MANIFEST_COLUMN_CONTRACTS: dict[str, dict[str, str]] = {
    CATALOG_MANIFEST_TABLE: CATALOG_MANIFEST_COLUMNS,
    SCOPE_MANIFEST_TABLE: SCOPE_MANIFEST_COLUMNS,
    MATCH_MANIFEST_TABLE: MATCH_MANIFEST_COLUMNS,
    PREVIEW_MANIFEST_TABLE: PREVIEW_MANIFEST_COLUMNS,
    PROFILE_MANIFEST_TABLE: PROFILE_MANIFEST_COLUMNS,
}

WHOSCORED_ALL_TABLE_CONTRACTS: dict[str, dict[str, str]] = {
    **WHOSCORED_BUSINESS_COLUMN_CONTRACTS,
    **WHOSCORED_MANIFEST_COLUMN_CONTRACTS,
}

_UNPARTITIONED_TABLES = frozenset(
    {
        "whoscored_competitions",
        "whoscored_seasons",
        "whoscored_stages",
        EVENT_TYPE_DICTIONARY_TABLE,
        CATALOG_MANIFEST_TABLE,
    }
)
_PLAYER_BUCKET_TABLES = frozenset(
    {
        PROFILE_VERSIONS_TABLE,
        "whoscored_player_stage_participations",
        "whoscored_player_characteristics",
        PROFILE_MANIFEST_TABLE,
    }
)

_SCOPE_MANIFEST_CACHE_COLUMNS: tuple[str, ...] = (
    "league",
    "season",
    "entity_group",
    "batch_id",
    "entity_counts_json",
    "dataset_states_json",
    "payload_sha256",
    "raw_uris_json",
    "parser_version",
    "completed_at",
    "_ingested_at",
)

_MATCH_MANIFEST_CACHE_COLUMNS: tuple[str, ...] = (
    "league",
    "season",
    "game_id",
    "state",
    "batch_id",
    "_batch_id",
    "raw_uri",
    "payload_sha256",
    "parser_version",
    "availability_version",
    "attempt_no",
    "retry_after",
    "failure_code",
    "error",
    "fetched_at",
    "completed_at",
    "_ingested_at",
    "entity_counts_json",
    "events_count",
    "lineups_count",
)

_PREVIEW_MANIFEST_CACHE_COLUMNS: tuple[str, ...] = (
    "league",
    "season",
    "game_id",
    "state",
    "batch_id",
    "_batch_id",
    "raw_uri",
    "parser_version",
    "availability_version",
    "attempt_no",
    "retry_after",
    "fetched_at",
    "completed_at",
    "_ingested_at",
    "missing_players_count",
    "entity_counts_json",
    "dataset_statuses_json",
)

_VISIBLE_SCHEDULE_CACHE_COLUMNS: tuple[str, ...] = (
    "league",
    "season",
    "game_id",
    "game",
    "date",
    "status",
    "match_is_opta",
    "is_lineup_confirmed",
    "home_score",
    "away_score",
    "stage_id",
    "home_team",
    "away_team",
    "has_preview",
    "_scope_batch_id",
    "_ingested_at",
)

_ROSTER_BUSINESS_TABLES: tuple[str, ...] = (
    "whoscored_lineups",
    "whoscored_player_match_stats",
    "whoscored_events",
    "whoscored_substitutions",
    "whoscored_player_stage_stats",
    "whoscored_missing_players",
    "whoscored_preview_lineups",
)


def _whoscored_partition_spec(table: str) -> Optional[tuple[tuple[str, str], ...]]:
    if table in _UNPARTITIONED_TABLES:
        return None
    if table in _PLAYER_BUCKET_TABLES:
        return (("player_id", "bucket(32)"),)
    return (("league", "identity"), ("season", "identity"))


def _nl(value: Any) -> tuple[int, Any]:
    """Key matching Trino ``ORDER BY col DESC NULLS LAST`` under ``max`` / ``reverse=True``."""
    return (0, None) if value is None else (1, value)


def _naive_utc(value: Any) -> Optional[datetime]:
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            return value.astimezone(timezone.utc).replace(tzinfo=None)
        return value
    if isinstance(value, str):
        text = value.strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        dt = datetime.fromisoformat(text)
        if dt.tzinfo is not None:
            return dt.astimezone(timezone.utc).replace(tzinfo=None)
        return dt
    return None


def _json_obj(raw: Any) -> dict[str, Any]:
    if not raw or not isinstance(raw, str):
        return {}
    try:
        parsed = json.loads(raw)
    except (TypeError, ValueError):
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _json_has_key(raw: Any, key: str) -> bool:
    obj = _json_obj(raw)
    return key in obj and obj[key] is not None


def event_type_dictionary_sha256(event_types: Mapping[str, int]) -> str:
    """Content identity of one source event-type dictionary."""

    encoded = json.dumps(
        {str(name): int(code) for name, code in event_types.items()},
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


class BatchConflict(RuntimeError):
    """An existing physical batch disagrees with the parsed row counts."""


class ScheduleCompletenessError(ValueError):
    """A season schedule would hide rows in the published complete snapshot."""

    def __init__(
        self, *, new_count: int, old_count: int, missing_game_ids: Iterable[int] = ()
    ) -> None:
        self.new_count = new_count
        self.old_count = old_count
        self.missing_game_ids = tuple(sorted(set(missing_game_ids)))
        detail = (
            f"; missing_game_ids={list(self.missing_game_ids)}"
            if self.missing_game_ids else ""
        )
        super().__init__(
            f"whoscored_schedule completeness guard: new={new_count}, old={old_count}, "
            f"published snapshot cannot shrink{detail}"
        )


class IncidentsCompletenessError(ValueError):
    """A season incident snapshot would hide rows already published (#WS-233-85).

    WhoScored's playoff calendar empties ``incidents`` of finished games that
    stay in the schedule when later rounds appear. The strict no-shrink guard
    still rejects the snapshot; the typed error carries the published batch and
    the per-game diff so ``sync_schedule`` can retain the published rows of
    games that dropped to zero instead of losing them.
    """

    def __init__(
        self,
        *,
        new_count: int,
        old_count: int,
        detail: str = "",
        published_batch_id: str = "",
        dropped_games: Optional[Mapping[int, tuple[int, int]]] = None,
    ) -> None:
        self.new_count = new_count
        self.old_count = old_count
        self.published_batch_id = str(published_batch_id or "")
        self.dropped_games = {
            int(game): (int(before), int(after))
            for game, (before, after) in (dropped_games or {}).items()
        }
        super().__init__(
            f"whoscored_match_incidents completeness guard: new={new_count}, "
            f"old={old_count}, published snapshot cannot shrink{detail}"
        )


def _lock_commit_sequence(method):
    """Serialize identical batch identities across Airflow task processes."""

    @wraps(method)
    def wrapped(self, commits, *args, **kwargs):
        ordered = tuple(commits)
        keys = []
        for commit in ordered:
            if hasattr(commit, "game_id"):
                league = getattr(commit, "league", "")
                season = getattr(commit, "season", "")
                identity = f"{league}:{season}:{int(commit.game_id)}"
                if method.__name__ == "commit_matches":
                    keys.append(f"scope:{league}:{season}:matches")
                elif method.__name__ == "commit_previews":
                    keys.append(f"scope:{league}:{season}:previews")
            else:
                identity = f"player:{int(commit.player_id)}"
            keys.append(f"{method.__name__}:{identity}")
        with self._commit_locks(keys):
            return method(self, ordered, *args, **kwargs)

    return wrapped


def _lock_catalog_commit(method):
    @wraps(method)
    def wrapped(self, catalog, *args, **kwargs):
        with self._commit_locks(("catalog",)):
            return method(self, catalog, *args, **kwargs)

    return wrapped


def _lock_scope_commit(method):
    @wraps(method)
    def wrapped(self, *args, **kwargs):
        scope = dict(zip(("league", "season", "entity_group"), args))
        scope.update(kwargs)
        # Stage cleanup shares the commit lock even when its caller passes the
        # league and season positionally and has no entity_group argument.
        scope.setdefault("entity_group", "stages")
        identity = ":".join(
            str(scope.get(name) or "") for name in ("league", "season", "entity_group")
        )
        lock_identities = [f"scope:{identity}"]
        if (
            method.__name__ == "cleanup_stage_feed_snapshot"
            or SCOPE_STAGE_FEED_TABLES.intersection(scope.get("datasets", {}))
        ):
            # Legacy season publishers and weekly stages replace the same
            # current rows. Serialize their checks as well as their writes so
            # a base snapshot cannot change between validation and publication.
            stage_scope = ":".join(
                str(scope.get(name) or "") for name in ("league", "season")
            )
            lock_identities.append(f"scope-stage:{stage_scope}")
        with self._commit_locks(lock_identities):
            return method(self, *args, **kwargs)

    return wrapped


def _utc_now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _clean_unicode(value: str) -> str:
    """Turn JSON surrogate pairs into valid Unicode and replace lone halves."""
    try:
        value.encode("utf-8")
        return value
    except UnicodeEncodeError:
        return value.encode("utf-16-le", "surrogatepass").decode("utf-16-le", "replace")


def _clean_json_unicode(value: Any) -> Any:
    if isinstance(value, str):
        return _clean_unicode(value)
    if isinstance(value, Mapping):
        return {
            _clean_unicode(str(key)): _clean_json_unicode(item)
            for key, item in value.items()
        }
    if isinstance(value, (list, tuple)):
        return [_clean_json_unicode(item) for item in value]
    return value


def canonical_catalog_rows(
    rows: Mapping[str, Sequence[Mapping[str, Any]]],
) -> dict[str, tuple[dict[str, Any], ...]]:
    """Return the order-independent canonical catalog wire representation."""

    canonical: dict[str, tuple[dict[str, Any], ...]] = {}
    for kind in ("competitions", "seasons", "stages"):
        materialised = [
            dict(_clean_json_unicode(dict(row))) for row in rows.get(kind, ())
        ]
        canonical[kind] = tuple(
            sorted(
                materialised,
                key=lambda row: json.dumps(
                    row,
                    ensure_ascii=False,
                    sort_keys=True,
                    separators=(",", ":"),
                    default=str,
                ),
            )
        )
    return canonical


def catalog_payload_sha256(
    rows: Mapping[str, Sequence[Mapping[str, Any]]],
) -> str:
    """Hash all canonical catalog rows for manifest/read-back integrity."""

    payload = json.dumps(
        canonical_catalog_rows(rows),
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def canonical_catalog_raw_inputs(
    raw_inputs: Sequence[Mapping[str, Any]],
) -> tuple[dict[str, Any], ...]:
    """Return the exact order-independent catalog provenance representation."""

    materialised = [dict(_clean_json_unicode(dict(item))) for item in raw_inputs]
    return tuple(
        sorted(
            materialised,
            key=lambda item: json.dumps(
                item,
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
                default=str,
            ),
        )
    )


def catalog_raw_provenance_sha256(
    raw_inputs: Sequence[Mapping[str, Any]],
) -> str:
    """Hash the complete canonical list of raw observations."""

    payload = json.dumps(
        canonical_catalog_raw_inputs(raw_inputs),
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _catalog_manifest_as_of_date(value: Any) -> date:
    """Decode one exact manifest DATE without accepting datetime coercion."""

    if type(value) is date:
        return value
    if type(value) is str and re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
        try:
            parsed = date.fromisoformat(value)
        except ValueError as exc:
            raise BatchConflict("catalog manifest has an invalid as_of_date") from exc
        if parsed.isoformat() == value:
            return parsed
    raise BatchConflict("catalog manifest has an invalid as_of_date")


def _validate_catalog_raw_provenance(
    *,
    batch_id: str,
    raw_inputs_json: str,
    raw_provenance_sha256: str,
    as_of_date: date,
) -> None:
    """Verify direct inputs or their content-addressed provenance descriptor."""

    if re.fullmatch(r"[0-9a-f]{64}", raw_provenance_sha256) is None:
        raise BatchConflict(f"catalog {batch_id} has an invalid raw provenance sha256")
    try:
        decoded = json.loads(raw_inputs_json)
    except (TypeError, ValueError) as exc:
        raise BatchConflict(f"catalog {batch_id} has invalid raw_inputs_json") from exc
    if not isinstance(decoded, list) or not decoded:
        raise BatchConflict(
            f"catalog {batch_id} raw_inputs_json must be a non-empty list"
        )
    if any(not isinstance(item, dict) for item in decoded):
        raise BatchConflict(f"catalog {batch_id} raw_inputs_json contains a non-object")
    expected_as_of = as_of_date.isoformat()
    if any(str(item.get("as_of_date") or "") != expected_as_of for item in decoded):
        raise BatchConflict(
            f"catalog {batch_id} raw provenance is not bound to as_of_date"
        )
    if catalog_raw_provenance_sha256(decoded) == raw_provenance_sha256:
        return
    descriptors = [
        item
        for item in decoded
        if str(item.get("target_id") or "").startswith("whoscored:catalog-provenance:")
    ]
    if len(descriptors) == 1:
        descriptor = descriptors[0]
        if (
            str(descriptor.get("target_id") or "")
            == f"whoscored:catalog-provenance:{batch_id}"
            and str(descriptor.get("payload_sha256") or "") == raw_provenance_sha256
            and str(descriptor.get("raw_uri") or "")
            and type(descriptor.get("input_count")) is int
            and int(descriptor["input_count"]) > 0
        ):
            return
    raise BatchConflict(
        f"catalog {batch_id} raw provenance hash is not reconstructible "
        "from its manifest"
    )


def _sql_string(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def _recoverable_parse_failed_sha_list() -> str:
    return ", ".join(
        _sql_string(sha) for sha in sorted(_RECOVERABLE_PARSE_FAILED_SHA256S)
    )


def _coerce_bool(value: Any) -> bool:
    """Coerce source/driver booleans without treating ``"false"`` as true."""
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    if isinstance(value, (int, float)):
        return bool(value)
    normalised = str(value).strip().lower()
    if normalised in {"true", "1", "yes", "y", "t"}:
        return True
    if normalised in {"false", "0", "no", "n", "f", ""}:
        return False
    raise ValueError(f"invalid boolean value from WhoScored/Trino: {value!r}")


MATCH_BATCH_ID_PREFIX = "ws2-v3-"
PREVIEW_BATCH_ID_PREFIX = "wsp2-v3-"
MATCH_NOT_AVAILABLE_BATCH_ID_PREFIX = "wsna2-v3-"
PREVIEW_NOT_AVAILABLE_BATCH_ID_PREFIX = "wspna2-v3-"
PROFILE_BATCH_ID_PREFIX = "wspr2-v3-"
PROFILE_NOT_AVAILABLE_BATCH_ID_PREFIX = "wsprna2-"


def deterministic_game_batch_id(
    game_id: int,
    payload_sha256: str,
    parser_version: str = PARSER_VERSION,
    *,
    league: str,
    season: str,
) -> str:
    """Return the V3 physical identity bound to its complete logical scope."""

    value = json.dumps(
        {
            "game_id": int(game_id),
            "league": league,
            "parser_version": parser_version,
            "payload_sha256": payload_sha256,
            "season": season,
            "version": "match-v3",
        },
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return MATCH_BATCH_ID_PREFIX + hashlib.sha256(value).hexdigest()


def deterministic_preview_batch_id(
    game_id: int,
    payload_sha256: str,
    parser_version: str = PARSER_VERSION,
    *,
    league: str,
    season: str,
) -> str:
    """Return the V3 preview identity bound to its complete logical scope."""

    value = json.dumps(
        {
            "game_id": int(game_id),
            "league": league,
            "parser_version": parser_version,
            "payload_sha256": payload_sha256,
            "season": season,
            "version": "preview-v3",
        },
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return PREVIEW_BATCH_ID_PREFIX + hashlib.sha256(value).hexdigest()


def deterministic_profile_not_available_batch_id(
    player_id: int,
    *,
    failure_code: str,
    http_status: Optional[int],
    payload_sha256: Optional[str],
    raw_uri: Optional[str],
    parser_version: str = PARSER_VERSION,
    availability_version: str = MATCH_AVAILABILITY_VERSION,
) -> str:
    """Bind one durable source-owned profile absence proof to its player."""

    if int(player_id) <= 0:
        raise ValueError("profile not-available player_id must be positive")
    if not str(failure_code):
        raise ValueError("profile not-available failure_code is required")
    identity = json.dumps(
        {
            "availability_version": str(availability_version),
            "failure_code": str(failure_code),
            "http_status": int(http_status) if http_status is not None else None,
            "parser_version": str(parser_version),
            "payload_sha256": (
                str(payload_sha256) if payload_sha256 is not None else None
            ),
            "player_id": int(player_id),
            "raw_uri": str(raw_uri) if raw_uri is not None else None,
            "state": "not_available",
        },
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return PROFILE_NOT_AVAILABLE_BATCH_ID_PREFIX + hashlib.sha256(identity).hexdigest()


def _deterministic_game_not_available_batch_id(
    prefix: str,
    kind: str,
    game_id: int,
    *,
    league: str,
    season: str,
    failure_code: str,
    http_status: Optional[int],
    payload_sha256: Optional[str],
    raw_uri: Optional[str],
    parser_version: str,
    availability_version: str,
) -> str:
    if int(game_id) <= 0 or not league or not season or not str(failure_code):
        raise ValueError(f"{kind} not-available identity is incomplete")
    identity = json.dumps(
        {
            "availability_version": str(availability_version),
            "failure_code": str(failure_code),
            "game_id": int(game_id),
            "http_status": int(http_status) if http_status is not None else None,
            "kind": kind,
            "league": str(league),
            "parser_version": str(parser_version),
            "payload_sha256": (
                str(payload_sha256) if payload_sha256 is not None else None
            ),
            "raw_uri": str(raw_uri) if raw_uri is not None else None,
            "season": str(season),
            "state": "not_available",
        },
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return prefix + hashlib.sha256(identity).hexdigest()


def deterministic_match_not_available_batch_id(
    game_id: int,
    *,
    league: str,
    season: str,
    failure_code: str,
    http_status: Optional[int],
    payload_sha256: Optional[str],
    raw_uri: Optional[str],
    parser_version: str = PARSER_VERSION,
    availability_version: str = MATCH_AVAILABILITY_VERSION,
) -> str:
    return _deterministic_game_not_available_batch_id(
        MATCH_NOT_AVAILABLE_BATCH_ID_PREFIX,
        "match",
        game_id,
        league=league,
        season=season,
        failure_code=failure_code,
        http_status=http_status,
        payload_sha256=payload_sha256,
        raw_uri=raw_uri,
        parser_version=parser_version,
        availability_version=availability_version,
    )


def deterministic_preview_not_available_batch_id(
    game_id: int,
    *,
    league: str,
    season: str,
    failure_code: str,
    http_status: Optional[int],
    payload_sha256: Optional[str],
    raw_uri: Optional[str],
    parser_version: str = PARSER_VERSION,
    availability_version: str = MATCH_AVAILABILITY_VERSION,
) -> str:
    return _deterministic_game_not_available_batch_id(
        PREVIEW_NOT_AVAILABLE_BATCH_ID_PREFIX,
        "preview",
        game_id,
        league=league,
        season=season,
        failure_code=failure_code,
        http_status=http_status,
        payload_sha256=payload_sha256,
        raw_uri=raw_uri,
        parser_version=parser_version,
        availability_version=availability_version,
    )


class WhoScoredTruncatedMatchError(WhoScoredParseError):
    """A final match page carries a truncated event stream (#915, #1484)."""


@dataclass(frozen=True)
class MatchCandidate:
    game_id: int
    league: str
    season: str
    game: str
    kickoff: Optional[datetime]
    status: int
    match_is_opta: bool
    attempt_no: int = 1
    exact_candidate_count: Optional[int] = None
    # failure_code of a ``retryable``/``terminal`` journal row (None otherwise).
    previous_failure_code: Optional[str] = None
    # The latest attempt already holds the page bytes and only the parser
    # changed: replay the raw cache regardless of its age.
    parser_replay: bool = False


@dataclass(frozen=True)
class MatchCommit:
    game_id: int
    league: str
    season: str
    game: str
    payload_sha256: str
    raw_uri: str
    events: Sequence[Mapping[str, Any]]
    lineups: Sequence[Mapping[str, Any]]
    lineups_available: bool
    transport_mode: str
    proxy_mode: str = "none"
    http_status: int = 200
    direct_bytes: int = 0
    paid_bytes: int = 0
    parser_version: str = PARSER_VERSION
    availability_version: str = MATCH_AVAILABILITY_VERSION
    kickoff: Optional[datetime] = None
    fetched_at: Optional[datetime] = None
    attempt_no: int = 1
    # Additional matchCentre datasets share the same logical commit point.
    # ``events`` and ``lineups`` remain explicit for the existing consumers.
    datasets: Mapping[str, Sequence[Mapping[str, Any]]] = field(default_factory=dict)
    dataset_statuses: Mapping[str, str] = field(default_factory=dict)
    schema_fingerprint: Optional[str] = None
    is_opta: Optional[bool] = None
    schedule_status: Optional[int] = None

    @property
    def batch_id(self) -> str:
        return deterministic_game_batch_id(
            self.game_id,
            self.payload_sha256,
            self.parser_version,
            league=self.league,
            season=self.season,
        )


@dataclass(frozen=True)
class ManifestFailure:
    game_id: int
    league: str
    season: str
    state: str
    failure_code: str
    error: str
    retry_after: Optional[datetime]
    attempt_no: int
    game: Optional[str] = None
    kickoff: Optional[datetime] = None
    is_opta: Optional[bool] = None
    transport_mode: str = "none"
    proxy_mode: str = "none"
    http_status: Optional[int] = None
    direct_bytes: int = 0
    paid_bytes: int = 0
    payload_sha256: Optional[str] = None
    raw_uri: Optional[str] = None
    parser_version: str = PARSER_VERSION
    availability_version: str = MATCH_AVAILABILITY_VERSION


@dataclass(frozen=True)
class PreviewCommit:
    game_id: int
    league: str
    season: str
    game: str
    payload_sha256: str
    raw_uri: str
    missing_players: Sequence[Mapping[str, Any]]
    transport_mode: str
    proxy_mode: str = "none"
    http_status: int = 200
    direct_bytes: int = 0
    paid_bytes: int = 0
    parser_version: str = PARSER_VERSION
    availability_version: str = MATCH_AVAILABILITY_VERSION
    kickoff: Optional[datetime] = None
    fetched_at: Optional[datetime] = None
    attempt_no: int = 1
    datasets: Mapping[str, Sequence[Mapping[str, Any]]] = field(default_factory=dict)
    dataset_statuses: Mapping[str, str] = field(default_factory=dict)
    schema_fingerprint: Optional[str] = None

    @property
    def batch_id(self) -> str:
        return deterministic_preview_batch_id(
            self.game_id,
            self.payload_sha256,
            self.parser_version,
            league=self.league,
            season=self.season,
        )


@dataclass(frozen=True)
class PreviewFailure:
    game_id: int
    league: str
    season: str
    game: str
    state: str
    failure_code: str
    error: str
    retry_after: Optional[datetime]
    attempt_no: int
    kickoff: Optional[datetime] = None
    payload_sha256: Optional[str] = None
    raw_uri: Optional[str] = None
    transport_mode: str = "none"
    proxy_mode: str = "none"
    http_status: Optional[int] = None
    direct_bytes: int = 0
    paid_bytes: int = 0
    parser_version: str = PARSER_VERSION
    availability_version: str = MATCH_AVAILABILITY_VERSION


@dataclass(frozen=True)
class OfflineReplayCandidate:
    game_id: int
    league: str
    season: str
    game: Optional[str] = None
    kickoff: Optional[datetime] = None
    match_is_opta: Optional[bool] = None
    schedule_status: Optional[int] = None
    attempt_no: int = 1
    payload_sha256: Optional[str] = None
    raw_uri: Optional[str] = None
    manifest_parser_version: Optional[str] = None
    manifest_state: Optional[str] = None
    http_status: int = 200
    direct_bytes: int = 0
    transport_mode: str = "offline_replay"


@dataclass(frozen=True)
class ProfileCommit:
    player_id: int
    profile: Mapping[str, Any]
    payload_sha256: str
    raw_uri: str
    transport_mode: str
    proxy_mode: str = "none"
    direct_bytes: int = 0
    paid_bytes: int = 0
    fetched_at: Optional[datetime] = None
    parser_version: str = PARSER_VERSION
    availability_version: str = MATCH_AVAILABILITY_VERSION
    participations: Sequence[Mapping[str, Any]] = field(default_factory=tuple)
    participations_status: str = "empty"
    characteristics: Sequence[Mapping[str, Any]] = field(default_factory=tuple)

    @property
    def batch_id(self) -> str:
        identity = json.dumps(
            {
                "kind": "profile",
                "parser_version": str(self.parser_version),
                "payload_sha256": str(self.payload_sha256),
                "player_id": int(self.player_id),
                "version": 3,
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        return PROFILE_BATCH_ID_PREFIX + hashlib.sha256(identity).hexdigest()


@dataclass(frozen=True)
class ProfileCandidateSnapshot:
    """One complete, deterministic daily profile candidate generation."""

    player_ids: tuple[int, ...]
    count: int
    payload_sha256: str


class ProfileCandidateCapacityExceeded(RuntimeError):
    """The exact due backlog cannot be completed inside one bounded task."""

    def __init__(self, *, count: int, hard_cap: int) -> None:
        self.count = int(count)
        self.hard_cap = int(hard_cap)
        super().__init__(
            "WhoScored due profile backlog exceeds the daily hard cap: "
            f"count={self.count}, hard_cap={self.hard_cap}"
        )


def entity_id_payload_sha256(entity_ids: Iterable[int]) -> str:
    """Hash one complete positive-ID set independently of source order."""

    raw_values = list(entity_ids)
    if any(type(value) is not int or value <= 0 for value in raw_values):
        raise ValueError("entity ids must be positive and unique")
    values = sorted(raw_values)
    if len(values) != len(set(values)):
        raise ValueError("entity ids must be positive and unique")
    encoded = json.dumps(values, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def profile_candidate_payload_sha256(player_ids: Iterable[int]) -> str:
    """Hash a complete candidate set independently of query priority order."""

    return entity_id_payload_sha256(player_ids)


class WhoScoredRepository:
    """Repository for schedule candidates and per-game logical commits."""

    def __init__(
        self,
        *,
        writer: Optional[IcebergWriter] = None,
        trino: Optional[TrinoTableManager] = None,
        pyiceberg_writer: Optional[PyIcebergBronzeWriter] = None,
        catalog_factory: Optional[Callable[[], Any]] = None,
        catalog: str = "iceberg",
        schema: str = "bronze",
    ) -> None:
        self._owns_writer = writer is None
        if writer is None:
            if pyiceberg_writer is not None or catalog_factory is not None:
                self.writer: Any = WhoScoredWriter(
                    catalog=catalog,
                    pyiceberg_writer=pyiceberg_writer,
                    catalog_factory=catalog_factory,
                )
            else:
                self.writer = WhoScoredWriter(catalog=catalog)
        else:
            self.writer = writer

        writer_uses_pyiceberg_fn = getattr(self.writer, "uses_pyiceberg", None)
        self.uses_pyiceberg = bool(
            trino is None
            and (
                pyiceberg_writer is not None
                or catalog_factory is not None
                or (
                    callable(writer_uses_pyiceberg_fn)
                    and writer_uses_pyiceberg_fn() is True
                )
            )
        )
        self._explicit_pyiceberg_writer = pyiceberg_writer

        if self.uses_pyiceberg:
            self._owns_trino = False
            self.trino: Any = None
            self.budget: Any = None
        else:
            self._owns_trino = writer is None and trino is None
            try:
                self.trino = trino or self.writer._get_trino_manager()
            except BaseException:
                if self._owns_writer:
                    closer = getattr(self.writer, "close", None)
                    if callable(closer):
                        try:
                            closer()
                        except Exception:
                            pass
                raise
            # An injected Trino manager must also back writes.  Otherwise the
            # writer lazily opens a second connection using environment defaults.
            if writer is None and trino is not None:
                self.writer._trino_manager = trino
                if isinstance(self.writer, WhoScoredWriter):
                    self.writer._bronze_writer_backend = BRONZE_WRITER_TRINO
            if isinstance(self.trino, WhoScoredTrinoManager):
                self.budget = self.trino.budget
            elif isinstance(self.writer, WhoScoredWriter):
                self.budget = self.writer.budget
            else:
                self.budget = shared_budget()
            if isinstance(self.writer, WhoScoredWriter):
                self.writer.budget = self.budget
        self.catalog = catalog
        self.schema = schema
        self._published_preview_datasets_cache: dict[
            tuple[str, str, int], frozenset[str]
        ] = {}
        # Dictionary digests already stored; loaded once per process.
        self._event_type_dictionaries: Optional[set[str]] = None
        # Snapshot-ID-keyed caches for zero-staleness PyIceberg manifest reads.
        self._profile_manifest_cache: Optional[
            tuple[int, dict[int, dict[str, Any]], dict[int, dict[str, Any]]]
        ] = None
        self._history_coverage_cache: Optional[
            tuple[
                tuple[Optional[int], Optional[int], Optional[int]],
                datetime,
                dict[tuple[str, str], dict[str, Any]],
            ]
        ] = None
        self._scope_manifest_snap_id: Optional[int] = None
        self._scope_manifest_all_loaded: bool = False
        self._scope_manifest_by_scope: dict[
            tuple[str, str], list[dict[str, Any]]
        ] = {}
        self._match_manifest_snap_id: Optional[int] = None
        self._match_manifest_all_loaded: bool = False
        self._match_manifest_by_scope: dict[
            tuple[str, str],
            tuple[
                dict[int, dict[str, Any]],
                dict[int, dict[str, Any]],
                dict[int, int],
            ],
        ] = {}
        self._preview_manifest_snap_id: Optional[int] = None
        self._preview_manifest_all_loaded: bool = False
        self._preview_manifest_by_scope: dict[
            tuple[str, str],
            tuple[dict[int, dict[str, Any]], dict[int, dict[str, Any]]],
        ] = {}
        self._schedule_cache_snaps: Optional[
            tuple[Optional[int], Optional[int]]
        ] = None
        self._schedule_cache_all_visible_loaded: bool = False
        self._schedule_visible_batches_by_scope: dict[
            tuple[str, str], set[str]
        ] = {}
        self._schedule_rows_by_scope: dict[
            tuple[str, str], list[dict[str, Any]]
        ] = {}
        self._roster_scope_cache: dict[
            tuple[str, str],
            tuple[str, tuple[Optional[int], ...], frozenset[int]],
        ] = {}
        self._history_roster_cache: Any = None
        self._history_roster_clock: Optional[Callable[[], float]] = None

    def bind_history_roster_cache(
        self,
        cache: Any,
        *,
        now: Optional[Callable[[], float]] = None,
    ) -> None:
        """Attach a persistent HistoryState roster cache during a history chunk."""
        self._history_roster_cache = cache
        self._history_roster_clock = now if cache is not None else None

    @property
    def pyiceberg_writer(self) -> PyIcebergBronzeWriter:
        if self._explicit_pyiceberg_writer is not None:
            return self._explicit_pyiceberg_writer
        if isinstance(self.writer, WhoScoredWriter):
            return self.writer.pyiceberg_writer
        raise RuntimeError("Repository was constructed without a PyIcebergBronzeWriter")

    def _iceberg_table_exists(self, table: str) -> bool:
        if isinstance(self.writer, WhoScoredWriter):
            return self.writer.table_exists_pyiceberg(self.schema, table)
        from pyiceberg.exceptions import NoSuchNamespaceError, NoSuchTableError

        try:
            self.pyiceberg_writer.load_table(self.schema, table)
            return True
        except (NoSuchTableError, NoSuchNamespaceError):
            return False

    def _load_table_with_snapshot_id(
        self, table: str
    ) -> tuple[Any, Optional[int]]:
        from pyiceberg.exceptions import NoSuchNamespaceError, NoSuchTableError

        try:
            target = self.pyiceberg_writer.load_table(self.schema, table)
        except (NoSuchTableError, NoSuchNamespaceError):
            return None, None
        snap = target.current_snapshot()
        return target, (int(snap.snapshot_id) if snap is not None else 0)

    def _iceberg_snapshot_id(self, table: str) -> Optional[int]:
        _, snap_id = self._load_table_with_snapshot_id(table)
        return snap_id

    @staticmethod
    def _normalize_arrow_timestamps(arrow_tbl: pa.Table) -> pa.Table:
        for idx, field in enumerate(arrow_tbl.schema):
            if pa.types.is_timestamp(field.type) and field.type.tz is not None:
                col = arrow_tbl.column(idx)
                if field.type.tz != "UTC":
                    col = col.cast(pa.timestamp(field.type.unit, tz="UTC"))
                arrow_tbl = arrow_tbl.set_column(
                    idx, field.name, col.cast(pa.timestamp(field.type.unit))
                )
        return arrow_tbl

    @classmethod
    def _arrow_to_rows(
        cls, arrow_tbl: pa.Table, missing: Sequence[str] = ()
    ) -> list[dict[str, Any]]:
        normalized = cls._normalize_arrow_timestamps(arrow_tbl)
        for col in missing:
            normalized = normalized.append_column(
                col, pa.nulls(normalized.num_rows, type=pa.null())
            )
        return normalized.to_pylist()

    @classmethod
    def _scan_target_projected_arrow(
        cls,
        target: Any,
        columns: Sequence[str],
        *,
        scope_filter: Mapping[str, Any] | None = None,
        in_filters: Mapping[str, Sequence[Any]] | None = None,
    ) -> tuple[Optional[pa.Table], list[str], list[str], int]:
        available = {field.name for field in target.schema().fields}
        if scope_filter and any(col not in available for col in scope_filter):
            return None, [], [], 0
        filter_exprs = []
        if scope_filter:
            filter_exprs.append(scope_filter_expression(scope_filter))
        if in_filters:
            from pyiceberg.expressions import In

            for col, values in in_filters.items():
                if col not in available:
                    return None, [], [], 0
                deduped = list(dict.fromkeys(values))
                if not deduped:
                    return None, [], [], 0
                filter_exprs.append(In(col, deduped))
        row_filter = None
        if len(filter_exprs) == 1:
            row_filter = filter_exprs[0]
        elif len(filter_exprs) > 1:
            from pyiceberg.expressions import And

            row_filter = filter_exprs[0]
            for expr in filter_exprs[1:]:
                row_filter = And(row_filter, expr)
        requested = list(dict.fromkeys(columns))
        present = [col for col in requested if col in available]
        missing = [col for col in requested if col not in available]
        if present:
            scan = (
                target.scan(
                    row_filter=row_filter, selected_fields=tuple(present)
                )
                if row_filter is not None
                else target.scan(selected_fields=tuple(present))
            )
            arrow_tbl = scan.to_arrow().select(present)
            return arrow_tbl, requested, missing, arrow_tbl.num_rows
        scan = (
            target.scan(row_filter=row_filter)
            if row_filter is not None
            else target.scan()
        )
        num_rows = scan.to_arrow().num_rows
        return None, requested, missing, num_rows

    def _scan_projected(
        self,
        table: str,
        columns: Sequence[str],
        *,
        scope_filter: Mapping[str, Any] | None = None,
        in_filters: Mapping[str, Sequence[Any]] | None = None,
    ) -> list[dict[str, Any]]:
        target, _ = self._load_table_with_snapshot_id(table)
        if target is None:
            return []
        arrow_tbl, _req, missing, num_rows = self._scan_target_projected_arrow(
            target, columns, scope_filter=scope_filter, in_filters=in_filters
        )
        if arrow_tbl is None:
            if num_rows == 0:
                return []
            template = {col: None for col in missing}
            return [dict(template) for _ in range(num_rows)]
        return self._arrow_to_rows(arrow_tbl, missing)

    def _count_batch_ids_pyiceberg(
        self,
        table: str,
        batch_col: str,
        batch_ids: Sequence[str],
        *,
        scope_filter: Mapping[str, Any] | None = None,
    ) -> dict[str, int]:
        wanted_list = list(
            dict.fromkeys(str(b) for b in batch_ids if b is not None)
        )
        if not wanted_list:
            return {}
        target, _ = self._load_table_with_snapshot_id(table)
        if target is None:
            return {}
        arrow_tbl, _req, _missing, num_rows = self._scan_target_projected_arrow(
            target,
            (batch_col,),
            scope_filter=scope_filter,
            in_filters={batch_col: wanted_list},
        )
        if arrow_tbl is None or num_rows == 0:
            return {}
        wanted_set = set(wanted_list)
        counts: dict[str, int] = {}
        vc = pc.value_counts(arrow_tbl[batch_col].combine_chunks())
        for val, cnt in zip(
            vc.field("values").to_pylist(), vc.field("counts").to_pylist()
        ):
            if val is not None:
                sval = str(val)
                if sval in wanted_set:
                    counts[sval] = int(cnt)
        return counts

    def _scan_unique_arrow_columns(
        self,
        table: str,
        columns: Sequence[str],
        *,
        scope_filter: Mapping[str, Any] | None = None,
    ) -> dict[str, list[Any]]:
        requested = list(dict.fromkeys(columns))
        target, _ = self._load_table_with_snapshot_id(table)
        if target is None:
            return {col: [] for col in requested}
        arrow_tbl, _req, _missing, num_rows = self._scan_target_projected_arrow(
            target, requested, scope_filter=scope_filter
        )
        if arrow_tbl is None:
            return {col: [None] * num_rows for col in requested}
        arrow_tbl = self._normalize_arrow_timestamps(arrow_tbl)
        if arrow_tbl.num_rows > 0:
            arrow_tbl = arrow_tbl.group_by(
                list(arrow_tbl.column_names)
            ).aggregate([])
        present_names = set(arrow_tbl.column_names)
        row_count = arrow_tbl.num_rows
        return {
            col: (
                arrow_tbl[col].to_pylist()
                if col in present_names
                else [None] * row_count
            )
            for col in requested
        }

    def _scan_full(
        self,
        table: str,
        *,
        scope_filter: Mapping[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        target, _ = self._load_table_with_snapshot_id(table)
        if target is None:
            return []
        available = {field.name for field in target.schema().fields}
        if scope_filter and any(col not in available for col in scope_filter):
            return []
        row_filter = (
            scope_filter_expression(scope_filter) if scope_filter else None
        )
        scan = (
            target.scan(row_filter=row_filter)
            if row_filter is not None
            else target.scan()
        )
        return self._arrow_to_rows(scan.to_arrow())

    def _ensure_pyiceberg_contract(self, table: str) -> None:
        contracts = WHOSCORED_ALL_TABLE_CONTRACTS[table]
        part_spec = _whoscored_partition_spec(table)
        if isinstance(self.writer, WhoScoredWriter):
            self.writer.ensure_whoscored_table(
                self.schema,
                table,
                contracts,
                partition_spec=part_spec,
            )
            return
        helper = WhoScoredWriter(
            catalog=self.catalog,
            pyiceberg_writer=self.pyiceberg_writer,
        )
        helper.ensure_whoscored_table(
            self.schema,
            table,
            contracts,
            partition_spec=part_spec,
        )

    def _write_pyiceberg_table(
        self,
        table: str,
        frame_or_rows: pd.DataFrame | Sequence[Mapping[str, Any]],
        *,
        mode: WriteMode = "append",
        natural_key: Sequence[str] = (),
        scope_filter: Mapping[str, Any] | None = None,
        min_replace_ratio: float = 1e-9,
        allow_empty_replace: bool = False,
        dedup_policy: DedupPolicy = "keep_last",
        batch_id: Optional[str] = None,
    ) -> None:
        df = (
            frame_or_rows
            if isinstance(frame_or_rows, pd.DataFrame)
            else pd.DataFrame(list(frame_or_rows))
        )
        contracts = WHOSCORED_ALL_TABLE_CONTRACTS.get(table)
        part_spec = _whoscored_partition_spec(table)
        writer_obj = (
            self.writer
            if isinstance(self.writer, WhoScoredWriter)
            else WhoScoredWriter(
                catalog=self.catalog,
                pyiceberg_writer=self.pyiceberg_writer,
            )
        )
        writer_obj.write_dataframe(
            df,
            database=self.schema,
            table=table,
            partition_spec=part_spec,
            mode=mode,
            source="whoscored",
            natural_key=natural_key,
            scope_filter=scope_filter,
            min_replace_ratio=min_replace_ratio,
            allow_empty_replace=allow_empty_replace,
            dedup_policy=dedup_policy,
            column_contracts=contracts,
            batch_id=batch_id,
        )

    def _delete_pyiceberg_rows(self, table: str, predicate: Any) -> None:
        from pyiceberg.exceptions import (
            CommitFailedException,
            NoSuchNamespaceError,
            NoSuchTableError,
        )

        pywriter = self.pyiceberg_writer
        for attempt in range(pywriter._max_commit_retries):
            try:
                target = pywriter.load_table(self.schema, table)
            except (NoSuchTableError, NoSuchNamespaceError):
                return
            try:
                with warnings.catch_warnings():
                    warnings.filterwarnings(
                        "ignore",
                        message="Delete operation did not match any records",
                        category=UserWarning,
                    )
                    target.delete(
                        predicate,
                        snapshot_properties={
                            "dpf.source": "whoscored",
                            "dpf.operation": "delete-superseded",
                        },
                    )
                return
            except CommitFailedException:
                if attempt >= pywriter._max_commit_retries - 1:
                    raise
                delay = min(
                    pywriter._retry_cap_seconds,
                    pywriter._retry_base_seconds * (2**attempt),
                )
                delay += random.uniform(0.0, pywriter._retry_base_seconds)
                pywriter._sleep(delay)

    def _scope_manifest_all_scopes(
        self,
    ) -> dict[tuple[str, str], list[dict[str, Any]]]:
        target, snap_id = self._load_table_with_snapshot_id(SCOPE_MANIFEST_TABLE)
        if target is None or snap_id is None:
            return {}
        if self._scope_manifest_snap_id != snap_id:
            self._scope_manifest_snap_id = snap_id
            self._scope_manifest_all_loaded = False
            self._scope_manifest_by_scope = {}
        if self._scope_manifest_all_loaded:
            return self._scope_manifest_by_scope

        arrow_tbl, _req, missing, num_rows = self._scan_target_projected_arrow(
            target,
            _SCOPE_MANIFEST_CACHE_COLUMNS,
            scope_filter={"state": "success"},
        )
        if arrow_tbl is None:
            rows = (
                []
                if num_rows == 0
                else [{col: None for col in missing} for _ in range(num_rows)]
            )
        else:
            rows = self._arrow_to_rows(arrow_tbl, missing)
        by_scope: dict[tuple[str, str], list[dict[str, Any]]] = {}
        for row in rows:
            lg = row.get("league")
            sn = row.get("season")
            if lg is not None and sn is not None:
                lg_s, sn_s = str(lg), str(sn)
                if lg_s and sn_s:
                    by_scope.setdefault((lg_s, sn_s), []).append(row)
        self._scope_manifest_by_scope = by_scope
        self._scope_manifest_all_loaded = True
        return by_scope

    def _scope_manifest_rows_for_scope(
        self, league: str, season: str
    ) -> list[dict[str, Any]]:
        target, snap_id = self._load_table_with_snapshot_id(SCOPE_MANIFEST_TABLE)
        if target is None or snap_id is None:
            return []
        if self._scope_manifest_snap_id != snap_id:
            self._scope_manifest_snap_id = snap_id
            self._scope_manifest_all_loaded = False
            self._scope_manifest_by_scope = {}
        scope_key = (league, season)
        if scope_key in self._scope_manifest_by_scope:
            return self._scope_manifest_by_scope[scope_key]
        if self._scope_manifest_all_loaded:
            return []

        arrow_tbl, _req, missing, num_rows = self._scan_target_projected_arrow(
            target,
            _SCOPE_MANIFEST_CACHE_COLUMNS,
            scope_filter={
                "league": league,
                "season": season,
                "state": "success",
            },
        )
        if arrow_tbl is None:
            rows = (
                []
                if num_rows == 0
                else [{col: None for col in missing} for _ in range(num_rows)]
            )
        else:
            rows = self._arrow_to_rows(arrow_tbl, missing)
        self._scope_manifest_by_scope[scope_key] = rows
        return rows

    def _latest_scope_batches_by_group(
        self, league: str, season: str
    ) -> dict[str, dict[str, Any]]:
        rows = self._scope_manifest_rows_for_scope(league, season)
        best: dict[str, tuple[tuple[Any, ...], dict[str, Any]]] = {}
        for row in rows:
            group = str(row.get("entity_group") or "")
            rank = (
                _nl(row.get("completed_at")),
                _nl(row.get("_ingested_at")),
                _nl(row.get("batch_id")),
            )
            prev = best.get(group)
            if prev is None or rank > prev[0]:
                best[group] = (rank, row)
        return {g: dict(pair[1]) for g, pair in best.items()}

    def _latest_scope_table_manifest(
        self, league: str, season: str, table: str
    ) -> Optional[dict[str, Any]]:
        rows = self._scope_manifest_rows_for_scope(league, season)
        if table in SCOPE_STAGE_FEED_TABLES:
            matching = [
                r for r in rows if _json_has_key(r.get("entity_counts_json"), table)
            ]
            if not matching:
                return None
            return dict(
                max(
                    matching,
                    key=lambda r: (
                        _nl(r.get("completed_at")),
                        _nl(r.get("_ingested_at")),
                        _nl(r.get("batch_id")),
                    ),
                )
            )
        by_group = self._latest_scope_batches_by_group(league, season)
        matching = [
            r
            for r in by_group.values()
            if _json_has_key(r.get("entity_counts_json"), table)
        ]
        if not matching:
            return None
        return dict(
            max(
                matching,
                key=lambda r: (
                    _nl(r.get("completed_at")),
                    _nl(r.get("_ingested_at")),
                    _nl(r.get("batch_id")),
                ),
            )
        )

    @staticmethod
    def _deduplicate_visible_schedule_rows(
        visible: Iterable[dict[str, Any]],
    ) -> list[dict[str, Any]]:
        # Deduplicate per game_id by _ingested_at DESC (rn = 1)
        by_game: dict[Any, tuple[tuple[int, Any], dict[str, Any]]] = {}
        null_games: list[dict[str, Any]] = []
        for row in visible:
            gid = row.get("game_id")
            if gid is None:
                null_games.append(row)
                continue
            key = int(gid)
            rank = _nl(row.get("_ingested_at"))
            prev = by_game.get(key)
            if prev is None or rank > prev[0]:
                by_game[key] = (rank, row)
        return [pair[1] for pair in by_game.values()] + null_games

    def _current_schedule_rows_pyiceberg(
        self, league: str, season: str, columns: Sequence[str]
    ) -> list[dict[str, Any]]:
        scope_key = (league, season)
        can_use_cache = set(columns).issubset(_VISIBLE_SCHEDULE_CACHE_COLUMNS)
        if can_use_cache:
            cur_snaps = (
                self._iceberg_snapshot_id(SCOPE_MANIFEST_TABLE),
                self._iceberg_snapshot_id("whoscored_schedule"),
            )
            if self._schedule_cache_snaps != cur_snaps:
                self._schedule_cache_snaps = cur_snaps
                self._schedule_cache_all_visible_loaded = False
                self._schedule_visible_batches_by_scope = {}
                self._schedule_rows_by_scope = {}
            elif scope_key in self._schedule_rows_by_scope:
                return [dict(r) for r in self._schedule_rows_by_scope[scope_key]]
            elif (
                self._schedule_cache_all_visible_loaded
                and scope_key in self._schedule_visible_batches_by_scope
            ):
                return []

        by_group = self._latest_scope_batches_by_group(league, season)
        visible_batches = {
            str(r["batch_id"])
            for r in by_group.values()
            if r.get("batch_id") is not None
        }
        proj_cols = (
            _VISIBLE_SCHEDULE_CACHE_COLUMNS
            if can_use_cache
            else tuple(
                dict.fromkeys(
                    [*columns, "_scope_batch_id", "_ingested_at", "game_id"]
                )
            )
        )
        sched_in_filters = None
        if visible_batches:
            sched_target, _ = self._load_table_with_snapshot_id("whoscored_schedule")
            if sched_target is not None:
                sched_fields = {f.name for f in sched_target.schema().fields}
                if "_scope_batch_id" in sched_fields:
                    sched_in_filters = {"_scope_batch_id": list(visible_batches)}
        raw_rows = self._scan_projected(
            "whoscored_schedule",
            proj_cols,
            scope_filter={"league": league, "season": season},
            in_filters=sched_in_filters,
        )
        if visible_batches:
            visible = [
                r for r in raw_rows if r.get("_scope_batch_id") in visible_batches
            ]
        else:
            visible = [r for r in raw_rows if r.get("_scope_batch_id") is None]
        deduped = self._deduplicate_visible_schedule_rows(visible)
        if can_use_cache:
            if visible_batches:
                self._schedule_visible_batches_by_scope[scope_key] = (
                    visible_batches
                )
            self._schedule_rows_by_scope[scope_key] = deduped
            return [dict(r) for r in deduped]
        return deduped

    @staticmethod
    def _index_match_manifest_rows(
        rows: Iterable[dict[str, Any]],
    ) -> tuple[
        dict[int, dict[str, Any]],
        dict[int, dict[str, Any]],
        dict[int, int],
    ]:
        na_counts: dict[int, int] = {}
        best_all: dict[int, tuple[tuple[Any, ...], dict[str, Any]]] = {}
        best_success: dict[int, tuple[tuple[Any, ...], dict[str, Any]]] = {}
        for row in rows:
            raw_gid = row.get("game_id")
            if raw_gid is None:
                continue
            gid = int(raw_gid)
            if row.get("state") == "not_available":
                na_counts[gid] = na_counts.get(gid, 0) + 1
            ts = (
                row.get("completed_at")
                or row.get("fetched_at")
                or row.get("_ingested_at")
            )
            rank = (
                _nl(ts),
                _nl(row.get("batch_id")),
                _nl(row.get("_batch_id")),
            )
            prev_all = best_all.get(gid)
            if prev_all is None or rank > prev_all[0]:
                best_all[gid] = (rank, row)

            b = row.get("batch_id")
            if (
                row.get("state") == "success"
                and isinstance(b, str)
                and b.startswith("ws2-")
                and row.get("raw_uri") is not None
            ):
                prev_succ = best_success.get(gid)
                if prev_succ is None or rank > prev_succ[0]:
                    best_success[gid] = (rank, row)
        return (
            {gid: pair[1] for gid, pair in best_all.items()},
            {gid: pair[1] for gid, pair in best_success.items()},
            na_counts,
        )

    def _match_manifest_all_scopes(
        self,
    ) -> dict[
        tuple[str, str],
        tuple[
            dict[int, dict[str, Any]],
            dict[int, dict[str, Any]],
            dict[int, int],
        ],
    ]:
        target, snap_id = self._load_table_with_snapshot_id(MATCH_MANIFEST_TABLE)
        if target is None or snap_id is None:
            return {}
        if self._match_manifest_snap_id != snap_id:
            self._match_manifest_snap_id = snap_id
            self._match_manifest_all_loaded = False
            self._match_manifest_by_scope = {}
        if self._match_manifest_all_loaded:
            return self._match_manifest_by_scope

        arrow_tbl, _req, missing, num_rows = self._scan_target_projected_arrow(
            target, _MATCH_MANIFEST_CACHE_COLUMNS
        )
        if arrow_tbl is None:
            rows = (
                []
                if num_rows == 0
                else [{col: None for col in missing} for _ in range(num_rows)]
            )
        else:
            rows = self._arrow_to_rows(arrow_tbl, missing)
        grouped: dict[tuple[str, str], list[dict[str, Any]]] = {}
        for row in rows:
            lg = row.get("league")
            sn = row.get("season")
            if lg is not None and sn is not None:
                grouped.setdefault((str(lg), str(sn)), []).append(row)
        indexed = {
            sk: self._index_match_manifest_rows(srows)
            for sk, srows in grouped.items()
        }
        self._match_manifest_by_scope = indexed
        self._match_manifest_all_loaded = True
        return indexed

    def _latest_match_manifests_pyiceberg(
        self,
        league: str,
        season: str,
        *,
        success_only: bool = False,
    ) -> tuple[dict[int, dict[str, Any]], dict[int, int]]:
        target, snap_id = self._load_table_with_snapshot_id(MATCH_MANIFEST_TABLE)
        if target is None or snap_id is None:
            return {}, {}
        if self._match_manifest_snap_id != snap_id:
            self._match_manifest_snap_id = snap_id
            self._match_manifest_all_loaded = False
            self._match_manifest_by_scope = {}
        scope_key = (league, season)
        entry = self._match_manifest_by_scope.get(scope_key)
        if entry is None:
            if self._match_manifest_all_loaded:
                return {}, {}
            arrow_tbl, _req, missing, num_rows = (
                self._scan_target_projected_arrow(
                    target,
                    _MATCH_MANIFEST_CACHE_COLUMNS,
                    scope_filter={"league": league, "season": season},
                )
            )
            if arrow_tbl is None:
                rows = (
                    []
                    if num_rows == 0
                    else [{col: None for col in missing} for _ in range(num_rows)]
                )
            else:
                rows = self._arrow_to_rows(arrow_tbl, missing)
            entry = self._index_match_manifest_rows(rows)
            self._match_manifest_by_scope[scope_key] = entry
        chosen = entry[1] if success_only else entry[0]
        return {gid: dict(r) for gid, r in chosen.items()}, dict(entry[2])

    @staticmethod
    def _index_preview_manifest_rows(
        rows: Iterable[dict[str, Any]],
    ) -> tuple[dict[int, dict[str, Any]], dict[int, dict[str, Any]]]:
        best_all: dict[int, tuple[tuple[Any, ...], dict[str, Any]]] = {}
        best_success: dict[int, tuple[tuple[Any, ...], dict[str, Any]]] = {}
        for row in rows:
            raw_gid = row.get("game_id")
            if raw_gid is None:
                continue
            gid = int(raw_gid)
            ts = (
                row.get("completed_at")
                or row.get("fetched_at")
                or row.get("_ingested_at")
            )
            rank_all = (
                _nl(ts),
                str(row.get("batch_id") or ""),
                _nl(row.get("_batch_id")),
            )
            prev_all = best_all.get(gid)
            if prev_all is None or rank_all > prev_all[0]:
                best_all[gid] = (rank_all, row)

            b = row.get("batch_id")
            if (
                row.get("state") == "success"
                and isinstance(b, str)
                and b.startswith("wsp2-")
                and row.get("raw_uri") is not None
            ):
                rank_succ = (
                    _nl(ts),
                    _nl(b),
                    _nl(row.get("_batch_id")),
                )
                prev_succ = best_success.get(gid)
                if prev_succ is None or rank_succ > prev_succ[0]:
                    best_success[gid] = (rank_succ, row)
        return (
            {gid: pair[1] for gid, pair in best_all.items()},
            {gid: pair[1] for gid, pair in best_success.items()},
        )

    def _latest_preview_manifests_pyiceberg(
        self,
        league: str,
        season: str,
        *,
        success_only: bool = False,
    ) -> dict[int, dict[str, Any]]:
        target, snap_id = self._load_table_with_snapshot_id(
            PREVIEW_MANIFEST_TABLE
        )
        if target is None or snap_id is None:
            return {}
        if self._preview_manifest_snap_id != snap_id:
            self._preview_manifest_snap_id = snap_id
            self._preview_manifest_all_loaded = False
            self._preview_manifest_by_scope = {}
        scope_key = (league, season)
        entry = self._preview_manifest_by_scope.get(scope_key)
        if entry is None:
            if self._preview_manifest_all_loaded:
                return {}
            if self._history_roster_cache is not None:
                arrow_tbl, _req, missing, num_rows = (
                    self._scan_target_projected_arrow(
                        target, _PREVIEW_MANIFEST_CACHE_COLUMNS
                    )
                )
                if arrow_tbl is None:
                    all_rows = (
                        []
                        if num_rows == 0
                        else [
                            {col: None for col in missing}
                            for _ in range(num_rows)
                        ]
                    )
                else:
                    all_rows = self._arrow_to_rows(arrow_tbl, missing)
                grouped: dict[tuple[str, str], list[dict[str, Any]]] = {}
                for row in all_rows:
                    lg = row.get("league")
                    sn = row.get("season")
                    if lg is not None and sn is not None:
                        grouped.setdefault((str(lg), str(sn)), []).append(row)
                self._preview_manifest_by_scope = {
                    sk: self._index_preview_manifest_rows(srows)
                    for sk, srows in grouped.items()
                }
                self._preview_manifest_all_loaded = True
                entry = self._preview_manifest_by_scope.get(scope_key)
                if entry is None:
                    return {}
            else:
                arrow_tbl, _req, missing, num_rows = (
                    self._scan_target_projected_arrow(
                        target,
                        _PREVIEW_MANIFEST_CACHE_COLUMNS,
                        scope_filter={"league": league, "season": season},
                    )
                )
                if arrow_tbl is None:
                    rows = (
                        []
                        if num_rows == 0
                        else [
                            {col: None for col in missing}
                            for _ in range(num_rows)
                        ]
                    )
                else:
                    rows = self._arrow_to_rows(arrow_tbl, missing)
                entry = self._index_preview_manifest_rows(rows)
                self._preview_manifest_by_scope[scope_key] = entry
        chosen = entry[1] if success_only else entry[0]
        return {gid: dict(r) for gid, r in chosen.items()}

    def _profile_manifest_indexes_pyiceberg(
        self,
    ) -> tuple[dict[int, dict[str, Any]], dict[int, dict[str, Any]]]:
        target, snap_id = self._load_table_with_snapshot_id(
            PROFILE_MANIFEST_TABLE
        )
        if target is None or snap_id is None:
            return {}, {}
        cached = self._profile_manifest_cache
        if cached is not None and cached[0] == snap_id:
            return cached[1], cached[2]

        cols = (
            "player_id",
            "state",
            "completed_at",
            "fetched_at",
            "_ingested_at",
            "_profile_batch_id",
            "_batch_id",
            "raw_uri",
            "payload_sha256",
            "parser_version",
            "availability_version",
            "failure_code",
            "http_status",
            "retry_after",
        )
        arrow_tbl, _req, missing, num_rows = self._scan_target_projected_arrow(
            target, cols
        )
        if arrow_tbl is None:
            rows = (
                []
                if num_rows == 0
                else [{col: None for col in missing} for _ in range(num_rows)]
            )
        else:
            rows = self._arrow_to_rows(arrow_tbl, missing)
        best_candidate: dict[int, tuple[tuple[Any, ...], dict[str, Any]]] = {}
        best_fetched: dict[int, tuple[tuple[Any, ...], dict[str, Any]]] = {}
        for row in rows:
            raw_pid = row.get("player_id")
            if raw_pid is None:
                continue
            pid = int(raw_pid)
            cand_rank = (
                _nl(
                    row.get("completed_at")
                    or row.get("fetched_at")
                    or row.get("_ingested_at")
                ),
                str(row.get("_profile_batch_id") or ""),
                str(row.get("_batch_id") or ""),
            )
            prev_c = best_candidate.get(pid)
            if prev_c is None or cand_rank > prev_c[0]:
                best_candidate[pid] = (cand_rank, row)

            fetch_rank = (
                _nl(row.get("fetched_at")),
                _nl(row.get("_ingested_at")),
                _nl(row.get("_batch_id")),
            )
            prev_f = best_fetched.get(pid)
            if prev_f is None or fetch_rank > prev_f[0]:
                best_fetched[pid] = (fetch_rank, row)

        by_cand = {pid: pair[1] for pid, pair in best_candidate.items()}
        by_fetch = {pid: pair[1] for pid, pair in best_fetched.items()}
        self._profile_manifest_cache = (snap_id, by_cand, by_fetch)
        return by_cand, by_fetch

    def _roster_player_ids_pyiceberg(
        self, scopes: Sequence[WhoScoredScope]
    ) -> set[int]:
        selected = tuple(
            dict.fromkeys((s.competition_id, s.season_id) for s in scopes)
        )
        history_cache = self._history_roster_cache
        history_clock = self._history_roster_clock
        get_cached = getattr(history_cache, "get_scope_roster", None)
        put_cached = getattr(history_cache, "put_scope_roster", None)
        roster_snaps: Optional[tuple[Optional[int], ...]] = None

        player_ids: set[int] = set()
        for league, season in selected:
            scope_key = (league, season)
            spec = f"{league}={season}"
            scope = {"league": league, "season": season}
            match_success, _ = self._latest_match_manifests_pyiceberg(
                league, season, success_only=True
            )
            match_batches = {
                gid: str(m["batch_id"]) for gid, m in match_success.items()
            }
            stage_manifest = self._latest_scope_table_manifest(
                league, season, "whoscored_player_stage_stats"
            )
            stage_batch = (
                str(stage_manifest["batch_id"])
                if stage_manifest and stage_manifest.get("batch_id")
                else None
            )
            preview_success = self._latest_preview_manifests_pyiceberg(
                league, season, success_only=True
            )
            preview_batches = {
                gid: str(m["batch_id"]) for gid, m in preview_success.items()
            }
            has_committed_batches = bool(
                match_batches or stage_batch is not None or preview_batches
            )
            fingerprint = hashlib.sha256(
                canonical_json(
                    {
                        "m": sorted(match_batches.items()),
                        "s": stage_batch,
                        "p": sorted(preview_batches.items()),
                    }
                ).encode("utf-8")
            ).hexdigest()

            if has_committed_batches and callable(get_cached):
                now_ts = (
                    float(history_clock())
                    if callable(history_clock)
                    else time.time()
                )
                persisted = get_cached(
                    spec, fingerprint=fingerprint, now=now_ts
                )
                if persisted is not None:
                    player_ids.update(persisted)
                    continue

            if roster_snaps is None:
                roster_snaps = tuple(
                    self._iceberg_snapshot_id(tbl)
                    for tbl in _ROSTER_BUSINESS_TABLES
                )
            mem_entry = self._roster_scope_cache.get(scope_key)
            if (
                mem_entry is not None
                and mem_entry[0] == fingerprint
                and mem_entry[1] == roster_snaps
            ):
                scope_players = set(mem_entry[2])
                if has_committed_batches and callable(put_cached):
                    now_ts = (
                        float(history_clock())
                        if callable(history_clock)
                        else time.time()
                    )
                    put_cached(
                        spec,
                        fingerprint=fingerprint,
                        player_ids=scope_players,
                        now=now_ts,
                    )
                player_ids.update(scope_players)
                continue

            has_legacy = (
                self.has_physical_legacy_rows(league, season)
                if (not match_batches or stage_batch is None or not preview_batches)
                else False
            )

            scope_players = set()
            if match_batches or has_legacy:
                for tbl in (
                    "whoscored_lineups",
                    "whoscored_player_match_stats",
                    "whoscored_events",
                ):
                    cols = self._scan_unique_arrow_columns(
                        tbl,
                        ("game_id", "player_id", "_game_batch_id"),
                        scope_filter=scope,
                    )
                    for raw_gid, raw_pid, gb in zip(
                        cols["game_id"], cols["player_id"], cols["_game_batch_id"]
                    ):
                        if raw_pid is None or raw_gid is None:
                            continue
                        gid = int(raw_gid)
                        if (gb is not None and match_batches.get(gid) == gb) or (
                            gb is None and gid not in match_batches
                        ):
                            scope_players.add(int(raw_pid))

                sub_cols = self._scan_unique_arrow_columns(
                    "whoscored_substitutions",
                    ("game_id", "player_id", "related_player_id", "_game_batch_id"),
                    scope_filter=scope,
                )
                for raw_gid, raw_pid, raw_rel, gb in zip(
                    sub_cols["game_id"],
                    sub_cols["player_id"],
                    sub_cols["related_player_id"],
                    sub_cols["_game_batch_id"],
                ):
                    if raw_gid is None:
                        continue
                    gid = int(raw_gid)
                    if (gb is not None and match_batches.get(gid) == gb) or (
                        gb is None and gid not in match_batches
                    ):
                        if raw_pid is not None:
                            scope_players.add(int(raw_pid))
                        if raw_rel is not None:
                            scope_players.add(int(raw_rel))

            if stage_batch is not None or has_legacy:
                stage_cols = self._scan_unique_arrow_columns(
                    "whoscored_player_stage_stats",
                    ("player_id", "_scope_batch_id"),
                    scope_filter=scope,
                )
                for raw_pid, sb in zip(
                    stage_cols["player_id"], stage_cols["_scope_batch_id"]
                ):
                    if raw_pid is None:
                        continue
                    if (stage_batch is not None and sb == stage_batch) or (
                        stage_batch is None and sb is None
                    ):
                        scope_players.add(int(raw_pid))

            if preview_batches or has_legacy:
                for tbl in ("whoscored_missing_players", "whoscored_preview_lineups"):
                    p_cols = self._scan_unique_arrow_columns(
                        tbl,
                        ("game_id", "player_id", "_preview_batch_id"),
                        scope_filter=scope,
                    )
                    for raw_gid, raw_pid, pb in zip(
                        p_cols["game_id"],
                        p_cols["player_id"],
                        p_cols["_preview_batch_id"],
                    ):
                        if raw_pid is None or raw_gid is None:
                            continue
                        gid = int(raw_gid)
                        if (pb is not None and preview_batches.get(gid) == pb) or (
                            pb is None and gid not in preview_batches
                        ):
                            scope_players.add(int(raw_pid))

            self._roster_scope_cache[scope_key] = (
                fingerprint,
                roster_snaps,
                frozenset(scope_players),
            )
            if has_committed_batches and callable(put_cached):
                now_ts = (
                    float(history_clock())
                    if callable(history_clock)
                    else time.time()
                )
                put_cached(
                    spec,
                    fingerprint=fingerprint,
                    player_ids=scope_players,
                    now=now_ts,
                )
            player_ids.update(scope_players)
        return player_ids

    def close(self) -> None:
        resources: list[Any] = []
        writer = getattr(self, "writer", None)
        owns_trino = getattr(self, "_owns_trino", False)
        if owns_trino:
            resources.append(getattr(self, "trino", None))
            resources.append(getattr(writer, "_trino_manager", None))
        if getattr(self, "_owns_writer", False):
            if (
                not owns_trino
                and writer is not None
                and getattr(writer, "_trino_manager", None)
                is getattr(self, "trino", None)
            ):
                writer._trino_manager = None
            resources.append(writer)
        seen: set[int] = set()
        for resource in resources:
            if resource is None or id(resource) in seen:
                continue
            seen.add(id(resource))
            closer = getattr(resource, "close", None)
            if callable(closer):
                try:
                    closer()
                except Exception:
                    logger.debug(
                        "WhoScoredRepository resource close failed",
                        exc_info=True,
                    )

    def __enter__(self) -> "WhoScoredRepository":
        return self

    def __exit__(self, _exc_type: Any, _exc_value: Any, _traceback: Any) -> bool:
        self.close()
        return False

    @property
    def _manifest(self) -> str:
        return f"{self.catalog}.{self.schema}.{MATCH_MANIFEST_TABLE}"

    @property
    def _preview_manifest(self) -> str:
        return f"{self.catalog}.{self.schema}.{PREVIEW_MANIFEST_TABLE}"

    @property
    def _catalog_manifest(self) -> str:
        return f"{self.catalog}.{self.schema}.{CATALOG_MANIFEST_TABLE}"

    @property
    def _scope_manifest(self) -> str:
        return f"{self.catalog}.{self.schema}.{SCOPE_MANIFEST_TABLE}"

    @staticmethod
    def _normalise_json_value(value: Any) -> Any:
        if isinstance(value, (datetime,)):
            return value.isoformat()
        if hasattr(value, "isoformat") and not isinstance(value, (str, bytes)):
            try:
                return value.isoformat()
            except (TypeError, ValueError):
                pass
        return str(value)

    @classmethod
    def _canonical_json(cls, value: Any) -> str:
        return json.dumps(
            _clean_json_unicode(value),
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            default=cls._normalise_json_value,
        )

    @contextmanager
    def _commit_locks(self, identities: Iterable[str]):
        """Hold sorted filesystem claims for the complete commit protocol.

        Airflow's local task processes share the mounted log directory.  The
        lock covers physical preflight, payload append and manifest publish,
        closing the same-batch race without introducing a paid/network call or
        relying on an unavailable uniqueness constraint in Iceberg.
        """

        keys = sorted({str(value) for value in identities if str(value)})
        if not keys:
            yield
            return
        root = Path(
            os.environ.get(
                "WHOSCORED_LOCK_DIR",
                str(Path(tempfile.gettempdir()) / "whoscored_commit_locks"),
            )
        )
        root.mkdir(parents=True, exist_ok=True, mode=0o750)
        handles: list[tuple[Any, bool]] = []
        try:
            for identity in keys:
                digest = hashlib.sha256(identity.encode("utf-8")).hexdigest()
                handle = (root / f"{digest}.lock").open("a+", encoding="utf-8")
                handles.append((handle, False))
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
                handles[-1] = (handle, True)
            yield
        finally:
            for handle, locked in reversed(handles):
                try:
                    if locked:
                        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
                finally:
                    handle.close()

    @staticmethod
    def _normalise_frame_types(
        frame: pd.DataFrame, *, table: Optional[str] = None
    ) -> pd.DataFrame:
        """Coerce a business frame to its declared physical column contract.

        A missing/all-null first batch must have exactly the same Arrow types as
        a populated later batch.  Unknown parser columns fail closed so a source
        drift cannot silently become an Iceberg schema mutation.
        """
        result = frame.copy()
        if table is None:
            raise ValueError("WhoScored business frame requires a table contract")
        try:
            contract = WHOSCORED_BUSINESS_COLUMN_CONTRACTS[table]
        except KeyError as exc:
            raise ValueError(f"unknown WhoScored business table {table!r}") from exc
        unknown = sorted(set(result.columns) - set(contract))
        if unknown:
            raise ValueError(
                f"{table} contains columns outside its physical contract: "
                + ", ".join(unknown)
            )

        for column in result.columns:
            data_type = contract[column]
            if data_type.startswith("TIMESTAMP"):
                converted = pd.to_datetime(result[column], errors="raise", utc=True)
                result[column] = converted.dt.tz_localize(None).astype("datetime64[us]")
            elif data_type == "DATE":
                converted = pd.to_datetime(result[column], errors="raise")
                dates = [
                    None if pd.isna(value) else pd.Timestamp(value).date()
                    for value in converted
                ]
                result[column] = pd.Series(
                    pd.array(dates, dtype=pd.ArrowDtype(pa.date32())),
                    index=result.index,
                )
            elif data_type == "BOOLEAN":
                result[column] = (
                    result[column]
                    .map(lambda value: pd.NA if pd.isna(value) else _coerce_bool(value))
                    .astype("boolean")
                )
            elif data_type == "BIGINT":
                result[column] = pd.to_numeric(result[column], errors="raise").astype(
                    "Int64"
                )
            elif data_type == "INTEGER":
                result[column] = pd.to_numeric(result[column], errors="raise").astype(
                    "Int32"
                )
            elif data_type == "DOUBLE":
                result[column] = pd.to_numeric(result[column], errors="raise").astype(
                    "Float64"
                )
            elif data_type == "VARCHAR":
                cleaned = result[column].map(
                    lambda value: (
                        value if pd.isna(value) else _clean_unicode(str(value))
                    )
                )
                result[column] = pd.Series(
                    pd.array(cleaned, dtype=pd.ArrowDtype(pa.string())),
                    index=result.index,
                )
            else:  # Every supported contract type must have an explicit coercion.
                raise ValueError(
                    f"unsupported WhoScored contract type {data_type!r} "
                    f"for {table}.{column}"
                )
        return result

    def _ensure_business_table_contract(self, table: str) -> None:
        """Create/add the exact declared columns without touching legacy extras."""
        try:
            columns = WHOSCORED_BUSINESS_COLUMN_CONTRACTS[table]
        except KeyError as exc:
            raise ValueError(f"unknown WhoScored business table {table!r}") from exc
        if self.uses_pyiceberg:
            self._ensure_pyiceberg_contract(table)
            return
        column_sql = ",\n                    ".join(
            f'"{name}" {data_type}' for name, data_type in columns.items()
        )
        if table in {
            PROFILE_VERSIONS_TABLE,
            "whoscored_player_stage_participations",
            "whoscored_player_characteristics",
        }:
            partitioning = " WITH (partitioning = ARRAY['bucket(player_id, 32)'])"
        elif table not in {
            "whoscored_competitions",
            "whoscored_seasons",
            "whoscored_stages",
            EVENT_TYPE_DICTIONARY_TABLE,
        }:
            partitioning = " WITH (partitioning = ARRAY['league', 'season'])"
        else:
            partitioning = ""
        self.trino._execute(
            f"""
            CREATE TABLE IF NOT EXISTS {self.catalog}.{self.schema}.{table} (
                    {column_sql}
            ){partitioning}
            """
        )
        existing_columns = self.trino.get_table_columns(self.schema, table)
        if isinstance(existing_columns, Mapping):
            existing_types = {
                str(name).lower(): str(data_type).replace(" ", "").lower()
                for name, data_type in existing_columns.items()
            }
            existing = set(existing_types)
            # A column is only ever added, never retyped: a live type that
            # disagrees with the contract must stop the writer, not drift.
            mismatched = sorted(
                f"{name} live={existing_types[name.lower()]} contract={data_type}"
                for name, data_type in columns.items()
                if name.lower() in existing_types
                and existing_types[name.lower()]
                != data_type.replace(" ", "").lower()
            )
            if mismatched:
                raise ValueError(
                    f"WhoScored table {table} column types disagree with the "
                    f"contract: {', '.join(mismatched)}"
                )
        else:
            existing = {str(name).lower() for name in existing_columns}
        # CREATE IF NOT EXISTS plus additive ALTER is race-safe and preserves
        # every pre-V3 column until the separate data migration removes it.
        for name, data_type in columns.items():
            if name.lower() not in existing:
                self.trino.add_column(self.schema, table, name, data_type)

    def _ensure_catalog_schema(self, *, create_views: bool) -> None:
        for table in (
            "whoscored_competitions",
            "whoscored_seasons",
            "whoscored_stages",
        ):
            self._ensure_business_table_contract(table)
        if self.uses_pyiceberg:
            self._ensure_pyiceberg_contract(CATALOG_MANIFEST_TABLE)
            return
        self.trino._execute(
            f"""
            CREATE TABLE IF NOT EXISTS {self._catalog_manifest} (
                batch_id VARCHAR,
                payload_sha256 VARCHAR,
                raw_uri VARCHAR,
                raw_inputs_json VARCHAR,
                raw_provenance_sha256 VARCHAR,
                discovery_mode VARCHAR,
                as_of_date DATE,
                parent_catalog_batch_id VARCHAR,
                parent_catalog_payload_sha256 VARCHAR,
                parent_catalog_raw_provenance_sha256 VARCHAR,
                parser_version VARCHAR,
                state VARCHAR,
                competitions_count BIGINT,
                seasons_count BIGINT,
                stages_count BIGINT,
                quarantined_count BIGINT,
                schema_fingerprint VARCHAR,
                started_at TIMESTAMP(6),
                completed_at TIMESTAMP(6),
                error VARCHAR,
                _source VARCHAR,
                _entity_type VARCHAR,
                _ingested_at TIMESTAMP(6),
                _batch_id VARCHAR
            )
            """
        )
        manifest_columns = {
            name.lower()
            for name in self.trino.get_table_columns(
                self.schema, CATALOG_MANIFEST_TABLE
            )
        }
        additive_columns = {
            "raw_inputs_json": "VARCHAR",
            "raw_provenance_sha256": "VARCHAR",
            "discovery_mode": "VARCHAR",
            "as_of_date": "DATE",
            "parent_catalog_batch_id": "VARCHAR",
            "parent_catalog_payload_sha256": "VARCHAR",
            "parent_catalog_raw_provenance_sha256": "VARCHAR",
        }
        for name, data_type in additive_columns.items():
            if name not in manifest_columns:
                self.trino.add_column(
                    self.schema, CATALOG_MANIFEST_TABLE, name, data_type
                )
        if not create_views:
            return
        latest = f"{self.catalog}.{self.schema}.whoscored_catalog_latest_success"
        self.trino._execute(
            f"""
            CREATE OR REPLACE VIEW {latest} AS
            SELECT * FROM (
                SELECT m.*, ROW_NUMBER() OVER (
                    ORDER BY completed_at DESC, _ingested_at DESC, batch_id DESC
                ) AS _manifest_rank
                FROM {self._catalog_manifest} m
                WHERE state = 'success'
            ) WHERE _manifest_rank = 1
            """
        )
        for table in (
            "whoscored_competitions",
            "whoscored_seasons",
            "whoscored_stages",
        ):
            self.trino._execute(
                f"""
                CREATE OR REPLACE VIEW {self.catalog}.{self.schema}.{table}_current AS
                SELECT d.*
                FROM {self.catalog}.{self.schema}.{table} d
                JOIN {latest} m ON m.batch_id = d._catalog_batch_id
                """
            )

    def _ensure_scope_schema(self, *, create_views: bool) -> None:
        if self.uses_pyiceberg:
            self._ensure_pyiceberg_contract(SCOPE_MANIFEST_TABLE)
            for table in sorted(SCOPE_DATASET_TABLES):
                self._ensure_business_table_contract(table)
            return
        self.trino._execute(
            f"""
            CREATE TABLE IF NOT EXISTS {self._scope_manifest} (
                league VARCHAR,
                season VARCHAR,
                entity_group VARCHAR,
                batch_id VARCHAR,
                payload_sha256 VARCHAR,
                raw_uris_json VARCHAR,
                parser_version VARCHAR,
                state VARCHAR,
                entity_counts_json VARCHAR,
                dataset_states_json VARCHAR,
                schema_fingerprint VARCHAR,
                started_at TIMESTAMP(6),
                completed_at TIMESTAMP(6),
                error VARCHAR,
                _source VARCHAR,
                _entity_type VARCHAR,
                _ingested_at TIMESTAMP(6),
                _batch_id VARCHAR
            ) WITH (partitioning = ARRAY['league', 'season'])
            """
        )
        scope_manifest_columns = {
            name.lower()
            for name in self.trino.get_table_columns(self.schema, SCOPE_MANIFEST_TABLE)
        }
        if "dataset_states_json" not in scope_manifest_columns:
            self.trino.add_column(
                self.schema, SCOPE_MANIFEST_TABLE, "dataset_states_json", "VARCHAR"
            )
        for table in sorted(SCOPE_DATASET_TABLES):
            self._ensure_business_table_contract(table)
        if not create_views:
            return
        latest = f"{self.catalog}.{self.schema}.whoscored_scope_ingest_latest_success"
        self.trino._execute(
            f"""
            CREATE OR REPLACE VIEW {latest} AS
            SELECT * FROM (
                SELECT m.*, ROW_NUMBER() OVER (
                    PARTITION BY league, season, entity_group
                    ORDER BY completed_at DESC, _ingested_at DESC, batch_id DESC
                ) AS _manifest_rank
                FROM {self._scope_manifest} m
                WHERE state = 'success'
            ) WHERE _manifest_rank = 1
            """
        )
        # Scope-owned datasets use this manifest. Match and preview datasets
        # are exposed by their stricter per-game manifests below.
        for table in sorted(SCOPE_DATASET_TABLES):
            if not self.trino.table_exists(self.schema, table):
                continue
            table_latest = latest
            if table in SCOPE_STAGE_FEED_TABLES:
                table_latest = f"""(
                    SELECT * FROM (
                        SELECT m.*, ROW_NUMBER() OVER (
                            PARTITION BY league, season
                            ORDER BY completed_at DESC, _ingested_at DESC,
                                     batch_id DESC
                        ) AS _manifest_rank
                        FROM {self._scope_manifest} m
                        WHERE state = 'success'
                          AND {_scope_published_table_sql(table)}
                    ) WHERE _manifest_rank = 1
                )"""
            self.trino._execute(
                f"""
                CREATE OR REPLACE VIEW {self.catalog}.{self.schema}.{table}_current AS
                SELECT d.*
                FROM {self.catalog}.{self.schema}.{table} d
                JOIN {table_latest} m
                  ON m.league = d.league
                 AND m.season = d.season
                 AND m.batch_id = d._scope_batch_id
                UNION ALL
                SELECT d.*
                FROM {self.catalog}.{self.schema}.{table} d
                WHERE d._scope_batch_id IS NULL
                  AND NOT EXISTS (
                      SELECT 1 FROM {table_latest} m
                      WHERE m.league = d.league
                        AND m.season = d.season
                  )
                """
            )

    def ensure_schema(self, *, create_views: bool = True) -> None:
        """Create additive V2 storage and, unless deferred, strict views."""
        self._ensure_catalog_schema(create_views=create_views)
        self._ensure_scope_schema(create_views=create_views)
        for table in MATCH_DATASET_TABLES.values():
            self._ensure_business_table_contract(table)
        if self.uses_pyiceberg:
            self._ensure_pyiceberg_contract(MATCH_MANIFEST_TABLE)
            self._ensure_preview_schema()
            self._ensure_business_table_contract(EVENT_TYPE_DICTIONARY_TABLE)
            self._ensure_profile_schema(create_views=create_views)
            return
        self.trino._execute(
            f"""
            CREATE TABLE IF NOT EXISTS {self._manifest} (
                league VARCHAR,
                season VARCHAR,
                game_id BIGINT,
                game VARCHAR,
                kickoff TIMESTAMP(6),
                batch_id VARCHAR,
                payload_sha256 VARCHAR,
                raw_uri VARCHAR,
                parser_version VARCHAR,
                availability_version VARCHAR,
                state VARCHAR,
                is_final BOOLEAN,
                is_opta BOOLEAN,
                events_count BIGINT,
                lineups_count BIGINT,
                lineups_available BOOLEAN,
                transport_mode VARCHAR,
                proxy_mode VARCHAR,
                http_status INTEGER,
                failure_code VARCHAR,
                error VARCHAR,
                attempt_no INTEGER,
                retry_after TIMESTAMP(6),
                fetched_at TIMESTAMP(6),
                completed_at TIMESTAMP(6),
                direct_bytes BIGINT,
                paid_bytes BIGINT,
                entity_counts_json VARCHAR,
                dataset_statuses_json VARCHAR,
                schema_fingerprint VARCHAR,
                _source VARCHAR,
                _entity_type VARCHAR,
                _ingested_at TIMESTAMP(6),
                _batch_id VARCHAR
            ) WITH (partitioning = ARRAY['league', 'season'])
            """
        )
        manifest_columns = {
            name.lower()
            for name in self.trino.get_table_columns(self.schema, MATCH_MANIFEST_TABLE)
        }
        for name, data_type in {
            "availability_version": "VARCHAR",
            "entity_counts_json": "VARCHAR",
            "dataset_statuses_json": "VARCHAR",
            "schema_fingerprint": "VARCHAR",
        }.items():
            if name not in manifest_columns:
                self.trino.add_column(
                    self.schema, MATCH_MANIFEST_TABLE, name, data_type
                )
        self._ensure_preview_schema()
        self._ensure_business_table_contract(EVENT_TYPE_DICTIONARY_TABLE)
        if create_views:
            self._create_current_views()
            dictionary = f"{self.catalog}.{self.schema}.{EVENT_TYPE_DICTIONARY_TABLE}"
            # Concurrent writers may append the same digest twice.
            self.trino._execute(
                f"""
                CREATE OR REPLACE VIEW {dictionary}_current AS
                SELECT * FROM (
                    SELECT d.*, ROW_NUMBER() OVER (
                        PARTITION BY dictionary_sha256, event_type_code
                        ORDER BY _ingested_at, first_seen_game_id
                    ) AS _dictionary_rank
                    FROM {dictionary} d
                ) WHERE _dictionary_rank = 1
                """
            )
        self._ensure_profile_schema(create_views=create_views)

    @staticmethod
    def _catalog_record_key(kind: str, row: Mapping[str, Any]) -> str:
        if kind == "competitions":
            parts = (
                row.get("region_id"),
                row.get("tournament_id"),
                row.get("competition_id"),
            )
        elif kind == "seasons":
            parts = (
                row.get("competition_id"),
                row.get("source_season_id"),
                row.get("season_id"),
            )
        elif kind == "stages":
            parts = (
                row.get("competition_id"),
                row.get("source_season_id"),
                row.get("stage_id"),
            )
        else:
            raise ValueError(f"unsupported catalog dataset: {kind!r}")
        return "|".join("" if part is None else str(part) for part in parts)

    def _read_catalog_manifest(self, batch_id: str) -> dict[str, Any]:
        if self.uses_pyiceberg:
            matched = self._scan_projected(
                CATALOG_MANIFEST_TABLE,
                (
                    "competitions_count",
                    "seasons_count",
                    "stages_count",
                    "payload_sha256",
                    "parser_version",
                    "schema_fingerprint",
                    "raw_inputs_json",
                    "raw_provenance_sha256",
                    "discovery_mode",
                    "as_of_date",
                    "parent_catalog_batch_id",
                    "parent_catalog_payload_sha256",
                    "parent_catalog_raw_provenance_sha256",
                ),
                scope_filter={"batch_id": batch_id, "state": "success"},
            )
            if not matched:
                raise BatchConflict(f"catalog {batch_id} success manifest is missing")
            if len(matched) != 1:
                raise BatchConflict(f"catalog {batch_id} manifest shape is invalid")
            item = matched[0]
            return {
                "batch_id": batch_id,
                "competitions_count": item["competitions_count"],
                "seasons_count": item["seasons_count"],
                "stages_count": item["stages_count"],
                "payload_sha256": str(item["payload_sha256"] or ""),
                "parser_version": str(item["parser_version"] or ""),
                "schema_fingerprint": str(item["schema_fingerprint"] or ""),
                "raw_inputs_json": str(item["raw_inputs_json"] or ""),
                "raw_provenance_sha256": str(item["raw_provenance_sha256"] or ""),
                "discovery_mode": str(item["discovery_mode"] or ""),
                "as_of_date": item["as_of_date"],
                "parent_catalog_batch_id": str(item["parent_catalog_batch_id"] or ""),
                "parent_catalog_payload_sha256": str(
                    item["parent_catalog_payload_sha256"] or ""
                ),
                "parent_catalog_raw_provenance_sha256": str(
                    item["parent_catalog_raw_provenance_sha256"] or ""
                ),
            }
        rows = self.trino.execute_query(
            f"SELECT competitions_count, seasons_count, stages_count, "
            "payload_sha256, parser_version, schema_fingerprint, raw_inputs_json, "
            "raw_provenance_sha256, discovery_mode, as_of_date, "
            "parent_catalog_batch_id, parent_catalog_payload_sha256, "
            "parent_catalog_raw_provenance_sha256, COUNT(*) OVER () "
            "AS _identity_count "
            f"FROM {self._catalog_manifest} "
            f"WHERE batch_id = {_sql_string(batch_id)} AND state = 'success' "
            "ORDER BY completed_at DESC, _ingested_at DESC LIMIT 1"
        )
        if not rows:
            raise BatchConflict(f"catalog {batch_id} success manifest is missing")
        row = rows[0]
        if len(row) != 14 or int(row[13]) != 1:
            raise BatchConflict(f"catalog {batch_id} manifest shape is invalid")
        return {
            "batch_id": batch_id,
            "competitions_count": row[0],
            "seasons_count": row[1],
            "stages_count": row[2],
            "payload_sha256": str(row[3] or ""),
            "parser_version": str(row[4] or ""),
            "schema_fingerprint": str(row[5] or ""),
            "raw_inputs_json": str(row[6] or ""),
            "raw_provenance_sha256": str(row[7] or ""),
            "discovery_mode": str(row[8] or ""),
            "as_of_date": row[9],
            "parent_catalog_batch_id": str(row[10] or ""),
            "parent_catalog_payload_sha256": str(row[11] or ""),
            "parent_catalog_raw_provenance_sha256": str(row[12] or ""),
        }

    def _validate_catalog_lineage(
        self,
        manifest: Mapping[str, Any],
        *,
        allow_legacy_parser_for_full_history: bool = False,
    ) -> None:
        """Validate every exact parent edge and reject cycles fail-closed."""

        seen: set[str] = set()
        current = dict(manifest)
        first = True
        lineage_manifests: Optional[dict[str, dict[str, Any]]] = None
        while True:
            batch_id = str(current["batch_id"])
            if batch_id in seen:
                raise BatchConflict(
                    f"catalog lineage cycle detected at batch {batch_id}"
                )
            seen.add(batch_id)
            parser_version = str(current.get("parser_version") or "")
            if parser_version not in CATALOG_AND_STAGE_FEED_PARSER_VERSIONS:
                if (
                    first
                    and allow_legacy_parser_for_full_history
                    and parser_version in _LEGACY_CATALOG_MIGRATION_PARSERS
                ):
                    return
                raise BatchConflict(
                    f"catalog {batch_id} lineage uses unsupported parser "
                    f"{parser_version!r}"
                )
            if (
                first
                and allow_legacy_parser_for_full_history
                and not current.get("raw_provenance_sha256")
                and current.get("as_of_date") is None
                and not current.get("parent_catalog_batch_id")
                and not current.get("parent_catalog_payload_sha256")
                and not current.get("parent_catalog_raw_provenance_sha256")
            ):
                # A reviewed full-history run may use one physically verified
                # pre-lineage snapshot only for loss detection. It is never a
                # valid incremental parent and the new snapshot has no parent.
                return
            current_as_of = _catalog_manifest_as_of_date(current.get("as_of_date"))
            _validate_catalog_raw_provenance(
                batch_id=batch_id,
                raw_inputs_json=str(current.get("raw_inputs_json") or ""),
                raw_provenance_sha256=str(current.get("raw_provenance_sha256") or ""),
                as_of_date=current_as_of,
            )
            discovery_mode = str(current.get("discovery_mode") or "")
            parent_batch_id = str(current.get("parent_catalog_batch_id") or "")
            parent_payload_sha256 = str(
                current.get("parent_catalog_payload_sha256") or ""
            )
            parent_raw_provenance_sha256 = str(
                current.get("parent_catalog_raw_provenance_sha256") or ""
            )
            parent_identity = (
                parent_batch_id,
                parent_payload_sha256,
                parent_raw_provenance_sha256,
            )
            if discovery_mode == "full_history":
                if any(parent_identity):
                    raise BatchConflict(
                        f"full-history catalog {batch_id} declares a parent"
                    )
                return
            if discovery_mode != "incremental":
                raise BatchConflict(
                    f"catalog {batch_id} has invalid discovery mode {discovery_mode!r}"
                )
            if (
                not all(parent_identity)
                or re.fullmatch(r"[0-9a-f]{64}", parent_payload_sha256) is None
                or re.fullmatch(r"[0-9a-f]{64}", parent_raw_provenance_sha256) is None
            ):
                raise BatchConflict(
                    f"incremental catalog {batch_id} has incomplete parent lineage"
                )
            if parent_batch_id in seen:
                raise BatchConflict(
                    f"catalog lineage cycle detected at batch {parent_batch_id}"
                )
            if lineage_manifests is None:
                if self.uses_pyiceberg:
                    scanned = self._scan_projected(
                        CATALOG_MANIFEST_TABLE,
                        (
                            "batch_id",
                            "payload_sha256",
                            "parser_version",
                            "raw_inputs_json",
                            "raw_provenance_sha256",
                            "discovery_mode",
                            "as_of_date",
                            "parent_catalog_batch_id",
                            "parent_catalog_payload_sha256",
                            "parent_catalog_raw_provenance_sha256",
                        ),
                        scope_filter={"state": "success"},
                    )
                    counts_by_batch: dict[str, int] = {}
                    for item in scanned:
                        cbid = str(item.get("batch_id") or "")
                        if cbid:
                            counts_by_batch[cbid] = counts_by_batch.get(cbid, 0) + 1
                    lineage_manifests = {}
                    for item in scanned:
                        cbid = str(item.get("batch_id") or "")
                        if not cbid or cbid in lineage_manifests:
                            continue
                        lineage_manifests[cbid] = {
                            "batch_id": cbid,
                            "payload_sha256": str(item.get("payload_sha256") or ""),
                            "parser_version": str(item.get("parser_version") or ""),
                            "raw_inputs_json": str(item.get("raw_inputs_json") or ""),
                            "raw_provenance_sha256": str(
                                item.get("raw_provenance_sha256") or ""
                            ),
                            "discovery_mode": str(item.get("discovery_mode") or ""),
                            "as_of_date": item.get("as_of_date"),
                            "parent_catalog_batch_id": str(
                                item.get("parent_catalog_batch_id") or ""
                            ),
                            "parent_catalog_payload_sha256": str(
                                item.get("parent_catalog_payload_sha256") or ""
                            ),
                            "parent_catalog_raw_provenance_sha256": str(
                                item.get("parent_catalog_raw_provenance_sha256") or ""
                            ),
                            "identity_count": counts_by_batch[cbid],
                        }
                else:
                    rows = self.trino.execute_query(
                        f"SELECT batch_id, payload_sha256, parser_version, "
                        "raw_inputs_json, raw_provenance_sha256, discovery_mode, "
                        "as_of_date, parent_catalog_batch_id, "
                        "parent_catalog_payload_sha256, "
                        "parent_catalog_raw_provenance_sha256, "
                        "COUNT(*) OVER (PARTITION BY batch_id) AS _identity_count "
                        f"FROM {self._catalog_manifest} WHERE state = 'success'"
                    )
                    lineage_manifests = {}
                    for row in rows:
                        if len(row) != 11:
                            raise BatchConflict(
                                "catalog lineage manifest shape is invalid"
                            )
                        candidate_batch_id = str(row[0] or "")
                        if (
                            not candidate_batch_id
                            or candidate_batch_id in lineage_manifests
                        ):
                            continue
                        lineage_manifests[candidate_batch_id] = {
                            "batch_id": candidate_batch_id,
                            "payload_sha256": str(row[1] or ""),
                            "parser_version": str(row[2] or ""),
                            "raw_inputs_json": str(row[3] or ""),
                            "raw_provenance_sha256": str(row[4] or ""),
                            "discovery_mode": str(row[5] or ""),
                            "as_of_date": row[6],
                            "parent_catalog_batch_id": str(row[7] or ""),
                            "parent_catalog_payload_sha256": str(row[8] or ""),
                            "parent_catalog_raw_provenance_sha256": str(row[9] or ""),
                            "identity_count": int(row[10]),
                        }
            parent = lineage_manifests.get(parent_batch_id)
            if parent is None:
                raise BatchConflict(
                    f"catalog {batch_id} parent {parent_batch_id} is missing"
                )
            if int(parent["identity_count"]) != 1:
                raise BatchConflict(
                    f"catalog {batch_id} parent {parent_batch_id} is ambiguous"
                )
            if parent_payload_sha256 != parent["payload_sha256"]:
                raise BatchConflict(
                    f"catalog {batch_id} parent payload hash does not match "
                    f"{parent_batch_id}"
                )
            if parent_raw_provenance_sha256 != parent["raw_provenance_sha256"]:
                raise BatchConflict(
                    f"catalog {batch_id} parent raw provenance hash does not "
                    f"match {parent_batch_id}"
                )
            parent_as_of = _catalog_manifest_as_of_date(parent.get("as_of_date"))
            if parent_as_of > current_as_of:
                raise BatchConflict(
                    f"catalog {batch_id} as_of_date precedes parent {parent_batch_id}"
                )
            current = parent
            first = False

    @_lock_catalog_commit
    def persist_discovered_catalog(
        self,
        catalog: WhoScoredCatalog,
        *,
        discovery_batch_id: str,
        raw_uri: str,
        payload_sha256: str,
        raw_inputs: Sequence[Mapping[str, Any]],
        raw_provenance_sha256: str,
        discovery_mode: str,
        as_of_date: date,
        parent_catalog_batch_id: Optional[str],
        parent_catalog_payload_sha256: Optional[str],
        parent_catalog_raw_provenance_sha256: Optional[str],
    ) -> str:
        """Append a complete discovery snapshot, then publish one manifest.

        All rows, including exclusions and quarantined records, are persisted.
        A retry with the same deterministic batch verifies physical counts and
        performs no duplicate writes.
        """
        if (
            not discovery_batch_id
            or not payload_sha256
            or not raw_uri
            or re.fullmatch(r"[0-9a-f]{64}", raw_provenance_sha256) is None
            or discovery_mode not in {"incremental", "full_history"}
            or type(as_of_date) is not date
        ):
            raise ValueError(
                "catalog batch id, payload/raw provenance sha256, raw_uri, "
                "discovery mode and exact as_of_date are required"
            )
        parent_identity = (
            parent_catalog_batch_id,
            parent_catalog_payload_sha256,
            parent_catalog_raw_provenance_sha256,
        )
        if discovery_mode == "full_history" and any(parent_identity):
            raise ValueError("full-history catalog cannot declare a parent")
        if discovery_mode == "incremental" and (
            not all(parent_identity)
            or re.fullmatch(r"[0-9a-f]{64}", str(parent_catalog_payload_sha256)) is None
            or re.fullmatch(r"[0-9a-f]{64}", str(parent_catalog_raw_provenance_sha256))
            is None
        ):
            raise ValueError("incremental catalog requires an exact parent identity")
        datasets = canonical_catalog_rows(catalog.to_rows())
        fingerprint = catalog_payload_sha256(datasets)
        if payload_sha256 != fingerprint:
            raise ValueError(
                "catalog payload_sha256 must identify the complete canonical output"
            )
        raw_inputs_json = self._canonical_json(canonical_catalog_raw_inputs(raw_inputs))
        _validate_catalog_raw_provenance(
            batch_id=discovery_batch_id,
            raw_inputs_json=raw_inputs_json,
            raw_provenance_sha256=raw_provenance_sha256,
            as_of_date=as_of_date,
        )
        if discovery_mode == "incremental":
            parent_manifest = self._read_catalog_manifest(str(parent_catalog_batch_id))
            self._validate_catalog_lineage(parent_manifest)
            if (
                parent_manifest["payload_sha256"] != parent_catalog_payload_sha256
                or parent_manifest["raw_provenance_sha256"]
                != parent_catalog_raw_provenance_sha256
            ):
                raise BatchConflict(
                    f"catalog {discovery_batch_id} exact parent identity differs "
                    f"from {parent_catalog_batch_id}"
                )
            parent_as_of = _catalog_manifest_as_of_date(parent_manifest["as_of_date"])
            if parent_as_of > as_of_date:
                raise BatchConflict(
                    f"catalog {discovery_batch_id} as_of_date precedes parent "
                    f"{parent_catalog_batch_id}"
                )
        expected = {
            kind: len(tuple(datasets.get(kind, ())))
            for kind in ("competitions", "seasons", "stages")
        }
        if self.uses_pyiceberg:
            matched_manifests = self._scan_projected(
                CATALOG_MANIFEST_TABLE,
                (
                    "competitions_count",
                    "seasons_count",
                    "stages_count",
                    "payload_sha256",
                    "parser_version",
                    "schema_fingerprint",
                    "raw_inputs_json",
                    "raw_provenance_sha256",
                    "discovery_mode",
                    "as_of_date",
                    "parent_catalog_batch_id",
                    "parent_catalog_payload_sha256",
                    "parent_catalog_raw_provenance_sha256",
                    "completed_at",
                ),
                scope_filter={"batch_id": discovery_batch_id, "state": "success"},
            )
            if matched_manifests:
                latest_m = max(
                    matched_manifests, key=lambda r: _nl(r.get("completed_at"))
                )
                existing_manifest = [
                    (
                        latest_m["competitions_count"],
                        latest_m["seasons_count"],
                        latest_m["stages_count"],
                        latest_m["payload_sha256"],
                        latest_m["parser_version"],
                        latest_m["schema_fingerprint"],
                        latest_m["raw_inputs_json"],
                        latest_m["raw_provenance_sha256"],
                        latest_m["discovery_mode"],
                        latest_m["as_of_date"],
                        latest_m["parent_catalog_batch_id"],
                        latest_m["parent_catalog_payload_sha256"],
                        latest_m["parent_catalog_raw_provenance_sha256"],
                    )
                ]
            else:
                existing_manifest = []
        else:
            existing_manifest = self.trino.execute_query(
                f"SELECT competitions_count, seasons_count, stages_count, "
                "payload_sha256, parser_version, schema_fingerprint, raw_inputs_json, "
                "raw_provenance_sha256, discovery_mode, as_of_date, "
                "parent_catalog_batch_id, parent_catalog_payload_sha256, "
                "parent_catalog_raw_provenance_sha256 "
                f"FROM {self._catalog_manifest} "
                f"WHERE batch_id = {_sql_string(discovery_batch_id)} "
                "AND state = 'success' ORDER BY completed_at DESC LIMIT 1"
            )
        if existing_manifest:
            stored = tuple(int(value) for value in existing_manifest[0][:3])
            wanted = tuple(
                expected[kind] for kind in ("competitions", "seasons", "stages")
            )
            if stored != wanted:
                raise BatchConflict(
                    f"catalog manifest {discovery_batch_id} counts {stored}, expected {wanted}"
                )
            identity = tuple(str(value or "") for value in existing_manifest[0][3:])
            wanted_identity = (
                payload_sha256,
                PARSER_VERSION,
                fingerprint,
                raw_inputs_json,
                raw_provenance_sha256,
                discovery_mode,
                as_of_date.isoformat(),
                str(parent_catalog_batch_id or ""),
                str(parent_catalog_payload_sha256 or ""),
                str(parent_catalog_raw_provenance_sha256 or ""),
            )
            if identity != wanted_identity:
                raise BatchConflict(
                    f"catalog manifest {discovery_batch_id} identity differs from parser output"
                )
            for kind, count in expected.items():
                if self.uses_pyiceberg:
                    physical = len(
                        self._scan_projected(
                            f"whoscored_{kind}",
                            ("record_key",),
                            scope_filter={"_catalog_batch_id": discovery_batch_id},
                        )
                    )
                else:
                    rows = self.trino.execute_query(
                        f"SELECT COUNT(*) FROM {self.catalog}.{self.schema}.whoscored_{kind} "
                        f"WHERE _catalog_batch_id = {_sql_string(discovery_batch_id)}"
                    )
                    physical = int(rows[0][0]) if rows else 0
                if physical != count:
                    raise BatchConflict(
                        f"catalog {kind} batch {discovery_batch_id}: "
                        f"physical={physical}, manifest={count}"
                    )
            if self.uses_pyiceberg:
                self._cleanup_superseded_catalog_batches_pyiceberg(
                    discovery_batch_id=discovery_batch_id,
                    parent_catalog_batch_id=parent_catalog_batch_id,
                    expected=expected,
                )
            return discovery_batch_id

        if self.uses_pyiceberg:
            self._ensure_catalog_schema(create_views=False)
        for kind in ("competitions", "seasons", "stages"):
            source_rows = [dict(row) for row in datasets.get(kind, ())]
            keys: dict[str, str] = {}
            materialised: list[dict[str, Any]] = []
            for source in source_rows:
                key = self._catalog_record_key(kind, source)
                payload = self._canonical_json(source)
                previous = keys.get(key)
                if previous is not None and previous != payload:
                    raise ValueError(
                        f"catalog {kind} contains conflicting duplicate key {key!r}"
                    )
                if previous is not None:
                    continue
                keys[key] = payload
                row = dict(source)
                row.update(
                    {
                        "record_key": key,
                        "payload_json": payload,
                        "_catalog_batch_id": discovery_batch_id,
                        "_entity_type": kind[:-1],
                    }
                )
                materialised.append(row)
            if len(materialised) != expected[kind]:
                raise ValueError(
                    f"catalog {kind} has duplicate records: "
                    f"raw={expected[kind]}, unique={len(materialised)}"
                )
            if self.uses_pyiceberg:
                existing_count = len(
                    self._scan_projected(
                        f"whoscored_{kind}",
                        ("record_key",),
                        scope_filter={"_catalog_batch_id": discovery_batch_id},
                    )
                )
            else:
                existing_rows = self.trino.execute_query(
                    f"SELECT COUNT(*) FROM "
                    f"{self.catalog}.{self.schema}.whoscored_{kind} "
                    f"WHERE _catalog_batch_id = {_sql_string(discovery_batch_id)}"
                )
                existing_count = int(existing_rows[0][0]) if existing_rows else 0
            if existing_count == expected[kind]:
                continue
            if existing_count:
                raise BatchConflict(
                    f"catalog {kind} batch {discovery_batch_id} has an "
                    f"incomplete orphan batch: physical={existing_count}, "
                    f"expected={expected[kind]}"
                )
            if not materialised:
                continue
            normalized_cat_df = self._normalise_frame_types(
                pd.DataFrame(materialised), table=f"whoscored_{kind}"
            )
            if self.uses_pyiceberg:
                self._write_pyiceberg_table(
                    f"whoscored_{kind}",
                    normalized_cat_df,
                    mode="upsert_scope",
                    natural_key=("_catalog_batch_id", "record_key"),
                    scope_filter={"_catalog_batch_id": discovery_batch_id},
                    dedup_policy="fail_on_conflict",
                    batch_id=discovery_batch_id,
                )
                physical = len(
                    self._scan_projected(
                        f"whoscored_{kind}",
                        ("record_key",),
                        scope_filter={"_catalog_batch_id": discovery_batch_id},
                    )
                )
            else:
                self.writer.write_dataframe(
                    normalized_cat_df,
                    database=self.schema,
                    table=f"whoscored_{kind}",
                    source="whoscored",
                    # One PyIceberg Parquet append per table: ~135 chunked Trino
                    # VALUES inserts throttled by the shared TrinoBudget made the
                    # weekly discovery time out (2h) on a cold cache.
                    bulk_arrow=True,
                )
                rows = self.trino.execute_query(
                    f"SELECT COUNT(*) FROM {self.catalog}.{self.schema}.whoscored_{kind} "
                    f"WHERE _catalog_batch_id = {_sql_string(discovery_batch_id)}"
                )
                physical = int(rows[0][0]) if rows else 0
            if physical != expected[kind]:
                raise BatchConflict(
                    f"catalog {kind} batch {discovery_batch_id}: "
                    f"wrote={physical}, expected={expected[kind]}"
                )

        now = _utc_now()
        manifest_df = pd.DataFrame(
            [
                {
                    "batch_id": discovery_batch_id,
                    "payload_sha256": payload_sha256,
                    "raw_uri": raw_uri,
                    "raw_inputs_json": raw_inputs_json,
                    "raw_provenance_sha256": raw_provenance_sha256,
                    "discovery_mode": discovery_mode,
                    "as_of_date": as_of_date,
                    "parent_catalog_batch_id": parent_catalog_batch_id,
                    "parent_catalog_payload_sha256": (
                        parent_catalog_payload_sha256
                    ),
                    "parent_catalog_raw_provenance_sha256": (
                        parent_catalog_raw_provenance_sha256
                    ),
                    "parser_version": PARSER_VERSION,
                    "state": "success",
                    "competitions_count": expected["competitions"],
                    "seasons_count": expected["seasons"],
                    "stages_count": expected["stages"],
                    "quarantined_count": len(catalog.quarantined),
                    "schema_fingerprint": fingerprint,
                    "started_at": now,
                    "completed_at": now,
                    "error": None,
                    "_entity_type": "catalog_manifest",
                }
            ]
        )
        if self.uses_pyiceberg:
            self._write_pyiceberg_table(
                CATALOG_MANIFEST_TABLE,
                manifest_df,
                mode="upsert_scope",
                natural_key=("batch_id", "state"),
                scope_filter={"batch_id": discovery_batch_id},
                batch_id=discovery_batch_id,
            )
            self._cleanup_superseded_catalog_batches_pyiceberg(
                discovery_batch_id=discovery_batch_id,
                parent_catalog_batch_id=parent_catalog_batch_id,
                expected=expected,
            )
        else:
            self.writer.write_dataframe(
                manifest_df,
                database=self.schema,
                table=CATALOG_MANIFEST_TABLE,
                source="whoscored",
            )
        return discovery_batch_id

    def _cleanup_superseded_catalog_batches_pyiceberg(
        self,
        *,
        discovery_batch_id: str,
        parent_catalog_batch_id: Optional[str],
        expected: Mapping[str, int],
    ) -> None:
        """Delete catalog rows displaced by this generation, keeping its parent.

        ``CATALOG_MANIFEST_TABLE`` itself is never deleted from so full lineage
        validation back to genesis stays intact.
        """
        if not self.uses_pyiceberg:
            return
        from pyiceberg.expressions import EqualTo, In

        manifest_rows = self._scan_projected(
            CATALOG_MANIFEST_TABLE,
            ("batch_id", "completed_at", "_ingested_at"),
            scope_filter={"state": "success"},
        )
        if not manifest_rows:
            return
        latest = max(
            manifest_rows,
            key=lambda r: (
                _nl(r.get("completed_at")),
                _nl(r.get("_ingested_at")),
                _nl(r.get("batch_id")),
            ),
        )
        if str(latest.get("batch_id") or "") != discovery_batch_id:
            return
        keep_batches = {discovery_batch_id}
        if parent_catalog_batch_id:
            keep_batches.add(str(parent_catalog_batch_id))
        superseded = sorted(
            {
                str(r["batch_id"])
                for r in manifest_rows
                if r.get("batch_id") and str(r["batch_id"]) not in keep_batches
            }
        )
        if not superseded:
            return
        for kind in ("competitions", "seasons", "stages"):
            table = f"whoscored_{kind}"
            delete_expr = In("_catalog_batch_id", superseded)
            if (
                self._count_pyiceberg_rows_streaming(
                    table,
                    delete_expr,
                    field="_catalog_batch_id",
                    stop_after_one=True,
                )
                <= 0
            ):
                continue
            expected_count = int(expected[kind])
            keep_expr = EqualTo("_catalog_batch_id", discovery_batch_id)
            kept = self._count_pyiceberg_rows_streaming(
                table,
                keep_expr,
                field="_catalog_batch_id",
            )
            if kept != expected_count:
                raise BatchConflict(
                    f"catalog {kind} batch {discovery_batch_id}: "
                    f"kept={kept}, expected={expected_count}"
                )
            self._delete_pyiceberg_rows(table, delete_expr)
            kept_after = self._count_pyiceberg_rows_streaming(
                table,
                keep_expr,
                field="_catalog_batch_id",
            )
            if kept_after != expected_count:
                raise BatchConflict(
                    f"catalog {kind} batch {discovery_batch_id}: "
                    f"cleanup kept={kept_after}, expected={expected_count}"
                )

    def load_discovered_catalog(
        self,
        *,
        batch_id: Optional[str] = None,
        allow_legacy_parser_for_full_history: bool = False,
    ) -> WhoScoredCatalog:
        """Load one exact logically committed discovery snapshot.

        ``allow_legacy_parser_for_full_history`` exists only for the explicit
        v7 -> v8 full-history bootstrap. Legacy manifests still have to prove
        physical counts, valid JSON/catalog structure and their original
        internally consistent SHA-256 identity. They are never accepted by a
        normal current-catalog read.
        """
        if self.uses_pyiceberg:
            if not self._iceberg_table_exists(CATALOG_MANIFEST_TABLE):
                raise LookupError("WhoScored discovered catalog is not initialized")
            filter_map: dict[str, Any] = {"state": "success"}
            if batch_id is not None:
                filter_map["batch_id"] = batch_id
            manifest_candidates = self._scan_projected(
                CATALOG_MANIFEST_TABLE,
                ("batch_id", "completed_at", "_ingested_at"),
                scope_filter=filter_map,
            )
            if not manifest_candidates:
                raise LookupError(
                    "WhoScored discovered catalog has no successful snapshot"
                )
            chosen = max(
                manifest_candidates,
                key=lambda r: (
                    _nl(r.get("completed_at")),
                    _nl(r.get("_ingested_at")),
                    _nl(r.get("batch_id")),
                ),
            )
            batch_id = str(chosen["batch_id"])
            manifest = self._read_catalog_manifest(batch_id)
            datasets = {}
            for kind in ("competitions", "seasons", "stages"):
                scanned_rows = self._scan_projected(
                    f"whoscored_{kind}",
                    ("record_key", "payload_json"),
                    scope_filter={"_catalog_batch_id": batch_id},
                )
                scanned_rows.sort(key=lambda r: str(r.get("record_key") or ""))
                decoded = []
                for item in scanned_rows:
                    value = json.loads(str(item["payload_json"]))
                    if not isinstance(value, dict):
                        raise BatchConflict(
                            f"catalog {kind}/{batch_id} contains a non-object payload"
                        )
                    decoded.append(value)
                datasets[kind] = decoded
        else:
            if not self.trino.table_exists(self.schema, CATALOG_MANIFEST_TABLE):
                raise LookupError("WhoScored discovered catalog is not initialized")
            batch_filter = (
                "" if batch_id is None else f"AND batch_id = {_sql_string(batch_id)} "
            )
            manifests = self.trino.execute_query(
                f"SELECT batch_id FROM {self._catalog_manifest} "
                f"WHERE state = 'success' {batch_filter}"
                "ORDER BY completed_at DESC, _ingested_at DESC, batch_id DESC LIMIT 1"
            )
            if not manifests:
                raise LookupError(
                    "WhoScored discovered catalog has no successful snapshot"
                )
            batch_id = str(manifests[0][0])
            manifest = self._read_catalog_manifest(batch_id)
            datasets = {}
            for kind in ("competitions", "seasons", "stages"):
                rows = self.trino.execute_query(
                    f"SELECT payload_json FROM "
                    f"{self.catalog}.{self.schema}.whoscored_{kind} "
                    f"WHERE _catalog_batch_id = {_sql_string(batch_id)} ORDER BY record_key"
                )
                decoded = []
                for (payload,) in rows:
                    value = json.loads(str(payload))
                    if not isinstance(value, dict):
                        raise BatchConflict(
                            f"catalog {kind}/{batch_id} contains a non-object payload"
                        )
                    decoded.append(value)
                datasets[kind] = decoded
        datasets = canonical_catalog_rows(datasets)
        catalog = WhoScoredCatalog.from_rows(datasets)
        actual = tuple(
            len(datasets[kind]) for kind in ("competitions", "seasons", "stages")
        )
        manifest_counts = tuple(
            int(manifest[f"{kind}_count"])
            for kind in ("competitions", "seasons", "stages")
        )
        if manifest_counts != actual:
            raise BatchConflict(
                f"catalog {batch_id} manifest/physical mismatch: "
                f"manifest={manifest_counts}, physical={actual}"
            )
        physical_fingerprint = catalog_payload_sha256(catalog.to_rows())
        manifest_payload = str(manifest["payload_sha256"] or "")
        manifest_parser = str(manifest["parser_version"] or "")
        manifest_schema = str(manifest["schema_fingerprint"] or "")
        current_identity = (
            manifest_parser in CATALOG_AND_STAGE_FEED_PARSER_VERSIONS
            and manifest_payload == physical_fingerprint
            and manifest_schema == physical_fingerprint
        )
        legacy_identity = (
            bool(allow_legacy_parser_for_full_history)
            and manifest_parser in _LEGACY_CATALOG_MIGRATION_PARSERS
            and manifest_payload == manifest_schema
            and re.fullmatch(r"[0-9a-f]{64}", manifest_payload) is not None
        )
        if not current_identity and not legacy_identity:
            raise BatchConflict(
                f"catalog {batch_id} manifest identity mismatch: "
                f"payload={manifest_payload}, schema={manifest_schema}, "
                f"parser={manifest_parser}, physical={physical_fingerprint}, "
                f"expected_parser={PARSER_VERSION}"
            )
        self._validate_catalog_lineage(
            manifest,
            allow_legacy_parser_for_full_history=(allow_legacy_parser_for_full_history),
        )
        return catalog

    def load_catalog_generation_snapshot(
        self,
        *,
        batch_id: Optional[str] = None,
        allow_legacy_parser_for_full_history: bool = False,
    ) -> tuple[dict[str, Any], WhoScoredCatalog]:
        """Bind one exact manifest generation to rows from that same batch."""
        generation = self.catalog_generation(
            batch_id=batch_id,
            allow_legacy_parser_for_full_history=(allow_legacy_parser_for_full_history),
        )
        catalog = self.load_discovered_catalog(
            batch_id=str(generation["catalog_batch_id"]),
            allow_legacy_parser_for_full_history=(allow_legacy_parser_for_full_history),
        )
        return generation, catalog

    def catalog_generation(
        self,
        *,
        batch_id: Optional[str] = None,
        allow_legacy_parser_for_full_history: bool = False,
    ) -> dict[str, Any]:
        """Return verifiable provenance for one exact or latest snapshot."""
        if self.uses_pyiceberg:
            if not self._iceberg_table_exists(CATALOG_MANIFEST_TABLE):
                raise LookupError("WhoScored discovered catalog is not initialized")
            filter_map: dict[str, Any] = {"state": "success"}
            if batch_id is not None:
                filter_map["batch_id"] = batch_id
            scanned = self._scan_projected(
                CATALOG_MANIFEST_TABLE,
                (
                    "batch_id",
                    "payload_sha256",
                    "parser_version",
                    "raw_uri",
                    "raw_inputs_json",
                    "completed_at",
                    "_ingested_at",
                    "discovery_mode",
                    "raw_provenance_sha256",
                    "as_of_date",
                    "parent_catalog_batch_id",
                    "parent_catalog_payload_sha256",
                    "parent_catalog_raw_provenance_sha256",
                ),
                scope_filter=filter_map,
            )
            if not scanned:
                raise LookupError(
                    "WhoScored discovered catalog has no successful snapshot"
                )
            chosen = max(
                scanned,
                key=lambda r: (
                    _nl(r.get("completed_at")),
                    _nl(r.get("_ingested_at")),
                    _nl(r.get("batch_id")),
                ),
            )
            chosen_bid = str(chosen["batch_id"])
            id_count = sum(
                1 for r in scanned if str(r.get("batch_id") or "") == chosen_bid
            )
            rows = [
                (
                    chosen["batch_id"],
                    chosen["payload_sha256"],
                    chosen["parser_version"],
                    chosen["raw_uri"],
                    chosen["raw_inputs_json"],
                    chosen["completed_at"],
                    chosen["discovery_mode"],
                    chosen["raw_provenance_sha256"],
                    chosen["as_of_date"],
                    chosen["parent_catalog_batch_id"],
                    chosen["parent_catalog_payload_sha256"],
                    chosen["parent_catalog_raw_provenance_sha256"],
                    id_count,
                )
            ]
        else:
            if not self.trino.table_exists(self.schema, CATALOG_MANIFEST_TABLE):
                raise LookupError("WhoScored discovered catalog is not initialized")
            batch_filter = (
                "" if batch_id is None else f"AND batch_id = {_sql_string(batch_id)} "
            )
            rows = self.trino.execute_query(
                f"SELECT batch_id, payload_sha256, parser_version, raw_uri, "
                "raw_inputs_json, completed_at, discovery_mode, "
                "raw_provenance_sha256, as_of_date, parent_catalog_batch_id, "
                "parent_catalog_payload_sha256, "
                "parent_catalog_raw_provenance_sha256, "
                "COUNT(*) OVER (PARTITION BY batch_id) AS _identity_count "
                f"FROM {self._catalog_manifest} WHERE state = 'success' "
                f"{batch_filter}"
                "ORDER BY completed_at DESC, _ingested_at DESC, batch_id DESC LIMIT 1"
            )
        if not rows:
            raise LookupError("WhoScored discovered catalog has no successful snapshot")
        row = rows[0]
        if len(row) != 13 or int(row[12]) != 1:
            raise BatchConflict("catalog generation manifest shape is invalid")
        raw_inputs_json = str(row[4] or "")
        parser_version = str(row[2] or "")
        pre_lineage_full_history_bootstrap = (
            allow_legacy_parser_for_full_history
            and parser_version in CATALOG_AND_STAGE_FEED_PARSER_VERSIONS
            and not row[7]
            and row[8] is None
            and not any(row[index] for index in (9, 10, 11))
        )
        if (
            allow_legacy_parser_for_full_history
            and parser_version in _LEGACY_CATALOG_MIGRATION_PARSERS
        ) or pre_lineage_full_history_bootstrap:
            catalog_as_of_date: Optional[str] = None
        else:
            catalog_as_of_date = _catalog_manifest_as_of_date(row[8]).isoformat()
        self._validate_catalog_lineage(
            {
                "batch_id": str(row[0]),
                "payload_sha256": str(row[1] or ""),
                "parser_version": parser_version,
                "raw_inputs_json": raw_inputs_json,
                "raw_provenance_sha256": str(row[7] or ""),
                "discovery_mode": str(row[6] or ""),
                "as_of_date": row[8],
                "parent_catalog_batch_id": str(row[9] or ""),
                "parent_catalog_payload_sha256": str(row[10] or ""),
                "parent_catalog_raw_provenance_sha256": str(row[11] or ""),
            },
            allow_legacy_parser_for_full_history=(allow_legacy_parser_for_full_history),
        )
        return {
            "catalog_batch_id": str(row[0]),
            "catalog_payload_sha256": str(row[1]),
            "catalog_parser_version": parser_version,
            "catalog_raw_uri": str(row[3]),
            "catalog_raw_inputs_sha256": hashlib.sha256(
                raw_inputs_json.encode("utf-8")
            ).hexdigest(),
            "catalog_completed_at": str(row[5]),
            "catalog_discovery_mode": str(row[6] or ""),
            "catalog_raw_provenance_sha256": str(row[7] or ""),
            "catalog_as_of_date": catalog_as_of_date,
            "parent_catalog_batch_id": str(row[9] or "") or None,
            "parent_catalog_payload_sha256": str(row[10] or "") or None,
            "parent_catalog_raw_provenance_sha256": (str(row[11] or "") or None),
        }

    def latest_catalog_generation(self) -> dict[str, Any]:
        """Return verifiable provenance for the current catalog snapshot."""

        return self.catalog_generation()

    def list_catalog_scopes(
        self,
        *,
        active_only: bool = True,
        include_quarantined: bool = False,
    ) -> list[WhoScoredScope]:
        catalog = self.load_discovered_catalog()
        if catalog.quarantined and not include_quarantined:
            raise ValueError(
                f"WhoScored catalog has {len(catalog.quarantined)} quarantined records"
            )
        return [
            season.scope for season in catalog.eligible_scopes(active_only=active_only)
        ]

    def _ensure_preview_schema(self) -> None:
        """Create the append-only preview payload and its logical commit log."""
        for table in PREVIEW_DATASET_TABLES.values():
            self._ensure_business_table_contract(table)
        if self.uses_pyiceberg:
            self._ensure_pyiceberg_contract(PREVIEW_MANIFEST_TABLE)
            return

        self.trino._execute(
            f"""
            CREATE TABLE IF NOT EXISTS {self._preview_manifest} (
                league VARCHAR,
                season VARCHAR,
                game_id BIGINT,
                game VARCHAR,
                kickoff TIMESTAMP(6),
                batch_id VARCHAR,
                payload_sha256 VARCHAR,
                raw_uri VARCHAR,
                parser_version VARCHAR,
                availability_version VARCHAR,
                state VARCHAR,
                missing_players_count BIGINT,
                entity_counts_json VARCHAR,
                dataset_statuses_json VARCHAR,
                schema_fingerprint VARCHAR,
                transport_mode VARCHAR,
                proxy_mode VARCHAR,
                http_status INTEGER,
                failure_code VARCHAR,
                error VARCHAR,
                attempt_no INTEGER,
                retry_after TIMESTAMP(6),
                fetched_at TIMESTAMP(6),
                completed_at TIMESTAMP(6),
                direct_bytes BIGINT,
                paid_bytes BIGINT,
                _source VARCHAR,
                _entity_type VARCHAR,
                _ingested_at TIMESTAMP(6),
                _batch_id VARCHAR
            ) WITH (partitioning = ARRAY['league', 'season'])
            """
        )
        manifest_columns = {
            name.lower()
            for name in self.trino.get_table_columns(
                self.schema, PREVIEW_MANIFEST_TABLE
            )
        }
        for name, data_type in {
            "entity_counts_json": "VARCHAR",
            "dataset_statuses_json": "VARCHAR",
            "schema_fingerprint": "VARCHAR",
            "availability_version": "VARCHAR",
        }.items():
            if name not in manifest_columns:
                self.trino.add_column(
                    self.schema, PREVIEW_MANIFEST_TABLE, name, data_type
                )

    def _ensure_profile_schema(self, *, create_views: bool = True) -> None:
        if self.uses_pyiceberg:
            self._ensure_business_table_contract(PROFILE_VERSIONS_TABLE)
            self._ensure_pyiceberg_contract(PROFILE_MANIFEST_TABLE)
            self._ensure_business_table_contract(
                "whoscored_player_stage_participations"
            )
            self._ensure_business_table_contract("whoscored_player_characteristics")
            return
        versions = f"{self.catalog}.{self.schema}.{PROFILE_VERSIONS_TABLE}"
        manifest = f"{self.catalog}.{self.schema}.{PROFILE_MANIFEST_TABLE}"
        self._ensure_business_table_contract(PROFILE_VERSIONS_TABLE)
        self.trino._execute(
            f"""
            CREATE TABLE IF NOT EXISTS {manifest} (
                player_id BIGINT,
                payload_sha256 VARCHAR,
                raw_uri VARCHAR,
                parser_version VARCHAR,
                availability_version VARCHAR,
                state VARCHAR,
                http_status INTEGER,
                failure_code VARCHAR,
                error VARCHAR,
                attempt_no INTEGER,
                retry_after TIMESTAMP(6),
                transport_mode VARCHAR,
                proxy_mode VARCHAR,
                direct_bytes BIGINT,
                paid_bytes BIGINT,
                fetched_at TIMESTAMP(6),
                completed_at TIMESTAMP(6),
                participations_count BIGINT,
                _profile_batch_id VARCHAR,
                _source VARCHAR,
                _entity_type VARCHAR,
                _ingested_at TIMESTAMP(6),
                _batch_id VARCHAR
            ) WITH (partitioning = ARRAY['bucket(player_id, 32)'])
            """
        )
        self._ensure_business_table_contract("whoscored_player_stage_participations")
        self._ensure_business_table_contract("whoscored_player_characteristics")
        manifest_columns = {
            name.lower()
            for name in self.trino.get_table_columns(
                self.schema, PROFILE_MANIFEST_TABLE
            )
        }
        for name, data_type in {
            "_profile_batch_id": "VARCHAR",
            "participations_count": "BIGINT",
            "availability_version": "VARCHAR",
        }.items():
            if name not in manifest_columns:
                self.trino.add_column(
                    self.schema, PROFILE_MANIFEST_TABLE, name, data_type
                )
        if not create_views:
            return
        roster = f"{self.catalog}.{self.schema}.whoscored_player_roster"
        # A profile is a global source entity.  Candidate discovery must not
        # depend on a player having appeared in a confirmed lineup: substitutes,
        # stage-stat-only players and preview/injury-only players are all valid
        # profile targets.  Every input below is a manifest-filtered current
        # view, so an orphan or partial payload can never expand the roster.
        roster_sources = (
            ("whoscored_lineups", "game_id", "player_id", "team"),
            ("whoscored_player_match_stats", "game_id", "player_id", "team"),
            ("whoscored_events", "game_id", "player_id", "team"),
            ("whoscored_substitutions", "game_id", "player_id", "team"),
            ("whoscored_substitutions", "game_id", "related_player_id", "team"),
            ("whoscored_player_stage_stats", None, "player_id", "team"),
            ("whoscored_missing_players", "game_id", "player_id", "team"),
            ("whoscored_preview_lineups", "game_id", "player_id", "team"),
        )
        roster_selects: list[str] = []
        for table, game_column, player_column, team_column in roster_sources:
            if not self.trino.table_exists(self.schema, table):
                continue
            game_expr = (
                f"CAST({game_column} AS BIGINT)"
                if game_column
                else "CAST(NULL AS BIGINT)"
            )
            team_expr = (
                f"CAST({team_column} AS VARCHAR)"
                if team_column
                else "CAST(NULL AS VARCHAR)"
            )
            roster_selects.append(
                "SELECT "
                f"{game_expr} AS game_id, CAST({player_column} AS BIGINT) AS player_id, "
                f"league, season, {team_expr} AS team "
                f"FROM {self.catalog}.{self.schema}.{table}_current "
                f"WHERE {player_column} IS NOT NULL"
            )
        if roster_selects:
            self.trino._execute(
                f"CREATE OR REPLACE VIEW {roster} AS "
                "SELECT DISTINCT game_id, player_id, league, season, team FROM ("
                + " UNION ALL ".join(roster_selects)
                + ")"
            )
        self.trino._execute(
            f"""
            CREATE OR REPLACE VIEW {self.catalog}.silver.whoscored_player_profile_current AS
            WITH latest AS (
                SELECT * FROM (
                    SELECT m.*, ROW_NUMBER() OVER (
                        PARTITION BY player_id
                        ORDER BY COALESCE(completed_at, fetched_at, _ingested_at) DESC,
                                 _profile_batch_id DESC, _batch_id DESC
                    ) AS rn
                    FROM {manifest} m
                    WHERE m.state = 'success'
                ) WHERE rn = 1
            )
            SELECT player_id, name, current_team_id, current_team_name,
                   shirt_number, age, date_of_birth, height_cm, nationality,
                   country_code, positions, payload_sha256, raw_uri,
                   parser_version, fetched_at
            FROM (
                SELECT p.*,
                       ROW_NUMBER() OVER (
                           PARTITION BY p.player_id
                           ORDER BY p.fetched_at DESC, p._ingested_at DESC
                       ) AS physical_rn
                FROM {versions} p
                JOIN latest m
                  ON m.player_id = p.player_id
                 AND (
                      m.payload_sha256 = p.payload_sha256
                      OR (
                          m.payload_sha256 IS NULL
                          AND p.payload_sha256 IS NULL
                      )
                 )
                 AND (
                      m.parser_version = p.parser_version
                      OR (
                          m.parser_version IS NULL
                          AND p.parser_version IS NULL
                      )
                 )
                 AND (
                      m._profile_batch_id = p._profile_batch_id
                      OR (
                          m._profile_batch_id IS NULL
                          AND p._profile_batch_id IS NULL
                      )
                 )
            ) WHERE physical_rn = 1
            """
        )
        # Both profile-snapshot datasets expose the latest successful snapshot.
        for table in (
            "whoscored_player_stage_participations",
            "whoscored_player_characteristics",
        ):
            physical = f"{self.catalog}.{self.schema}.{table}"
            self.trino._execute(
                f"""
                CREATE OR REPLACE VIEW {physical}_current
                AS
                WITH latest AS (
                    SELECT * FROM (
                        SELECT m.*, ROW_NUMBER() OVER (
                            PARTITION BY player_id
                            ORDER BY COALESCE(completed_at, fetched_at, _ingested_at) DESC,
                                     _profile_batch_id DESC, _batch_id DESC
                        ) AS rn
                        FROM {manifest} m
                        WHERE m.state = 'success'
                          AND m._profile_batch_id LIKE 'wspr2-%'
                    ) WHERE rn = 1
                )
                SELECT p.*
                FROM {physical} p
                JOIN latest m
                  ON m.player_id = p.player_id
                 AND m._profile_batch_id = p._profile_batch_id
                 AND m.payload_sha256 = p._payload_sha256
                 AND m.parser_version = p._parser_version
                """
            )

    @staticmethod
    def _profile_candidate_query(
        *,
        catalog: str,
        schema: str,
        scopes: Sequence[WhoScoredScope],
        include_exact_count: bool,
        limit: int,
        once: bool = False,
    ) -> Optional[str]:
        """Build the one canonical daily due/retry candidate predicate."""

        selected = tuple(
            dict.fromkeys((scope.competition_id, scope.season_id) for scope in scopes)
        )
        if not selected or limit == 0:
            return None
        roster = f"{catalog}.{schema}.whoscored_player_roster"
        manifest = f"{catalog}.{schema}.{PROFILE_MANIFEST_TABLE}"
        scope_filter = " OR ".join(
            f"(league = {_sql_string(league)} AND season = {_sql_string(season)})"
            for league, season in selected
        )
        count_projection = ", COUNT(*) OVER () AS exact_candidate_count"
        if not include_exact_count:
            count_projection = ""
        refresh = "FALSE" if once else f"""
            COALESCE(m.fetched_at, TIMESTAMP '1970-01-01 00:00:00') <= CAST(
                CURRENT_TIMESTAMP - INTERVAL '{PROFILE_REFRESH_DAYS}' DAY AS TIMESTAMP
            )"""
        return f"""
            WITH latest AS (
                SELECT * FROM (
                    SELECT m.*, ROW_NUMBER() OVER (
                        PARTITION BY CAST(player_id AS BIGINT)
                        ORDER BY COALESCE(
                            completed_at, fetched_at, _ingested_at
                        ) DESC, COALESCE(_profile_batch_id, '') DESC,
                        COALESCE(_batch_id, '') DESC
                    ) AS rn
                    FROM {manifest} m
                ) WHERE rn = 1
            ), roster AS (
                SELECT DISTINCT CAST(player_id AS BIGINT) AS player_id
                FROM {roster}
                WHERE player_id IS NOT NULL AND ({scope_filter})
            ), candidates AS (
                SELECT r.player_id,
                       CASE
                           WHEN m.player_id IS NULL THEN 0
                           WHEN m._profile_batch_id IS NULL
                             OR m._profile_batch_id NOT LIKE 'wspr2-%' THEN 1
                           ELSE 2
                       END AS candidate_priority,
                       COALESCE(
                           m.fetched_at, TIMESTAMP '1970-01-01 00:00:00'
                       ) AS candidate_fetched_at
                FROM roster r
                LEFT JOIN latest m ON CAST(m.player_id AS BIGINT) = r.player_id
                WHERE m.player_id IS NULL
                   OR (
                        m.state = 'success'
                        AND (
                            m._profile_batch_id IS NULL
                            OR m._profile_batch_id NOT LIKE 'wspr2-%'
                            OR m.raw_uri IS NULL
                            OR m.payload_sha256 IS NULL
                            OR m.parser_version IS DISTINCT FROM
                                {_sql_string(PARSER_VERSION)}
                            OR ({refresh})
                        )
                   )
                   OR (
                        m.state = 'retryable'
                        AND COALESCE(
                            m.retry_after, TIMESTAMP '1970-01-01 00:00:00'
                        ) <= CAST(CURRENT_TIMESTAMP AS TIMESTAMP)
                   )
                   OR (
                        m.state = 'parse_failed'
                        AND m.parser_version IS DISTINCT FROM
                            {_sql_string(PARSER_VERSION)}
                   )
                   OR (
                        m.state = 'not_available'
                        AND (
                            m.parser_version IS DISTINCT FROM
                                {_sql_string(PARSER_VERSION)}
                            OR m.availability_version IS DISTINCT FROM
                                {_sql_string(MATCH_AVAILABILITY_VERSION)}
                            OR m.failure_code IS NULL
                            OR (
                                m.raw_uri IS NULL
                                AND COALESCE(m.http_status, 0) NOT IN (404, 410)
                            )
                        )
                   )
            )
            SELECT player_id{count_projection}
            FROM candidates
            ORDER BY candidate_priority, candidate_fetched_at, player_id
            LIMIT {limit}
            """

    def _evaluate_profile_candidates_pyiceberg(
        self,
        *,
        scopes: Sequence[WhoScoredScope],
        once: bool = False,
        now: Optional[datetime] = None,
    ) -> list[int]:
        selected = tuple(
            dict.fromkeys((scope.competition_id, scope.season_id) for scope in scopes)
        )
        if not selected:
            return []
        roster_ids = self._roster_player_ids_pyiceberg(scopes)
        if not roster_ids:
            return []
        latest_by_player, _ = self._profile_manifest_indexes_pyiceberg()
        moment = _naive_utc(now) or _utc_now()
        epoch = datetime(1970, 1, 1)
        refresh_cutoff = moment - timedelta(days=PROFILE_REFRESH_DAYS)

        ranked: list[tuple[int, datetime, int]] = []
        for pid in roster_ids:
            m = latest_by_player.get(pid)
            eligible = False
            if m is None:
                eligible = True
            else:
                st = m.get("state")
                pbatch = m.get("_profile_batch_id")
                fetched = _naive_utc(m.get("fetched_at")) or epoch
                if st == "success":
                    needs_refresh = False if once else (fetched <= refresh_cutoff)
                    if (
                        pbatch is None
                        or not str(pbatch).startswith("wspr2-")
                        or m.get("raw_uri") is None
                        or m.get("payload_sha256") is None
                        or m.get("parser_version") != PARSER_VERSION
                        or needs_refresh
                    ):
                        eligible = True
                elif st == "retryable":
                    retry_after = _naive_utc(m.get("retry_after")) or epoch
                    if retry_after <= moment:
                        eligible = True
                elif st == "parse_failed":
                    if m.get("parser_version") != PARSER_VERSION:
                        eligible = True
                elif st == "not_available":
                    http_status = (
                        int(m["http_status"])
                        if m.get("http_status") is not None
                        else 0
                    )
                    if (
                        m.get("parser_version") != PARSER_VERSION
                        or m.get("availability_version") != MATCH_AVAILABILITY_VERSION
                        or m.get("failure_code") is None
                        or (
                            m.get("raw_uri") is None
                            and http_status not in (404, 410)
                        )
                    ):
                        eligible = True
            if not eligible:
                continue
            if m is None:
                prio = 0
                cand_fetched = epoch
            else:
                pbatch = m.get("_profile_batch_id")
                prio = (
                    1
                    if (pbatch is None or not str(pbatch).startswith("wspr2-"))
                    else 2
                )
                cand_fetched = _naive_utc(m.get("fetched_at")) or epoch
            ranked.append((prio, cand_fetched, pid))

        ranked.sort()
        return [pid for _prio, _fetched, pid in ranked]

    def list_profile_parser_replays(self, player_ids: Iterable[int]) -> set[int]:
        """Players whose latest attempt holds page bytes of another parser.

        Like ``MatchCandidate.parser_replay`` (#1483): a parser-version change
        rereads the raw cache regardless of its age instead of the source.
        """
        ids = sorted({int(value) for value in player_ids})
        if not ids:
            return set()
        if self.uses_pyiceberg:
            _, latest_fetched = self._profile_manifest_indexes_pyiceberg()
            replays: set[int] = set()
            for pid in ids:
                m = latest_fetched.get(pid)
                if (
                    m is not None
                    and m.get("state") in {"success", "parse_failed"}
                    and m.get("raw_uri") is not None
                    and m.get("parser_version") != PARSER_VERSION
                ):
                    replays.add(pid)
            return replays
        if not self.trino.table_exists(self.schema, PROFILE_MANIFEST_TABLE):
            return set()
        rows = self.trino.execute_query(
            "SELECT player_id FROM ("
            "SELECT m.*, ROW_NUMBER() OVER (PARTITION BY player_id "
            "ORDER BY fetched_at DESC, _ingested_at DESC, _batch_id DESC) AS rn "
            f"FROM {self.catalog}.{self.schema}.{PROFILE_MANIFEST_TABLE} m "
            f"WHERE player_id IN ({','.join(str(value) for value in ids)})"
            ") WHERE rn = 1 AND state IN ('success', 'parse_failed') "
            "AND raw_uri IS NOT NULL "
            f"AND parser_version IS DISTINCT FROM {_sql_string(PARSER_VERSION)}"
        )
        return {int(row[0]) for row in rows}

    def list_profile_candidates(
        self,
        *,
        scopes: Sequence[WhoScoredScope],
        limit: int = 500,
        once: bool = False,
        now: Optional[datetime] = None,
    ) -> list[int]:
        """Return a bounded prefix of the canonical daily candidate set."""

        if int(limit) < 0:
            raise ValueError("profile candidate limit must be non-negative")
        if int(limit) == 0 or not scopes:
            return []
        if self.uses_pyiceberg:
            return self._evaluate_profile_candidates_pyiceberg(
                scopes=scopes, once=once, now=now
            )[: int(limit)]
        query = self._profile_candidate_query(
            catalog=self.catalog,
            schema=self.schema,
            scopes=scopes,
            include_exact_count=False,
            limit=int(limit),
            once=once,
        )
        if query is None:
            return []
        rows = self.trino.execute_query(query)
        return [int(row[0]) for row in rows]

    def profile_candidate_snapshot(
        self,
        *,
        scopes: Sequence[WhoScoredScope],
        hard_cap: int = MAX_DAILY_PROFILE_CANDIDATES,
        now: Optional[datetime] = None,
    ) -> ProfileCandidateSnapshot:
        """Freeze every currently due profile or fail before source traffic.

        ``COUNT(*) OVER`` and the IDs are read by one Trino query, so the
        count cannot describe a different manifest generation from the set it
        fingerprints. The extra row is only a defensive bound on the result;
        the window count remains the exact backlog size.
        """

        if type(hard_cap) is not int or not 1 <= hard_cap <= 3_000:
            raise ValueError("profile candidate hard cap must be in 1..3000")
        if self.uses_pyiceberg:
            candidates = self._evaluate_profile_candidates_pyiceberg(
                scopes=scopes, once=False, now=now
            )
            count = len(candidates)
            if count > hard_cap:
                raise ProfileCandidateCapacityExceeded(count=count, hard_cap=hard_cap)
            player_ids_tuple = tuple(sorted(candidates))
            return ProfileCandidateSnapshot(
                player_ids=player_ids_tuple,
                count=count,
                payload_sha256=profile_candidate_payload_sha256(player_ids_tuple),
            )
        query = self._profile_candidate_query(
            catalog=self.catalog,
            schema=self.schema,
            scopes=scopes,
            include_exact_count=True,
            limit=hard_cap + 1,
        )
        if query is None:
            player_ids: tuple[int, ...] = ()
            return ProfileCandidateSnapshot(
                player_ids=player_ids,
                count=0,
                payload_sha256=profile_candidate_payload_sha256(player_ids),
            )
        rows = self.trino.execute_query(query)
        if not rows:
            player_ids = ()
            return ProfileCandidateSnapshot(
                player_ids=player_ids,
                count=0,
                payload_sha256=profile_candidate_payload_sha256(player_ids),
            )
        exact_counts = {int(row[1]) for row in rows}
        if len(exact_counts) != 1:
            raise BatchConflict("profile candidate query returned inconsistent counts")
        count = exact_counts.pop()
        if count < 0 or count < len(rows):
            raise BatchConflict("profile candidate query returned an invalid count")
        if count > hard_cap:
            raise ProfileCandidateCapacityExceeded(count=count, hard_cap=hard_cap)
        if len(rows) != count:
            raise BatchConflict(
                "profile candidate query did not return its complete exact set"
            )
        player_ids = tuple(sorted(int(row[0]) for row in rows))
        return ProfileCandidateSnapshot(
            player_ids=player_ids,
            count=count,
            payload_sha256=profile_candidate_payload_sha256(player_ids),
        )

    def list_roster_player_ids(
        self,
        *,
        scopes: Sequence[WhoScoredScope],
    ) -> list[int]:
        """Freeze every roster player in the selected historical scopes.

        Unlike the daily candidate query this deliberately ignores profile
        manifest state, refresh cadence and retry_after. A historical plan
        must remain capable of repairing every current/failed/missing profile.
        """
        selected = tuple(
            dict.fromkeys((scope.competition_id, scope.season_id) for scope in scopes)
        )
        if not selected:
            return []
        if self.uses_pyiceberg:
            return sorted(self._roster_player_ids_pyiceberg(scopes))
        roster = f"{self.catalog}.{self.schema}.whoscored_player_roster"
        scope_filter = " OR ".join(
            f"(league = {_sql_string(league)} AND season = {_sql_string(season)})"
            for league, season in selected
        )
        rows = self.trino.execute_query(
            f"""
            SELECT DISTINCT CAST(player_id AS BIGINT)
            FROM {roster}
            WHERE player_id IS NOT NULL AND ({scope_filter})
            ORDER BY CAST(player_id AS BIGINT)
            """
        )
        return [int(row[0]) for row in rows]

    def record_profile_failure(self, **failure) -> Optional[str]:
        row, outcome = self.build_profile_failure_row(**failure)
        self.write_profile_failure_rows([row])
        return outcome

    def build_profile_failure_row(
        self,
        *,
        player_id: int,
        state: str,
        failure_code: str,
        error: str,
        retry_after: Optional[datetime],
        transport_mode: str = "none",
        proxy_mode: str = "none",
        http_status: Optional[int] = None,
        direct_bytes: int = 0,
        paid_bytes: int = 0,
        payload_sha256: Optional[str] = None,
        raw_uri: Optional[str] = None,
        attempt_no: int = 1,
        availability_version: str = MATCH_AVAILABILITY_VERSION,
    ) -> tuple[dict[str, Any], Optional[str]]:
        """Validate and build one failed attempt before the batch is published."""
        if state not in {
            "retryable",
            "terminal",
            "parse_failed",
            "not_available",
        }:
            raise ValueError(f"unsupported profile failure state: {state}")
        if state == "retryable" and retry_after is None:
            raise ValueError("retryable profile failure requires retry_after")
        if state != "retryable" and retry_after is not None:
            raise ValueError(f"{state} profile failure cannot have retry_after")
        if int(attempt_no) < 1:
            raise ValueError("profile failure attempt_no must be positive")
        if (
            state == "not_available"
            and raw_uri is None
            and http_status not in {404, 410}
        ):
            raise ValueError(
                "not_available profile failure requires raw proof or HTTP 404/410"
            )

        outcome_batch_id = None
        if state == "not_available":
            outcome_batch_id = deterministic_profile_not_available_batch_id(
                player_id,
                failure_code=failure_code,
                http_status=http_status,
                payload_sha256=payload_sha256,
                raw_uri=raw_uri,
                availability_version=availability_version,
            )

        now = _utc_now()
        row = {
            "player_id": int(player_id),
            "payload_sha256": payload_sha256,
            "raw_uri": raw_uri,
            "parser_version": PARSER_VERSION,
            "availability_version": availability_version,
            "state": state,
            "http_status": http_status,
            "failure_code": str(failure_code),
            "error": str(error)[:4000],
            "attempt_no": int(attempt_no),
            "retry_after": retry_after,
            "transport_mode": transport_mode,
            "proxy_mode": proxy_mode,
            "direct_bytes": int(direct_bytes),
            "paid_bytes": int(paid_bytes),
            "fetched_at": now,
            "completed_at": now if state != "retryable" else None,
            "_profile_batch_id": outcome_batch_id,
            "_entity_type": "profile_manifest",
        }
        return row, outcome_batch_id

    def write_profile_failure_rows(self, rows: Sequence[Mapping[str, Any]]) -> None:
        if not rows:
            return
        df = pd.DataFrame(rows).astype({"http_status": "Int64"})
        if self.uses_pyiceberg:
            self._write_pyiceberg_table(PROFILE_MANIFEST_TABLE, df, mode="append")
            return
        self.writer.write_dataframe(
            df,
            database=self.schema,
            table=PROFILE_MANIFEST_TABLE,
            partition_spec=[("player_id", "bucket(32)")],
            source="whoscored",
        )

    def record_event_type_dictionary(
        self,
        event_types: Mapping[str, int],
        *,
        game_id: int,
        parser_version: str = PARSER_VERSION,
    ) -> bool:
        """Append a dictionary version the first time its digest is seen.

        Concurrent processes may both append one new digest; the ``_current``
        view deduplicates on ``(dictionary_sha256, event_type_code)``.
        """
        digest = event_type_dictionary_sha256(event_types)
        table = f"{self.catalog}.{self.schema}.{EVENT_TYPE_DICTIONARY_TABLE}"
        if self._event_type_dictionaries is None:
            if self.uses_pyiceberg:
                existing_dicts = self._scan_projected(
                    EVENT_TYPE_DICTIONARY_TABLE, ("dictionary_sha256",)
                )
                self._event_type_dictionaries = {
                    str(r["dictionary_sha256"])
                    for r in existing_dicts
                    if r.get("dictionary_sha256") is not None
                }
            else:
                rows = self.trino.execute_query(
                    f"SELECT DISTINCT dictionary_sha256 FROM {table}"
                )
                self._event_type_dictionaries = {str(row[0]) for row in rows}
        if digest in self._event_type_dictionaries:
            return False
        dict_df = self._normalise_frame_types(
            pd.DataFrame(
                [
                    {
                        "dictionary_sha256": digest,
                        "event_type_code": int(code),
                        "event_type_name": str(name),
                        "first_seen_game_id": int(game_id),
                        "parser_version": parser_version,
                        "source_raw_json": canonical_json({str(name): int(code)}),
                        "source_schema_fingerprint": schema_fingerprint(
                            {str(name): int(code)}
                        ),
                        "_entity_type": "event_type_dictionary",
                    }
                    for name, code in sorted(
                        event_types.items(), key=lambda item: item[1]
                    )
                ]
            ),
            table=EVENT_TYPE_DICTIONARY_TABLE,
        )
        if self.uses_pyiceberg:
            self._write_pyiceberg_table(
                EVENT_TYPE_DICTIONARY_TABLE,
                dict_df,
                mode="upsert_scope",
                natural_key=("dictionary_sha256", "event_type_code"),
                scope_filter={"dictionary_sha256": digest},
                batch_id=f"dict-{digest[:16]}",
            )
        else:
            self.writer.write_dataframe(
                dict_df,
                database=self.schema,
                table=EVENT_TYPE_DICTIONARY_TABLE,
                source="whoscored",
            )
        self._event_type_dictionaries.add(digest)
        return True

    def _profile_batch_counts_pyiceberg(
        self, table: str, batch_ids: Sequence[str]
    ) -> dict[str, int]:
        return self._count_batch_ids_pyiceberg(
            table, "_profile_batch_id", batch_ids
        )

    def _profile_version_identities_pyiceberg(
        self, batch_ids: Sequence[str]
    ) -> list[tuple[str, int, str, str, int]]:
        wanted = list(dict.fromkeys(str(b) for b in batch_ids if b is not None))
        if not wanted:
            return []
        wanted_set = set(wanted)
        grouped: dict[tuple[str, int, str, str], int] = {}
        for item in self._scan_projected(
            PROFILE_VERSIONS_TABLE,
            ("_profile_batch_id", "player_id", "payload_sha256", "parser_version"),
            in_filters={"_profile_batch_id": wanted},
        ):
            bid = item.get("_profile_batch_id")
            if bid not in wanted_set:
                continue
            key = (
                str(bid),
                int(item["player_id"]),
                str(item["payload_sha256"]),
                str(item["parser_version"]),
            )
            grouped[key] = grouped.get(key, 0) + 1
        return [(*key, count) for key, count in grouped.items()]

    def _profile_characteristic_counts(
        self, quoted_batches: str, *, batch_ids: Optional[Sequence[str]] = None
    ) -> dict[str, int]:
        if self.uses_pyiceberg:
            return self._profile_batch_counts_pyiceberg(
                "whoscored_player_characteristics", batch_ids or ()
            )
        if not self.trino.table_exists(
            self.schema, "whoscored_player_characteristics"
        ):
            return {}
        rows = self.trino.execute_query(
            f"SELECT _profile_batch_id, COUNT(*) FROM "
            f"{self.catalog}.{self.schema}.whoscored_player_characteristics "
            f"WHERE _profile_batch_id IN ({quoted_batches}) "
            "GROUP BY _profile_batch_id"
        )
        return {str(row[0]): int(row[1]) for row in rows}

    @_lock_commit_sequence
    def commit_profiles(self, commits: Sequence[ProfileCommit]) -> tuple[str, ...]:
        """Batch profile versions and manifests without one-row Iceberg writes."""
        ordered = tuple(commits)
        if not ordered:
            return ()
        seen_players: set[int] = set()
        for commit in ordered:
            if int(commit.player_id) in seen_players:
                raise ValueError(f"duplicate profile player_id {commit.player_id}")
            seen_players.add(int(commit.player_id))
            if not commit.payload_sha256 or not commit.raw_uri:
                raise ValueError("profile raw identity is required")
            if int(commit.profile.get("player_id", commit.player_id)) != int(
                commit.player_id
            ):
                raise ValueError(f"profile identity mismatch for {commit.player_id}")
            if commit.participations_status not in {"available", "empty"}:
                raise ValueError(
                    f"profile {commit.player_id} participation dataset has invalid "
                    f"status {commit.participations_status!r}"
                )
            if bool(commit.participations) != (
                commit.participations_status == "available"
            ):
                raise ValueError(
                    f"profile {commit.player_id} participation status disagrees "
                    "with parsed rows"
                )

        batch_ids = [commit.batch_id for commit in ordered]
        expected_by_batch = {
            commit.batch_id: (
                int(commit.player_id),
                commit.payload_sha256,
                commit.parser_version,
            )
            for commit in ordered
        }
        if len(expected_by_batch) != len(ordered):
            raise BatchConflict("duplicate profile batch identity")
        quoted_batches = ",".join(_sql_string(value) for value in batch_ids)
        versions = f"{self.catalog}.{self.schema}.{PROFILE_VERSIONS_TABLE}"
        manifest = f"{self.catalog}.{self.schema}.{PROFILE_MANIFEST_TABLE}"
        if self.uses_pyiceberg:
            physical_rows: Sequence[Any] = self._profile_version_identities_pyiceberg(
                batch_ids
            )
        else:
            physical_rows = self.trino.execute_query(
                f"SELECT _profile_batch_id, player_id, payload_sha256, "
                f"parser_version, COUNT(*) FROM {versions} "
                f"WHERE _profile_batch_id IN ({quoted_batches}) "
                "GROUP BY _profile_batch_id, player_id, payload_sha256, parser_version"
            )
        physical: dict[str, int] = {}
        for row in physical_rows:
            batch_id = str(row[0])
            identity = (int(row[1]), str(row[2]), str(row[3]))
            if expected_by_batch.get(batch_id) != identity:
                raise BatchConflict(
                    f"profile batch {batch_id} has unexpected identity {identity}"
                )
            if batch_id in physical:
                raise BatchConflict(
                    f"profile batch {batch_id} has multiple physical identities"
                )
            count = int(row[4])
            physical[batch_id] = count
            if count > 1:
                raise BatchConflict(f"profile batch {batch_id} has {count} rows")

        if self.uses_pyiceberg:
            wanted_set = set(batch_ids)
            grouped_success: dict[tuple[str, int, str, str], int] = {}
            for item in self._scan_projected(
                PROFILE_MANIFEST_TABLE,
                (
                    "_profile_batch_id",
                    "player_id",
                    "payload_sha256",
                    "parser_version",
                    "participations_count",
                ),
                scope_filter={"state": "success"},
                in_filters={"_profile_batch_id": list(wanted_set)},
            ):
                bid = item.get("_profile_batch_id")
                if bid not in wanted_set:
                    continue
                skey = (
                    str(bid),
                    int(item["player_id"]),
                    str(item["payload_sha256"]),
                    str(item["parser_version"]),
                )
                pcount = int(item.get("participations_count") or 0)
                grouped_success[skey] = max(grouped_success.get(skey, 0), pcount)
            success_rows: Sequence[Any] = [
                (*skey, pcount) for skey, pcount in grouped_success.items()
            ]
        else:
            success_rows = self.trino.execute_query(
                f"SELECT _profile_batch_id, player_id, payload_sha256, "
                "parser_version, MAX(COALESCE(participations_count, 0)) "
                f"FROM {manifest} WHERE _profile_batch_id IN ({quoted_batches}) "
                "AND state = 'success' GROUP BY _profile_batch_id, player_id, "
                "payload_sha256, parser_version"
            )
        successes: dict[str, int] = {}
        for row in success_rows:
            batch_id = str(row[0])
            identity = (int(row[1]), str(row[2]), str(row[3]))
            if expected_by_batch.get(batch_id) != identity:
                raise BatchConflict(
                    f"profile success {batch_id} has unexpected identity {identity}"
                )
            if batch_id in successes:
                raise BatchConflict(
                    f"profile batch {batch_id} has multiple success identities"
                )
            successes[batch_id] = int(row[4])
        participation_counts: dict[str, int] = {}
        if self.uses_pyiceberg:
            participation_counts = self._profile_batch_counts_pyiceberg(
                "whoscored_player_stage_participations", batch_ids
            )
        elif self.trino.table_exists(
            self.schema, "whoscored_player_stage_participations"
        ):
            participation_rows_existing = self.trino.execute_query(
                f"SELECT _profile_batch_id, COUNT(*) FROM "
                f"{self.catalog}.{self.schema}.whoscored_player_stage_participations "
                f"WHERE _profile_batch_id IN ({quoted_batches}) "
                "GROUP BY _profile_batch_id"
            )
            participation_counts = {
                str(row[0]): int(row[1]) for row in participation_rows_existing
            }
        # A batch identity pins the payload and parser, so a commit without
        # characteristics has nothing to write or verify.
        characteristic_counts = (
            self._profile_characteristic_counts(quoted_batches, batch_ids=batch_ids)
            if any(commit.characteristics for commit in ordered)
            else {}
        )
        for commit in ordered:
            identity = (
                int(commit.player_id),
                commit.payload_sha256,
                commit.parser_version,
            )
            if characteristic_counts.get(commit.batch_id, 0) not in {
                0,
                len(commit.characteristics),
            }:
                raise BatchConflict(
                    f"profile {identity} has partial characteristics batch "
                    f"{characteristic_counts[commit.batch_id]}/"
                    f"{len(commit.characteristics)}"
                )
            physical_count = physical.get(commit.batch_id, 0)
            participation_count = participation_counts.get(commit.batch_id, 0)
            expected_participations = len(commit.participations)
            if commit.batch_id in successes and physical_count != 1:
                raise BatchConflict(
                    f"profile {commit.player_id}/{commit.payload_sha256} is "
                    f"committed but has {physical_count} physical versions"
                )
            if (
                commit.batch_id in successes
                and participation_count != expected_participations
            ):
                raise BatchConflict(
                    f"profile {identity} is committed but has "
                    f"{participation_count}/{expected_participations} participations"
                )
            if commit.batch_id not in successes and participation_count not in {
                0,
                expected_participations,
            }:
                raise BatchConflict(
                    f"profile {identity} has partial participation batch "
                    f"{participation_count}/{expected_participations}"
                )

        version_rows: list[dict[str, Any]] = []
        participation_rows: list[dict[str, Any]] = []
        characteristic_rows: list[dict[str, Any]] = []
        now = _utc_now()
        for commit in ordered:
            if not characteristic_counts.get(commit.batch_id, 0):
                for characteristic in commit.characteristics:
                    row = dict(characteristic)
                    row.update(
                        {
                            "player_id": int(commit.player_id),
                            "_profile_batch_id": commit.batch_id,
                            "_payload_sha256": commit.payload_sha256,
                            "_parser_version": commit.parser_version,
                            "_entity_type": "player_characteristic",
                        }
                    )
                    characteristic_rows.append(row)
            if physical.get(commit.batch_id, 0) == 0:
                row = dict(commit.profile)
                row.update(
                    {
                        "player_id": int(commit.player_id),
                        "payload_sha256": commit.payload_sha256,
                        "raw_uri": commit.raw_uri,
                        "parser_version": commit.parser_version,
                        "fetched_at": commit.fetched_at or now,
                        "_profile_batch_id": commit.batch_id,
                        "_entity_type": "player_profile",
                    }
                )
                version_rows.append(row)
            if participation_counts.get(commit.batch_id, 0):
                continue
            for participation in commit.participations:
                row = dict(participation)
                row.update(
                    {
                        "player_id": int(commit.player_id),
                        "payload_json": self._canonical_json(participation),
                        "_profile_batch_id": commit.batch_id,
                        "_payload_sha256": commit.payload_sha256,
                        "_parser_version": commit.parser_version,
                        "_entity_type": "player_stage_participation",
                    }
                )
                participation_rows.append(row)

        if version_rows:
            norm_versions = self._normalise_frame_types(
                pd.DataFrame(version_rows), table=PROFILE_VERSIONS_TABLE
            )
            if self.uses_pyiceberg:
                self._write_pyiceberg_table(
                    PROFILE_VERSIONS_TABLE, norm_versions, mode="append"
                )
            else:
                self.writer.write_dataframe(
                    norm_versions,
                    database=self.schema,
                    table=PROFILE_VERSIONS_TABLE,
                    partition_spec=[("player_id", "bucket(32)")],
                    source="whoscored",
                )
        if participation_rows:
            norm_parts = self._normalise_frame_types(
                pd.DataFrame(participation_rows),
                table="whoscored_player_stage_participations",
            )
            if self.uses_pyiceberg:
                self._write_pyiceberg_table(
                    "whoscored_player_stage_participations", norm_parts, mode="append"
                )
            else:
                self.writer.write_dataframe(
                    norm_parts,
                    database=self.schema,
                    table="whoscored_player_stage_participations",
                    partition_spec=[("player_id", "bucket(32)")],
                    source="whoscored",
                )
        if characteristic_rows:
            norm_chars = self._normalise_frame_types(
                pd.DataFrame(characteristic_rows),
                table="whoscored_player_characteristics",
            )
            if self.uses_pyiceberg:
                self._write_pyiceberg_table(
                    "whoscored_player_characteristics", norm_chars, mode="append"
                )
            else:
                self.writer.write_dataframe(
                    norm_chars,
                    database=self.schema,
                    table="whoscored_player_characteristics",
                    partition_spec=[("player_id", "bucket(32)")],
                    source="whoscored",
                )
            verified_characteristics = self._profile_characteristic_counts(
                quoted_batches, batch_ids=batch_ids
            )
            for commit in ordered:
                actual = verified_characteristics.get(commit.batch_id, 0)
                if actual != len(commit.characteristics):
                    raise BatchConflict(
                        f"profile {commit.player_id} characteristics count is "
                        f"{actual}, expected {len(commit.characteristics)}"
                    )

        if self.uses_pyiceberg:
            verified_rows = self._profile_version_identities_pyiceberg(batch_ids)
        else:
            verified_rows = self.trino.execute_query(
                f"SELECT _profile_batch_id, player_id, payload_sha256, "
                f"parser_version, COUNT(*) FROM {versions} "
                f"WHERE _profile_batch_id IN ({quoted_batches}) "
                "GROUP BY _profile_batch_id, player_id, payload_sha256, parser_version"
            )
        verified: dict[str, int] = {}
        for row in verified_rows:
            batch_id = str(row[0])
            identity = (int(row[1]), str(row[2]), str(row[3]))
            if expected_by_batch.get(batch_id) != identity:
                raise BatchConflict(
                    f"profile batch {batch_id} has unexpected verified identity "
                    f"{identity}"
                )
            if batch_id in verified:
                raise BatchConflict(
                    f"profile batch {batch_id} has multiple verified identities"
                )
            verified[batch_id] = int(row[4])
        for commit in ordered:
            identity = (
                int(commit.player_id),
                commit.payload_sha256,
                commit.parser_version,
            )
            if verified.get(commit.batch_id) != 1:
                raise BatchConflict(
                    f"profile {identity} physical count is "
                    f"{verified.get(commit.batch_id, 0)}"
                )
        if self.uses_pyiceberg:
            verified_participations = self._profile_batch_counts_pyiceberg(
                "whoscored_player_stage_participations", batch_ids
            )
            for commit in ordered:
                expected = len(commit.participations)
                actual = verified_participations.get(commit.batch_id, 0)
                if actual != expected:
                    raise BatchConflict(
                        f"profile {commit.player_id} participation count is "
                        f"{actual}, expected {expected}"
                    )
        elif self.trino.table_exists(
            self.schema, "whoscored_player_stage_participations"
        ):
            rows = self.trino.execute_query(
                f"SELECT _profile_batch_id, COUNT(*) FROM "
                f"{self.catalog}.{self.schema}.whoscored_player_stage_participations "
                f"WHERE _profile_batch_id IN ({quoted_batches}) "
                "GROUP BY _profile_batch_id"
            )
            verified_participations = {str(row[0]): int(row[1]) for row in rows}
            for commit in ordered:
                expected = len(commit.participations)
                actual = verified_participations.get(commit.batch_id, 0)
                if actual != expected:
                    raise BatchConflict(
                        f"profile {commit.player_id} participation count is "
                        f"{actual}, expected {expected}"
                    )

        # A profile version is content-addressed, but its refresh cadence is an
        # observation-level concern.  Re-fetching an unchanged payload after
        # PROFILE_REFRESH_DAYS must advance the success manifest without
        # duplicating the physical version.  It must also supersede a newer
        # retryable/parse_failed attempt which recovered to the same payload.
        # Conversely, a retry after that heartbeat must remain idempotent.
        if self.uses_pyiceberg:
            _, latest_fetched_map = self._profile_manifest_indexes_pyiceberg()
            latest_by_player: dict[int, Sequence[Any]] = {}
            for commit in ordered:
                pid = int(commit.player_id)
                item = latest_fetched_map.get(pid)
                if item is not None:
                    latest_by_player[pid] = (
                        pid,
                        item.get("payload_sha256"),
                        item.get("parser_version"),
                        item.get("state"),
                        item.get("_profile_batch_id"),
                        item.get("fetched_at"),
                    )
        else:
            player_ids_sql = ",".join(str(int(commit.player_id)) for commit in ordered)
            latest_rows = self.trino.execute_query(
                "SELECT player_id, payload_sha256, parser_version, state, "
                "_profile_batch_id, fetched_at FROM ("
                "SELECT m.*, ROW_NUMBER() OVER (PARTITION BY player_id "
                "ORDER BY fetched_at DESC, _ingested_at DESC, _batch_id DESC) AS rn "
                f"FROM {manifest} m WHERE player_id IN ({player_ids_sql})"
                ") WHERE rn = 1"
            )
            latest_by_player = {int(row[0]): row for row in latest_rows}
        refresh_cutoff = now - timedelta(days=PROFILE_REFRESH_DAYS)

        manifest_rows: list[dict[str, Any]] = []
        for commit in ordered:
            identity = (
                int(commit.player_id),
                commit.payload_sha256,
                commit.parser_version,
            )
            expected_participations = len(commit.participations)
            if commit.batch_id in successes:
                if successes[commit.batch_id] != expected_participations:
                    raise BatchConflict(
                        f"profile {identity} participation count: "
                        f"manifest={successes[commit.batch_id]}, "
                        f"parser={expected_participations}"
                    )
            latest = latest_by_player.get(int(commit.player_id))
            if latest is not None:
                latest_fetched_at = latest[5]
                if isinstance(latest_fetched_at, datetime):
                    if latest_fetched_at.tzinfo is not None:
                        latest_fetched_at = latest_fetched_at.astimezone(
                            timezone.utc
                        ).replace(tzinfo=None)
                else:
                    latest_fetched_at = None
                already_fresh = (
                    str(latest[3]) == "success"
                    and str(latest[1] or "") == commit.payload_sha256
                    and str(latest[2] or "") == commit.parser_version
                    and str(latest[4] or "") == commit.batch_id
                    and latest_fetched_at is not None
                    and latest_fetched_at > refresh_cutoff
                )
                if already_fresh:
                    continue
            manifest_rows.append(
                {
                    "player_id": int(commit.player_id),
                    "payload_sha256": commit.payload_sha256,
                    "raw_uri": commit.raw_uri,
                    "parser_version": commit.parser_version,
                    "availability_version": commit.availability_version,
                    "state": "success",
                    "http_status": 200,
                    "failure_code": None,
                    "error": None,
                    "attempt_no": 1,
                    "retry_after": None,
                    "transport_mode": commit.transport_mode,
                    "proxy_mode": commit.proxy_mode,
                    "direct_bytes": int(commit.direct_bytes),
                    "paid_bytes": int(commit.paid_bytes),
                    "fetched_at": commit.fetched_at or now,
                    "completed_at": now,
                    "participations_count": expected_participations,
                    "_profile_batch_id": commit.batch_id,
                    "_entity_type": "profile_manifest",
                }
            )
        if manifest_rows:
            if self.uses_pyiceberg:
                self._write_pyiceberg_table(
                    PROFILE_MANIFEST_TABLE, manifest_rows, mode="append"
                )
            else:
                self.writer.write_dataframe(
                    pd.DataFrame(manifest_rows),
                    database=self.schema,
                    table=PROFILE_MANIFEST_TABLE,
                    partition_spec=[("player_id", "bucket(32)")],
                    source="whoscored",
                )
        return tuple(commit.batch_id for commit in ordered)

    def _create_current_views(self) -> None:
        if self.uses_pyiceberg:
            return
        latest = f"{self.catalog}.{self.schema}.whoscored_match_ingest_latest"
        latest_success = (
            f"{self.catalog}.{self.schema}.whoscored_match_ingest_latest_success"
        )
        self.trino._execute(
            f"""
            CREATE OR REPLACE VIEW {latest} AS
            SELECT * FROM (
                SELECT m.*,
                       ROW_NUMBER() OVER (
                           PARTITION BY league, season, game_id
                           ORDER BY COALESCE(completed_at, fetched_at, _ingested_at) DESC,
                                    batch_id DESC, _batch_id DESC
                       ) AS _manifest_rank
                FROM {self._manifest} m
            ) WHERE _manifest_rank = 1
            """
        )
        self.trino._execute(
            f"""
            CREATE OR REPLACE VIEW {latest_success} AS
            SELECT * FROM (
                SELECT m.*,
                       ROW_NUMBER() OVER (
                           PARTITION BY league, season, game_id
                           ORDER BY COALESCE(completed_at, fetched_at, _ingested_at) DESC,
                                    batch_id DESC, _batch_id DESC
                       ) AS _manifest_rank
                FROM {self._manifest} m
                WHERE state = 'success'
                  AND batch_id LIKE 'ws2-%'
                  AND raw_uri IS NOT NULL
            ) WHERE _manifest_rank = 1
            """
        )
        for table in MATCH_DATASET_TABLES.values():
            physical = f"{self.catalog}.{self.schema}.{table}"
            current = f"{self.catalog}.{self.schema}.{table}_current"
            if not self.trino.table_exists(self.schema, table):
                continue
            self.trino._execute(
                f"""
                CREATE OR REPLACE VIEW {current} AS
                SELECT d.*
                FROM {physical} d
                JOIN {latest_success} m
                  ON m.league = d.league
                 AND m.season = d.season
                 AND m.game_id = CAST(d.game_id AS BIGINT)
                 AND m.state = 'success'
                 AND m.batch_id = d._game_batch_id
                UNION ALL
                SELECT d.*
                FROM {physical} d
                WHERE d._game_batch_id IS NULL
                  AND NOT EXISTS (
                      SELECT 1 FROM {latest_success} m
                      WHERE m.league = d.league
                        AND m.season = d.season
                        AND m.game_id = CAST(d.game_id AS BIGINT)
                  )
                """
            )

        preview_latest = f"{self.catalog}.{self.schema}.whoscored_preview_ingest_latest"
        preview_latest_success = (
            f"{self.catalog}.{self.schema}.whoscored_preview_ingest_latest_success"
        )
        self.trino._execute(
            f"""
            CREATE OR REPLACE VIEW {preview_latest} AS
            SELECT * FROM (
                SELECT m.*,
                       ROW_NUMBER() OVER (
                           PARTITION BY league, season, game_id
                           ORDER BY COALESCE(completed_at, fetched_at, _ingested_at) DESC,
                                    COALESCE(batch_id, '') DESC, _batch_id DESC
                       ) AS _manifest_rank
                FROM {self._preview_manifest} m
            ) WHERE _manifest_rank = 1
            """
        )
        self.trino._execute(
            f"""
            CREATE OR REPLACE VIEW {preview_latest_success} AS
            SELECT * FROM (
                SELECT m.*,
                       ROW_NUMBER() OVER (
                           PARTITION BY league, season, game_id
                           ORDER BY COALESCE(completed_at, fetched_at, _ingested_at) DESC,
                                    batch_id DESC, _batch_id DESC
                       ) AS _manifest_rank
                FROM {self._preview_manifest} m
                WHERE state = 'success'
                  AND batch_id LIKE 'wsp2-%'
                  AND raw_uri IS NOT NULL
            ) WHERE _manifest_rank = 1
            """
        )
        for table in PREVIEW_DATASET_TABLES.values():
            if not self.trino.table_exists(self.schema, table):
                continue
            physical = f"{self.catalog}.{self.schema}.{table}"
            current = f"{self.catalog}.{self.schema}.{table}_current"
            self.trino._execute(
                f"""
                CREATE OR REPLACE VIEW {current} AS
                SELECT d.*
                FROM {physical} d
                JOIN {preview_latest_success} m
                  ON m.league = d.league
                 AND m.season = d.season
                 AND m.game_id = CAST(d.game_id AS BIGINT)
                 AND m.batch_id = d._preview_batch_id
                UNION ALL
                SELECT d.*
                FROM {physical} d
                WHERE d._preview_batch_id IS NULL
                  AND NOT EXISTS (
                      SELECT 1 FROM {preview_latest_success} m
                      WHERE m.league = d.league
                        AND m.season = d.season
                        AND m.game_id = CAST(d.game_id AS BIGINT)
                  )
                """
            )

    def list_match_candidates(
        self,
        league: str,
        season: str,
        *,
        match_ids: Optional[Iterable[int]] = None,
        limit: Optional[int] = None,
        include_success: bool = False,
        include_failed: bool = False,
        include_all_completed: bool = False,
        include_exact_count: bool = False,
        lane: Optional[str] = None,
        now: Optional[datetime] = None,
    ) -> list[MatchCandidate]:
        """Return completed games without a successful manifest commit.

        Without explicit ``match_ids`` (the daily run, #1474) a candidate is a
        played game (``status=6``) with a confirmed lineup, no success of the
        current parser, no final "not available" verdict, in a stage that is
        not unavailable.  Stage availability per (league, season, stage_id)
        from the latest manifest: available (>= 1 success), unavailable
        (>= 2 "not available" with a confirmed lineup and 0 success; one is
        enough when the stage has a single played game with a lineup), unknown.
        A "not available" with a lineup in an available stage is re-probed
        once after ``NOT_AVAILABLE_REPROBE_HOURS``; an unknown or unavailable
        stage offers one probe (its latest played game with a lineup) at most
        every ``STAGE_REPROBE_DAYS`` after its last "not available" verdict
        (a transient failure does not start that clock).  There is no kickoff window; the newest
        games come first.

        ``lane`` optionally partitions this same policy at seven days:
        history is strictly older; current includes the boundary. Other callers
        keep the unbounded default. Explicit replay cannot select a lane.
        History probes another game right after an unknown stage's first
        negative: games older than seven days do not change, so the stage
        cooldown would only delay the evidence. It never repeats that negative.

        ``include_exact_count`` adds the exact pre-``LIMIT`` backlog size to
        every returned candidate (``exact_candidate_count``), so a bounded
        daily run can report how many due matches it left un-fetched.

        ``match_is_opta`` is metadata, not an availability gate.  WhoScored
        exposes valid matchCentre payloads for some rows where that schedule
        flag is false, so filtering on it silently loses finished matches.
        """
        if lane not in {None, "current", "history"}:
            raise ValueError("unknown match lane")
        if lane is not None and (match_ids is not None or include_success or include_all_completed):
            raise ValueError("lane requires journal candidate policy")
        explicit_ids = match_ids is not None
        ids = [int(value) for value in (match_ids or [])]
        if explicit_ids and not ids:
            return []
        if include_success and not ids and not include_all_completed:
            raise ValueError("include_success requires explicit match_ids")
        daily = not explicit_ids and not include_success and not include_all_completed
        if limit is not None and int(limit) < 0:
            raise ValueError("match candidate limit must be non-negative")

        if self.uses_pyiceberg:
            return self._list_match_candidates_pyiceberg(
                league,
                season,
                ids=ids,
                explicit_ids=explicit_ids,
                limit=limit,
                include_success=include_success,
                include_failed=include_failed,
                include_all_completed=include_all_completed,
                include_exact_count=include_exact_count,
                lane=lane,
                daily=daily,
                now=now,
            )

        lane_filter = ""
        if lane is not None:
            operator = "<" if lane == "history" else ">="
            lane_filter = (f" AND s.date {operator} CAST("
                           "CURRENT_TIMESTAMP - INTERVAL '7' DAY AS TIMESTAMP)")
        latest = f"{self.catalog}.{self.schema}.whoscored_match_ingest_latest"
        id_filter = ""
        if ids:
            id_filter = (
                " AND CAST(s.game_id AS BIGINT) IN ("
                + ",".join(str(value) for value in ids)
                + ")"
            )
        limit_sql = f" LIMIT {int(limit)}" if limit is not None else ""
        # ``COUNT(*) OVER ()`` evaluates before ``LIMIT``, so every returned row
        # carries the exact pre-truncation backlog size (identical on each row).
        count_projection = (
            ", COUNT(*) OVER () AS exact_candidate_count" if include_exact_count else ""
        )
        failed_filter = (
            " OR m.state IN ('terminal', 'parse_failed')" if include_failed else ""
        )
        retry_cap = (
            f" AND COALESCE(m.attempt_no, 0) < {int(DAILY_RETRYABLE_MAX_ATTEMPTS)}"
            if daily
            else ""
        )
        # Daily: every "not available" game stays eligible here; the stage
        # filter below decides.  In an available stage it is re-probed once
        # after NOT_AVAILABLE_REPROBE_HOURS; in an unknown/unavailable stage
        # the latest game is the monthly stage probe whatever its NA count.
        reprobe_filter = (
            """
                    OR m.state = 'not_available'"""
            if daily
            else ""
        )
        # History freezes its plan from ``include_all_completed``; a match that
        # exhausted the retry ceiling leaves that plan too (#1476), and so does
        # a terminal source truncation (#1484).  Explicit ids stay a
        # deliberate replay without the ceiling.
        history_retry_cap = (
            f"""NOT (
                    COALESCE(m.state, '') = 'retryable'
                    AND COALESCE(m.attempt_no, 0)
                        >= {int(DAILY_RETRYABLE_MAX_ATTEMPTS)}
                )
                AND NOT (
                    COALESCE(m.state, '') = 'terminal'
                    AND COALESCE(m.failure_code, '') = 'truncated'
                )"""
            if include_all_completed and not explicit_ids
            else "TRUE"
        )
        manifest_filter = (
            history_retry_cap
            if include_all_completed
            else "TRUE"
            if include_success
            else f"""
                (
                    m.game_id IS NULL
                    OR (
                    m.state = 'success'
                    AND (
                        m.batch_id IS NULL
                        OR m.batch_id NOT LIKE 'ws2-%'
                        OR m.raw_uri IS NULL
                        OR m.payload_sha256 IS NULL
                        OR m.parser_version IS DISTINCT FROM
                            {_sql_string(PARSER_VERSION)}
                    )
                    )
                    OR (
                        m.state = 'retryable'
                        AND COALESCE(m.retry_after, TIMESTAMP '1970-01-01 00:00:00')
                            <= CAST(CURRENT_TIMESTAMP AS TIMESTAMP){retry_cap}
                    )
                    OR (
                        m.state = 'parse_failed'
                        AND (
                            m.parser_version IS DISTINCT FROM
                                {_sql_string(PARSER_VERSION)}
                            OR m.availability_version IS DISTINCT FROM
                                {_sql_string(MATCH_AVAILABILITY_VERSION)}
                            OR m.payload_sha256 IN ({_recoverable_parse_failed_sha_list()})
                            OR COALESCE(m.error, '') LIKE
                                {_sql_string(_RECOVERABLE_FRACTIONAL_EVENT_ID_SQL_LIKE)}
                        )
                    ){reprobe_filter}
                    {failed_filter}
                )
            """
        )
        played_filter = (
            "s.status = 6 AND s.is_lineup_confirmed = TRUE"
            if daily
            else """(
                    s.status = 6
                    OR (
                        s.status = 1
                        AND s.home_score IS NOT NULL
                        AND s.away_score IS NOT NULL
                        AND s.date <= CAST(
                            CURRENT_TIMESTAMP - INTERVAL '3' HOUR AS TIMESTAMP
                        )
                    )
              )"""
        )
        daily_ctes = (
            f""",
            not_available_attempts AS (
                SELECT game_id, COUNT(*) AS not_available_count
                FROM {self._manifest}
                WHERE league = {_sql_string(league)}
                  AND season = {_sql_string(season)}
                  AND state = 'not_available'
                GROUP BY game_id
            ),
            stage_availability AS (
                SELECT s.stage_id,
                       CASE
                           WHEN COUNT_IF(m.state = 'success') > 0
                           THEN 'available'
                           WHEN COUNT_IF(
                               m.state = 'not_available'
                               AND s.is_lineup_confirmed = TRUE
                           ) >= CASE WHEN COUNT_IF(
                               s.status = 6 AND s.is_lineup_confirmed = TRUE
                           ) <= 1 THEN 1 ELSE 2 END
                           THEN 'unavailable'
                           ELSE 'unknown'
                       END AS availability,
                       MAX(
                           CASE
                               WHEN m.state = 'not_available'
                               THEN COALESCE(m.fetched_at, m.completed_at)
                           END
                       ) AS last_attempt_at
                FROM schedule s
                LEFT JOIN {latest} m
                  ON m.league = s.league
                 AND m.season = s.season
                 AND m.game_id = CAST(s.game_id AS BIGINT)
                WHERE s.rn = 1
                GROUP BY s.stage_id
            )"""
            if daily
            else ""
        )
        daily_joins = (
            """
            LEFT JOIN not_available_attempts na
              ON na.game_id = CAST(s.game_id AS BIGINT)
            LEFT JOIN stage_availability st
              ON st.stage_id IS NOT DISTINCT FROM s.stage_id"""
            if daily
            else ""
        )
        # History needs two distinct negative games to resolve an unknown
        # stage. It probes the second at once, but never repeats the first.
        probe_order = (
            "CASE WHEN st.availability = 'unknown' AND m.state = 'not_available' "
            "THEN 1 ELSE 0 END, " if lane == "history" else ""
        )
        daily_projection = (
            f""",
                   COALESCE(st.availability, 'unknown') AS stage_availability,
                   (
                       m.state IS DISTINCT FROM 'not_available'
                       OR (
                           COALESCE(na.not_available_count, 0) <= 1
                           AND COALESCE(
                               m.fetched_at, TIMESTAMP '1970-01-01 00:00:00'
                           ) <= CAST(
                               CURRENT_TIMESTAMP
                               - INTERVAL '{int(NOT_AVAILABLE_REPROBE_HOURS)}' HOUR
                               AS TIMESTAMP
                           )
                       )
                   ) AS game_reprobe_due,
                   st.last_attempt_at AS stage_last_attempt_at,
                   m.state IS DISTINCT FROM 'not_available' AS game_unprobed,
                   ROW_NUMBER() OVER (
                       PARTITION BY s.stage_id
                       ORDER BY {probe_order}s.date DESC, s.game_id DESC
                   ) AS stage_probe_rank"""
            if daily
            else ""
        )
        history_unknown = (
            """
                        OR (stage_availability = 'unknown' AND game_unprobed)"""
            if lane == "history" else ""
        )
        stage_filter = (
            f"""
            WHERE (stage_availability = 'available' AND game_reprobe_due)
               OR (
                    stage_availability <> 'available'
                    AND stage_probe_rank = 1
                    AND (
                        stage_last_attempt_at IS NULL
                        OR stage_last_attempt_at <= CAST(
                            CURRENT_TIMESTAMP
                            - INTERVAL '{int(STAGE_REPROBE_DAYS)}' DAY
                            AS TIMESTAMP
                        ){history_unknown}
                    )
               )"""
            if daily
            else ""
        )
        order_sql = (
            "ORDER BY date DESC, game_id DESC" if daily else "ORDER BY date, game_id"
        )
        # Journal candidates whose page was already parsed by another parser
        # version replay the raw cache regardless of its age (#1483).
        parser_replay = (
            f"""COALESCE(
                           m.state IN ('success', 'parse_failed')
                           AND m.parser_version IS DISTINCT FROM
                               {_sql_string(PARSER_VERSION)},
                           FALSE
                       )"""
            if daily
            else "FALSE"
        )
        sql = f"""
            WITH schedule AS (
                SELECT *, ROW_NUMBER() OVER (
                    PARTITION BY league, season, game_id
                    ORDER BY _ingested_at DESC
                ) AS rn
                FROM {self.catalog}.{self.schema}.whoscored_schedule_current
                WHERE league = {_sql_string(league)}
                  AND season = {_sql_string(season)}
            ){daily_ctes},
            eligible AS (
                SELECT CAST(s.game_id AS BIGINT) AS game_id, s.league, s.season,
                       s.game, s.date, CAST(s.status AS INTEGER) AS status,
                       s.match_is_opta,
                       CASE
                           WHEN m.state = 'retryable'
                           THEN COALESCE(m.attempt_no, 0) + 1
                           ELSE 1
                       END AS attempt_no,
                       CASE
                           WHEN m.state IN ('retryable', 'terminal')
                           THEN m.failure_code
                       END AS previous_failure_code,
                       {parser_replay} AS parser_replay{daily_projection}
                FROM schedule s
                LEFT JOIN {latest} m
                  ON m.league = s.league
                 AND m.season = s.season
                 AND m.game_id = CAST(s.game_id AS BIGINT){daily_joins}
                WHERE s.rn = 1
                  AND s.game_id IS NOT NULL
                  AND {played_filter}
                  AND ({manifest_filter})
                  {id_filter}{lane_filter}
            )
            SELECT game_id, league, season, game, date, status, match_is_opta,
                   attempt_no, previous_failure_code, parser_replay{count_projection}
            FROM eligible{stage_filter}
            {order_sql}
            {limit_sql}
        """
        rows = self.trino.execute_query(sql)
        return [
            MatchCandidate(
                game_id=int(row[0]),
                league=str(row[1]),
                season=str(row[2]),
                game=str(row[3]),
                kickoff=row[4],
                status=int(row[5]),
                match_is_opta=_coerce_bool(row[6]),
                attempt_no=int(row[7]),
                previous_failure_code=(
                    str(row[8]) if row[8] is not None else None
                ),
                parser_replay=_coerce_bool(row[9]),
                exact_candidate_count=(int(row[10]) if include_exact_count else None),
            )
            for row in rows
        ]

    def _list_match_candidates_pyiceberg(
        self,
        league: str,
        season: str,
        *,
        ids: Sequence[int],
        explicit_ids: bool,
        limit: Optional[int],
        include_success: bool,
        include_failed: bool,
        include_all_completed: bool,
        include_exact_count: bool,
        lane: Optional[str],
        daily: bool,
        now: Optional[datetime],
    ) -> list[MatchCandidate]:
        moment = _naive_utc(now) or _utc_now()
        epoch = datetime(1970, 1, 1)
        id_set = set(ids)
        sched_rows = self._current_schedule_rows_pyiceberg(
            league,
            season,
            (
                "game_id",
                "league",
                "season",
                "game",
                "date",
                "status",
                "match_is_opta",
                "is_lineup_confirmed",
                "home_score",
                "away_score",
                "stage_id",
            ),
        )
        if not sched_rows:
            return []
        latest_by_game, na_counts = self._latest_match_manifests_pyiceberg(
            league, season
        )

        stage_info: dict[Any, tuple[str, Optional[datetime]]] = {}
        if daily:
            by_stage: dict[Any, list[dict[str, Any]]] = {}
            for s in sched_rows:
                sid = int(s["stage_id"]) if s.get("stage_id") is not None else None
                by_stage.setdefault(sid, []).append(s)
            for sid, grp in by_stage.items():
                success_cnt = 0
                confirmed_na_cnt = 0
                played_confirmed_cnt = 0
                last_na_at: Optional[datetime] = None
                for s in grp:
                    st_val = int(s["status"]) if s.get("status") is not None else None
                    conf = s.get("is_lineup_confirmed") is True
                    if st_val == 6 and conf:
                        played_confirmed_cnt += 1
                    raw_gid = s.get("game_id")
                    m = (
                        latest_by_game.get(int(raw_gid))
                        if raw_gid is not None
                        else None
                    )
                    if m is None:
                        continue
                    m_st = m.get("state")
                    if m_st == "success":
                        success_cnt += 1
                    elif m_st == "not_available":
                        if conf:
                            confirmed_na_cnt += 1
                        na_ts = _naive_utc(
                            m.get("fetched_at") or m.get("completed_at")
                        )
                        if na_ts is not None and (
                            last_na_at is None or na_ts > last_na_at
                        ):
                            last_na_at = na_ts
                threshold = 1 if played_confirmed_cnt <= 1 else 2
                if success_cnt > 0:
                    avail = "available"
                elif confirmed_na_cnt >= threshold:
                    avail = "unavailable"
                else:
                    avail = "unknown"
                stage_info[sid] = (avail, last_na_at)

        lane_cutoff = moment - timedelta(days=7)
        grace_cutoff = moment - timedelta(hours=3)
        eligible: list[dict[str, Any]] = []
        for s in sched_rows:
            if s.get("game_id") is None:
                continue
            gid = int(s["game_id"])
            if id_set and gid not in id_set:
                continue
            kickoff = _naive_utc(s.get("date"))
            if lane is not None:
                if kickoff is None:
                    continue
                if lane == "history" and not (kickoff < lane_cutoff):
                    continue
                if lane == "current" and not (kickoff >= lane_cutoff):
                    continue
            st_val = int(s["status"]) if s.get("status") is not None else None
            if daily:
                if not (st_val == 6 and s.get("is_lineup_confirmed") is True):
                    continue
            else:
                if not (
                    st_val == 6
                    or (
                        st_val == 1
                        and s.get("home_score") is not None
                        and s.get("away_score") is not None
                        and kickoff is not None
                        and kickoff <= grace_cutoff
                    )
                ):
                    continue

            m = latest_by_game.get(gid)
            m_state = str(m.get("state") or "") if m is not None else ""
            m_attempt = (
                int(m["attempt_no"])
                if (m is not None and m.get("attempt_no") is not None)
                else 0
            )

            if include_all_completed:
                if not explicit_ids:
                    if m_state == "retryable" and m_attempt >= int(
                        DAILY_RETRYABLE_MAX_ATTEMPTS
                    ):
                        continue
                    if (
                        m_state == "terminal"
                        and str(m.get("failure_code") or "") == "truncated"
                    ):
                        continue
            elif not include_success:
                ok = False
                if m is None:
                    ok = True
                elif m_state == "success":
                    b = m.get("batch_id")
                    if (
                        b is None
                        or not str(b).startswith("ws2-")
                        or m.get("raw_uri") is None
                        or m.get("payload_sha256") is None
                        or m.get("parser_version") != PARSER_VERSION
                    ):
                        ok = True
                elif m_state == "retryable":
                    retry_after = _naive_utc(m.get("retry_after")) or epoch
                    if retry_after <= moment and (
                        not daily or m_attempt < int(DAILY_RETRYABLE_MAX_ATTEMPTS)
                    ):
                        ok = True
                elif m_state == "parse_failed":
                    if (
                        m.get("parser_version") != PARSER_VERSION
                        or m.get("availability_version") != MATCH_AVAILABILITY_VERSION
                        or str(m.get("payload_sha256") or "")
                        in _RECOVERABLE_PARSE_FAILED_SHA256S
                        or _is_recoverable_parse_failed_error(m.get("error"))
                    ):
                        ok = True
                if not ok and daily and m_state == "not_available":
                    ok = True
                if not ok and include_failed and m_state in {
                    "terminal",
                    "parse_failed",
                }:
                    ok = True
                if not ok:
                    continue

            sid = int(s["stage_id"]) if s.get("stage_id") is not None else None
            attempt_no = (m_attempt + 1) if m_state == "retryable" else 1
            prev_failure = (
                (
                    str(m["failure_code"])
                    if (m is not None and m.get("failure_code") is not None)
                    else None
                )
                if m_state in {"retryable", "terminal"}
                else None
            )
            p_replay = bool(
                daily
                and m is not None
                and m_state in {"success", "parse_failed"}
                and m.get("parser_version") != PARSER_VERSION
            )
            eligible.append(
                {
                    "game_id": gid,
                    "league": str(s.get("league") or league),
                    "season": str(s.get("season") or season),
                    "game": str(s.get("game") or ""),
                    "kickoff": kickoff,
                    "status": int(st_val if st_val is not None else 0),
                    "match_is_opta": _coerce_bool(s.get("match_is_opta")),
                    "attempt_no": attempt_no,
                    "previous_failure_code": prev_failure,
                    "parser_replay": p_replay,
                    "stage_id": sid,
                    "manifest": m,
                    "m_state": m_state,
                }
            )

        if daily:
            na_reprobe_cutoff = moment - timedelta(
                hours=int(NOT_AVAILABLE_REPROBE_HOURS)
            )
            stage_reprobe_cutoff = moment - timedelta(days=int(STAGE_REPROBE_DAYS))
            eligible_by_stage: dict[Any, list[dict[str, Any]]] = {}
            for item in eligible:
                eligible_by_stage.setdefault(item["stage_id"], []).append(item)

            probe_ranks: dict[int, int] = {}
            for sid, grp in eligible_by_stage.items():
                st_avail, _ = stage_info.get(sid, ("unknown", None))
                grp_sorted = sorted(
                    grp,
                    key=lambda item: (
                        (
                            0
                            if (
                                lane == "history"
                                and st_avail == "unknown"
                                and item["m_state"] == "not_available"
                            )
                            else 1
                        ),
                        _nl(item["kickoff"]),
                        int(item["game_id"]),
                    ),
                    reverse=True,
                )
                for rank_idx, item in enumerate(grp_sorted, start=1):
                    probe_ranks[int(item["game_id"])] = rank_idx

            filtered: list[dict[str, Any]] = []
            for item in eligible:
                gid = int(item["game_id"])
                sid = item["stage_id"]
                m = item["manifest"]
                m_state = item["m_state"]
                st_avail, st_last_attempt = stage_info.get(sid, ("unknown", None))
                game_reprobe_due = m_state != "not_available" or (
                    na_counts.get(gid, 0) <= 1
                    and (_naive_utc(m.get("fetched_at") if m else None) or epoch)
                    <= na_reprobe_cutoff
                )
                game_unprobed = m_state != "not_available"
                rank = probe_ranks[gid]
                if (st_avail == "available" and game_reprobe_due) or (
                    st_avail != "available"
                    and rank == 1
                    and (
                        st_last_attempt is None
                        or st_last_attempt <= stage_reprobe_cutoff
                        or (
                            lane == "history"
                            and st_avail == "unknown"
                            and game_unprobed
                        )
                    )
                ):
                    filtered.append(item)
            filtered.sort(
                key=lambda item: (_nl(item["kickoff"]), int(item["game_id"])),
                reverse=True,
            )
        else:
            filtered = sorted(
                eligible,
                key=lambda item: (
                    (1, epoch)
                    if item["kickoff"] is None
                    else (0, item["kickoff"]),
                    int(item["game_id"]),
                ),
            )

        total_count = len(filtered) if include_exact_count else None
        if limit is not None:
            filtered = filtered[: int(limit)]
        return [
            MatchCandidate(
                game_id=int(item["game_id"]),
                league=item["league"],
                season=item["season"],
                game=item["game"],
                kickoff=item["kickoff"],
                status=int(item["status"]),
                match_is_opta=item["match_is_opta"],
                attempt_no=int(item["attempt_no"]),
                previous_failure_code=item["previous_failure_code"],
                parser_replay=bool(item["parser_replay"]),
                exact_candidate_count=total_count,
            )
            for item in filtered
        ]

    def _refresh_match_manifest_cache_after_append(
        self,
        appended_rows: Sequence[Mapping[str, Any]],
        *,
        prev_snap: Optional[int],
        was_all_loaded: bool,
    ) -> None:
        if not appended_rows or not was_all_loaded or prev_snap is None:
            return
        target, new_snap = self._load_table_with_snapshot_id(MATCH_MANIFEST_TABLE)
        if target is None or new_snap is None or new_snap == prev_snap:
            return
        current_snapshot = target.current_snapshot()
        parent_snap = (
            getattr(current_snapshot, "parent_snapshot_id", None)
            if current_snapshot is not None
            else None
        )
        if parent_snap != prev_snap:
            self._match_manifest_snap_id = new_snap
            self._match_manifest_all_loaded = False
            self._match_manifest_by_scope = {}
            return
        grouped: dict[tuple[str, str], list[dict[str, Any]]] = {}
        for row in appended_rows:
            lg = row.get("league")
            sn = row.get("season")
            if lg is not None and sn is not None:
                grouped.setdefault((str(lg), str(sn)), []).append(dict(row))
        for sk, srows in grouped.items():
            prev_entry = self._match_manifest_by_scope.get(sk)
            if prev_entry is None:
                self._match_manifest_by_scope[sk] = self._index_match_manifest_rows(
                    srows
                )
                continue
            best_all, best_succ, na_counts = prev_entry
            combined: list[dict[str, Any]] = []
            seen_obj_ids: set[int] = set()
            for r in (*best_all.values(), *best_succ.values()):
                if id(r) not in seen_obj_ids:
                    seen_obj_ids.add(id(r))
                    combined.append(r)
            new_all, new_succ, _ = self._index_match_manifest_rows(
                [*combined, *srows]
            )
            _, _, delta_na = self._index_match_manifest_rows(srows)
            merged_na = dict(na_counts)
            for gid, cnt in delta_na.items():
                merged_na[gid] = merged_na.get(gid, 0) + cnt
            self._match_manifest_by_scope[sk] = (new_all, new_succ, merged_na)
        self._match_manifest_snap_id = new_snap
        self._match_manifest_all_loaded = True

    def _history_coverage_pyiceberg(
        self,
        *,
        refresh: bool = False,
        now: Optional[datetime] = None,
    ) -> dict[tuple[str, str], dict[str, Any]]:
        moment = _naive_utc(now) or _utc_now()
        minute_bucket = moment.replace(second=0, microsecond=0)
        if refresh:
            self._match_manifest_all_loaded = False
            self._schedule_cache_all_visible_loaded = False
        snaps = (
            self._iceberg_snapshot_id(SCOPE_MANIFEST_TABLE),
            self._iceberg_snapshot_id("whoscored_schedule"),
            self._iceberg_snapshot_id(MATCH_MANIFEST_TABLE),
        )
        cached = self._history_coverage_cache
        if (
            not refresh
            and cached is not None
            and cached[0] == snaps
            and cached[1] == minute_bucket
        ):
            return {k: dict(v) for k, v in cached[2].items()}

        roster_cache = self._history_roster_cache
        roster_clock = self._history_roster_clock
        get_cov_cache = (
            getattr(roster_cache, "get_coverage_cache", None)
            if not refresh and roster_cache is not None
            else None
        )
        put_cov_cache = (
            getattr(roster_cache, "put_coverage_cache", None)
            if roster_cache is not None
            else None
        )
        snaps_key = (
            f"{snaps[0]}:{snaps[1]}:{snaps[2]}:{minute_bucket.isoformat()}"
        )
        if callable(get_cov_cache):
            now_ts = float(roster_clock()) if callable(roster_clock) else time.time()
            persisted = get_cov_cache(snaps_key, now=now_ts)
            if isinstance(persisted, dict):
                self._history_coverage_cache = (
                    snaps,
                    minute_bucket,
                    {k: dict(v) for k, v in persisted.items()},
                )
                return {k: dict(v) for k, v in persisted.items()}

        pubs_by_scope = self._scope_manifest_all_scopes()
        if not pubs_by_scope:
            self._history_coverage_cache = (snaps, minute_bucket, {})
            return {}

        all_visible_batches_by_scope: dict[tuple[str, str], set[str]] = {}
        scopes: dict[tuple[str, str], tuple[set[str], Any]] = {}
        for scope_key, srows in pubs_by_scope.items():
            by_group: dict[str, tuple[tuple[Any, ...], str]] = {}
            for r in srows:
                grp = str(r.get("entity_group") or "")
                rank = (
                    _nl(r.get("completed_at")),
                    _nl(r.get("_ingested_at")),
                    _nl(r.get("batch_id")),
                )
                prev = by_group.get(grp)
                if prev is None or rank > prev[0]:
                    b_val = r.get("batch_id")
                    by_group[grp] = (
                        rank,
                        str(b_val) if b_val is not None else "",
                    )
            visible_batches = {pair[1] for pair in by_group.values() if pair[1]}
            if visible_batches:
                all_visible_batches_by_scope[scope_key] = visible_batches
            sched_pubs = [
                r
                for r in srows
                if _json_has_key(r.get("entity_counts_json"), "whoscored_schedule")
            ]
            if not sched_pubs:
                continue
            best_sched = max(
                sched_pubs,
                key=lambda r: (
                    _nl(r.get("completed_at")),
                    _nl(r.get("_ingested_at")),
                    _nl(r.get("batch_id")),
                ),
            )
            scopes[scope_key] = (
                visible_batches,
                best_sched.get("dataset_states_json"),
            )

        if not scopes:
            self._history_coverage_cache = (snaps, minute_bucket, {})
            return {}

        sched_snaps = (snaps[0], snaps[1])
        if (
            self._schedule_cache_snaps == sched_snaps
            and self._schedule_cache_all_visible_loaded
        ):
            deduped_sched_by_scope = self._schedule_rows_by_scope
        else:
            sched_target, actual_sched_snap = self._load_table_with_snapshot_id(
                "whoscored_schedule"
            )
            all_vis_union: set[str] = (
                set().union(*all_visible_batches_by_scope.values())
                if all_visible_batches_by_scope
                else set()
            )
            visible_sched_rows: list[dict[str, Any]] = []
            if sched_target is not None and all_vis_union:
                sched_fields = {f.name for f in sched_target.schema().fields}
                sched_in_filters = (
                    {"_scope_batch_id": list(all_vis_union)}
                    if "_scope_batch_id" in sched_fields
                    else None
                )
                arrow_tbl, _req, missing, _num_rows = (
                    self._scan_target_projected_arrow(
                        sched_target,
                        _VISIBLE_SCHEDULE_CACHE_COLUMNS,
                        in_filters=sched_in_filters,
                    )
                )
                if (
                    arrow_tbl is not None
                    and arrow_tbl.num_rows > 0
                    and "_scope_batch_id" in arrow_tbl.column_names
                    and not pa.types.is_null(arrow_tbl["_scope_batch_id"].type)
                ):
                    mask = pc.is_in(
                        arrow_tbl["_scope_batch_id"],
                        value_set=pa.array(
                            list(all_vis_union), type=pa.string()
                        ),
                    )
                    arrow_tbl = arrow_tbl.filter(mask)
                    visible_sched_rows = self._arrow_to_rows(arrow_tbl, missing)
            raw_visible_by_scope: dict[tuple[str, str], list[dict[str, Any]]] = {}
            for r in visible_sched_rows:
                sk = (str(r.get("league") or ""), str(r.get("season") or ""))
                scope_vis = all_visible_batches_by_scope.get(sk)
                if scope_vis and str(r.get("_scope_batch_id") or "") in scope_vis:
                    raw_visible_by_scope.setdefault(sk, []).append(r)
            deduped_sched_by_scope = {
                sk: self._deduplicate_visible_schedule_rows(rows)
                for sk, rows in raw_visible_by_scope.items()
            }
            self._schedule_cache_snaps = (
                self._scope_manifest_snap_id,
                actual_sched_snap,
            )
            self._schedule_cache_all_visible_loaded = True
            self._schedule_visible_batches_by_scope = (
                all_visible_batches_by_scope
            )
            self._schedule_rows_by_scope = deduped_sched_by_scope

        match_manifests_by_scope = self._match_manifest_all_scopes()

        cutoff_7d = moment - timedelta(days=7)
        cutoff_30d = moment - timedelta(days=30)
        cutoff_1d = moment - timedelta(days=1)
        out: dict[tuple[str, str], dict[str, Any]] = {}

        for (lg, sn), (_vis, checked_json) in scopes.items():
            raw_deduped = deduped_sched_by_scope.get((lg, sn), [])
            deduped_games = [
                r for r in raw_deduped if r.get("game_id") is not None
            ]
            null_rows = [r for r in raw_deduped if r.get("game_id") is None]
            if null_rows:
                deduped_games.append(
                    max(null_rows, key=lambda r: _nl(r.get("_ingested_at")))
                )
            if not deduped_games:
                deduped_games = [
                    {
                        "game_id": None,
                        "date": None,
                        "status": None,
                        "is_lineup_confirmed": None,
                        "stage_id": None,
                    }
                ]
            scope_attempts, _scope_succ, scope_negs = (
                match_manifests_by_scope.get((lg, sn), ({}, {}, {}))
            )
            by_stage: dict[Any, list[dict[str, Any]]] = {}
            for g in deduped_games:
                sid = int(g["stage_id"]) if g.get("stage_id") is not None else None
                by_stage.setdefault(sid, []).append(g)

            closeable = 0
            closed = 0
            unknown_stages = 0
            closed_day = 0
            deferred_stages = 0
            stage_ids_list: list[int] = []

            for sid, stage_games in by_stage.items():
                if sid is not None:
                    stage_ids_list.append(sid)
                historical_games = 0
                deferred_games = 0
                successes = 0
                absent = 0
                confirmed_cnt = 0
                covered_games = 0
                final_absent = 0
                covered_day = 0
                absent_day = 0

                for g in stage_games:
                    gid = int(g["game_id"]) if g.get("game_id") is not None else None
                    att = (
                        scope_attempts.get(gid)
                        if gid is not None
                        else None
                    )
                    state = str(att.get("state") or "") if att is not None else ""
                    negs = (
                        scope_negs.get(gid, 0)
                        if gid is not None
                        else 0
                    )
                    closed_at = (
                        _naive_utc(att.get("completed_at") or att.get("fetched_at"))
                        if att is not None
                        else None
                    )
                    status_6 = (
                        g.get("status") is not None and int(g["status"]) == 6
                    )
                    lineup_conf = g.get("is_lineup_confirmed") is True
                    confirmed = bool(status_6 and lineup_conf)
                    g_date = _naive_utc(g.get("date"))
                    past_week = bool(g_date is not None and g_date < cutoff_7d)
                    recent = bool(g_date is not None and g_date > cutoff_30d)
                    b_id = att.get("batch_id") if att is not None else None
                    covered = bool(
                        state == "success"
                        and isinstance(b_id, str)
                        and b_id.startswith("ws2-")
                        and att is not None
                        and att.get("raw_uri") is not None
                        and att.get("payload_sha256") is not None
                    )

                    if confirmed:
                        confirmed_cnt += 1
                    if confirmed and past_week:
                        historical_games += 1
                    if status_6 and not lineup_conf and past_week and recent:
                        deferred_games += 1
                    if state == "success":
                        successes += 1
                    if state == "not_available" and lineup_conf:
                        absent += 1
                    if confirmed and past_week and covered:
                        covered_games += 1
                        if closed_at is not None and closed_at >= cutoff_1d:
                            covered_day += 1
                    if (
                        confirmed
                        and past_week
                        and state == "not_available"
                        and negs >= 2
                    ):
                        final_absent += 1
                        if closed_at is not None and closed_at >= cutoff_1d:
                            absent_day += 1

                absent_needed = 1 if confirmed_cnt <= 1 else 2
                if successes > 0 or absent < absent_needed:
                    closeable += historical_games
                closed += covered_games + (final_absent if successes > 0 else 0)
                if successes == 0 and absent < absent_needed and historical_games > 0:
                    unknown_stages += 1
                closed_day += covered_day + (absent_day if successes > 0 else 0)
                if deferred_games > 0:
                    deferred_stages += 1

            out[(lg, sn)] = {
                "schedule_ready": True,
                "closeable": closeable,
                "closed": closed,
                "unknown_stages": unknown_stages,
                "closed_day": closed_day,
                "stage_ids": tuple(sorted(stage_ids_list)),
                "checked_stage_ids": _checked_schedule_stage_ids(checked_json),
                "deferred_stages": deferred_stages,
            }

        self._history_coverage_cache = (
            snaps,
            minute_bucket,
            {k: dict(v) for k, v in out.items()},
        )
        if callable(put_cov_cache):
            now_ts = float(roster_clock()) if callable(roster_clock) else time.time()
            try:
                put_cov_cache(snaps_key, out, now=now_ts)
            except Exception:
                logger.debug("Could not persist history coverage cache", exc_info=True)
        return out

    def history_coverage(
        self,
        *,
        refresh: bool = False,
        now: Optional[datetime] = None,
    ) -> dict[tuple[str, str], dict[str, Any]]:
        """Journal coverage, independent of due-attempt selection and leases.

        Unknown stages and delayed/exhausted retries remain debt. Only source
        evidence can remove unavailable stages from the closeable denominator.
        """
        if self.uses_pyiceberg:
            return self._history_coverage_pyiceberg(refresh=refresh, now=now)
        prefix = f"{self.catalog}.{self.schema}"
        # A stage with a single played game is resolved by one negative.
        sql = f"""
            WITH publications AS (
                SELECT league, season, batch_id, dataset_states_json,
                       {_scope_published_table_sql('whoscored_schedule')} AS publishes_schedule,
                       ROW_NUMBER() OVER (PARTITION BY league, season, entity_group
                           ORDER BY completed_at DESC, _ingested_at DESC, batch_id DESC) AS group_rank,
                       ROW_NUMBER() OVER (PARTITION BY league, season
                           ORDER BY CASE WHEN {_scope_published_table_sql('whoscored_schedule')}
                                         THEN 0 ELSE 1 END,
                                    completed_at DESC, _ingested_at DESC, batch_id DESC) AS schedule_rank
                FROM {self._scope_manifest} WHERE state = 'success'
            ), scopes AS (
                SELECT league, season, ARRAY_AGG(batch_id) FILTER (WHERE group_rank = 1) AS visible_batches,
                       MAX(CASE WHEN schedule_rank = 1 THEN dataset_states_json END) AS checked
                FROM publications GROUP BY league, season HAVING COUNT_IF(publishes_schedule) > 0
            ), schedule AS (
                -- Only scopes with a publication enter coverage. The legacy fallback
                -- of schedule_current applies exclusively to scopes without one.
                SELECT s.league, s.season, s.checked, d.game_id, d.date, d.status,
                       d.is_lineup_confirmed, d.stage_id,
                       ROW_NUMBER() OVER (PARTITION BY s.league, s.season, d.game_id
                                          ORDER BY d._ingested_at DESC) AS rn
                FROM scopes s LEFT JOIN {prefix}.whoscored_schedule d
                  ON s.league = d.league AND s.season = d.season
                 AND CONTAINS(s.visible_batches, d._scope_batch_id)
            ), attempts AS (
                SELECT league, season, game_id, state, batch_id, raw_uri, payload_sha256,
                       COALESCE(completed_at, fetched_at) AS closed_at,
                       COUNT_IF(state = 'not_available') OVER (PARTITION BY league, season, game_id) AS negatives,
                       ROW_NUMBER() OVER (PARTITION BY league, season, game_id
                           ORDER BY COALESCE(completed_at, fetched_at, _ingested_at) DESC,
                                    batch_id DESC, _batch_id DESC) AS rn
                FROM {self._manifest}
            ), games AS (
                SELECT s.*, COALESCE(m.state, '') AS state, COALESCE(m.negatives, 0) AS negatives, m.closed_at,
                       COALESCE(s.status = 6 AND s.is_lineup_confirmed, FALSE) AS confirmed,
                       COALESCE(s.date < CAST(CURRENT_TIMESTAMP - INTERVAL '7' DAY AS TIMESTAMP), FALSE) AS past_week,
                       s.date > CAST(CURRENT_TIMESTAMP - INTERVAL '30' DAY AS TIMESTAMP) AS recent,
                       COALESCE(m.state, '') = 'success' AND m.batch_id LIKE 'ws2-%' AND m.raw_uri IS NOT NULL
                           AND m.payload_sha256 IS NOT NULL AS covered
                FROM schedule s LEFT JOIN attempts m ON m.rn = 1 AND
                    (s.league, s.season, s.game_id) = (m.league, m.season, m.game_id)
                WHERE s.rn = 1
            ), stages AS (
                SELECT league, season, stage_id, MAX(checked) AS checked,
                       COUNT_IF(confirmed AND past_week) AS historical_games,
                       COUNT_IF(COALESCE(status = 6, FALSE) AND NOT COALESCE(is_lineup_confirmed, FALSE)
                                AND past_week AND recent) AS deferred_games,
                       COUNT_IF(state = 'success') AS successes,
                       COUNT_IF(state = 'not_available' AND is_lineup_confirmed) AS absent,
                       CASE WHEN COUNT_IF(confirmed) <= 1 THEN 1 ELSE 2 END AS absent_needed,
                       COUNT_IF(confirmed AND past_week AND covered) AS covered_games,
                       COUNT_IF(confirmed AND past_week AND state = 'not_available' AND negatives >= 2) AS final_absent,
                       COUNT_IF(confirmed AND past_week AND covered
                           AND closed_at >= CAST(CURRENT_TIMESTAMP - INTERVAL '1' DAY AS TIMESTAMP)) AS covered_day,
                       COUNT_IF(confirmed AND past_week AND state = 'not_available' AND negatives >= 2
                           AND closed_at >= CAST(CURRENT_TIMESTAMP - INTERVAL '1' DAY AS TIMESTAMP)) AS absent_day
                FROM games GROUP BY league, season, stage_id
            )
            SELECT league, season,
                   SUM(CASE WHEN successes > 0 OR absent < absent_needed THEN historical_games ELSE 0 END) AS closeable,
                   SUM(covered_games + CASE WHEN successes > 0 THEN final_absent ELSE 0 END) AS closed,
                   COUNT_IF(successes = 0 AND absent < absent_needed AND historical_games > 0),
                   SUM(covered_day + CASE WHEN successes > 0 THEN absent_day ELSE 0 END) AS closed_day,
                   ARRAY_AGG(stage_id), COUNT_IF(deferred_games > 0), MAX(checked)
            FROM stages GROUP BY league, season
        """
        rows = (
            self.trino.execute_query(sql)
            if refresh
            else self.budget.snapshot(
                f"history-coverage-v2:{prefix}",
                lambda: self.trino.execute_query(sql),
            )
        )
        return {(str(r[0]), str(r[1])): dict(schedule_ready=True, closeable=int(r[2]),
                 closed=int(r[3]), unknown_stages=int(r[4]), closed_day=int(r[5]),
                 stage_ids=tuple(int(sid) for sid in (r[6] or ()) if sid is not None),
                 checked_stage_ids=_checked_schedule_stage_ids(r[8]),
                 deferred_stages=int(r[7])) for r in rows}

    def list_completed_match_candidates(
        self,
        league: str,
        season: str,
        *,
        match_ids: Optional[Iterable[int]] = None,
    ) -> list[MatchCandidate]:
        """Return the complete schedule-backed historical candidate set.

        This policy intentionally ignores every manifest state/version and
        retry_after. It is used only while freezing an immutable backfill plan;
        regular daily ingestion continues to use ``list_match_candidates``.
        """
        return self.list_match_candidates(
            league,
            season,
            match_ids=match_ids,
            limit=None,
            include_all_completed=True,
        )

    def list_match_ingest_states(
        self,
        league: str,
        season: str,
        *,
        match_ids: Iterable[int],
    ) -> dict[int, str]:
        """Return the latest manifest state per requested game.

        The probe deferral decision must rest on verdicts the source already
        proved (``not_available`` rows require raw evidence at write time), so
        this reads the deduplicated ingest view instead of any in-process
        bookkeeping.  Games without a manifest row are simply absent.
        """
        ids = sorted({int(value) for value in match_ids})
        if not ids:
            return {}
        if self.uses_pyiceberg:
            latest_by_game, _ = self._latest_match_manifests_pyiceberg(league, season)
            return {
                gid: str(latest_by_game[gid]["state"])
                for gid in ids
                if gid in latest_by_game
                and latest_by_game[gid].get("state") is not None
            }
        latest = f"{self.catalog}.{self.schema}.whoscored_match_ingest_latest"
        rows = self.trino.execute_query(
            f"SELECT CAST(game_id AS BIGINT), state FROM {latest} "
            f"WHERE league = {_sql_string(league)} "
            f"AND season = {_sql_string(season)} "
            "AND game_id IN (" + ",".join(str(value) for value in ids) + ")"
        )
        return {int(row[0]): str(row[1]) for row in rows}

    def latest_source_season_id(self, league: str, season: str) -> Optional[int]:
        if self.uses_pyiceberg:
            if not self._iceberg_table_exists(
                "whoscored_seasons"
            ) or not self._iceberg_table_exists(CATALOG_MANIFEST_TABLE):
                return None
            manifests = self._scan_projected(
                CATALOG_MANIFEST_TABLE,
                ("batch_id", "completed_at", "_ingested_at"),
                scope_filter={"state": "success"},
            )
            if not manifests:
                return None
            latest_cat = max(
                manifests,
                key=lambda r: (
                    _nl(r.get("completed_at")),
                    _nl(r.get("_ingested_at")),
                    _nl(r.get("batch_id")),
                ),
            )
            cat_batch = str(latest_cat["batch_id"])
            season_rows = [
                r
                for r in self._scan_projected(
                    "whoscored_seasons",
                    ("source_season_id", "_ingested_at"),
                    scope_filter={
                        "_catalog_batch_id": cat_batch,
                        "competition_id": league,
                        "season_id": season,
                    },
                )
                if r.get("source_season_id") is not None
            ]
            if not season_rows:
                return None
            best = max(season_rows, key=lambda r: _nl(r.get("_ingested_at")))
            return int(best["source_season_id"])
        if not self.trino.table_exists(self.schema, "whoscored_seasons"):
            return None
        rows = self.trino.execute_query(
            f"SELECT CAST(source_season_id AS BIGINT) "
            f"FROM {self.catalog}.{self.schema}.whoscored_seasons_current "
            f"WHERE competition_id = {_sql_string(league)} "
            f"AND season_id = {_sql_string(season)} "
            "AND source_season_id IS NOT NULL ORDER BY _ingested_at DESC LIMIT 1"
        )
        return int(rows[0][0]) if rows else None

    def _count_pyiceberg_rows_streaming(
        self,
        table: str,
        expr: Any,
        *,
        field: str = "_scope_batch_id",
        stop_after_one: bool = False,
    ) -> int:
        target, _ = self._load_table_with_snapshot_id(table)
        if target is None:
            return 0
        available = [str(f.name) for f in target.schema().fields]
        if not available:
            return 0
        col = field if field in available else available[0]
        scan_kwargs: dict[str, Any] = {
            "row_filter": expr,
            "selected_fields": (col,),
        }
        if stop_after_one:
            scan_kwargs["limit"] = 1
        scan = target.scan(**scan_kwargs)
        if hasattr(scan, "to_arrow_batch_reader"):
            total = 0
            for batch in scan.to_arrow_batch_reader():
                if batch.num_rows > 0:
                    if stop_after_one:
                        return 1
                    total += int(batch.num_rows)
            return total
        return int(scan.to_arrow().num_rows)

    def _scope_batch_count(
        self, table: str, *, league: str, season: str, batch_id: str
    ) -> int:
        if self.uses_pyiceberg:
            target, _ = self._load_table_with_snapshot_id(table)
            if target is None:
                return 0
            available = {f.name for f in target.schema().fields}
            if "_scope_batch_id" in available:
                return self._count_pyiceberg_rows_streaming(
                    table,
                    scope_filter_expression(
                        {
                            "league": league,
                            "season": season,
                            "_scope_batch_id": batch_id,
                        }
                    ),
                    field="_scope_batch_id",
                )
            return len(
                self._scan_projected(
                    table,
                    ("_scope_batch_id",),
                    scope_filter={
                        "league": league,
                        "season": season,
                        "_scope_batch_id": batch_id,
                    },
                )
            )
        if not self.trino.table_exists(self.schema, table):
            return 0
        rows = self.trino.execute_query(
            f"SELECT COUNT(*) FROM {self.catalog}.{self.schema}.{table} "
            f"WHERE league = {_sql_string(league)} "
            f"AND season = {_sql_string(season)} "
            f"AND _scope_batch_id = {_sql_string(batch_id)}"
        )
        return int(rows[0][0]) if rows else 0

    def _published_schedule_game_ids(self, league: str, season: str) -> set[int]:
        if self.uses_pyiceberg:
            rows = self._current_schedule_rows_pyiceberg(
                league, season, ("game_id",)
            )
            return {
                int(r["game_id"]) for r in rows if r.get("game_id") is not None
            }
        rows = self.trino.execute_query(
            f"SELECT game_id FROM {self.catalog}.{self.schema}.whoscored_schedule_current "
            f"WHERE league = {_sql_string(league)} AND season = {_sql_string(season)}"
        )
        return {int(row[0]) for row in rows}

    def missing_schedule_game_ids(
        self, league: str, season: str, observed_ids: Iterable[int]
    ) -> tuple[int, ...]:
        """Diagnose a rejected snapshot against the currently published rows."""
        return tuple(sorted(
            self._published_schedule_game_ids(league, season)
            - {int(game_id) for game_id in observed_ids}
        ))

    def latest_schedule_stage_ids(self, league: str, season: str) -> tuple[int, ...]:
        """Stages checked (including empty/absent) by the latest published schedule."""
        if self.uses_pyiceberg:
            scanned = [
                r
                for r in self._scope_manifest_rows_for_scope(league, season)
                if _json_has_key(r.get("entity_counts_json"), "whoscored_schedule")
            ]
            if not scanned:
                return ()
            best = max(
                scanned,
                key=lambda r: (
                    _nl(r.get("completed_at")),
                    _nl(r.get("_ingested_at")),
                    _nl(r.get("batch_id")),
                ),
            )
            return _checked_schedule_stage_ids(best.get("dataset_states_json"))
        rows = self.trino.execute_query(
            f"SELECT dataset_states_json FROM {self._scope_manifest} "
            f"WHERE league = {_sql_string(league)} AND season = {_sql_string(season)} "
            f"AND state = 'success' AND {_scope_published_table_sql('whoscored_schedule')} "
            "ORDER BY completed_at DESC, _ingested_at DESC, batch_id DESC LIMIT 1"
        )
        return _checked_schedule_stage_ids(rows[0][0] if rows else None)

    def latest_stage_feed_snapshot(
        self, league: str, season: str
    ) -> Optional[dict[str, Any]]:
        """Read the latest committed stage feeds, including pre-split seasons."""
        if self.uses_pyiceberg:
            scanned = [
                r
                for r in self._scope_manifest_rows_for_scope(league, season)
                if any(
                    _json_has_key(r.get("entity_counts_json"), tbl)
                    for tbl in STAGE_XG_CATEGORIES
                )
            ]
            if not scanned:
                return None
            best = max(
                scanned,
                key=lambda r: (
                    _nl(r.get("completed_at")),
                    _nl(r.get("_ingested_at")),
                    _nl(r.get("batch_id")),
                ),
            )
            states = _json_obj(best.get("dataset_states_json"))
            return {
                "batch_id": str(best["batch_id"]),
                "raw_uris": json.loads(str(best["raw_uris_json"])),
                "payload_sha256": str(best["payload_sha256"]),
                "parser_version": str(best["parser_version"]),
                "feed_states": states.get("__feeds__", {}),
                "feed_checks": states.get("__feed_checks__", {}),
                "feed_policy": states.get("__feed_policy__"),
            }
        rows = self.trino.execute_query(
            "SELECT batch_id, raw_uris_json, payload_sha256, parser_version, "
            f"dataset_states_json FROM {self._scope_manifest} "
            f"WHERE league = {_sql_string(league)} "
            f"AND season = {_sql_string(season)} AND state = 'success' "
            "AND ("
            + " OR ".join(
                _scope_published_table_sql(table) for table in STAGE_XG_CATEGORIES
            )
            + ") ORDER BY completed_at DESC, _ingested_at DESC, batch_id DESC LIMIT 1"
        )
        if not rows:
            return None
        batch_id, raw_uris, payload_sha256, parser_version, states_json = rows[0]
        states = json.loads(str(states_json)) if states_json else {}
        return {
            "batch_id": str(batch_id),
            "raw_uris": json.loads(str(raw_uris)),
            "payload_sha256": str(payload_sha256),
            "parser_version": str(parser_version),
            "feed_states": states.get("__feeds__", {}),
            "feed_checks": states.get("__feed_checks__", {}),
            "feed_policy": states.get("__feed_policy__"),
        }

    def _current_stage_feed_rows_pyiceberg(
        self,
        league: str,
        season: str,
        *,
        table: str,
        columns: Sequence[str],
        extra_filter: Mapping[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        manifest = self._latest_scope_table_manifest(league, season, table)
        stage_batch = (
            str(manifest["batch_id"])
            if manifest and manifest.get("batch_id") is not None
            else None
        )
        scope_filter: dict[str, Any] = {
            "league": league,
            "season": season,
            **(extra_filter or {}),
        }
        if stage_batch is not None:
            scope_filter["_scope_batch_id"] = stage_batch
        proj = tuple(dict.fromkeys([*columns, "_scope_batch_id"]))
        scanned = self._scan_projected(table, proj, scope_filter=scope_filter)
        if stage_batch is None:
            return [r for r in scanned if r.get("_scope_batch_id") is None]
        return scanned

    def published_stage_xg_counts(
        self, league: str, season: str, *, stage_ids: Iterable[int]
    ) -> dict[tuple[int, str], int]:
        """Read published per-stage counts for the #1899 retention precheck."""
        requested = {int(stage_id) for stage_id in stage_ids}
        counts: dict[tuple[int, str], int] = {}
        if not requested:
            return counts
        if self.uses_pyiceberg:
            for table, category in STAGE_XG_CATEGORIES.items():
                if not self._iceberg_table_exists(table):
                    continue
                rows = self._current_stage_feed_rows_pyiceberg(
                    league,
                    season,
                    table=table,
                    columns=("stage_id", "source_category"),
                    extra_filter={"source_category": category},
                )
                for r in rows:
                    if r.get("stage_id") is None:
                        continue
                    sid = int(r["stage_id"])
                    if sid in requested:
                        key = (sid, str(r.get("source_category") or category))
                        counts[key] = counts.get(key, 0) + 1
            return counts
        for table, category in STAGE_XG_CATEGORIES.items():
            if not self.trino.table_exists(self.schema, table):
                continue
            previous = self.trino.execute_query(
                f"SELECT stage_id, source_category, COUNT(*) "
                f"FROM {self.catalog}.{self.schema}.{table}_current "
                f"WHERE league = {_sql_string(league)} "
                f"AND season = {_sql_string(season)} "
                f"AND source_category = {_sql_string(category)} GROUP BY stage_id, source_category"
            )
            for stage_id, old_category, old_count in previous:
                if int(stage_id) in requested:
                    counts[(int(stage_id), str(old_category))] = int(old_count)
        return counts

    def iter_stage_xg_rows(
        self,
        league: str,
        season: str,
        *,
        table: str,
        stage_ids: Iterable[int],
        batch_id: Optional[str] = None,
    ) -> Iterator[Mapping[str, Any]]:
        """Page published xG business rows without loading a season snapshot."""
        if table not in STAGE_XG_CATEGORIES:
            raise ValueError(f"unsupported WhoScored xG table {table!r}")
        if self.uses_pyiceberg:
            if not self._iceberg_table_exists(table):
                return
            if batch_id is not None:
                pub_rows = [
                    r
                    for r in self._scan_projected(
                        SCOPE_MANIFEST_TABLE,
                        ("batch_id", "entity_counts_json"),
                        scope_filter={
                            "league": league,
                            "season": season,
                            "batch_id": batch_id,
                            "state": "success",
                        },
                    )
                    if _json_has_key(r.get("entity_counts_json"), table)
                ]
                if not pub_rows:
                    raise BatchConflict(
                        f"scope batch {batch_id}/{table} is not published for {league}/{season}"
                    )
            target = self.pyiceberg_writer.load_table(self.schema, table)
            columns = [
                str(field.name)
                for field in target.schema().fields
                if not str(field.name).startswith("_")
                and str(field.name) != "batch_schema_fingerprint"
            ]
            if not columns or "entity_key" not in columns:
                raise BatchConflict(
                    f"{table} lacks the xG entity_key read contract"
                )
            requested_ids = sorted({int(value) for value in stage_ids})
            if not requested_ids:
                return
            category = STAGE_XG_CATEGORIES[table]
            if batch_id is None:
                manifest = self._latest_scope_table_manifest(
                    league, season, table
                )
                stage_batch: Optional[str] = (
                    str(manifest["batch_id"])
                    if manifest and manifest.get("batch_id") is not None
                    else None
                )
            else:
                stage_batch = batch_id
            available = {str(field.name) for field in target.schema().fields}
            if any(
                req not in available
                for req in ("league", "season", "source_category")
            ):
                return
            proj = tuple(dict.fromkeys([*columns, "stage_id"]))
            present = [col for col in proj if col in available]
            missing = [col for col in proj if col not in available]
            for start in range(0, len(requested_ids), _STAGE_XG_STAGE_CHUNK):
                chunk_ids = requested_ids[start : start + _STAGE_XG_STAGE_CHUNK]
                chunk_set = set(chunk_ids)
                scope_filter: dict[str, Any] = {
                    "league": league,
                    "season": season,
                    "source_category": category,
                }
                if stage_batch is not None:
                    if "_scope_batch_id" not in available:
                        continue
                    scope_filter["_scope_batch_id"] = stage_batch
                row_filter = scope_filter_expression(scope_filter)
                if "stage_id" in available:
                    from pyiceberg.expressions import And, In

                    row_filter = And(row_filter, In("stage_id", chunk_ids))
                if present:
                    scan_cols = list(present)
                    if (
                        stage_batch is None
                        and "_scope_batch_id" in available
                        and "_scope_batch_id" not in scan_cols
                    ):
                        scan_cols.append("_scope_batch_id")
                    scan = target.scan(
                        row_filter=row_filter,
                        selected_fields=tuple(scan_cols),
                    )
                    chunk_rows: list[dict[str, Any]] = []
                    if hasattr(scan, "to_arrow_batch_reader"):
                        for batch in scan.to_arrow_batch_reader():
                            if batch.num_rows == 0:
                                continue
                            batch_tbl = pa.Table.from_batches([batch])
                            batch_rows = self._arrow_to_rows(batch_tbl, missing)
                            for r in batch_rows:
                                if (
                                    stage_batch is None
                                    and r.get("_scope_batch_id") is not None
                                ):
                                    continue
                                if (
                                    r.get("stage_id") is not None
                                    and int(r["stage_id"]) in chunk_set
                                ):
                                    chunk_rows.append(r)
                    else:
                        arrow_tbl = scan.to_arrow()
                        for r in self._arrow_to_rows(arrow_tbl, missing):
                            if (
                                stage_batch is None
                                and r.get("_scope_batch_id") is not None
                            ):
                                continue
                            if (
                                r.get("stage_id") is not None
                                and int(r["stage_id"]) in chunk_set
                            ):
                                chunk_rows.append(r)
                else:
                    chunk_rows = []
                chunk_rows.sort(key=lambda r: str(r.get("entity_key") or ""))
                for r in chunk_rows:
                    yield {col: r.get(col) for col in columns}
            return
        if not self.trino.table_exists(self.schema, table):
            return
        if batch_id is not None:
            published = self.trino.execute_query(
                f"SELECT batch_id FROM {self._scope_manifest} "
                f"WHERE league = {_sql_string(league)} "
                f"AND season = {_sql_string(season)} "
                f"AND batch_id = {_sql_string(batch_id)} AND state = 'success' "
                f"AND {_scope_published_table_sql(table)} LIMIT 1"
            )
            if not published:
                raise BatchConflict(
                    f"scope batch {batch_id}/{table} is not published for {league}/{season}"
                )
        read_table = table if batch_id is not None else f"{table}_current"
        batch_filter = (
            f" AND _scope_batch_id = {_sql_string(batch_id)}"
            if batch_id is not None
            else ""
        )
        columns = [
            str(name)
            for name in self.trino.get_table_columns(self.schema, table)
            if not str(name).startswith("_") and str(name) != "batch_schema_fingerprint"
        ]
        if not columns or "entity_key" not in columns:
            raise BatchConflict(f"{table} lacks the xG entity_key read contract")
        # IDs are tiny scope metadata; only query result rows need paging.
        ids = sorted({int(value) for value in stage_ids})
        for start in range(0, len(ids), _STAGE_XG_STAGE_CHUNK):
            stage_filter = ",".join(
                str(value) for value in ids[start : start + _STAGE_XG_STAGE_CHUNK]
            )
            after: Optional[str] = None
            while True:
                key_filter = (
                    f" AND entity_key > {_sql_string(after)}"
                    if after is not None
                    else ""
                )
                rows = self.trino.execute_query(
                    "SELECT "
                    + ", ".join(f'"{column}"' for column in columns)
                    + f" FROM {self.catalog}.{self.schema}.{read_table} "
                    f"WHERE league = {_sql_string(league)} "
                    f"AND season = {_sql_string(season)} "
                    f"AND source_category = {_sql_string(STAGE_XG_CATEGORIES[table])} "
                    f"AND stage_id IN ({stage_filter})"
                    + key_filter
                    + batch_filter
                    + f" ORDER BY entity_key LIMIT {_STAGE_XG_READ_PAGE_ROWS}"
                )
                for values in rows:
                    yield dict(zip(columns, values))
                if len(rows) < _STAGE_XG_READ_PAGE_ROWS:
                    break
                after = str(rows[-1][columns.index("entity_key")])

    def _guard_stage_xg_completeness(
        self,
        *,
        league: str,
        season: str,
        row_sources: Mapping[str, Iterable[Mapping[str, Any]]],
    ) -> None:
        for table, source_rows in row_sources.items():
            category = STAGE_XG_CATEGORIES[table]
            new_counts: dict[tuple[int, str], int] = {}
            for row in source_rows:
                if (
                    row.get("source_category") != category
                    or row.get("stage_id") is None
                ):
                    raise ValueError(
                        f"{table} requires stage_id and source_category={category!r}"
                    )
                key = (int(row["stage_id"]), category)
                new_counts[key] = new_counts.get(key, 0) + 1
            if self.uses_pyiceberg:
                if not self._iceberg_table_exists(table):
                    continue
                prev_counts: dict[tuple[int, str], int] = {}
                for r in self._current_stage_feed_rows_pyiceberg(
                    league,
                    season,
                    table=table,
                    columns=("stage_id", "source_category"),
                    extra_filter={"source_category": category},
                ):
                    if r.get("stage_id") is None:
                        continue
                    pk = (
                        int(r["stage_id"]),
                        str(r.get("source_category") or category),
                    )
                    prev_counts[pk] = prev_counts.get(pk, 0) + 1
                previous = [
                    (sid, cat, cnt) for (sid, cat), cnt in prev_counts.items()
                ]
            else:
                if not self.trino.table_exists(self.schema, table):
                    continue
                previous = self.trino.execute_query(
                    f"SELECT stage_id, source_category, COUNT(*) "
                    f"FROM {self.catalog}.{self.schema}.{table}_current "
                    f"WHERE league = {_sql_string(league)} "
                    f"AND season = {_sql_string(season)} "
                    f"AND source_category = {_sql_string(category)} GROUP BY stage_id, source_category"
                )
            for stage_id, old_category, old_count in previous:
                new_count = new_counts.get((int(stage_id), str(old_category)), 0)
                if new_count < int(old_count):
                    raise ValueError(
                        f"{table} completeness guard: stage={stage_id}, "
                        f"category={old_category}, new={new_count}, old={old_count}, "
                        "published snapshot cannot shrink"
                    )

    @_lock_scope_commit
    def cleanup_stage_feed_snapshot(
        self, league: str, season: str, *, batch_id: str
    ) -> None:
        """Retry post-publication xG cleanup without fetching or publishing."""
        if self.uses_pyiceberg:
            scanned = self._scan_projected(
                SCOPE_MANIFEST_TABLE,
                (
                    "entity_counts_json",
                    "dataset_states_json",
                    "completed_at",
                    "_ingested_at",
                ),
                scope_filter={
                    "league": league,
                    "season": season,
                    "batch_id": batch_id,
                    "state": "success",
                },
            )
            if scanned:
                best = max(
                    scanned,
                    key=lambda r: (
                        _nl(r.get("completed_at")),
                        _nl(r.get("_ingested_at")),
                    ),
                )
                rows = [
                    (
                        best.get("entity_counts_json"),
                        best.get("dataset_states_json"),
                    )
                ]
            else:
                rows = []
        else:
            rows = self.trino.execute_query(
                f"SELECT entity_counts_json, dataset_states_json FROM {self._scope_manifest} "
                f"WHERE league = {_sql_string(league)} "
                f"AND season = {_sql_string(season)} "
                f"AND batch_id = {_sql_string(batch_id)} AND state = 'success' "
                "ORDER BY completed_at DESC, _ingested_at DESC LIMIT 1"
            )
        if not rows:
            raise BatchConflict(
                f"scope stage batch {batch_id} is not published for {league}/{season}"
            )
        counts = json.loads(str(rows[0][0]))
        states = json.loads(str(rows[0][1])) if rows[0][1] else {}
        if states.get("__feed_policy__") != STAGE_XG_FEED_POLICY:
            raise BatchConflict(f"scope stage batch {batch_id} does not use xg-only-v1")
        table = "whoscored_player_stage_stats"
        expected = counts.get(table)
        if not isinstance(expected, int) or isinstance(expected, bool) or expected < 0:
            raise BatchConflict(
                f"scope stage batch {batch_id} lacks a valid published player count"
            )
        with self._commit_locks(("scope-table:whoscored_player_stage_stats",)):
            self._cleanup_superseded_player_stage_batches(
                league=league, season=season, batch_id=batch_id, expected=expected
            )

    def frozen_daily_scopes_ready(
        self,
        catalog_seasons: Sequence[Any],
        *,
        daily_part: str = "matches",
        split_lanes: bool = True,
        as_of: Optional[date | str] = None,
    ) -> set[str]:
        """Return closed inactive denominator scopes already verified in Bronze.

        Conservative fail-open-to-fetch: any missing manifest, older parser
        version, unchecked stage, pending history backlog (when split_lanes is
        False), or leftover superseded player rows keeps the scope active for
        the run.
        """
        if not self.uses_pyiceberg or not catalog_seasons:
            return set()
        if isinstance(as_of, str):
            reference_date = date.fromisoformat(as_of[:10])
        elif isinstance(as_of, datetime):
            reference_date = as_of.date()
        elif isinstance(as_of, date):
            reference_date = as_of
        else:
            reference_date = datetime.now(timezone.utc).date()
        cutoff = reference_date - timedelta(days=14)
        candidates: list[tuple[str, str]] = []
        for item in catalog_seasons:
            if getattr(item, "is_active", None) is not False:
                continue
            raw_end = getattr(item, "end", None)
            if raw_end is None:
                continue
            if isinstance(raw_end, datetime):
                end_date = raw_end.date()
            elif isinstance(raw_end, date):
                end_date = raw_end
            else:
                try:
                    end_date = date.fromisoformat(str(raw_end)[:10])
                except ValueError:
                    continue
            if end_date >= cutoff:
                continue
            scope_obj = getattr(item, "scope", None)
            if scope_obj is None:
                continue
            candidates.append(
                (str(scope_obj.competition_id), str(scope_obj.season_id))
            )
        if not candidates:
            return set()
        by_scope = self._scope_manifest_all_scopes()
        ready: set[str] = set()
        if daily_part == "matches":
            coverage = self.history_coverage() if not split_lanes else {}
            for league, season in candidates:
                rows = [
                    r
                    for r in by_scope.get((league, season), ())
                    if str(r.get("entity_group") or "") == "season"
                ]
                if not rows:
                    continue
                latest = max(
                    rows,
                    key=lambda r: (
                        _nl(r.get("completed_at")),
                        _nl(r.get("_ingested_at")),
                        _nl(r.get("batch_id")),
                    ),
                )
                if str(latest.get("parser_version") or "") != PARSER_VERSION:
                    continue
                try:
                    counts = json.loads(
                        str(latest.get("entity_counts_json") or "{}")
                    )
                except ValueError:
                    continue
                if int(counts.get("whoscored_schedule") or 0) <= 0:
                    continue
                if not split_lanes:
                    cov_entry = coverage.get((league, season))
                    if (
                        cov_entry is None
                        or int(cov_entry.get("remaining", 1)) != 0
                    ):
                        continue
                ready.add(f"{league}={season}")
            return ready
        if daily_part == "stages":
            from pyiceberg.expressions import And, EqualTo, In

            for league, season in candidates:
                rows_for_scope = by_scope.get((league, season), ())
                stage_rows = [
                    r
                    for r in rows_for_scope
                    if any(
                        _json_has_key(r.get("entity_counts_json"), t)
                        for t in STAGE_XG_CATEGORIES
                    )
                ]
                if not stage_rows:
                    continue
                latest = max(
                    stage_rows,
                    key=lambda r: (
                        _nl(r.get("completed_at")),
                        _nl(r.get("_ingested_at")),
                        _nl(r.get("batch_id")),
                    ),
                )
                if not all(
                    _json_has_key(latest.get("entity_counts_json"), t)
                    for t in STAGE_XG_CATEGORIES
                ):
                    continue
                if (
                    str(latest.get("parser_version") or "")
                    not in CATALOG_AND_STAGE_FEED_PARSER_VERSIONS
                ):
                    continue
                try:
                    states = json.loads(
                        str(latest.get("dataset_states_json") or "{}")
                    )
                except ValueError:
                    continue
                if states.get("__feed_policy__") != STAGE_XG_FEED_POLICY:
                    continue
                feed_checks = states.get("__feed_checks__")
                if not isinstance(feed_checks, Mapping) or not feed_checks:
                    continue
                if not all(
                    isinstance(v, Mapping) and v.get("final") is True
                    for v in feed_checks.values()
                ):
                    continue
                expected_stage_ids = set(
                    self.latest_schedule_stage_ids(league, season)
                )
                checked_stage_ids = {
                    int(k) for k in feed_checks if str(k).isdigit()
                }
                if not expected_stage_ids or not expected_stage_ids.issubset(
                    checked_stage_ids
                ):
                    continue
                latest_batch_id = str(latest.get("batch_id") or "")
                superseded = sorted(
                    {
                        str(r["batch_id"])
                        for r in rows_for_scope
                        if r.get("batch_id")
                        and str(r["batch_id"]) != latest_batch_id
                        and _json_has_key(
                            r.get("entity_counts_json"),
                            "whoscored_player_stage_stats",
                        )
                    }
                )
                if superseded:
                    has_leftover = (
                        self._count_pyiceberg_rows_streaming(
                            "whoscored_player_stage_stats",
                            And(
                                EqualTo("league", league),
                                EqualTo("season", season),
                                In("_scope_batch_id", superseded),
                            ),
                            field="_scope_batch_id",
                            stop_after_one=True,
                        )
                        > 0
                    )
                    if has_leftover:
                        continue
                ready.add(f"{league}={season}")
            return ready
        return set()

    def has_physical_legacy_rows(self, league: str, season: str) -> bool:
        """Return True when the scope partition still has pre-V2 rows (0 manifest polls)."""
        if self.uses_pyiceberg:
            from pyiceberg.expressions import And, IsNull

            scope_expr = scope_filter_expression(
                {"league": league, "season": season}
            )
            for table, batch_col in _LEGACY_SCOPE_TABLE_BATCH_COLUMNS.items():
                target, _ = self._load_table_with_snapshot_id(table)
                if target is None:
                    continue
                available = {f.name for f in target.schema().fields}
                if "league" not in available or "season" not in available:
                    continue
                if batch_col not in available:
                    if (
                        target.scan(row_filter=scope_expr, limit=1)
                        .to_arrow()
                        .num_rows
                        > 0
                    ):
                        return True
                    continue
                if (
                    target.scan(
                        row_filter=And(scope_expr, IsNull(batch_col)),
                        selected_fields=(batch_col,),
                        limit=1,
                    )
                    .to_arrow()
                    .num_rows
                    > 0
                ):
                    return True
            return False
        tables = tuple(
            (table, batch_col)
            for table, batch_col in _LEGACY_SCOPE_TABLE_BATCH_COLUMNS.items()
            if self.trino.table_exists(self.schema, table)
        )
        if not tables:
            return False
        league_sql = _sql_string(league)
        season_sql = _sql_string(season)
        checks = [
            f"EXISTS (SELECT 1 FROM {self.catalog}.{self.schema}.{table} "
            f"WHERE league = {league_sql} AND season = {season_sql} "
            f"AND {batch_col} IS NULL)"
            for table, batch_col in tables
        ]
        rows = self.trino.execute_query("SELECT " + " OR ".join(checks))
        return bool(rows and rows[0] and rows[0][0])

    def _cleanup_legacy_scope_matches_pyiceberg(
        self,
        league: str,
        season: str,
        *,
        dry_run: bool = False,
    ) -> dict[str, dict[str, int]]:
        from pyiceberg.expressions import And, EqualTo, In, IsNull

        match_ready = self._iceberg_table_exists(
            "whoscored_matches"
        ) and self._iceberg_table_exists(MATCH_MANIFEST_TABLE)
        preview_ready = self._iceberg_table_exists(PREVIEW_MANIFEST_TABLE)
        eligible_tables: list[str] = []
        if match_ready:
            for table in ("whoscored_events", "whoscored_lineups"):
                if self._iceberg_table_exists(table):
                    eligible_tables.append(table)
        if preview_ready and self._iceberg_table_exists(
            "whoscored_missing_players"
        ):
            eligible_tables.append("whoscored_missing_players")
        legacy_tables = tuple(eligible_tables)
        if not legacy_tables:
            return {}

        scope_filter = {"league": league, "season": season}
        with self._commit_locks(
            (
                f"scope:{league}:{season}:legacy",
                f"scope:{league}:{season}:matches",
                f"scope:{league}:{season}:previews",
            )
        ):
            scanned_by_table: dict[str, list[dict[str, Any]]] = {}
            candidates: list[str] = []
            for tbl in legacy_tables:
                bcol = _LEGACY_SCOPE_TABLE_BATCH_COLUMNS[tbl]
                rows = self._scan_projected(
                    tbl, ("game_id", bcol), scope_filter=scope_filter
                )
                if any(r.get(bcol) is None for r in rows):
                    candidates.append(tbl)
                    scanned_by_table[tbl] = rows
            if not candidates:
                return {}

            match_success: Optional[dict[int, dict[str, Any]]] = None
            matches_pairs: Optional[set[tuple[int, str]]] = None
            preview_success: Optional[dict[int, dict[str, Any]]] = None

            def _verified_games_for(
                target_table: str, rows: Sequence[dict[str, Any]]
            ) -> set[int]:
                nonlocal match_success, matches_pairs, preview_success
                bcol = _LEGACY_SCOPE_TABLE_BATCH_COLUMNS[target_table]
                if target_table == "whoscored_missing_players":
                    if preview_success is None:
                        preview_success = (
                            self._latest_preview_manifests_pyiceberg(
                                league, season, success_only=True
                            )
                        )
                    pair_counts: dict[tuple[int, str], int] = {}
                    for r in rows:
                        if r.get("game_id") is None or r.get(bcol) is None:
                            continue
                        pk = (int(r["game_id"]), str(r[bcol]))
                        pair_counts[pk] = pair_counts.get(pk, 0) + 1
                    verified: set[int] = set()
                    for gid, m in preview_success.items():
                        bid = str(m["batch_id"])
                        mpc = m.get("missing_players_count")
                        cnt = pair_counts.get((gid, bid), 0)
                        if (
                            mpc == 0
                            or (mpc is not None and int(mpc) > 0 and cnt >= int(mpc))
                            or (mpc is None and cnt >= 1)
                        ):
                            verified.add(gid)
                    return verified

                if match_success is None:
                    match_success, _ = self._latest_match_manifests_pyiceberg(
                        league, season, success_only=True
                    )
                if matches_pairs is None:
                    matches_pairs = {
                        (int(r["game_id"]), str(r["_game_batch_id"]))
                        for r in self._scan_projected(
                            "whoscored_matches",
                            ("game_id", "_game_batch_id"),
                            scope_filter=scope_filter,
                        )
                        if r.get("game_id") is not None
                        and r.get("_game_batch_id") is not None
                    }
                target_pairs = {
                    (int(r["game_id"]), str(r[bcol]))
                    for r in rows
                    if r.get("game_id") is not None and r.get(bcol) is not None
                }
                verified = set()
                for gid, m in match_success.items():
                    bid = str(m["batch_id"])
                    if (gid, bid) in matches_pairs and (gid, bid) in target_pairs:
                        verified.add(gid)
                return verified

            def _audit_py(
                tables: Sequence[str], *, rescan: bool
            ) -> tuple[
                dict[str, tuple[int, int, int]], dict[str, set[int]]
            ]:
                counts_out: dict[str, tuple[int, int, int]] = {}
                verified_out: dict[str, set[int]] = {}
                for tbl in tables:
                    bcol = _LEGACY_SCOPE_TABLE_BATCH_COLUMNS[tbl]
                    rows = (
                        self._scan_projected(
                            tbl, ("game_id", bcol), scope_filter=scope_filter
                        )
                        if rescan
                        else scanned_by_table[tbl]
                    )
                    ver = _verified_games_for(tbl, rows)
                    verified_out[tbl] = ver
                    leg_total = 0
                    rep_total = 0
                    v2_total = 0
                    for r in rows:
                        if r.get(bcol) is None:
                            leg_total += 1
                            if (
                                r.get("game_id") is not None
                                and int(r["game_id"]) in ver
                            ):
                                rep_total += 1
                        else:
                            v2_total += 1
                    counts_out[tbl] = (leg_total, rep_total, v2_total)
                return counts_out, verified_out

            before, verified_by_tbl = _audit_py(candidates, rescan=False)
            to_delete = [
                tbl for tbl in candidates if before.get(tbl, (0, 0, 0))[1] > 0
            ]
            if dry_run or not to_delete:
                return {
                    tbl: {
                        "legacy_before": before[tbl][0],
                        "replaceable": before[tbl][1],
                        "deleted": 0,
                        "legacy_after": before[tbl][0],
                        "v2_rows": before[tbl][2],
                    }
                    for tbl in candidates
                    if dry_run or before[tbl][1] > 0
                }

            for tbl in to_delete:
                bcol = _LEGACY_SCOPE_TABLE_BATCH_COLUMNS[tbl]
                ver_ids = sorted(verified_by_tbl[tbl])
                if not ver_ids:
                    continue
                self._delete_pyiceberg_rows(
                    tbl,
                    And(
                        EqualTo("league", league),
                        EqualTo("season", season),
                        IsNull(bcol),
                        In("game_id", ver_ids),
                    ),
                )

            after, _ = _audit_py(to_delete, rescan=True)
            summary: dict[str, dict[str, int]] = {}
            for tbl in to_delete:
                leg_before, rep_before, v2_before = before[tbl]
                leg_after, rep_after, v2_after = after[tbl]
                if v2_after < v2_before:
                    raise BatchConflict(
                        f"legacy cleanup {league}/{season}/{tbl} shrank V2 rows: "
                        f"before={v2_before}, after={v2_after}"
                    )
                if rep_after != 0:
                    raise BatchConflict(
                        f"legacy cleanup {league}/{season}/{tbl} left "
                        f"{rep_after} replaceable legacy rows"
                    )
                summary[tbl] = {
                    "legacy_before": leg_before,
                    "replaceable": rep_before,
                    "deleted": max(0, leg_before - leg_after),
                    "legacy_after": leg_after,
                    "v2_rows": v2_after,
                }
            return summary

    def cleanup_legacy_scope_matches(
        self,
        league: str,
        season: str,
        *,
        dry_run: bool = False,
        optimize: bool = False,
        retention_threshold: str = "7d",
    ) -> dict[str, dict[str, int]]:
        """Delete physical legacy match/preview rows superseded by verified V2 batches (#1482).

        Only ``whoscored_events`` / ``whoscored_lineups`` (``_game_batch_id IS NULL``)
        and ``whoscored_missing_players`` (``_preview_batch_id IS NULL``) contain
        pre-V2 rows.  Match tables are deleted only when the same
        ``(league, season, game_id)`` is published in
        ``whoscored_match_ingest_latest_success`` (``ws2-%``, non-null ``raw_uri``)
        and physically backed by ``whoscored_matches`` plus the target table.
        ``whoscored_missing_players`` rows are deleted only when superseded in
        ``whoscored_preview_ingest_latest_success`` (``wsp2-%``, non-null ``raw_uri``)
        with verified physical V2 rows (or an explicit zero-row ``missing_players_count = 0``
        V2 preview snapshot).  ``*_current`` views are untouched.
        """
        if optimize and not re.fullmatch(r"[1-9][0-9]*[dhms]", retention_threshold):
            raise ValueError(
                f"invalid Iceberg retention_threshold {retention_threshold!r}"
            )
        if self.uses_pyiceberg:
            return self._cleanup_legacy_scope_matches_pyiceberg(
                league, season, dry_run=dry_run
            )
        match_ready = self.trino.table_exists(
            self.schema, "whoscored_matches"
        ) and self.trino.table_exists(self.schema, MATCH_MANIFEST_TABLE)
        preview_ready = self.trino.table_exists(self.schema, PREVIEW_MANIFEST_TABLE)
        eligible_tables: list[str] = []
        if match_ready:
            for table in ("whoscored_events", "whoscored_lineups"):
                if self.trino.table_exists(self.schema, table):
                    eligible_tables.append(table)
        if preview_ready and self.trino.table_exists(
            self.schema, "whoscored_missing_players"
        ):
            eligible_tables.append("whoscored_missing_players")
        legacy_tables = tuple(eligible_tables)
        if not legacy_tables:
            return {}

        league_sql = _sql_string(league)
        season_sql = _sql_string(season)

        with self._commit_locks(
            (
                f"scope:{league}:{season}:legacy",
                f"scope:{league}:{season}:matches",
                f"scope:{league}:{season}:previews",
            )
        ):
            physical_selects = [
                f"SELECT {_sql_string(table)} AS table_name, COUNT(*) AS legacy_rows "
                f"FROM {self.catalog}.{self.schema}.{table} "
                f"WHERE league = {league_sql} AND season = {season_sql} "
                f"AND {_LEGACY_SCOPE_TABLE_BATCH_COLUMNS[table]} IS NULL"
                for table in legacy_tables
            ]
            physical_rows = self.trino.execute_query(
                " UNION ALL ".join(physical_selects)
            )
            physical_legacy = {
                str(row[0]): int(row[1])
                for row in physical_rows
                if int(row[1]) > 0
            }
            if not physical_legacy:
                return {}

            candidates = [t for t in legacy_tables if t in physical_legacy]

            def _verified_v2_games_sql(target_table: str) -> str:
                if target_table == "whoscored_missing_players":
                    return (
                        "SELECT m.game_id "
                        f"FROM {self.catalog}.{self.schema}.whoscored_preview_ingest_latest_success m "
                        f"WHERE m.league = {league_sql} AND m.season = {season_sql} "
                        "AND m.state = 'success' AND m.batch_id LIKE 'wsp2-%' "
                        "AND m.raw_uri IS NOT NULL "
                        "AND (m.missing_players_count = 0 "
                        "OR (COALESCE(m.missing_players_count, 0) > 0 AND ("
                        f"SELECT COUNT(*) FROM {self.catalog}.{self.schema}.whoscored_missing_players ev "
                        "WHERE ev.league = m.league AND ev.season = m.season "
                        "AND CAST(ev.game_id AS BIGINT) = m.game_id "
                        "AND ev._preview_batch_id = m.batch_id) >= m.missing_players_count) "
                        "OR (m.missing_players_count IS NULL AND EXISTS ("
                        f"SELECT 1 FROM {self.catalog}.{self.schema}.whoscored_missing_players ev "
                        "WHERE ev.league = m.league AND ev.season = m.season "
                        "AND CAST(ev.game_id AS BIGINT) = m.game_id "
                        "AND ev._preview_batch_id = m.batch_id)))"
                    )
                return (
                    "SELECT m.game_id "
                    f"FROM {self.catalog}.{self.schema}.whoscored_match_ingest_latest_success m "
                    f"JOIN {self.catalog}.{self.schema}.whoscored_matches v2m "
                    "ON v2m.league = m.league AND v2m.season = m.season "
                    "AND v2m.game_id = m.game_id AND v2m._game_batch_id = m.batch_id "
                    f"WHERE m.league = {league_sql} AND m.season = {season_sql} "
                    "AND m.state = 'success' AND m.batch_id LIKE 'ws2-%' "
                    "AND m.raw_uri IS NOT NULL "
                    f"AND EXISTS (SELECT 1 FROM {self.catalog}.{self.schema}.{target_table} ev "
                    "WHERE ev.league = m.league AND ev.season = m.season "
                    "AND CAST(ev.game_id AS BIGINT) = m.game_id "
                    "AND ev._game_batch_id = m.batch_id)"
                )

            def _audit_counts(tables: Sequence[str]) -> dict[str, tuple[int, int, int]]:
                parts = []
                for tbl in tables:
                    batch_col = _LEGACY_SCOPE_TABLE_BATCH_COLUMNS[tbl]
                    parts.append(
                        f"SELECT {_sql_string(tbl)} AS table_name, "
                        f"COUNT_IF({batch_col} IS NULL) AS legacy_total, "
                        f"COUNT_IF({batch_col} IS NULL "
                        f"AND CAST(game_id AS BIGINT) IN ({_verified_v2_games_sql(tbl)})) AS replaceable, "
                        f"COUNT_IF({batch_col} IS NOT NULL) AS v2_rows "
                        f"FROM {self.catalog}.{self.schema}.{tbl} "
                        f"WHERE league = {league_sql} AND season = {season_sql}"
                    )
                rows = self.trino.execute_query(" UNION ALL ".join(parts))
                return {
                    str(r[0]): (int(r[1]), int(r[2]), int(r[3]))
                    for r in rows
                }

            before = _audit_counts(candidates)
            to_delete = [
                tbl for tbl in candidates if before.get(tbl, (0, 0, 0))[1] > 0
            ]
            if dry_run or not to_delete:
                return {
                    tbl: {
                        "legacy_before": before[tbl][0],
                        "replaceable": before[tbl][1],
                        "deleted": 0,
                        "legacy_after": before[tbl][0],
                        "v2_rows": before[tbl][2],
                    }
                    for tbl in candidates
                    if dry_run or before[tbl][1] > 0
                }

            for tbl in to_delete:
                batch_col = _LEGACY_SCOPE_TABLE_BATCH_COLUMNS[tbl]
                self.trino._execute(
                    f"DELETE FROM {self.catalog}.{self.schema}.{tbl} "
                    f"WHERE league = {league_sql} AND season = {season_sql} "
                    f"AND {batch_col} IS NULL "
                    f"AND CAST(game_id AS BIGINT) IN ({_verified_v2_games_sql(tbl)})"
                )

            after = _audit_counts(to_delete)
            summary: dict[str, dict[str, int]] = {}
            for tbl in to_delete:
                leg_before, rep_before, v2_before = before[tbl]
                leg_after, rep_after, v2_after = after[tbl]
                if v2_after < v2_before:
                    raise BatchConflict(
                        f"legacy cleanup {league}/{season}/{tbl} shrank V2 rows: "
                        f"before={v2_before}, after={v2_after}"
                    )
                if rep_after != 0:
                    raise BatchConflict(
                        f"legacy cleanup {league}/{season}/{tbl} left "
                        f"{rep_after} replaceable legacy rows"
                    )
                summary[tbl] = {
                    "legacy_before": leg_before,
                    "replaceable": rep_before,
                    "deleted": max(0, leg_before - leg_after),
                    "legacy_after": leg_after,
                    "v2_rows": v2_after,
                }

            if optimize:
                trino_budget = getattr(self.trino, "budget", None)
                use_budget = isinstance(trino_budget, TrinoBudget)
                for tbl in to_delete:
                    commit_key = [f"commit:{self.catalog}.{self.schema}.{tbl}".lower()]
                    for maintenance_sql in (
                        f"ALTER TABLE {self.catalog}.{self.schema}.{tbl} EXECUTE optimize",
                        f"ALTER TABLE {self.catalog}.{self.schema}.{tbl} "
                        f"EXECUTE expire_snapshots(retention_threshold => '{retention_threshold}')",
                    ):
                        if use_budget:
                            with trino_budget.statement(
                                commit_key, rejected=_write_definitely_rejected
                            ):
                                self.trino._execute(maintenance_sql)
                        else:
                            self.trino._execute(maintenance_sql)
            return summary

    def _scope_winning_batch_counts(
        self,
        *,
        table: str,
        league: str,
        season: str,
        batch_id: str,
        expected: int,
    ) -> Optional[dict[str, int]]:
        if table in SCOPE_STAGE_FEED_TABLES:
            latest_manifest = self._latest_scope_table_manifest(
                league, season, table
            )
            if (
                not latest_manifest
                or str(latest_manifest.get("batch_id") or "") != batch_id
            ):
                return None
            return {batch_id: expected}
        by_group = self._latest_scope_batches_by_group(league, season)
        keep_expected: dict[str, int] = {}
        for manifest in by_group.values():
            bid = str(manifest.get("batch_id") or "")
            if not bid or not _json_has_key(
                manifest.get("entity_counts_json"), table
            ):
                continue
            if bid == batch_id:
                keep_expected[bid] = expected
            else:
                try:
                    raw_counts = json.loads(
                        str(manifest.get("entity_counts_json") or "{}")
                    )
                    keep_expected[bid] = int(raw_counts.get(table, 0))
                except (TypeError, ValueError):
                    keep_expected[bid] = 0
        if batch_id not in keep_expected:
            return None
        return keep_expected

    def _cleanup_superseded_scope_batches_pyiceberg(
        self,
        *,
        table: str,
        league: str,
        season: str,
        batch_id: str,
        expected: int,
    ) -> None:
        """Delete only committed scope batches displaced by current winners.

        Preserves legacy NULL ``_scope_batch_id`` rows, unpublished concurrent
        attempts, and sibling winning ``entity_group`` batches referenced by
        ``{table}_current``.
        """
        if not self.uses_pyiceberg:
            return
        from pyiceberg.expressions import And, EqualTo, In

        keep_expected = self._scope_winning_batch_counts(
            table=table,
            league=league,
            season=season,
            batch_id=batch_id,
            expected=expected,
        )
        if not keep_expected:
            return
        kept = self._scope_batch_count(
            table, league=league, season=season, batch_id=batch_id
        )
        if kept != expected:
            raise BatchConflict(
                f"scope batch {batch_id}/{table}: kept={kept}, expected={expected}"
            )
        manifest_rows = self._scan_projected(
            SCOPE_MANIFEST_TABLE,
            ("batch_id", "entity_counts_json"),
            scope_filter={
                "league": league,
                "season": season,
                "state": "success",
            },
        )
        superseded_batches = sorted(
            {
                str(r["batch_id"])
                for r in manifest_rows
                if r.get("batch_id")
                and str(r["batch_id"]) not in keep_expected
                and _json_has_key(r.get("entity_counts_json"), table)
            }
        )
        if not superseded_batches:
            return
        keep_now = self._scope_winning_batch_counts(
            table=table,
            league=league,
            season=season,
            batch_id=batch_id,
            expected=expected,
        )
        if not keep_now:
            return
        # Protect any sibling winner that rotated in between scans.
        protected_now = set(keep_now)
        superseded_batches = [
            bid for bid in superseded_batches if bid not in protected_now
        ]
        if not superseded_batches:
            return
        delete_expr = And(
            EqualTo("league", league),
            EqualTo("season", season),
            In("_scope_batch_id", superseded_batches),
        )
        if (
            self._count_pyiceberg_rows_streaming(
                table,
                delete_expr,
                field="_scope_batch_id",
                stop_after_one=True,
            )
            <= 0
        ):
            return
        self._delete_pyiceberg_rows(table, delete_expr)
        for keep_bid, keep_exp in keep_now.items():
            actual_kept = self._scope_batch_count(
                table, league=league, season=season, batch_id=keep_bid
            )
            if actual_kept != keep_exp:
                raise BatchConflict(
                    f"scope batch {keep_bid}/{table}: cleanup kept={actual_kept}, "
                    f"expected={keep_exp}"
                )

    def _cleanup_superseded_player_stage_batches(
        self, *, league: str, season: str, batch_id: str, expected: int
    ) -> None:
        """Delete only committed player batches displaced by this publication.

        The caller holds the scope commit lock and the player scope-table lock.
        Legacy rows and unpublished concurrent attempts are never candidates.
        """
        table = "whoscored_player_stage_stats"
        if self.uses_pyiceberg:
            self._cleanup_superseded_scope_batches_pyiceberg(
                table=table,
                league=league,
                season=season,
                batch_id=batch_id,
                expected=expected,
            )
            return

        latest_sql = (
            f"SELECT batch_id FROM {self._scope_manifest} "
            f"WHERE league = {_sql_string(league)} AND season = {_sql_string(season)} "
            f"AND state = 'success' AND {_scope_published_table_sql(table)} "
            "ORDER BY completed_at DESC, _ingested_at DESC, batch_id DESC LIMIT 1"
        )
        latest = self.trino.execute_query(latest_sql)
        if not latest or str(latest[0][0]) != batch_id:
            # An old idempotent retry must not clean the newer publication.
            return
        kept = self._scope_batch_count(
            table, league=league, season=season, batch_id=batch_id
        )
        if kept != expected:
            raise BatchConflict(
                f"scope batch {batch_id}/{table}: kept={kept}, expected={expected}"
            )
        self.trino._execute(
            f"DELETE FROM {self.catalog}.{self.schema}.{table} "
            f"WHERE league = {_sql_string(league)} AND season = {_sql_string(season)} "
            "AND _scope_batch_id IS NOT NULL "
            f"AND _scope_batch_id <> {_sql_string(batch_id)} "
            f"AND ({latest_sql}) = {_sql_string(batch_id)} "
            f"AND _scope_batch_id IN (SELECT batch_id FROM {self._scope_manifest} "
            f"WHERE league = {_sql_string(league)} AND season = {_sql_string(season)} "
            f"AND state = 'success' AND {_scope_published_table_sql(table)})"
        )
        kept = self._scope_batch_count(
            table, league=league, season=season, batch_id=batch_id
        )
        if kept != expected:
            raise BatchConflict(
                f"scope batch {batch_id}/{table}: cleanup kept={kept}, expected={expected}"
            )

    def _published_scope_game_rows(
        self,
        *,
        table: str,
        league: str,
        season: str,
        previous_filter: str,
        stage_feed_tables: Sequence[str] = (),
        entity_group: str = "",
    ) -> tuple[str, dict[str, int]]:
        """Batch id and rows per game of the latest published snapshot of ``table``."""
        if self.uses_pyiceberg:
            manifest_rows = self._scan_projected(
                SCOPE_MANIFEST_TABLE,
                (
                    "batch_id",
                    "entity_group",
                    "entity_counts_json",
                    "completed_at",
                    "_ingested_at",
                ),
                scope_filter={
                    "league": league,
                    "season": season,
                    "state": "success",
                },
            )
            if stage_feed_tables:
                matching = [
                    r
                    for r in manifest_rows
                    if any(
                        _json_has_key(r.get("entity_counts_json"), t)
                        for t in stage_feed_tables
                    )
                ]
            else:
                matching = [
                    r
                    for r in manifest_rows
                    if str(r.get("entity_group") or "") == entity_group
                ]
            if not matching:
                return "", {}
            best = max(
                matching,
                key=lambda r: (
                    _nl(r.get("completed_at")),
                    _nl(r.get("_ingested_at")),
                ),
            )
            batch_id = str(best.get("batch_id") or "")
            if not batch_id:
                return "", {}
            game_counts: dict[str, int] = {}
            for r in self._scan_projected(
                table,
                ("game_id",),
                scope_filter={
                    "league": league,
                    "season": season,
                    "_scope_batch_id": batch_id,
                },
            ):
                gk = str(r.get("game_id"))
                game_counts[gk] = game_counts.get(gk, 0) + 1
            return batch_id, game_counts

        published = self.trino.execute_query(
            f"SELECT batch_id FROM {self._scope_manifest} "
            f"WHERE league = {_sql_string(league)} "
            f"AND season = {_sql_string(season)} "
            f"AND {previous_filter} AND state = 'success' "
            "ORDER BY completed_at DESC, _ingested_at DESC LIMIT 1"
        )
        batch_id = str(published[0][0]) if published and published[0] else ""
        if not batch_id:
            return "", {}
        counts = self.trino.execute_query(
            f"SELECT CAST(game_id AS varchar), CAST(COUNT(*) AS varchar) "
            f"FROM {self.catalog}.{self.schema}.{table} "
            f"WHERE league = {_sql_string(league)} "
            f"AND season = {_sql_string(season)} "
            f"AND _scope_batch_id = {_sql_string(batch_id)} GROUP BY game_id"
        )
        return batch_id, {str(game): int(number) for game, number in counts}

    def _shrunk_games_detail(
        self,
        old: Mapping[str, int],
        new_rows: Sequence[Mapping[str, Any]],
        *,
        limit: int = 20,
    ) -> str:
        """#2473: name the games whose row count dropped against ``old``.

        Diagnostics only: the answer never decides whether the guard fires.
        """
        new: dict[str, int] = {}
        for row in new_rows:
            if row.get("game_id") is not None:
                key = str(int(row["game_id"]))
                new[key] = new.get(key, 0) + 1
        dropped = sorted(
            (game, before, new.get(game, 0))
            for game, before in old.items()
            if new.get(game, 0) < before
        )
        if not dropped:
            return ""
        shown = ", ".join(
            f"{game}:{before}->{after}" for game, before, after in dropped[:limit]
        )
        if len(dropped) > limit:
            shown += f", (+{len(dropped) - limit} more)"
        return f"; games with fewer rows: [{shown}]"

    def _shrunk_game_counts(
        self,
        old: Mapping[str, int],
        new_rows: Sequence[Mapping[str, Any]],
    ) -> dict[int, tuple[int, int]]:
        """Per-game before/after of every published game that lost rows."""
        new: dict[str, int] = {}
        for row in new_rows:
            if row.get("game_id") is not None:
                key = str(int(row["game_id"]))
                new[key] = new.get(key, 0) + 1
        return {
            int(game): (before, new.get(game, 0))
            for game, before in old.items()
            if new.get(game, 0) < before
        }

    def _approved_scope_source_revision(
        self,
        *,
        table: str,
        league: str,
        season: str,
        published: tuple[str, Mapping[str, int]],
        new_rows: Sequence[Mapping[str, Any]],
    ) -> bool:
        """#2473: whether the no-shrink guard may accept one approved transition.

        The approval names the published snapshot being replaced and the single
        game whose rows the source removed. Every other game must keep at least
        its published rows. Any other difference leaves the guard in charge.
        """
        pin = _APPROVED_SCOPE_SOURCE_REVISION
        if (league, season, table) != pin["identity"]:
            return False
        batch_id, old = published
        game = str(pin["game_id"])
        new: dict[str, int] = {}
        for row in new_rows:
            if row.get("game_id") is None:
                return False
            key = str(int(row["game_id"]))
            new[key] = new.get(key, 0) + 1
        return (
            batch_id == pin["old_batch_id"]
            and sum(old.values()) == pin["old_count"]
            and old.get(game) == pin["game_before"]
            and new.get(game, 0) == pin["game_after"]
            and all(
                new.get(other, 0) >= before
                for other, before in old.items()
                if other != game
            )
        )

    @_lock_scope_commit
    def commit_scope_bundle(
        self,
        *,
        league: str,
        season: str,
        entity_group: str,
        datasets: Mapping[str, Sequence[Mapping[str, Any]]],
        distinct_keys: Mapping[str, str],
        payload_sha256: str,
        raw_uris: Sequence[str],
        source_empty: Iterable[str] = (),
        source_unavailable: Iterable[str] = (),
        feed_states: Optional[Mapping[str, str]] = None,
        feed_policy: Optional[str] = None,
        feed_checks: Optional[Mapping[str, Mapping[str, Any]]] = None,
        expected_previous_stage_batch_id: Optional[str] = None,
        require_schedule_game_ids: bool = False,
        checked_stage_ids: Optional[Iterable[int]] = None,
    ) -> str:
        """Publish multiple scope datasets through one logical commit point."""
        if not datasets:
            raise ValueError("scope commit requires at least one dataset")
        if not payload_sha256 or not raw_uris:
            raise ValueError("scope commit requires raw identity")
        allowed = SCOPE_DATASET_TABLES
        if feed_policy is not None and feed_policy != STAGE_XG_FEED_POLICY:
            raise ValueError(f"unsupported WhoScored feed policy {feed_policy!r}")
        if feed_policy == STAGE_XG_FEED_POLICY and set(datasets) - set(
            STAGE_XG_CATEGORIES
        ):
            raise ValueError("xg-only-v1 supports only team/player stage statistics")
        normalized_feed_checks: dict[str, dict[str, Any]] = {}
        for raw_stage_id, check in (feed_checks or {}).items():
            stage_id = str(raw_stage_id)
            if not stage_id.isdecimal() or str(int(stage_id)) != stage_id:
                raise ValueError(f"invalid WhoScored feed check stage id {stage_id!r}")
            checked_at = check.get("checked_at")
            final = check.get("final")
            try:
                checked_time = datetime.fromisoformat(
                    str(checked_at).replace("Z", "+00:00")
                )
            except ValueError as exc:
                raise ValueError(
                    "feed checked_at must be an ISO UTC timestamp"
                ) from exc
            if checked_time.utcoffset() != timedelta(0) or not isinstance(
                checked_at, str
            ):
                raise ValueError("feed checked_at must be an ISO UTC timestamp")
            if not isinstance(final, bool) or set(check) != {"checked_at", "final"}:
                raise ValueError("feed check requires checked_at and boolean final")
            normalized_feed_checks[stage_id] = {
                "checked_at": checked_at,
                "final": final,
            }
        explicit_empty = set(source_empty)
        unavailable = set(source_unavailable)
        unknown_states = (explicit_empty | unavailable) - set(datasets)
        if unknown_states:
            raise ValueError(
                "scope dataset states reference unknown tables: "
                + ", ".join(sorted(unknown_states))
            )
        normalized_feed_states: dict[str, str] = {}
        for raw_key, raw_status in (feed_states or {}).items():
            key = str(raw_key)
            status = str(raw_status)
            if (
                not key
                or len(key) > 200
                or re.fullmatch(r"[A-Za-z0-9:_-]+", key) is None
            ):
                raise ValueError(f"unsafe WhoScored source feed key {key!r}")
            if status not in {"available", "empty", "not_available"}:
                raise ValueError(
                    f"WhoScored source feed {key!r} has invalid status {status!r}"
                )
            normalized_feed_states[key] = status
        dataset_states: dict[str, Any] = {
            table: (
                "empty"
                if table in explicit_empty
                else "not_available"
                if table in unavailable
                else "available"
            )
            for table in datasets
        }
        if normalized_feed_states:
            dataset_states["__feeds__"] = dict(sorted(normalized_feed_states.items()))
        if feed_policy is not None:
            dataset_states["__feed_policy__"] = feed_policy
        if feed_checks is not None:
            dataset_states["__feed_checks__"] = dict(
                sorted(normalized_feed_checks.items())
            )
        if checked_stage_ids is not None:
            checked_stage_ids = sorted({int(sid) for sid in checked_stage_ids})
            if ("whoscored_schedule" not in datasets or not checked_stage_ids
                    or any(sid <= 0 for sid in checked_stage_ids)):
                raise ValueError("checked stages require a schedule and positive stage ids")
            dataset_states["__checked_stage_ids__"] = checked_stage_ids
        row_sources: dict[str, Iterable[Mapping[str, Any]]] = {}
        counts: dict[str, int] = {}
        schema_fields: dict[str, list[str]] = {}
        for table, source_rows in datasets.items():
            if table not in allowed:
                raise ValueError(f"unsupported WhoScored business table {table!r}")
            key = distinct_keys.get(table)
            if not key or not key.replace("_", "").isalnum():
                raise ValueError(f"{table} requires a safe distinct key")
            try:
                row_count = len(source_rows)
            except TypeError as exc:
                raise ValueError(
                    f"{table} rows must be bounded and re-iterable"
                ) from exc
            if not row_count and table not in explicit_empty | unavailable:
                raise ValueError(
                    f"{table} is empty without an explicit source_empty state"
                )
            if isinstance(source_rows, WhoScoredScopeRowSpool):
                if (
                    source_rows.table != table
                    or source_rows.league != str(league)
                    or source_rows.season != str(season)
                ):
                    raise ValueError(f"{table} spool identity does not match commit")
                if row_count and key != "entity_key":
                    raise ValueError(
                        f"{table} spool supports only its entity_key contract"
                    )
                columns = set(source_rows.columns)
                if row_count and key not in columns:
                    raise ValueError(f"{table} lacks distinct key {key!r}")
            else:
                columns: set[str] = set()
                distinct_values: set[str] = set()
                observed = 0
                for source in source_rows:
                    row = dict(source)
                    observed += 1
                    columns.update(str(column) for column in row)
                    for column, expected in (
                        ("league", league),
                        ("season", season),
                    ):
                        value = row.get(column)
                        if value is not None and str(value) != str(expected):
                            raise ValueError(
                                f"{table} contains {column}={value!r} outside "
                                f"{expected!r}"
                            )
                    if key not in row:
                        raise ValueError(f"{table} lacks distinct key {key!r}")
                    value = row[key]
                    if value is None:
                        raise ValueError(f"{table}.{key} contains nulls")
                    normalized = str(value)
                    if normalized in distinct_values:
                        raise ValueError(f"{table}.{key} contains duplicates")
                    distinct_values.add(normalized)
                if observed != row_count:
                    raise ValueError(
                        f"{table} changed cardinality while validating: "
                        f"len={row_count}, iterated={observed}"
                    )
            schema_fields[table] = sorted(columns)
            counts[table] = row_count
            row_sources[table] = source_rows

        if require_schedule_game_ids:
            if "whoscored_schedule" not in row_sources:
                raise ValueError("schedule ID preservation requires a schedule dataset")
            published = self._published_schedule_game_ids(league, season)
            observed_ids = {int(row["game_id"]) for row in row_sources["whoscored_schedule"]}
            missing = published - observed_ids
            if missing:
                raise ScheduleCompletenessError(
                    new_count=counts["whoscored_schedule"], old_count=len(published),
                    missing_game_ids=missing,
                )

        identity_fields = {
            "league": league,
            "season": season,
            "entity_group": entity_group,
            "payload_sha256": payload_sha256,
            "parser_version": PARSER_VERSION,
            "feed_states": normalized_feed_states,
        }
        if feed_policy is not None:
            identity_fields["feed_policy"] = feed_policy
        if feed_checks is not None:
            identity_fields["feed_checks"] = normalized_feed_checks
        if checked_stage_ids is not None:
            identity_fields["checked_stage_ids"] = checked_stage_ids
        identity = self._canonical_json(identity_fields)
        batch_id = "wss2-" + hashlib.sha256(identity.encode("utf-8")).hexdigest()
        if self.uses_pyiceberg:
            already_scanned = self._scan_projected(
                SCOPE_MANIFEST_TABLE,
                ("entity_counts_json", "dataset_states_json", "completed_at"),
                scope_filter={
                    "league": league,
                    "season": season,
                    "entity_group": entity_group,
                    "batch_id": batch_id,
                    "state": "success",
                },
            )
            if already_scanned:
                best_already = max(
                    already_scanned,
                    key=lambda r: _nl(r.get("completed_at")),
                )
                already = [
                    (
                        best_already.get("entity_counts_json"),
                        best_already.get("dataset_states_json"),
                    )
                ]
            else:
                already = []
        else:
            already = self.trino.execute_query(
                f"SELECT entity_counts_json, dataset_states_json FROM {self._scope_manifest} "
                f"WHERE league = {_sql_string(league)} "
                f"AND season = {_sql_string(season)} "
                f"AND entity_group = {_sql_string(entity_group)} "
                f"AND batch_id = {_sql_string(batch_id)} AND state = 'success' "
                "ORDER BY completed_at DESC LIMIT 1"
            )
        if already:
            stored = json.loads(str(already[0][0]))
            if stored != counts:
                raise BatchConflict(
                    f"scope batch {batch_id} counts: manifest={stored}, parser={counts}"
                )
            stored_states = json.loads(str(already[0][1]))
            if stored_states != dataset_states:
                raise BatchConflict(
                    f"scope batch {batch_id} states: manifest={stored_states}, "
                    f"parser={dataset_states}"
                )
            for table, expected in counts.items():
                physical = self._scope_batch_count(
                    table, league=league, season=season, batch_id=batch_id
                )
                if physical != expected:
                    raise BatchConflict(
                        f"scope batch {batch_id}/{table}: physical={physical}, "
                        f"manifest={expected}"
                    )
            player_xg_cleaned = (
                feed_policy == STAGE_XG_FEED_POLICY
                and "whoscored_player_stage_stats" in counts
            )
            if player_xg_cleaned:
                with self._commit_locks(("scope-table:whoscored_player_stage_stats",)):
                    self._cleanup_superseded_player_stage_batches(
                        league=league,
                        season=season,
                        batch_id=batch_id,
                        expected=counts["whoscored_player_stage_stats"],
                    )
            if self.uses_pyiceberg:
                for tbl, exp_cnt in counts.items():
                    if player_xg_cleaned and tbl == "whoscored_player_stage_stats":
                        continue
                    with self._commit_locks((f"scope-table:{tbl}",)):
                        self._cleanup_superseded_scope_batches_pyiceberg(
                            table=tbl,
                            league=league,
                            season=season,
                            batch_id=batch_id,
                            expected=exp_cnt,
                        )
            return batch_id

        if expected_previous_stage_batch_id is not None:
            previous_stage_snapshot = self.latest_stage_feed_snapshot(league, season)
            actual_previous = (
                previous_stage_snapshot["batch_id"] if previous_stage_snapshot else ""
            )
            if actual_previous != expected_previous_stage_batch_id:
                raise BatchConflict(
                    f"scope stage snapshot changed: expected="
                    f"{expected_previous_stage_batch_id!r}, actual={actual_previous!r}"
                )

        stage_feed_tables = sorted(SCOPE_STAGE_FEED_TABLES & set(counts))
        previous_filter = (
            "("
            + " OR ".join(_scope_published_table_sql(t) for t in stage_feed_tables)
            + ")"
            if stage_feed_tables
            else f"entity_group = {_sql_string(entity_group)}"
        )
        if self.uses_pyiceberg:
            prev_scanned = self._scan_projected(
                SCOPE_MANIFEST_TABLE,
                (
                    "entity_group",
                    "entity_counts_json",
                    "completed_at",
                    "_ingested_at",
                ),
                scope_filter={
                    "league": league,
                    "season": season,
                    "state": "success",
                },
            )
            if stage_feed_tables:
                prev_matching = [
                    r
                    for r in prev_scanned
                    if any(
                        _json_has_key(r.get("entity_counts_json"), t)
                        for t in stage_feed_tables
                    )
                ]
            else:
                prev_matching = [
                    r
                    for r in prev_scanned
                    if str(r.get("entity_group") or "") == entity_group
                ]
            if prev_matching:
                best_prev = max(
                    prev_matching,
                    key=lambda r: (
                        _nl(r.get("completed_at")),
                        _nl(r.get("_ingested_at")),
                    ),
                )
                previous_rows = [(best_prev.get("entity_counts_json"),)]
            else:
                previous_rows = []
        else:
            previous_rows = self.trino.execute_query(
                f"SELECT entity_counts_json FROM {self._scope_manifest} "
                f"WHERE league = {_sql_string(league)} "
                f"AND season = {_sql_string(season)} "
                f"AND {previous_filter} AND state = 'success' "
                "ORDER BY completed_at DESC, _ingested_at DESC LIMIT 1"
            )
        previous = json.loads(str(previous_rows[0][0])) if previous_rows else {}
        if feed_policy == STAGE_XG_FEED_POLICY:
            self._guard_stage_xg_completeness(
                league=league, season=season, row_sources=row_sources
            )
        for table, new_count in counts.items():
            old_count = int(previous.get(table, 0))
            # WhoScored scope batches are complete snapshots.  Neither an
            # apparently authoritative empty response nor a small percentage
            # drop is sufficient evidence to hide rows that were already
            # published.  Corrections that genuinely remove source rows must
            # be replayed explicitly after review instead of being accepted by
            # an unattended daily run.
            if (
                table not in SCOPE_SHRINKABLE_DATASET_TABLES
                and not (
                    feed_policy == STAGE_XG_FEED_POLICY and table in STAGE_XG_CATEGORIES
                )
                and old_count
                and new_count < old_count
            ):
                if table == "whoscored_schedule":
                    raise ScheduleCompletenessError(new_count=new_count, old_count=old_count)
                published: Optional[tuple[str, dict[str, int]]] = None
                if table in SCOPE_GAME_ROW_TABLES:
                    try:
                        published = self._published_scope_game_rows(
                            table=table,
                            league=league,
                            season=season,
                            previous_filter=previous_filter,
                            stage_feed_tables=stage_feed_tables,
                            entity_group=entity_group,
                        )
                    except Exception as exc:
                        logger.warning(
                            "WhoScored completeness guard detail unavailable for %s (%s)",
                            table,
                            type(exc).__name__,
                        )
                if published is not None and self._approved_scope_source_revision(
                    table=table,
                    league=league,
                    season=season,
                    published=published,
                    new_rows=row_sources.get(table, []),
                ):
                    pin = _APPROVED_SCOPE_SOURCE_REVISION
                    logger.info(
                        "approved source revision issue=%s league=%s season=%s table=%s "
                        "game=%s rows=%s->%s published_batch=%s",
                        pin["issue"],
                        league,
                        season,
                        table,
                        pin["game_id"],
                        pin["game_before"],
                        pin["game_after"],
                        pin["old_batch_id"],
                    )
                    continue
                detail = (
                    self._shrunk_games_detail(published[1], row_sources.get(table, []))
                    if published is not None and published[0]
                    else ""
                )
                if table == "whoscored_match_incidents":
                    # #WS-233-85: the typed error carries the published batch and
                    # the per-game diff so the caller can retain the published
                    # rows of games the source emptied instead of losing them.
                    raise IncidentsCompletenessError(
                        new_count=new_count,
                        old_count=old_count,
                        detail=detail,
                        published_batch_id=(
                            published[0] if published is not None else ""
                        ),
                        dropped_games=(
                            self._shrunk_game_counts(
                                published[1], row_sources.get(table, [])
                            )
                            if published is not None and published[0]
                            else {}
                        ),
                    )
                raise ValueError(
                    f"{table} completeness guard: new={new_count}, old={old_count}, "
                    f"published snapshot cannot shrink{detail}"
                )

        schema_fingerprint = hashlib.sha256(
            self._canonical_json(schema_fields).encode("utf-8")
        ).hexdigest()
        chunk_rows = scope_write_chunk_rows_from_env()
        for table, source_rows in row_sources.items():
            table_lock = (
                (f"scope-table:{table}",)
                if table in _SCOPE_BULK_ARROW_TABLES
                else ()
            )
            with self._commit_locks(table_lock):
                existing_count = self._scope_batch_count(
                    table, league=league, season=season, batch_id=batch_id
                )
                if existing_count == counts[table]:
                    continue
                if existing_count and (not self.uses_pyiceberg or not counts[table]):
                    # No success manifest references this exact batch (the early
                    # return above already handled that case). A previous chunked
                    # attempt therefore left a hidden physical orphan. Remove only
                    # that unpublished batch and replay it from deterministic raw
                    # inputs. The player table lock also serializes this DELETE
                    # with PyIceberg appends for other concurrently running scopes.
                    if self.uses_pyiceberg:
                        from pyiceberg.expressions import And, EqualTo

                        self._delete_pyiceberg_rows(
                            table,
                            And(
                                EqualTo("league", league),
                                EqualTo("season", season),
                                EqualTo("_scope_batch_id", batch_id),
                            ),
                        )
                    else:
                        self.trino._execute(
                            f"DELETE FROM {self.catalog}.{self.schema}.{table} "
                            f"WHERE league = {_sql_string(league)} "
                            f"AND season = {_sql_string(season)} "
                            f"AND _scope_batch_id = {_sql_string(batch_id)}"
                        )
                    remaining = self._scope_batch_count(
                        table, league=league, season=season, batch_id=batch_id
                    )
                    if remaining:
                        raise BatchConflict(
                            f"scope batch {batch_id}/{table} orphan cleanup left "
                            f"{remaining} rows"
                        )
                if not counts[table]:
                    continue
                pending: list[dict[str, Any]] = []
                chunk_idx = 0

                def write_pending() -> None:
                    nonlocal chunk_idx
                    if not pending:
                        return
                    frame = pd.DataFrame(pending)
                    # Pandas has already extracted the column arrays. Release
                    # the Python row dictionaries before normalization,
                    # metadata copies and Arrow conversion overlap in memory.
                    pending.clear()
                    frame["batch_schema_fingerprint"] = schema_fingerprint
                    frame["_scope_batch_id"] = batch_id
                    frame["_payload_sha256"] = payload_sha256
                    frame["_parser_version"] = PARSER_VERSION
                    frame["_entity_type"] = table.removeprefix("whoscored_")
                    for column in frame.columns:
                        if (
                            frame[column]
                            .map(lambda value: isinstance(value, (dict, list)))
                            .any()
                        ):
                            frame[column] = frame[column].map(
                                lambda value: (
                                    self._canonical_json(value)
                                    if isinstance(value, (dict, list))
                                    else value
                                )
                            )
                    normalized = self._normalise_frame_types(frame, table=table)
                    del frame
                    if self.uses_pyiceberg:
                        if chunk_idx == 0:
                            # First chunk atomically replaces any partial orphan
                            # for (league, season, _scope_batch_id) via replace_scope.
                            self._write_pyiceberg_table(
                                table,
                                normalized,
                                mode="replace_scope",
                                natural_key=(distinct_keys[table],),
                                scope_filter={
                                    "league": league,
                                    "season": season,
                                    "_scope_batch_id": batch_id,
                                },
                                min_replace_ratio=1e-12,
                                batch_id=batch_id,
                            )
                        else:
                            self._write_pyiceberg_table(
                                table,
                                normalized,
                                mode="append",
                                scope_filter={"league": league, "season": season},
                                batch_id=batch_id,
                            )
                    else:
                        self.writer.write_dataframe(
                            normalized,
                            database=self.schema,
                            table=table,
                            partition_spec=[
                                ("league", "identity"),
                                ("season", "identity"),
                            ],
                            source="whoscored",
                            bulk_arrow=(table in _SCOPE_BULK_ARROW_TABLES),
                        )
                    chunk_idx += 1

                written = 0
                for source in source_rows:
                    row = dict(source)
                    row["league"] = league
                    row["season"] = season
                    pending.append(row)
                    if len(pending) >= chunk_rows:
                        written += len(pending)
                        write_pending()
                if pending:
                    written += len(pending)
                    write_pending()
                if written != counts[table]:
                    raise BatchConflict(
                        f"scope batch {batch_id}/{table} iterator changed "
                        f"cardinality: wrote={written}, expected={counts[table]}"
                    )
                physical = self._scope_batch_count(
                    table, league=league, season=season, batch_id=batch_id
                )
                if physical != counts[table]:
                    raise BatchConflict(
                        f"scope batch {batch_id}/{table}: wrote={physical}, "
                        f"expected={counts[table]}"
                    )

        # All player-table publishers serialize the manifest commit with
        # cleanup, including callers using the older season policy.
        publish_lock = (
            ("scope-table:whoscored_player_stage_stats",)
            if "whoscored_player_stage_stats" in counts
            else ()
        )
        with self._commit_locks(publish_lock):
            now = _utc_now()
            scope_manifest_df = pd.DataFrame(
                [
                    {
                        "league": league,
                        "season": season,
                        "entity_group": entity_group,
                        "batch_id": batch_id,
                        "payload_sha256": payload_sha256,
                        "raw_uris_json": self._canonical_json(
                            sorted(set(raw_uris))
                        ),
                        "parser_version": PARSER_VERSION,
                        "state": "success",
                        "entity_counts_json": self._canonical_json(counts),
                        "dataset_states_json": self._canonical_json(dataset_states),
                        "schema_fingerprint": schema_fingerprint,
                        "started_at": now,
                        "completed_at": now,
                        "error": None,
                        "_entity_type": "scope_manifest",
                    }
                ]
            )
            if self.uses_pyiceberg:
                self._write_pyiceberg_table(
                    SCOPE_MANIFEST_TABLE,
                    scope_manifest_df,
                    mode="upsert_scope",
                    natural_key=(
                        "league",
                        "season",
                        "entity_group",
                        "batch_id",
                        "state",
                    ),
                    scope_filter={
                        "league": league,
                        "season": season,
                        "entity_group": entity_group,
                        "batch_id": batch_id,
                    },
                    batch_id=batch_id,
                )
            else:
                self.writer.write_dataframe(
                    scope_manifest_df,
                    database=self.schema,
                    table=SCOPE_MANIFEST_TABLE,
                    partition_spec=[("league", "identity"), ("season", "identity")],
                    source="whoscored",
                )
            player_xg_cleaned = (
                feed_policy == STAGE_XG_FEED_POLICY
                and "whoscored_player_stage_stats" in counts
            )
            if player_xg_cleaned:
                self._cleanup_superseded_player_stage_batches(
                    league=league,
                    season=season,
                    batch_id=batch_id,
                    expected=counts["whoscored_player_stage_stats"],
                )
        if self.uses_pyiceberg:
            for tbl, exp_cnt in counts.items():
                if player_xg_cleaned and tbl == "whoscored_player_stage_stats":
                    continue
                with self._commit_locks((f"scope-table:{tbl}",)):
                    self._cleanup_superseded_scope_batches_pyiceberg(
                        table=tbl,
                        league=league,
                        season=season,
                        batch_id=batch_id,
                        expected=exp_cnt,
                    )
        return batch_id

    def load_published_scope_incidents(
        self,
        *,
        league: str,
        season: str,
        batch_id: str,
        game_ids: Iterable[int],
    ) -> tuple[list[dict[str, Any]], list[str], str]:
        """Read the published incident rows of finished games from one batch.

        #WS-233-85: when the source empties the incidents of finished games
        that stay in the schedule, ``sync_schedule`` re-publishes these rows
        with its new snapshot so the completeness guard keeps its promise.
        Only the business columns of the physical contract are returned; the
        storage metadata of the published batch stays behind.
        """
        ids = sorted({int(value) for value in game_ids})
        if not batch_id or not ids:
            return [], [], ""
        columns = sorted(
            set(WHOSCORED_BUSINESS_COLUMN_CONTRACTS["whoscored_match_incidents"])
            - _SCOPE_STORAGE_COLUMNS.keys()
        )
        if self.uses_pyiceberg:
            manifests = self._scan_projected(
                SCOPE_MANIFEST_TABLE,
                ("payload_sha256", "raw_uris_json", "completed_at"),
                scope_filter={
                    "league": league,
                    "season": season,
                    "batch_id": batch_id,
                    "state": "success",
                },
            )
            if not manifests:
                return [], [], ""
            best = max(manifests, key=lambda r: _nl(r.get("completed_at")))
            payload_sha256 = str(best.get("payload_sha256") or "")
            try:
                raw_uris = [
                    str(uri)
                    for uri in json.loads(str(best.get("raw_uris_json") or "[]"))
                ]
            except (TypeError, ValueError):
                raw_uris = []
            id_set = set(ids)
            scanned = self._scan_projected(
                "whoscored_match_incidents",
                columns,
                scope_filter={
                    "league": league,
                    "season": season,
                    "_scope_batch_id": batch_id,
                },
            )
            retained = [
                {col: r.get(col) for col in columns}
                for r in scanned
                if r.get("game_id") is not None and int(r["game_id"]) in id_set
            ]
            return retained, raw_uris, payload_sha256

        manifest = self.trino.execute_query(
            f"SELECT payload_sha256, raw_uris_json FROM {self._scope_manifest} "
            f"WHERE league = {_sql_string(league)} "
            f"AND season = {_sql_string(season)} "
            f"AND batch_id = {_sql_string(batch_id)} AND state = 'success' "
            "ORDER BY completed_at DESC LIMIT 1"
        )
        if not manifest or not manifest[0]:
            return [], [], ""
        payload_sha256 = str(manifest[0][0] or "")
        try:
            raw_uris = [str(uri) for uri in json.loads(str(manifest[0][1] or "[]"))]
        except (TypeError, ValueError):
            raw_uris = []
        id_filter = ", ".join(str(value) for value in ids)
        rows = self.trino.execute_query(
            f"SELECT {', '.join(columns)} "
            f"FROM {self.catalog}.{self.schema}.whoscored_match_incidents "
            f"WHERE league = {_sql_string(league)} "
            f"AND season = {_sql_string(season)} "
            f"AND _scope_batch_id = {_sql_string(batch_id)} "
            f"AND game_id IN ({id_filter})"
        )
        retained = [
            {column: value for column, value in zip(columns, row)} for row in rows
        ]
        return retained, raw_uris, payload_sha256

    def list_preview_candidates(
        self,
        league: str,
        season: str,
        *,
        limit: Optional[int] = None,
        match_ids: Optional[Iterable[int]] = None,
        force_replay: bool = False,
        historical: bool = False,
        now: Optional[datetime] = None,
    ) -> list[dict[str, Any]]:
        """Return only unseen, parser-stale, or due-for-retry preview pages."""
        if limit is not None and int(limit) < 0:
            raise ValueError("preview candidate limit must be non-negative")
        limit_sql = f"LIMIT {int(limit)}" if limit is not None else ""
        explicit_ids = match_ids is not None
        ids = sorted({int(value) for value in (match_ids or ())})
        if explicit_ids and not ids:
            return []
        if force_replay and not ids:
            raise ValueError("preview force_replay requires explicit match_ids")
        if historical and force_replay:
            raise ValueError(
                "historical previews use journal policy, not force replay"
            )
        if self.uses_pyiceberg:
            moment = _naive_utc(now) or _utc_now()
            epoch = datetime(1970, 1, 1)
            id_set = set(ids)
            sched_rows = self._current_schedule_rows_pyiceberg(
                league,
                season,
                (
                    "game_id",
                    "game",
                    "date",
                    "home_team",
                    "away_team",
                    "has_preview",
                ),
            )
            if not sched_rows:
                return []
            latest_by_game = self._latest_preview_manifests_pyiceberg(
                league, season
            )
            min_window = moment - timedelta(hours=48)
            max_window = moment + timedelta(hours=3)
            hist_cutoff = moment - timedelta(days=7)
            refresh_grace = moment - timedelta(hours=3)
            refresh_cutoff = moment - timedelta(hours=PREVIEW_REFRESH_HOURS)
            candidates: list[dict[str, Any]] = []
            for s in sched_rows:
                if s.get("has_preview") is not True or s.get("game_id") is None:
                    continue
                gid = int(s["game_id"])
                if id_set and gid not in id_set:
                    continue
                kickoff = _naive_utc(s.get("date"))
                if historical:
                    if kickoff is None or not (kickoff < hist_cutoff):
                        continue
                elif not force_replay:
                    if kickoff is None or not (min_window <= kickoff <= max_window):
                        continue
                m = latest_by_game.get(gid)
                m_state = str(m.get("state") or "") if m is not None else ""
                force_refresh = bool(
                    m is not None
                    and m_state == "success"
                    and m.get("parser_version") == PARSER_VERSION
                    and kickoff is not None
                    and kickoff >= refresh_grace
                    and (_naive_utc(m.get("fetched_at")) or epoch) <= refresh_cutoff
                )
                if not force_replay:
                    ok = False
                    if m is None:
                        ok = True
                    elif m_state == "retryable":
                        if (_naive_utc(m.get("retry_after")) or epoch) <= moment:
                            ok = True
                    elif m_state == "success":
                        if m.get("parser_version") != PARSER_VERSION or force_refresh:
                            ok = True
                    elif m_state == "parse_failed":
                        if m.get("parser_version") != PARSER_VERSION:
                            ok = True
                    elif m_state == "not_available":
                        if m.get("availability_version") != MATCH_AVAILABILITY_VERSION:
                            ok = True
                    if not ok:
                        continue
                attempt_no = (
                    int(m.get("attempt_no") or 0) + 1
                    if (m is not None and m_state == "retryable")
                    else 1
                )
                candidates.append(
                    {
                        "game_id": gid,
                        "game": str(s.get("game") or ""),
                        "date": kickoff,
                        "home_team": s.get("home_team"),
                        "away_team": s.get("away_team"),
                        "attempt_no": attempt_no,
                        "force_refresh": force_refresh,
                    }
                )
            candidates.sort(
                key=lambda item: (
                    (1, epoch) if item["date"] is None else (0, item["date"]),
                    int(item["game_id"]),
                )
            )
            if limit is not None:
                candidates = candidates[: int(limit)]
            return candidates
        id_filter = (
            " AND CAST(s.game_id AS BIGINT) IN ("
            + ",".join(str(value) for value in ids)
            + ")"
            if ids
            else ""
        )
        time_filter = (
            "TRUE"
            if force_replay
            else """s.date BETWEEN CAST(
                    CURRENT_TIMESTAMP - INTERVAL '48' HOUR AS TIMESTAMP
                  ) AND CAST(
                    CURRENT_TIMESTAMP + INTERVAL '3' HOUR AS TIMESTAMP
                  )"""
        )
        if historical:
            if force_replay:
                raise ValueError("historical previews use journal policy, not force replay")
            time_filter = "s.date < CAST(CURRENT_TIMESTAMP - INTERVAL '7' DAY AS TIMESTAMP)"
        candidate_filter = (
            "TRUE"
            if force_replay
            else f"""
                    m.game_id IS NULL
                    OR (
                        m.state = 'retryable'
                        AND COALESCE(
                            m.retry_after, TIMESTAMP '1970-01-01 00:00:00'
                        ) <= CAST(CURRENT_TIMESTAMP AS TIMESTAMP)
                    )
                    OR (
                        m.state = 'success'
                        AND (
                            m.parser_version IS DISTINCT FROM
                                {_sql_string(PARSER_VERSION)}
                            OR (
                                m.parser_version = {_sql_string(PARSER_VERSION)}
                                AND s.date >= CAST(
                                    CURRENT_TIMESTAMP - INTERVAL '3' HOUR
                                    AS TIMESTAMP
                                )
                                AND COALESCE(
                                    m.fetched_at,
                                    TIMESTAMP '1970-01-01 00:00:00'
                                ) <= CAST(
                                CURRENT_TIMESTAMP - INTERVAL '{PREVIEW_REFRESH_HOURS}' HOUR
                                    AS TIMESTAMP
                                )
                            )
                        )
                    )
                    OR (
                        m.state = 'parse_failed'
                        AND m.parser_version IS DISTINCT FROM
                            {_sql_string(PARSER_VERSION)}
                    )
                    OR (
                        m.state = 'not_available'
                        AND m.availability_version IS DISTINCT FROM
                            {_sql_string(MATCH_AVAILABILITY_VERSION)}
                    )
        """
        )
        latest = f"{self.catalog}.{self.schema}.whoscored_preview_ingest_latest"
        rows = self.trino.execute_query(
            f"""
            WITH schedule AS (
                SELECT s.*, ROW_NUMBER() OVER (
                    PARTITION BY league, season, game_id
                    ORDER BY _ingested_at DESC
                ) rn
                FROM {self.catalog}.{self.schema}.whoscored_schedule_current s
                WHERE league = {_sql_string(league)}
                  AND season = {_sql_string(season)}
                  AND has_preview = TRUE
            )
            SELECT CAST(s.game_id AS BIGINT), s.game, s.date,
                   s.home_team, s.away_team,
                   CASE
                       WHEN m.state = 'retryable'
                       THEN COALESCE(m.attempt_no, 0) + 1
                       ELSE 1
                   END AS attempt_no,
                   CASE
                       WHEN m.state = 'success'
                        AND m.parser_version = {_sql_string(PARSER_VERSION)}
                        AND s.date >= CAST(
                            CURRENT_TIMESTAMP - INTERVAL '3' HOUR AS TIMESTAMP
                        )
                        AND COALESCE(
                            m.fetched_at, TIMESTAMP '1970-01-01 00:00:00'
                        ) <= CAST(
                            CURRENT_TIMESTAMP - INTERVAL '{PREVIEW_REFRESH_HOURS}' HOUR AS TIMESTAMP
                        )
                       THEN TRUE ELSE FALSE
                   END AS force_refresh
            FROM schedule s
            LEFT JOIN {latest} m
              ON m.league = s.league
             AND m.season = s.season
             AND m.game_id = CAST(s.game_id AS BIGINT)
            WHERE s.rn = 1
              AND s.game_id IS NOT NULL
              AND ({time_filter})
              AND ({candidate_filter})
              {id_filter}
            ORDER BY s.date, s.game_id
            {limit_sql}
            """
        )
        return [
            {
                "game_id": int(row[0]),
                "game": str(row[1]),
                "date": row[2],
                "home_team": row[3],
                "away_team": row[4],
                "attempt_no": int(row[5]),
                "force_refresh": bool(row[6]),
            }
            for row in rows
        ]

    def record_preview_failure(self, failure: PreviewFailure) -> Optional[str]:
        row, outcome = self.build_preview_failure_row(failure)
        self.write_preview_failure_rows([row])
        return outcome

    def build_preview_failure_row(self, failure: PreviewFailure) -> tuple[dict[str, Any], Optional[str]]:
        if failure.state not in {
            "retryable",
            "terminal",
            "parse_failed",
            "not_available",
        }:
            raise ValueError(f"unsupported preview failure state: {failure.state}")
        if failure.state == "retryable" and failure.retry_after is None:
            raise ValueError("retryable preview failure requires retry_after")
        if failure.state != "retryable" and failure.retry_after is not None:
            raise ValueError(f"{failure.state} preview failure cannot have retry_after")
        if int(failure.attempt_no) < 1:
            raise ValueError("preview failure attempt_no must be positive")
        if (
            failure.state == "not_available"
            and failure.raw_uri is None
            and failure.http_status not in {404, 410}
        ):
            raise ValueError(
                "not_available preview failure requires raw proof or HTTP 404/410"
            )
        outcome_batch_id = None
        if failure.state == "not_available":
            outcome_batch_id = deterministic_preview_not_available_batch_id(
                failure.game_id,
                league=failure.league,
                season=failure.season,
                failure_code=failure.failure_code,
                http_status=failure.http_status,
                payload_sha256=failure.payload_sha256,
                raw_uri=failure.raw_uri,
                parser_version=failure.parser_version,
                availability_version=failure.availability_version,
            )
        now = _utc_now()
        return {
            "league": failure.league,
            "season": failure.season,
            "game_id": int(failure.game_id),
            "game": failure.game,
            "kickoff": failure.kickoff,
            "batch_id": outcome_batch_id,
            "payload_sha256": failure.payload_sha256,
            "raw_uri": failure.raw_uri,
            "parser_version": failure.parser_version,
            "availability_version": failure.availability_version,
            "state": failure.state,
            "missing_players_count": None,
            "entity_counts_json": None,
            "dataset_statuses_json": None,
            "schema_fingerprint": None,
            "transport_mode": failure.transport_mode,
            "proxy_mode": failure.proxy_mode,
            "http_status": failure.http_status,
            "failure_code": failure.failure_code,
            "error": failure.error[:4000],
            "attempt_no": int(failure.attempt_no),
            "retry_after": failure.retry_after,
            "fetched_at": now,
            "completed_at": (None if failure.state == "retryable" else now),
            "direct_bytes": int(failure.direct_bytes),
            "paid_bytes": int(failure.paid_bytes),
            "_entity_type": "preview_manifest",
        }, outcome_batch_id

    def write_preview_failure_rows(self, rows: Sequence[Mapping[str, Any]]) -> None:
        if not rows:
            return
        df = pd.DataFrame(rows).astype({"http_status": "Int64"})
        if self.uses_pyiceberg:
            self._write_pyiceberg_table(PREVIEW_MANIFEST_TABLE, df, mode="append")
            return
        self.writer.write_dataframe(
            df,
            database=self.schema,
            table=PREVIEW_MANIFEST_TABLE,
            partition_spec=[("league", "identity"), ("season", "identity")],
            source="whoscored",
        )

    def _published_preview_datasets(self, commit: PreviewCommit) -> frozenset[str]:
        """Name the datasets this game already publishes with real rows.

        Only those can be hidden by a zero-row snapshot.  A dataset the source
        never renders for the game has nothing to hide — neither on its first
        snapshot nor on a replay of the very same page, which is what a resumed
        backfill chunk does.
        """

        identity = (commit.league, commit.season, int(commit.game_id))
        cached = self._published_preview_datasets_cache.get(identity)
        if cached is None:
            cached = frozenset()
            if self.uses_pyiceberg:
                if self._iceberg_table_exists(PREVIEW_MANIFEST_TABLE):
                    scanned = self._scan_projected(
                        PREVIEW_MANIFEST_TABLE,
                        (
                            "dataset_statuses_json",
                            "entity_counts_json",
                            "missing_players_count",
                            "completed_at",
                        ),
                        scope_filter={
                            "league": commit.league,
                            "season": commit.season,
                            "game_id": int(commit.game_id),
                            "state": "success",
                        },
                    )
                    if scanned:
                        best = max(
                            scanned, key=lambda r: _nl(r.get("completed_at"))
                        )
                        cached = self._preview_datasets_with_rows(
                            (
                                best.get("dataset_statuses_json"),
                                best.get("entity_counts_json"),
                                best.get("missing_players_count"),
                            )
                        )
            elif self.trino.table_exists(self.schema, PREVIEW_MANIFEST_TABLE):
                rows = self.trino.execute_query(
                    "SELECT dataset_statuses_json, entity_counts_json, "
                    f"missing_players_count FROM {self._preview_manifest} "
                    f"WHERE league = {_sql_string(commit.league)} "
                    f"AND season = {_sql_string(commit.season)} "
                    f"AND game_id = {int(commit.game_id)} "
                    "AND state = 'success' ORDER BY completed_at DESC LIMIT 1"
                )
                if rows:
                    cached = self._preview_datasets_with_rows(rows[0])
            self._published_preview_datasets_cache[identity] = cached
        return cached

    @staticmethod
    def _preview_datasets_with_rows(row: Sequence[Any]) -> frozenset[str]:
        statuses = json.loads(str(row[0])) if row[0] else {}
        if statuses:
            return frozenset(
                str(name)
                for name, status in statuses.items()
                if str(status) == "available"
            )
        # Snapshots published before dataset statuses existed only carry counts.
        counts = json.loads(str(row[1])) if row[1] else {}
        if not counts and row[2] is not None:
            counts = {"missing_players": int(row[2])}
        return frozenset(str(name) for name, count in counts.items() if int(count) > 0)

    def _prepare_preview_commit(
        self, commit: PreviewCommit
    ) -> tuple[dict[str, Sequence[Mapping[str, Any]]], dict[str, int], str]:
        if not commit.payload_sha256:
            raise ValueError("payload_sha256 is required for a preview commit")
        if not commit.raw_uri:
            raise ValueError("raw_uri is required for a preview commit")
        if int(commit.attempt_no) < 1:
            raise ValueError("preview commit attempt_no must be positive")
        identities: set[tuple[str, int]] = set()
        for row in commit.missing_players:
            for column, expected in (
                ("league", commit.league),
                ("season", commit.season),
                ("game_id", int(commit.game_id)),
            ):
                value = row.get(column)
                if value is not None and str(value) != str(expected):
                    raise ValueError(
                        f"preview rows contain {column}={value!r} outside {expected!r}"
                    )
            player_id = row.get("player_id")
            if player_id is None:
                raise ValueError("preview row has null player_id")
            identity = (str(row.get("team") or ""), int(player_id))
            if identity in identities:
                raise ValueError(
                    f"preview rows contain duplicate team/player identity {identity!r}"
                )
            identities.add(identity)

        datasets: dict[str, Sequence[Mapping[str, Any]]] = {
            "missing_players": commit.missing_players,
        }
        for name, rows in commit.datasets.items():
            if name not in PREVIEW_DATASET_TABLES:
                raise ValueError(f"unsupported preview dataset {name!r}")
            if name == "missing_players":
                if self._canonical_json(list(rows)) != self._canonical_json(
                    list(commit.missing_players)
                ):
                    raise ValueError("duplicate missing_players datasets disagree")
                continue
            datasets[name] = rows
        statuses = {
            str(name): str(value) for name, value in commit.dataset_statuses.items()
        }
        if set(statuses) != set(datasets):
            raise ValueError(
                f"preview {commit.game_id} dataset statuses must cover exactly "
                f"{sorted(datasets)}; got {sorted(statuses)}"
            )
        for name, rows in datasets.items():
            status = statuses[name]
            if status not in {"available", "empty", "not_available"}:
                raise ValueError(
                    f"preview {commit.game_id}/{name} has invalid status {status!r}"
                )
            if status == "not_available" and name in self._published_preview_datasets(
                commit
            ):
                raise ValueError(
                    f"preview {commit.game_id}/{name} is not available; refusing "
                    "to hide the previously published snapshot"
                )
            if status == "available" and not rows:
                raise ValueError(
                    f"preview {commit.game_id}/{name} is available but has no rows"
                )
            if status in {"empty", "not_available"} and rows:
                raise ValueError(
                    f"preview {commit.game_id}/{name} is {status} but has rows"
                )
        counts = {name: len(rows) for name, rows in datasets.items()}
        schema_fingerprint = (
            commit.schema_fingerprint
            or hashlib.sha256(
                self._canonical_json(
                    {
                        name: sorted({str(key) for row in rows for key in row.keys()})
                        for name, rows in datasets.items()
                    }
                ).encode("utf-8")
            ).hexdigest()
        )
        return datasets, counts, schema_fingerprint

    def validate_preview_commit(self, commit: PreviewCommit) -> None:
        """Reject an incomplete preview before it enters a multi-game batch."""

        self._prepare_preview_commit(commit)

    def _preview_physical_counts(
        self,
        table: str,
        batch_ids: Sequence[str],
        *,
        scopes: Optional[Sequence[tuple[str, str]]] = None,
    ) -> dict[str, int]:
        if not batch_ids:
            return {}
        if self.uses_pyiceberg:
            if not self._iceberg_table_exists(table):
                return {}
            wanted = set(batch_ids)
            counts: dict[str, int] = {}
            if scopes:
                for league, season in dict.fromkeys(scopes):
                    for r in self._scan_projected(
                        table,
                        ("_preview_batch_id",),
                        scope_filter={"league": league, "season": season},
                    ):
                        bid = r.get("_preview_batch_id")
                        if bid in wanted:
                            sbid = str(bid)
                            counts[sbid] = counts.get(sbid, 0) + 1
            else:
                for r in self._scan_projected(table, ("_preview_batch_id",)):
                    bid = r.get("_preview_batch_id")
                    if bid in wanted:
                        sbid = str(bid)
                        counts[sbid] = counts.get(sbid, 0) + 1
            return counts
        if not self.trino.table_exists(self.schema, table):
            return {}
        values = ",".join(_sql_string(value) for value in batch_ids)
        rows = self.trino.execute_query(
            f"SELECT _preview_batch_id, COUNT(*) FROM "
            f"{self.catalog}.{self.schema}.{table} "
            f"WHERE _preview_batch_id IN ({values}) GROUP BY _preview_batch_id"
        )
        return {str(row[0]): int(row[1]) for row in rows}

    @_lock_commit_sequence
    def commit_previews(self, commits: Sequence[PreviewCommit]) -> tuple[str, ...]:
        """Batch physical preview tables and atomically publish each game.

        Each dataset is appended at most once for the whole chunk.  The one
        manifest frame is written only after every per-game physical count has
        been verified, so complete orphan batches are resumable and partial
        batches fail closed.  A successful zero-row snapshot is represented by
        its manifest and hides an older non-empty snapshot without a DELETE.
        """
        ordered = tuple(commits)
        if not ordered:
            return ()
        seen: set[tuple[str, str, int]] = set()
        prepared: dict[
            str,
            tuple[
                PreviewCommit,
                dict[str, Sequence[Mapping[str, Any]]],
                dict[str, int],
                str,
            ],
        ] = {}
        for commit in ordered:
            identity = (commit.league, commit.season, int(commit.game_id))
            if identity in seen:
                raise ValueError(f"duplicate preview commit {identity}")
            seen.add(identity)
            datasets, counts, fingerprint = self._prepare_preview_commit(commit)
            if commit.batch_id in prepared:
                raise BatchConflict(f"preview batch id collision {commit.batch_id}")
            prepared[commit.batch_id] = (commit, datasets, counts, fingerprint)

        batch_ids = list(prepared)
        preview_scopes = tuple(
            dict.fromkeys((c.league, c.season) for c in ordered)
        )
        if self.uses_pyiceberg:
            wanted_batches = set(batch_ids)
            manifest_rows = []
            for lg, sn in preview_scopes:
                for r in self._scan_projected(
                    PREVIEW_MANIFEST_TABLE,
                    ("batch_id", "missing_players_count", "entity_counts_json"),
                    scope_filter={"league": lg, "season": sn, "state": "success"},
                ):
                    if r.get("batch_id") in wanted_batches:
                        manifest_rows.append(
                            (
                                r["batch_id"],
                                r.get("missing_players_count"),
                                r.get("entity_counts_json"),
                                1,
                            )
                        )
        else:
            quoted = ",".join(_sql_string(value) for value in batch_ids)
            manifest_rows = self.trino.execute_query(
                "SELECT batch_id, missing_players_count, entity_counts_json, "
                f"COUNT(*) FROM {self._preview_manifest} "
                f"WHERE batch_id IN ({quoted}) AND state = 'success' "
                "GROUP BY batch_id, missing_players_count, entity_counts_json"
            )
        manifests: dict[str, dict[str, int]] = {}
        for row in manifest_rows:
            batch_id = str(row[0])
            counts = (
                json.loads(str(row[2])) if row[2] else {"missing_players": int(row[1])}
            )
            if batch_id in manifests and manifests[batch_id] != counts:
                raise BatchConflict(f"conflicting preview manifest {batch_id}")
            manifests[batch_id] = counts

        names = sorted(
            {name for _, datasets, _, _ in prepared.values() for name in datasets}
        )
        physical = {
            name: (
                self._preview_physical_counts(
                    PREVIEW_DATASET_TABLES[name],
                    batch_ids,
                    scopes=preview_scopes,
                )
                if self.uses_pyiceberg
                else self._preview_physical_counts(
                    PREVIEW_DATASET_TABLES[name], batch_ids
                )
            )
            for name in names
        }
        frames: dict[str, list[dict[str, Any]]] = {name: [] for name in names}
        for batch_id, (commit, datasets, counts, fingerprint) in prepared.items():
            if batch_id in manifests and manifests[batch_id] != counts:
                raise BatchConflict(
                    f"preview manifest {batch_id}: stored={manifests[batch_id]}, "
                    f"parser={counts}"
                )
            for name, rows in datasets.items():
                existing = physical[name].get(batch_id, 0)
                expected = counts[name]
                if batch_id in manifests and existing != expected:
                    raise BatchConflict(
                        f"committed preview {batch_id}/{name}: "
                        f"manifest={expected}, physical={existing}, parser={expected}"
                    )
                if existing == expected:
                    continue
                if existing:
                    raise BatchConflict(
                        f"preview {batch_id}/{name} has partial physical batch "
                        f"{existing}/{expected}"
                    )
                for source in rows:
                    row = dict(source)
                    row.update(
                        {
                            "league": commit.league,
                            "season": commit.season,
                            "game": commit.game,
                            "game_id": int(commit.game_id),
                            "_preview_batch_id": batch_id,
                            "_payload_sha256": commit.payload_sha256,
                            "_parser_version": commit.parser_version,
                            "_entity_type": name,
                            "batch_schema_fingerprint": fingerprint,
                        }
                    )
                    for key, value in tuple(row.items()):
                        if isinstance(value, (dict, list)):
                            row[key] = self._canonical_json(value)
                    frames[name].append(row)

        for name, rows in frames.items():
            if not rows:
                continue
            norm_df = self._normalise_frame_types(
                pd.DataFrame(rows), table=PREVIEW_DATASET_TABLES[name]
            )
            if self.uses_pyiceberg:
                self._write_pyiceberg_table(
                    PREVIEW_DATASET_TABLES[name], norm_df, mode="append"
                )
            else:
                self.writer.write_dataframe(
                    norm_df,
                    database=self.schema,
                    table=PREVIEW_DATASET_TABLES[name],
                    partition_spec=[("league", "identity"), ("season", "identity")],
                    source="whoscored",
                )

        verified = {
            name: (
                self._preview_physical_counts(
                    PREVIEW_DATASET_TABLES[name],
                    batch_ids,
                    scopes=preview_scopes,
                )
                if self.uses_pyiceberg
                else self._preview_physical_counts(
                    PREVIEW_DATASET_TABLES[name], batch_ids
                )
            )
            for name in names
        }
        now = _utc_now()
        # The same raw payload may be revisited intentionally after the
        # bounded preview refresh cadence.  Advance the success observation in
        # that case (or after a newer failure), but keep an immediate Airflow
        # retry idempotent instead of appending duplicate success manifests.
        historical_batches = {
            batch_id for batch_id in prepared if batch_id in manifests
        }
        latest_by_game: dict[tuple[str, str, int], Sequence[Any]] = {}
        if historical_batches:
            if self.uses_pyiceberg:
                hist_scopes = dict.fromkeys(
                    (commit.league, commit.season)
                    for batch_id, (commit, _, _, _) in prepared.items()
                    if batch_id in historical_batches
                )
                for lg, sn in hist_scopes:
                    for gid, m in self._latest_preview_manifests_pyiceberg(
                        lg, sn
                    ).items():
                        latest_by_game[(lg, sn, gid)] = (
                            lg,
                            sn,
                            gid,
                            m.get("batch_id"),
                            m.get("state"),
                            m.get("fetched_at"),
                        )
            else:
                wanted = " OR ".join(
                    "(league = "
                    f"{_sql_string(commit.league)} AND season = "
                    f"{_sql_string(commit.season)} AND game_id = {int(commit.game_id)})"
                    for batch_id, (
                        commit,
                        _datasets,
                        _counts,
                        _fingerprint,
                    ) in prepared.items()
                    if batch_id in historical_batches
                )
                latest_rows = self.trino.execute_query(
                    "SELECT league, season, game_id, batch_id, state, fetched_at FROM ("
                    "SELECT m.*, ROW_NUMBER() OVER ("
                    "PARTITION BY league, season, game_id "
                    "ORDER BY COALESCE(completed_at, fetched_at, _ingested_at) DESC, "
                    "COALESCE(batch_id, '') DESC, _batch_id DESC) AS rn "
                    f"FROM {self._preview_manifest} m WHERE {wanted}"
                    ") WHERE rn = 1"
                )
                latest_by_game = {
                    (str(row[0]), str(row[1]), int(row[2])): row
                    for row in latest_rows
                }
        refresh_cutoff = now - timedelta(hours=PREVIEW_REFRESH_HOURS)
        manifest_frame: list[dict[str, Any]] = []
        for batch_id, (commit, _datasets, counts, fingerprint) in prepared.items():
            for name, expected in counts.items():
                actual = verified[name].get(batch_id, 0)
                if actual != expected:
                    raise BatchConflict(
                        f"preview {batch_id}/{name}: "
                        f"physical={actual}, expected={expected}"
                    )
            latest = latest_by_game.get(
                (commit.league, commit.season, int(commit.game_id))
            )
            if latest is not None:
                latest_fetched_at = latest[5]
                if isinstance(latest_fetched_at, datetime):
                    if latest_fetched_at.tzinfo is not None:
                        latest_fetched_at = latest_fetched_at.astimezone(
                            timezone.utc
                        ).replace(tzinfo=None)
                else:
                    latest_fetched_at = None
                already_fresh = (
                    str(latest[4]) == "success"
                    and str(latest[3] or "") == batch_id
                    and latest_fetched_at is not None
                    and latest_fetched_at > refresh_cutoff
                )
                if already_fresh:
                    continue
            manifest_frame.append(
                {
                    "league": commit.league,
                    "season": commit.season,
                    "game_id": int(commit.game_id),
                    "game": commit.game,
                    "kickoff": commit.kickoff,
                    "batch_id": commit.batch_id,
                    "payload_sha256": commit.payload_sha256,
                    "raw_uri": commit.raw_uri,
                    "parser_version": commit.parser_version,
                    "availability_version": commit.availability_version,
                    "state": "success",
                    "missing_players_count": counts["missing_players"],
                    "entity_counts_json": self._canonical_json(counts),
                    "dataset_statuses_json": self._canonical_json(
                        commit.dataset_statuses
                    ),
                    "schema_fingerprint": fingerprint,
                    "transport_mode": commit.transport_mode,
                    "proxy_mode": commit.proxy_mode,
                    "http_status": int(commit.http_status),
                    "failure_code": None,
                    "error": None,
                    "attempt_no": int(commit.attempt_no),
                    "retry_after": None,
                    "fetched_at": commit.fetched_at or now,
                    "completed_at": now,
                    "direct_bytes": int(commit.direct_bytes),
                    "paid_bytes": int(commit.paid_bytes),
                    "_entity_type": "preview_manifest",
                }
            )
        if manifest_frame:
            if self.uses_pyiceberg:
                self._write_pyiceberg_table(
                    PREVIEW_MANIFEST_TABLE,
                    pd.DataFrame(manifest_frame),
                    mode="append",
                )
            else:
                self.writer.write_dataframe(
                    pd.DataFrame(manifest_frame),
                    database=self.schema,
                    table=PREVIEW_MANIFEST_TABLE,
                    partition_spec=[("league", "identity"), ("season", "identity")],
                    source="whoscored",
                )
            for row in manifest_frame:
                identity = (row["league"], row["season"], int(row["game_id"]))
                self._published_preview_datasets_cache[identity] = (
                    self._preview_datasets_with_rows(
                        (
                            row["dataset_statuses_json"],
                            row["entity_counts_json"],
                            row["missing_players_count"],
                        )
                    )
                )
        return tuple(commit.batch_id for commit in ordered)

    def _prepare_match_commit(
        self, commit: MatchCommit
    ) -> tuple[dict[str, Sequence[Mapping[str, Any]]], dict[str, int], str]:
        if int(commit.attempt_no) < 1:
            raise ValueError("match commit attempt_no must be positive")
        event_ids = [row.get("source_event_id") for row in commit.events]
        if any(value is None for value in event_ids):
            raise ValueError(f"game {commit.game_id} has null source_event_id")
        if any(
            isinstance(value, bool)
            or not isinstance(value, int)
            or value <= 0
            or value > 9_223_372_036_854_775_807
            for value in event_ids
        ):
            raise ValueError(
                f"game {commit.game_id} has invalid global source_event_id"
            )
        if len(event_ids) != len(set(event_ids)):
            raise ValueError(f"game {commit.game_id} has duplicate source_event_id")
        for row in commit.events:
            team_event_id = row.get("team_event_id")
            if team_event_id is None:
                if row.get("type") != "OffsideGiven":
                    raise ValueError(f"game {commit.game_id} has null team_event_id")
                continue
            if (
                isinstance(team_event_id, bool)
                or not isinstance(team_event_id, int)
                or team_event_id <= 0
            ):
                raise ValueError(f"game {commit.game_id} has invalid team_event_id")
        # The team-local counter is not an identity on its own -- the source
        # reuses it for distinct actions (#1080).  A source record is the
        # counter plus the Opta id, so the Opta id is load-bearing here and gets
        # the same null/range check as the two columns above: were it ever to
        # arrive missing, this key would silently collapse back to the pair and
        # bring the deadlock back under a new message.
        opta_event_ids = [row.get("opta_event_id") for row in commit.events]
        if any(
            value is None
            or isinstance(value, bool)
            or not isinstance(value, int)
            or value <= 0
            for value in opta_event_ids
        ):
            raise ValueError(f"game {commit.game_id} has invalid opta_event_id")
        record_keys = [
            (row.get("opta_event_id"), row.get("team_id"), row.get("team_event_id"))
            for row in commit.events
        ]
        if len(record_keys) != len(set(record_keys)):
            raise ValueError(
                f"game {commit.game_id} has duplicate source event records"
            )
        if bool(commit.lineups) != bool(commit.lineups_available):
            raise ValueError(
                f"game {commit.game_id} lineups_available disagrees with lineup rows"
            )

        completed = commit.schedule_status == 6 or (
            commit.schedule_status == 1
            and commit.kickoff is not None
            and commit.kickoff <= _utc_now() - MATCH_COMPLETION_GRACE
        )
        # ``is_opta`` from the schedule is false for every match (#1484), so it
        # stays metadata and does not switch this gate off.
        if completed:
            status = str(commit.dataset_statuses.get("events") or "")
            match_rows = tuple(commit.datasets.get("matches", ()))
            declared_duration = 90
            if match_rows and match_rows[0].get("expanded_max_minute") is not None:
                declared = int(match_rows[0]["expanded_max_minute"])
                if 1 <= declared <= MAX_DECLARED_MATCH_MINUTES:
                    declared_duration = declared
            event_minutes = [
                row.get("expanded_minute", row.get("minute"))
                for row in commit.events
                if row.get("expanded_minute", row.get("minute")) is not None
            ]
            max_minute = max((int(value) for value in event_minutes), default=-1)
            # Opta feeds contain on-ball actions, not merely goals/cards.  A
            # final match with a tiny prefix or no late-match event is a known
            # WhoScored partial-response failure (#915), never a valid empty.
            minimum_rows = max(20, declared_duration)
            minimum_max_minute = max(1, declared_duration - 15)
            if (
                status != "available"
                or len(commit.events) < minimum_rows
                or max_minute < minimum_max_minute
            ):
                raise WhoScoredTruncatedMatchError(
                    f"game {commit.game_id} has incomplete final Opta events: "
                    f"status={status or 'missing'}, rows={len(commit.events)}, "
                    f"max_minute={max_minute}, declared_duration={declared_duration}"
                )

        datasets: dict[str, Sequence[Mapping[str, Any]]] = {
            "events": commit.events,
            "lineups": commit.lineups,
        }
        for name, rows in commit.datasets.items():
            if name not in MATCH_DATASET_TABLES:
                raise ValueError(f"unsupported match dataset {name!r}")
            if name in {"events", "lineups"}:
                expected_rows = datasets[name]
                if self._canonical_json(list(rows)) != self._canonical_json(
                    list(expected_rows)
                ):
                    raise ValueError(f"duplicate {name} datasets disagree")
                continue
            datasets[name] = rows
        if "matches" in datasets and len(datasets["matches"]) != 1:
            raise ValueError(
                f"game {commit.game_id} must have exactly one match metadata row"
            )
        statuses = {
            str(name): str(value) for name, value in commit.dataset_statuses.items()
        }
        if set(statuses) != set(datasets):
            raise ValueError(
                f"game {commit.game_id} dataset statuses must cover exactly "
                f"{sorted(datasets)}; got {sorted(statuses)}"
            )
        for name, rows in datasets.items():
            status = statuses[name]
            if status not in {"available", "empty", "not_available"}:
                raise ValueError(
                    f"game {commit.game_id}/{name} has invalid status {status!r}"
                )
            if status == "available" and not rows:
                raise ValueError(
                    f"game {commit.game_id}/{name} is available but has no rows"
                )
            if status in {"empty", "not_available"} and rows:
                raise ValueError(
                    f"game {commit.game_id}/{name} has status {status} but has rows"
                )
        counts = {name: len(rows) for name, rows in datasets.items()}
        schema_fingerprint = (
            commit.schema_fingerprint
            or hashlib.sha256(
                self._canonical_json(
                    {
                        name: sorted({str(key) for row in rows for key in row.keys()})
                        for name, rows in datasets.items()
                    }
                ).encode("utf-8")
            ).hexdigest()
        )
        return datasets, counts, schema_fingerprint

    def validate_match_commit(self, commit: MatchCommit) -> None:
        """Run per-game completeness checks before adding it to a write batch."""

        self._prepare_match_commit(commit)

    @staticmethod
    def _is_completed_match(commit: MatchCommit) -> bool:
        return commit.schedule_status == 6 or (
            commit.schedule_status == 1
            and commit.kickoff is not None
            and commit.kickoff <= _utc_now() - MATCH_COMPLETION_GRACE
        )

    def _current_dataset_counts(
        self, commits: Sequence[MatchCommit]
    ) -> dict[tuple[str, str, int], dict[str, int]]:
        """Read prior committed counts without scanning physical history."""

        guarded = [commit for commit in commits if self._is_completed_match(commit)]
        if not guarded:
            return {}
        if self.uses_pyiceberg:
            rows = []
            by_scope: dict[tuple[str, str], set[int]] = {}
            for commit in guarded:
                by_scope.setdefault((commit.league, commit.season), set()).add(
                    int(commit.game_id)
                )
            for (lg, sn), gids in by_scope.items():
                success_by_game, _ = self._latest_match_manifests_pyiceberg(
                    lg, sn, success_only=True
                )
                for gid in gids:
                    m = success_by_game.get(gid)
                    if m is not None:
                        rows.append(
                            (
                                lg,
                                sn,
                                gid,
                                m.get("entity_counts_json"),
                                m.get("events_count"),
                                m.get("lineups_count"),
                            )
                        )
        else:
            values = ",".join(
                "("
                + ",".join(
                    (
                        _sql_string(commit.league),
                        _sql_string(commit.season),
                        str(int(commit.game_id)),
                    )
                )
                + ")"
                for commit in guarded
            )
            rows = self.trino.execute_query(
                "WITH wanted(league, season, game_id) AS (VALUES "
                f"{values}) SELECT m.league, m.season, m.game_id, "
                "m.entity_counts_json, m.events_count, m.lineups_count "
                "FROM wanted w JOIN "
                f"{self.catalog}.{self.schema}.whoscored_match_ingest_latest_success m "
                "ON m.league = w.league AND m.season = w.season "
                "AND m.game_id = w.game_id"
            )
        result: dict[tuple[str, str, int], dict[str, int]] = {}
        for league, season, game_id, payload, events_count, lineups_count in rows:
            try:
                counts = json.loads(str(payload)) if payload else {}
            except (TypeError, ValueError, json.JSONDecodeError) as exc:
                raise BatchConflict(
                    f"game {game_id} has invalid published entity_counts_json"
                ) from exc
            if not isinstance(counts, dict):
                raise BatchConflict(
                    f"game {game_id} has non-object published entity counts"
                )
            counts.setdefault("events", int(events_count or 0))
            counts.setdefault("lineups", int(lineups_count or 0))
            result[(str(league), str(season), int(game_id))] = {
                str(name): int(value) for name, value in counts.items()
            }
        return result

    def _approved_match_source_revision(
        self,
        commit: MatchCommit,
        datasets: Mapping[str, Sequence[Mapping[str, Any]]],
        counts: Mapping[str, int],
        previous: Mapping[str, int],
    ) -> bool:
        pin = _APPROVED_MATCH_SOURCE_REVISION
        if (
            (commit.league, commit.season, commit.game_id) != pin["identity"]
            or commit.game != pin["game"]
            or not self._is_completed_match(commit)
            or commit.payload_sha256 != pin["new_payload_sha256"]
            or commit.raw_uri != pin["new_raw_uri"]
            or commit.parser_version != pin["new_parser_version"]
            or commit.batch_id != pin["new_batch_id"]
            or previous != pin["old_counts"]
            or counts != pin["new_counts"]
            or dict(commit.dataset_statuses)
            != {name: "available" for name in pin["new_counts"]}
        ):
            return False
        try:
            canonical = {
                name: sorted(
                    json.dumps(
                        dict(row),
                        sort_keys=True,
                        separators=(",", ":"),
                        ensure_ascii=False,
                        allow_nan=False,
                    )
                    for row in rows
                )
                for name, rows in datasets.items()
            }
            encoded = json.dumps(
                canonical,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            ).encode("utf-8")
        except (TypeError, ValueError):
            return False
        if hashlib.sha256(encoded).hexdigest() != pin["rows_sha256"]:
            return False

        # Query only after every incoming pin matches. Ambiguous or malformed
        # published provenance must never turn a regression into an approval.
        if self.uses_pyiceberg:
            success_by_game, _ = self._latest_match_manifests_pyiceberg(
                commit.league, commit.season, success_only=True
            )
            m = success_by_game.get(int(commit.game_id))
            rows = (
                [
                    (
                        m.get("batch_id"),
                        m.get("payload_sha256"),
                        m.get("raw_uri"),
                        m.get("parser_version"),
                        m.get("entity_counts_json"),
                    )
                ]
                if m is not None
                else []
            )
        else:
            rows = self.trino.execute_query(
                "SELECT batch_id, payload_sha256, raw_uri, parser_version, entity_counts_json "
                f"FROM {self.catalog}.{self.schema}.whoscored_match_ingest_latest_success "
                f"WHERE league = {_sql_string(commit.league)} "
                f"AND season = {_sql_string(commit.season)} "
                f"AND game_id = {int(commit.game_id)}"
            )
        if len(rows) != 1 or len(rows[0]) != 5:
            return False
        batch, raw, uri, parser, payload = rows[0]
        if (batch, raw, uri, parser) != (
            pin["old_batch_id"],
            pin["old_payload_sha256"],
            pin["old_raw_uri"],
            pin["old_parser_version"],
        ):
            return False
        try:
            published = json.loads(payload)
        except (TypeError, ValueError):
            return False
        return (
            isinstance(published, dict)
            and all(type(value) is int for value in published.values())
            and published == pin["old_counts"]
        )

    def _match_physical_counts(
        self, table: str, batch_ids: Sequence[str], *, league: str, season: str
    ) -> dict[str, int]:
        if not batch_ids:
            return {}
        if self.uses_pyiceberg:
            return self._count_batch_ids_pyiceberg(
                table,
                "_game_batch_id",
                batch_ids,
                scope_filter={"league": league, "season": season},
            )
        if not self.trino.table_exists(self.schema, table):
            return {}
        values = ",".join(_sql_string(value) for value in batch_ids)
        # league/season are the partition columns: prune the scan to them.
        rows = self.trino.execute_query(
            f"SELECT _game_batch_id, COUNT(*) FROM "
            f"{self.catalog}.{self.schema}.{table} "
            f"WHERE league = {_sql_string(league)} "
            f"AND season = {_sql_string(season)} "
            f"AND _game_batch_id IN ({values}) GROUP BY _game_batch_id"
        )
        return {str(row[0]): int(row[1]) for row in rows}

    def _match_physical_counts_by_scope(
        self,
        table: str,
        batch_ids_by_scope: Mapping[tuple[str, str], Sequence[str]],
    ) -> dict[str, int]:
        counts: dict[str, int] = {}
        for (league, season), batch_ids in batch_ids_by_scope.items():
            counts.update(
                self._match_physical_counts(
                    table, batch_ids, league=league, season=season
                )
            )
        return counts

    def _write_match_frame(
        self, table: str, frame: pd.DataFrame, *, league: str, season: str
    ) -> None:
        """Append one match table frame via PyIceberg, retrying commit races.

        Only ``CommitFailedException`` is retried: PyIceberg raises it when the
        optimistic snapshot commit lost a race, so nothing was published and a
        fresh ``write_dataframe`` (which reloads the table) is safe.  Any other
        failure has an unknown commit outcome; retrying it could append the
        same physical batch twice, so it propagates.
        """
        if self.uses_pyiceberg:
            self._write_pyiceberg_table(
                table,
                frame,
                mode="append",
                scope_filter={"league": league, "season": season},
            )
            return

        from pyiceberg.exceptions import CommitFailedException

        for attempt in range(MATCH_COMMIT_RETRIES):
            try:
                self.writer.write_dataframe(
                    frame,
                    database=self.schema,
                    table=table,
                    partition_spec=[("league", "identity"), ("season", "identity")],
                    source="whoscored",
                    bulk_arrow=True,
                )
                return
            except CommitFailedException as exc:
                if attempt >= MATCH_COMMIT_RETRIES - 1:
                    raise
                delay = min(
                    MATCH_COMMIT_BACKOFF_CAP_SECONDS,
                    MATCH_COMMIT_BACKOFF_BASE_SECONDS * (2**attempt),
                )
                delay += random.uniform(0, MATCH_COMMIT_BACKOFF_BASE_SECONDS)
                logger.warning(
                    "WhoScored %s %s/%s commit conflict (attempt %d/%d), "
                    "retrying in %.1fs: %s",
                    table,
                    league,
                    season,
                    attempt + 1,
                    MATCH_COMMIT_RETRIES,
                    delay,
                    exc,
                )
                time.sleep(delay)

    @_lock_commit_sequence
    def commit_matches(self, commits: Sequence[MatchCommit]) -> tuple[str, ...]:
        """Batch physical tables and manifests while retaining per-game commits."""
        ordered = tuple(commits)
        if not ordered:
            return ()
        seen: set[tuple[str, str, int]] = set()
        prepared: dict[
            str,
            tuple[
                MatchCommit,
                dict[str, Sequence[Mapping[str, Any]]],
                dict[str, int],
                str,
            ],
        ] = {}
        for commit in ordered:
            identity = (commit.league, commit.season, int(commit.game_id))
            if identity in seen:
                raise ValueError(f"duplicate match commit {identity}")
            seen.add(identity)
            datasets, counts, fingerprint = self._prepare_match_commit(commit)
            if commit.batch_id in prepared:
                raise BatchConflict(f"match batch id collision {commit.batch_id}")
            prepared[commit.batch_id] = (commit, datasets, counts, fingerprint)

        prior_dataset_counts = self._current_dataset_counts(ordered)
        for commit, datasets, counts, _fingerprint in prepared.values():
            previous = prior_dataset_counts.get(
                (commit.league, commit.season, int(commit.game_id)), {}
            )
            regressions = [
                (name, int(counts.get(name, 0)), published_count)
                for name, published_count in previous.items()
                if published_count > int(counts.get(name, 0))
            ]
            if regressions:
                if not self._approved_match_source_revision(
                    commit, datasets, counts, previous
                ):
                    name, current_count, published_count = regressions[0]
                    raise BatchConflict(
                        f"game {commit.game_id}/{name} completeness regression: "
                        f"new={current_count}, published={published_count}"
                    )
                logger.info(
                    "approved source revision issue=1600 game=1998901 old_batch=%s new_batch=%s",
                    _APPROVED_MATCH_SOURCE_REVISION["old_batch_id"],
                    commit.batch_id,
                )

        batch_ids = list(prepared)
        batch_ids_by_scope: dict[tuple[str, str], list[str]] = {}
        for batch_id, (commit, _datasets, _counts, _fingerprint) in prepared.items():
            batch_ids_by_scope.setdefault((commit.league, commit.season), []).append(
                batch_id
            )
        if self.uses_pyiceberg:
            manifest_rows = []
            for (lg, sn), scope_bids in batch_ids_by_scope.items():
                wanted_bids = set(scope_bids)
                for r in self._scan_projected(
                    MATCH_MANIFEST_TABLE,
                    (
                        "batch_id",
                        "events_count",
                        "lineups_count",
                        "entity_counts_json",
                    ),
                    scope_filter={"league": lg, "season": sn, "state": "success"},
                    in_filters={"batch_id": list(wanted_bids)},
                ):
                    if r.get("batch_id") in wanted_bids:
                        manifest_rows.append(
                            (
                                r["batch_id"],
                                r.get("events_count"),
                                r.get("lineups_count"),
                                r.get("entity_counts_json"),
                                1,
                            )
                        )
        else:
            quoted = ",".join(_sql_string(value) for value in batch_ids)
            manifest_rows = self.trino.execute_query(
                f"SELECT batch_id, events_count, lineups_count, entity_counts_json, "
                "COUNT(*) FROM "
                f"{self._manifest} WHERE batch_id IN ({quoted}) AND state = 'success' "
                "GROUP BY batch_id, events_count, lineups_count, entity_counts_json"
            )
        manifests: dict[str, dict[str, int]] = {}
        for row in manifest_rows:
            batch_id = str(row[0])
            counts = (
                json.loads(str(row[3]))
                if row[3]
                else {"events": int(row[1]), "lineups": int(row[2])}
            )
            if batch_id in manifests and manifests[batch_id] != counts:
                raise BatchConflict(f"conflicting match manifest {batch_id}")
            # Multiple identical success rows are legitimate refresh
            # heartbeats for one content-addressed physical batch.
            manifests[batch_id] = counts

        names = sorted(
            {name for _, datasets, _, _ in prepared.values() for name in datasets}
        )
        physical = {
            name: self._match_physical_counts_by_scope(
                MATCH_DATASET_TABLES[name], batch_ids_by_scope
            )
            for name in names
        }
        frames: dict[tuple[str, str, str], list[dict[str, Any]]] = {}
        for batch_id, (commit, datasets, counts, fingerprint) in prepared.items():
            if batch_id in manifests and manifests[batch_id] != counts:
                raise BatchConflict(
                    f"match manifest {batch_id}: stored={manifests[batch_id]}, "
                    f"parser={counts}"
                )
            for name, rows in datasets.items():
                existing = physical[name].get(batch_id, 0)
                expected = counts[name]
                if batch_id in manifests and existing != expected:
                    raise BatchConflict(
                        f"committed match {batch_id}/{name}: "
                        f"manifest={expected}, physical={existing}, parser={expected}"
                    )
                if existing == expected:
                    continue
                if existing:
                    raise BatchConflict(
                        f"match {batch_id}/{name} has partial physical batch "
                        f"{existing}/{expected}"
                    )
                for source in rows:
                    row = dict(source)
                    row.update(
                        {
                            "league": commit.league,
                            "season": commit.season,
                            "game": commit.game,
                            "game_id": int(commit.game_id),
                            "_game_batch_id": batch_id,
                            "_payload_sha256": commit.payload_sha256,
                            "_parser_version": commit.parser_version,
                            "_entity_type": name,
                            "batch_schema_fingerprint": fingerprint,
                        }
                    )
                    for key, value in tuple(row.items()):
                        if isinstance(value, (dict, list)):
                            row[key] = self._canonical_json(value)
                    frames.setdefault(
                        (name, commit.league, commit.season), []
                    ).append(row)

        for (name, league, season), rows in frames.items():
            table = MATCH_DATASET_TABLES[name]
            self._write_match_frame(
                table,
                self._normalise_frame_types(pd.DataFrame(rows), table=table),
                league=league,
                season=season,
            )

        verified = {
            name: self._match_physical_counts_by_scope(
                MATCH_DATASET_TABLES[name], batch_ids_by_scope
            )
            for name in names
        }
        new_manifests: list[dict[str, Any]] = []
        now = _utc_now()
        if self.uses_pyiceberg:
            latest_by_game: dict[tuple[str, str, int], Sequence[Any]] = {}
            for lg, sn in batch_ids_by_scope:
                latest_scope, _ = self._latest_match_manifests_pyiceberg(lg, sn)
                for gid, m in latest_scope.items():
                    latest_by_game[(lg, sn, gid)] = (
                        lg,
                        sn,
                        gid,
                        m.get("batch_id"),
                        m.get("state"),
                        m.get("fetched_at"),
                    )
        else:
            wanted = " OR ".join(
                "(league = "
                f"{_sql_string(commit.league)} AND season = "
                f"{_sql_string(commit.season)} AND game_id = {int(commit.game_id)})"
                for commit in ordered
            )
            latest_rows = self.trino.execute_query(
                "SELECT league, season, game_id, batch_id, state, fetched_at FROM ("
                "SELECT m.*, ROW_NUMBER() OVER ("
                "PARTITION BY league, season, game_id "
                "ORDER BY COALESCE(completed_at, fetched_at, _ingested_at) DESC, "
                "batch_id DESC, _batch_id DESC) AS rn "
                f"FROM {self._manifest} m WHERE {wanted}"
                ") WHERE rn = 1"
            )
            latest_by_game = {
                (str(row[0]), str(row[1]), int(row[2])): row
                for row in latest_rows
            }
        refresh_cutoff = now - timedelta(days=MATCH_REFRESH_DAYS)
        for batch_id, (commit, _datasets, counts, fingerprint) in prepared.items():
            for name, expected in counts.items():
                actual = verified[name].get(batch_id, 0)
                if actual != expected:
                    raise BatchConflict(
                        f"match {batch_id}/{name}: physical={actual}, expected={expected}"
                    )
            latest = latest_by_game.get(
                (commit.league, commit.season, int(commit.game_id))
            )
            if latest is not None:
                latest_fetched_at = latest[5]
                if isinstance(latest_fetched_at, datetime):
                    if latest_fetched_at.tzinfo is not None:
                        latest_fetched_at = latest_fetched_at.astimezone(
                            timezone.utc
                        ).replace(tzinfo=None)
                else:
                    latest_fetched_at = None
                already_fresh = (
                    str(latest[4]) == "success"
                    and str(latest[3] or "") == batch_id
                    and latest_fetched_at is not None
                    and latest_fetched_at > refresh_cutoff
                )
                if already_fresh:
                    continue
            new_manifests.append(
                {
                    "league": commit.league,
                    "season": commit.season,
                    "game_id": int(commit.game_id),
                    "game": commit.game,
                    "kickoff": commit.kickoff,
                    "batch_id": batch_id,
                    "payload_sha256": commit.payload_sha256,
                    "raw_uri": commit.raw_uri,
                    "parser_version": commit.parser_version,
                    "availability_version": commit.availability_version,
                    "state": "success",
                    "is_final": self._is_completed_match(commit),
                    "is_opta": commit.is_opta,
                    "events_count": len(commit.events),
                    "lineups_count": len(commit.lineups),
                    "lineups_available": bool(commit.lineups_available),
                    "entity_counts_json": self._canonical_json(counts),
                    "dataset_statuses_json": self._canonical_json(
                        commit.dataset_statuses
                    ),
                    "schema_fingerprint": fingerprint,
                    "transport_mode": commit.transport_mode,
                    "proxy_mode": commit.proxy_mode,
                    "http_status": int(commit.http_status),
                    "failure_code": None,
                    "error": None,
                    "attempt_no": int(commit.attempt_no),
                    "retry_after": None,
                    "fetched_at": commit.fetched_at or now,
                    "completed_at": now,
                    "direct_bytes": int(commit.direct_bytes),
                    "paid_bytes": int(commit.paid_bytes),
                    "_entity_type": "match_manifest",
                }
            )
        if new_manifests:
            if self.uses_pyiceberg:
                prev_snap = self._match_manifest_snap_id
                was_all_loaded = self._match_manifest_all_loaded
                self._write_pyiceberg_table(
                    MATCH_MANIFEST_TABLE,
                    pd.DataFrame(new_manifests),
                    mode="append",
                )
                self._refresh_match_manifest_cache_after_append(
                    new_manifests,
                    prev_snap=prev_snap,
                    was_all_loaded=was_all_loaded,
                )
            else:
                self.writer.write_dataframe(
                    pd.DataFrame(new_manifests),
                    database=self.schema,
                    table=MATCH_MANIFEST_TABLE,
                    partition_spec=[("league", "identity"), ("season", "identity")],
                    source="whoscored",
                )
        return tuple(commit.batch_id for commit in ordered)

    def record_failure(self, failure: ManifestFailure) -> Optional[str]:
        row, outcome_batch_id = self.build_failure_row(failure)
        self.write_failure_rows([row])
        return outcome_batch_id

    def build_failure_row(
        self, failure: ManifestFailure
    ) -> tuple[dict[str, Any], Optional[str]]:
        """Validate one match failure and build its manifest row.

        The not-available outcome batch id is deterministic, so it is known
        before the row is written; callers may batch rows with
        :meth:`write_failure_rows`.
        """
        if failure.state not in {
            "retryable",
            "terminal",
            "parse_failed",
            "not_available",
        }:
            raise ValueError(f"unsupported manifest failure state: {failure.state}")
        if failure.state == "retryable" and failure.retry_after is None:
            raise ValueError("retryable match failure requires retry_after")
        if failure.state != "retryable" and failure.retry_after is not None:
            raise ValueError(f"{failure.state} match failure cannot have retry_after")
        if int(failure.attempt_no) < 1:
            raise ValueError("match failure attempt_no must be positive")
        if (
            failure.state == "not_available"
            and failure.raw_uri is None
            and failure.http_status not in {404, 410}
        ):
            raise ValueError(
                "not_available match failure requires raw proof or HTTP 404/410"
            )
        outcome_batch_id = None
        if failure.state == "not_available":
            outcome_batch_id = deterministic_match_not_available_batch_id(
                failure.game_id,
                league=failure.league,
                season=failure.season,
                failure_code=failure.failure_code,
                http_status=failure.http_status,
                payload_sha256=failure.payload_sha256,
                raw_uri=failure.raw_uri,
                parser_version=failure.parser_version,
                availability_version=failure.availability_version,
            )
        now = _utc_now()
        row = asdict(failure)
        row.update(
            {
                "game": failure.game,
                "kickoff": failure.kickoff,
                "batch_id": outcome_batch_id,
                "payload_sha256": failure.payload_sha256,
                "raw_uri": failure.raw_uri,
                "parser_version": failure.parser_version,
                "availability_version": failure.availability_version,
                "is_final": failure.state != "retryable",
                "is_opta": failure.is_opta,
                "events_count": 0,
                "lineups_count": 0,
                "lineups_available": False,
                "fetched_at": now,
                "completed_at": now if failure.state != "retryable" else None,
                "_entity_type": "match_manifest",
            }
        )
        return row, outcome_batch_id

    def write_failure_rows(self, rows: Sequence[Mapping[str, Any]]) -> None:
        """Append built match failure manifest rows in one write."""
        if not rows:
            return
        df = pd.DataFrame([dict(row) for row in rows])
        if self.uses_pyiceberg:
            prev_snap = self._match_manifest_snap_id
            was_all_loaded = self._match_manifest_all_loaded
            self._write_pyiceberg_table(MATCH_MANIFEST_TABLE, df, mode="append")
            self._refresh_match_manifest_cache_after_append(
                rows,
                prev_snap=prev_snap,
                was_all_loaded=was_all_loaded,
            )
            return
        self.writer.write_dataframe(
            df,
            database=self.schema,
            table=MATCH_MANIFEST_TABLE,
            partition_spec=[("league", "identity"), ("season", "identity")],
            source="whoscored",
        )

    def drop_stale_stage_tables(self, max_age_hours: float = 6) -> list[str]:
        """Drop abandoned WhoScored Trino stage tables older than the cutoff.

        Age is the newest Iceberg snapshot commit of the stage; a stage without
        snapshots is left alone.  Returns the dropped table names.
        """
        if self.uses_pyiceberg:
            from pyiceberg.exceptions import NoSuchNamespaceError, NoSuchTableError

            try:
                catalog = self.pyiceberg_writer._open_catalog()
                identifiers = sorted(catalog.list_tables(self.schema))
            except NoSuchNamespaceError:
                return []
            cutoff_ms = int(
                (
                    datetime.now(timezone.utc) - timedelta(hours=max_age_hours)
                ).timestamp()
                * 1000
            )
            dropped: list[str] = []
            for ident in identifiers:
                table_name = str(ident[-1] if isinstance(ident, tuple) else ident)
                if not re.match(r"^whoscored_.*__stg_", table_name):
                    continue
                try:
                    target = self.pyiceberg_writer.load_table(
                        self.schema, table_name
                    )
                except (NoSuchTableError, NoSuchNamespaceError):
                    continue
                snap = target.current_snapshot()
                if snap is None or snap.timestamp_ms >= cutoff_ms:
                    continue
                catalog.drop_table(f"{self.schema}.{table_name}")
                dropped.append(table_name)
            return dropped

        rows = self.trino.execute_query(
            "SELECT table_name FROM "
            f"{self.catalog}.information_schema.tables "
            f"WHERE table_schema = {_sql_string(self.schema)} "
            "AND table_name LIKE 'whoscored\\_%\\_\\_stg\\_%' ESCAPE '\\' "
            "ORDER BY table_name"
        )
        cutoff = datetime.now(timezone.utc) - timedelta(hours=max_age_hours)
        dropped = []
        for (table,) in rows:
            table = str(table)
            snapshot_rows = self.trino.execute_query(
                "SELECT max(committed_at) FROM "
                f'{self.catalog}.{self.schema}."{table}$snapshots"'
            )
            committed_at = snapshot_rows[0][0] if snapshot_rows else None
            if not isinstance(committed_at, datetime):
                continue
            if committed_at.tzinfo is None:
                committed_at = committed_at.replace(tzinfo=timezone.utc)
            if committed_at >= cutoff:
                continue
            self.trino.drop_table(self.schema, table, if_exists=True)
            dropped.append(table)
        return dropped

    def scopes_with_persisted_match_manifests(self) -> set[tuple[str, str]]:
        """Return ``(league, season)`` pairs having at least one match manifest row."""
        if self.uses_pyiceberg:
            all_scopes = self._match_manifest_all_scopes()
            return {
                sk
                for sk, (best_all, _best_succ, _na) in all_scopes.items()
                if best_all
            }
        if not self.trino.table_exists(self.schema, MATCH_MANIFEST_TABLE):
            return set()
        rows = self.trino.execute_query(
            f"SELECT DISTINCT league, season FROM {self._manifest}"
        )
        return {
            (str(row[0]), str(row[1]))
            for row in rows
            if row and row[0] is not None and row[1] is not None
        }

    def list_offline_replay_candidates(
        self,
        league: str,
        season: str,
        *,
        match_ids: Optional[Iterable[int]] = None,
        only_outdated_parser: bool = False,
        limit: Optional[int] = None,
    ) -> list[OfflineReplayCandidate]:
        """List persisted match raw blobs eligible for zero-network offline replay."""
        if limit is not None and int(limit) < 0:
            raise ValueError("offline replay candidate limit must be non-negative")
        if limit is not None and int(limit) == 0:
            return []
        explicit_ids = None if match_ids is None else sorted({int(g) for g in match_ids})
        if explicit_ids is not None and not explicit_ids:
            return []

        schedule_by_id: dict[int, dict[str, Any]] = {}
        latest_by_id: dict[int, dict[str, Any]] = {}

        if self.uses_pyiceberg:
            by_group = self._latest_scope_batches_by_group(league, season)
            sched_batches = {
                str(m["batch_id"])
                for m in by_group.values()
                if m.get("batch_id")
                and _json_has_key(m.get("entity_counts_json"), "whoscored_schedule")
            }
            sched_target, _ = self._load_table_with_snapshot_id("whoscored_schedule")
            if sched_target is not None:
                sched_fields = {f.name for f in sched_target.schema().fields}
                in_filters = (
                    {"_scope_batch_id": list(sched_batches)}
                    if sched_batches and "_scope_batch_id" in sched_fields
                    else None
                )
                arrow_tbl, _req, missing, _n = self._scan_target_projected_arrow(
                    sched_target,
                    ("game_id", "game", "date", "match_is_opta", "status", "_scope_batch_id"),
                    scope_filter={"league": league, "season": season},
                    in_filters=in_filters,
                )
                if arrow_tbl is not None and arrow_tbl.num_rows > 0:
                    for row in self._arrow_to_rows(arrow_tbl, missing):
                        gid = row.get("game_id")
                        if gid is None:
                            continue
                        sb = row.get("_scope_batch_id")
                        if sched_batches:
                            if sb not in sched_batches:
                                continue
                        elif sb is not None:
                            continue
                        schedule_by_id[int(gid)] = row

            m_target, _ = self._load_table_with_snapshot_id(MATCH_MANIFEST_TABLE)
            if m_target is not None:
                replay_cols = tuple(
                    dict.fromkeys(
                        (
                            *_MATCH_MANIFEST_CACHE_COLUMNS,
                            "game",
                            "kickoff",
                            "is_opta",
                            "http_status",
                            "direct_bytes",
                            "transport_mode",
                        )
                    )
                )
                m_scope: dict[str, Any] = {"league": league, "season": season}
                m_in = {"game_id": explicit_ids} if explicit_ids is not None else None
                m_tbl, _req, m_missing, _n = self._scan_target_projected_arrow(
                    m_target,
                    replay_cols,
                    scope_filter=m_scope,
                    in_filters=m_in,
                )
                if m_tbl is not None and m_tbl.num_rows > 0:
                    best_rank: dict[int, tuple[Any, ...]] = {}
                    for row in self._arrow_to_rows(m_tbl, m_missing):
                        gid_raw = row.get("game_id")
                        if gid_raw is None:
                            continue
                        gid = int(gid_raw)
                        rank = (
                            _nl(row.get("completed_at") or row.get("fetched_at") or row.get("_ingested_at")),
                            _nl(row.get("batch_id")),
                            _nl(row.get("_batch_id")),
                        )
                        prev_rank = best_rank.get(gid)
                        if prev_rank is None or rank > prev_rank:
                            best_rank[gid] = rank
                            latest_by_id[gid] = row
        else:
            if self.trino.table_exists(self.schema, "whoscored_schedule"):
                sched_id_filter = (
                    f"AND CAST(game_id AS BIGINT) IN ({','.join(str(g) for g in explicit_ids)}) "
                    if explicit_ids is not None
                    else ""
                )
                for row in self.trino.execute_query(
                    f"SELECT game_id, game, date, match_is_opta, status "
                    f"FROM {self.catalog}.{self.schema}.whoscored_schedule_current "
                    f"WHERE league = {_sql_string(league)} AND season = {_sql_string(season)} "
                    f"{sched_id_filter}"
                ):
                    if row[0] is not None:
                        schedule_by_id[int(row[0])] = {
                            "game_id": int(row[0]),
                            "game": row[1],
                            "date": row[2],
                            "match_is_opta": row[3],
                            "status": row[4],
                        }
            if self.trino.table_exists(self.schema, MATCH_MANIFEST_TABLE):
                m_id_filter = (
                    f"AND game_id IN ({','.join(str(g) for g in explicit_ids)}) "
                    if explicit_ids is not None
                    else ""
                )
                for row in self.trino.execute_query(
                    "SELECT game_id, game, kickoff, is_opta, attempt_no, payload_sha256, "
                    "raw_uri, parser_version, state, http_status, direct_bytes, transport_mode "
                    "FROM ("
                    "SELECT m.*, ROW_NUMBER() OVER (PARTITION BY game_id "
                    "ORDER BY COALESCE(completed_at, fetched_at, _ingested_at) DESC, "
                    "batch_id DESC, _batch_id DESC) AS rn "
                    f"FROM {self._manifest} m "
                    f"WHERE league = {_sql_string(league)} AND season = {_sql_string(season)} "
                    f"{m_id_filter}"
                    ") WHERE rn = 1"
                ):
                    gid = int(row[0])
                    latest_by_id[gid] = {
                        "game_id": gid,
                        "game": row[1],
                        "kickoff": row[2],
                        "is_opta": row[3],
                        "attempt_no": row[4],
                        "payload_sha256": row[5],
                        "raw_uri": row[6],
                        "parser_version": row[7],
                        "state": row[8],
                        "http_status": row[9],
                        "direct_bytes": row[10],
                        "transport_mode": row[11],
                    }

        if explicit_ids is not None:
            target_ids = explicit_ids
        else:
            target_ids = sorted(latest_by_id)

        candidates: list[OfflineReplayCandidate] = []
        for gid in target_ids:
            manifest = latest_by_id.get(gid) or {}
            sched = schedule_by_id.get(gid) or {}
            sha = manifest.get("payload_sha256")
            raw_uri = manifest.get("raw_uri")
            state = manifest.get("state")
            pver = manifest.get("parser_version")
            http_status_raw = manifest.get("http_status")
            http_status = int(http_status_raw) if http_status_raw is not None else 200
            if explicit_ids is None:
                if not sha and not raw_uri:
                    continue
                if state == "not_available" and not sha and http_status in {404, 410}:
                    continue
            if (
                only_outdated_parser
                and state in {"success", "not_available"}
                and str(pver or "") == PARSER_VERSION
            ):
                continue
            raw_attempt = manifest.get("attempt_no")
            raw_status = sched.get("status")
            raw_bytes = manifest.get("direct_bytes")
            candidates.append(
                OfflineReplayCandidate(
                    game_id=gid,
                    league=league,
                    season=season,
                    game=sched.get("game") or manifest.get("game"),
                    kickoff=sched.get("date") or manifest.get("kickoff"),
                    match_is_opta=(
                        sched.get("match_is_opta")
                        if sched.get("match_is_opta") is not None
                        else manifest.get("is_opta")
                    ),
                    schedule_status=int(raw_status) if raw_status is not None else None,
                    attempt_no=max(1, int(raw_attempt)) if raw_attempt is not None else 1,
                    payload_sha256=str(sha) if sha else None,
                    raw_uri=str(raw_uri) if raw_uri else None,
                    manifest_parser_version=str(pver) if pver else None,
                    manifest_state=str(state) if state else None,
                    http_status=http_status,
                    direct_bytes=int(raw_bytes) if raw_bytes is not None else 0,
                    transport_mode=str(manifest.get("transport_mode") or "offline_replay"),
                )
            )
            if limit is not None and len(candidates) >= int(limit):
                break
        return candidates
