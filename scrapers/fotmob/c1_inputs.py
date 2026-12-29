"""Incremental, atomic publication of the eight frozen C1 inputs (#1896).

No source HTTP. Checkpoints are committed in the same Iceberg MERGE as inputs.
Bootstrap is explicit; normal runs refuse a missing checkpoint. Source snapshots
are pinned, so failed/partial work never becomes a complete measurement.
"""
from __future__ import annotations

import bisect
import hashlib
import json
import os
import threading
import time
from collections import Counter
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from functools import reduce
from urllib.parse import quote
from uuid import uuid4

import pyarrow as pa
import pyarrow.compute as pc

from scrapers.fotmob.repository import (
    LEGACY_PARSER_VERSION,
    PARSER_VERSION,
    stream_pyiceberg_tasks,
)

PREFIX = "iceberg.bronze."
TABLE = PREFIX + "fotmob_c1_inputs"
MATCHES = "fotmob_matches"
PAYLOADS = "fotmob_match_payloads"
MANIFEST = "fotmob_ingest_manifest"
SCOPE = "fotmob_competition_scope_observations"
SEASONS = "fotmob_competition_seasons"
SOURCES = (MATCHES, PAYLOADS, MANIFEST, SCOPE, SEASONS)
CONTROL_DAY = date(1970, 1, 1)
CONTRACT_VERSION = 1
C1_LOCK_WAIT_SECONDS = 30.0
C1_LOCK_POLL_SECONDS = 2.0
C1_LOCK_RETRY_SLEEP_SECONDS = 20.0
C1_LOCK_RETRY_BUDGET_SECONDS = 600.0
C1_MAX_LOCK_HOLD_SECONDS = 300.0
C1_WAVE_WAIT_SECONDS = 600.0
C1_WAVE_POLL_SECONDS = 60.0
C1_WAVE_PROBE_ATTEMPTS = 3
C1_REFRESH_ATTEMPTS = 3
# An hourly refresh that would rebuild more seasons than this while a wave runs
# is deferred: the full-universe pass shares the wave's memory cgroup. The
# checkpoint stays put, so a later hour picks the same changes up.
C1_WAVE_SKIP_MIN_SEASONS = 500
# ...but never leave C1 unpublished for longer than this.
C1_WAVE_SKIP_MAX_STALE_SECONDS = 6 * 3600
C1_METADATA_PIN_ATTEMPTS = 5
_sleep = time.sleep
COLUMNS = (
    "deadline_day", "competition_id", "source_season_key", "match_id", "kind",
    "deadline", "first_ingested", "na_runs", "na_spread_s", "success_count",
    "first_ft", "saw_unfinished", "generation", "complete", "checkpoint_json", "published_at",
)
DDL = """(
    deadline_day DATE, competition_id VARCHAR, source_season_key VARCHAR,
    match_id VARCHAR, kind VARCHAR, deadline TIMESTAMP(6),
    first_ingested TIMESTAMP(6), na_runs BIGINT, na_spread_s BIGINT,
    success_count BIGINT, first_ft TIMESTAMP(6), saw_unfinished BIGINT,
    generation VARCHAR, complete BOOLEAN, checkpoint_json VARCHAR, published_at TIMESTAMP(6)
) WITH (partitioning = ARRAY['deadline_day'])"""


def literal(value):
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, datetime):
        return "TIMESTAMP '" + value.isoformat(sep=" ") + "'"
    if isinstance(value, date):
        return "DATE '" + value.isoformat() + "'"
    if isinstance(value, int):
        return str(value)
    return "'" + str(value).replace("'", "''") + "'"


def pairs_sql(pairs, *, physical=False):
    if not pairs:
        return "false"
    # One OR term per season key, not per pair: thousands of pairs (bootstrap)
    # exceed Trino's compiler limit; literal IN lists keep partition pruning.
    by_season = {}
    for cid, sk in sorted(pairs):
        by_season.setdefault(sk, []).append(literal(int(cid) if physical else cid))
    return "(" + " OR ".join(
        f"(source_season_key={literal(sk)} AND competition_id IN ({','.join(cids)}))"
        for sk, cids in by_season.items()
    ) + ")"


CLOSURE_PREDICATE_BYTES = 200_000
REVERSE_QUERY_BYTES = 900_000
REVERSE_TARGET_MIN_BATCHES = 8
REVERSE_TARGET_MAX_ROWS = 50_000


def _pair_predicates(pairs, *, physical=False):
    predicates, chunk, size = [], [], 0
    for pair in sorted(pairs):
        pair_size = len(pairs_sql([pair], physical=physical).encode("utf-8"))
        if pair_size > CLOSURE_PREDICATE_BYTES:
            raise RuntimeError("C1 closure pair exceeds predicate limit")
        # Separate season terms need two more bytes than standalone predicates.
        # Grouping competitions within a season can only reduce this bound.
        if chunk and size + 2 + pair_size > CLOSURE_PREDICATE_BYTES:
            predicates.append(pairs_sql(chunk, physical=physical))
            chunk, size = [], 0
        size += pair_size + (2 if chunk else 0)
        chunk.append(pair)
    if chunk:
        predicates.append(pairs_sql(chunk, physical=physical))
    return predicates


def _id_predicates(ids, ceiling=None):
    if ceiling is None:
        ceiling = CLOSURE_PREDICATE_BYTES
    prefix = "CAST(match_id AS varchar) IN ("
    overhead = len(prefix.encode("utf-8")) + 1
    predicates, chunk, size = [], [], overhead
    for mid in sorted(ids):
        value = literal(mid)
        value_size = len(value.encode("utf-8"))
        if overhead + value_size > ceiling:
            raise RuntimeError("C1 closure match ID exceeds predicate limit")
        if chunk and size + 1 + value_size > ceiling:
            predicates.append(prefix + ",".join(chunk) + ")")
            chunk, size = [], overhead
        size += value_size + (1 if chunk else 0)
        chunk.append(value)
    if chunk:
        predicates.append(prefix + ",".join(chunk) + ")")
    return predicates


def source_sql(table, snapshots, predicate="true"):
    return (f"(SELECT * FROM {PREFIX}{table} FOR VERSION AS OF "
            f"{int(snapshots[table])} WHERE {predicate})")


def _reverse_matches_plan(all_pairs, ids, snapshots):
    queries = []
    if not all_pairs or not ids:
        return queries
    prefix = "SELECT DISTINCT competition_id, source_season_key FROM "
    overhead = len((prefix + source_sql(MATCHES, snapshots, "")).encode("utf-8"))
    for id_predicate in _id_predicates(ids, ceiling=REVERSE_QUERY_BYTES - overhead):
        sql = prefix + source_sql(MATCHES, snapshots, id_predicate)
        if len(sql.encode("utf-8")) > REVERSE_QUERY_BYTES:
            raise RuntimeError("C1 closure reverse MATCHES query exceeds query limit")
        queries.append(sql)
    return queries


def _reverse_target_pairs(manager, ids, predicates, first_day):
    source = f"FROM {TABLE} WHERE kind='input' AND deadline_day >= DATE '{first_day}'"
    if len(predicates) >= REVERSE_TARGET_MIN_BATCHES:
        # A busy wave can contain hundreds of thousands of IDs while the
        # published date window fits in one read. Discard a truncated window.
        rows = list(manager.execute_query(
            f"SELECT DISTINCT competition_id, source_season_key, CAST(match_id AS varchar) "
            f"{source} AND match_id IS NOT NULL LIMIT {REVERSE_TARGET_MAX_ROWS + 1}"
        ))
        if len(rows) <= REVERSE_TARGET_MAX_ROWS:
            return {(str(cid), str(season)) for cid, season, mid in rows if mid in ids}
    pairs = set()
    for predicate in predicates:
        rows = manager.execute_query(f"SELECT DISTINCT competition_id, source_season_key {source} AND {predicate}")
        pairs.update((str(cid), str(season)) for cid, season in rows)
    return pairs


def current_sql(table, snapshots, predicate="true"):
    """Same selection as repository current views, before any day restriction.

    Matches are restricted to whole season partitions, including the physical
    nonempty-batch test. Manifest ranking retains its full logical identities.
    """
    types, keys = {
        MATCHES: ("league_season", "competition_id, source_season_key, match_id"),
        SCOPE: ("competition_profile", "competition_id"),
        SEASONS: ("competition_seasons", "competition_id, source_season_key"),
    }[table]
    raw = source_sql(table, snapshots, predicate)
    manifest = source_sql(MANIFEST, snapshots, f"target_type='{types}'")
    eligible = (
        f"((parser_version={literal(PARSER_VERSION)} AND status IN "
        "('success','not_modified','not_available')) OR "
        f"(parser_version={literal(LEGACY_PARSER_VERSION)} AND status IN "
        "('success','not_modified')))"
    )
    if table == MATCHES:
        committed = f"""SELECT batch_id, parser_version FROM (
            SELECT batch_id, parser_version, status, row_number() OVER (
                PARTITION BY target_type, competition_id, source_season_key
                ORDER BY CASE WHEN parser_version={literal(PARSER_VERSION)}
                    THEN 1 ELSE 0 END DESC, completed_at DESC, batch_id DESC
            ) AS rn FROM {manifest} WHERE {eligible}
            AND (status='not_available' OR batch_id IN (
                SELECT _target_batch_id FROM {raw}
                GROUP BY _target_batch_id HAVING count(*) > 0)))
            WHERE rn=1 AND status IN ('success','not_modified')"""
    else:
        committed = f"""SELECT DISTINCT batch_id, parser_version FROM {manifest}
            WHERE parser_version IN ({literal(PARSER_VERSION)},
                {literal(LEGACY_PARSER_VERSION)})
            AND status IN ('success','not_modified')"""
    partition = ", ".join("r." + key.strip() for key in keys.split(","))
    return f"""SELECT * FROM (
        SELECT r.*, row_number() OVER (PARTITION BY {partition}
            ORDER BY CASE WHEN c.parser_version={literal(PARSER_VERSION)}
                THEN 1 ELSE 0 END DESC, r._observed_at DESC,
                r._ingested_at DESC, r._target_batch_id DESC) AS c1_rn
        FROM {raw} r JOIN ({committed}) c ON c.batch_id=r._target_batch_id
    ) WHERE c1_rn=1"""


def candidates_sql(pairs, snapshots, first_day, last_day=None):
    pairs = {pairs} if isinstance(pairs, tuple) else set(pairs)
    competitions = "competition_id IN (" + ",".join(literal(cid) for cid in sorted({p[0] for p in pairs})) + ")" if pairs else "false"
    matches = current_sql(MATCHES, snapshots, pairs_sql(pairs, physical=True))
    scope = current_sql(SCOPE, snapshots, competitions)
    seasons = current_sql(SEASONS, snapshots, competitions)
    upper_bound = (f"AND deadline < TIMESTAMP '{last_day + timedelta(days=1)} 00:00:00'"
                   if last_day is not None else "")
    return f"""WITH inc AS ({scope}), seasons AS ({seasons}), calendar AS ({matches}),
    md AS (
        SELECT m.competition_id, m.source_season_key, m.match_id, CAST(from_iso8601_timestamp(m.utc_time)
            AT TIME ZONE 'UTC' AS timestamp(6)) + interval '26' hour AS deadline
        FROM calendar m WHERE m.cancelled=false
        AND EXISTS (SELECT 1 FROM inc WHERE decision='included'
            AND inc.competition_id=CAST(m.competition_id AS varchar))
        AND (m.finished OR NOT EXISTS (
            SELECT 1 FROM seasons s WHERE NOT s.is_latest
            AND s.source_season_key=m.source_season_key AND s.competition_id=CAST(m.competition_id AS varchar)
            AND EXISTS (SELECT 1 FROM seasons latest WHERE latest.is_latest
                AND latest.competition_id=s.competition_id)))
    ), candidates AS (
        SELECT *, CAST(deadline AS date) AS deadline_day FROM md
        WHERE deadline >= TIMESTAMP '{first_day} 00:00:00'
          {upper_bound}
    ) SELECT * FROM candidates"""


def inputs_sql(pairs, snapshots, first_day, last_day, *, candidates_table=None):
    """Read frozen evidence for selected candidates, retaining global ID history.

    Production persists candidates once before this query. Calendar history is
    restricted to whole related seasons, including all shared-ID associations.
    """
    pairs = {pairs} if isinstance(pairs, tuple) else set(pairs)
    candidates = candidates_table or "(" + candidates_sql(pairs, snapshots, first_day, last_day) + ")"
    payloads = source_sql(PAYLOADS, snapshots)
    manifest = source_sql(MANIFEST, snapshots, "target_type='match'")
    raw = source_sql(MATCHES, snapshots, pairs_sql(pairs, physical=True))
    return f"""WITH candidates AS (SELECT * FROM {candidates}), p AS (
        SELECT match_id, min(_ingested_at) AS fi FROM {payloads}
        WHERE match_id IN (SELECT match_id FROM candidates) GROUP BY match_id
    ), h AS (
        SELECT entity_id AS mid,
            count(DISTINCT CASE WHEN status='not_available'
                AND error_code='source_data_not_found' THEN run_id END) AS na_runs,
            date_diff('second', min(CASE WHEN status='not_available'
                AND error_code='source_data_not_found' THEN completed_at END),
                max(CASE WHEN status='not_available'
                AND error_code='source_data_not_found' THEN completed_at END)) AS na_spread,
            count_if(status='success') AS succ
        FROM {manifest} WHERE entity_id IN (
            SELECT CAST(match_id AS varchar) FROM candidates) GROUP BY entity_id
    ), snap AS (
        SELECT md.match_id, md.deadline_day,
            min(CASE WHEN s.finished THEN s._observed_at END) AS first_ft,
            count_if(NOT s.finished AND s._observed_at >= md.deadline - interval '23' hour
                AND s._observed_at < md.deadline) AS saw_unfinished
        FROM {raw} s JOIN candidates md ON s.match_id=md.match_id
        WHERE s._ingested_at >= CAST(md.deadline_day AS timestamp(6)) - interval '4' day
        AND s.utc_time >= to_iso8601(CAST(md.deadline_day AS timestamp(6)) - interval '3' day)
        GROUP BY md.match_id, md.deadline_day
    ) SELECT md.deadline_day, CAST(md.competition_id AS varchar), md.source_season_key, CAST(md.match_id AS varchar),
        md.deadline, p.fi, coalesce(h.na_runs,0), coalesce(h.na_spread,0),
        coalesce(h.succ,0), snap.first_ft, coalesce(snap.saw_unfinished,0)
    FROM candidates md LEFT JOIN p ON p.match_id=md.match_id
    LEFT JOIN h ON h.mid=CAST(md.match_id AS varchar)
    LEFT JOIN snap ON snap.match_id=md.match_id AND snap.deadline_day=md.deadline_day"""


def read_sql(first_day, last_day=None, *, include_day=False):
    """One partition-pruned scan, including explicit empty/missing-day handling."""
    first_day = date.fromisoformat(str(first_day))
    last_day = date.fromisoformat(str(last_day or first_day))
    if last_day < first_day:
        raise ValueError("invalid C1 day range")
    day_column = "d, " if include_day else ""
    return f"""WITH scanned AS (
        SELECT * FROM {TABLE}
        WHERE deadline_day BETWEEN DATE '{first_day}' AND DATE '{last_day}'
    ), checked AS (
        SELECT d, i.*,
            count_if(kind='day' AND complete
                AND published_at >= CAST(current_timestamp AT TIME ZONE 'UTC' AS timestamp(6)) - interval '2' hour) OVER (PARTITION BY d) AS markers,
            count_if(complete IS DISTINCT FROM true) OVER (PARTITION BY d) AS incomplete
        FROM UNNEST(sequence(DATE '{first_day}', DATE '{last_day}', interval '1' day)) AS days(d)
        LEFT JOIN scanned i ON i.deadline_day=d
    ) SELECT {day_column}IF(markers=1 AND incomplete=0, match_id,
        CAST(CAST(concat('C1 incomplete day ', CAST(d AS varchar)) AS bigint) AS varchar)),
        deadline, first_ingested, na_runs, na_spread_s, success_count,
        first_ft, saw_unfinished FROM checked"""


def snapshots(manager):
    result = {}
    for table in SOURCES:
        rows = manager.execute_query(
            f'SELECT snapshot_id FROM {PREFIX}"{table}$history" '
            'ORDER BY made_current_at DESC LIMIT 1'
        )
        if not rows:
            raise RuntimeError(f"C1 source has no snapshot: {table}")
        result[table] = int(rows[0][0])
    return result


def partition_fingerprints(manager, table):
    season = "partition.source_season_key" if table in (MATCHES, PAYLOADS) else "''"
    rows = manager.execute_query(
        f"SELECT partition.competition_id, {season}, "
        "to_hex(checksum(ROW(file_path, file_size_in_bytes, record_count, content))) "
        f'FROM {PREFIX}"{table}$files" '
        f"GROUP BY partition.competition_id, {season}"
    )
    return {(str(cid), str(sk)): str(value) for cid, sk, value in rows}


def scope_decisions(manager, snapshots):
    """Current scope decision per competition at the pinned snapshot."""
    rows = manager.execute_query(
        f"SELECT competition_id, decision FROM ({current_sql(SCOPE, snapshots)})"
    )
    return {str(cid): str(decision) for cid, decision in rows}


def seasons_latest(manager, snapshots):
    """Current is_latest flag per (competition, season) at the pinned snapshot."""
    rows = manager.execute_query(
        "SELECT competition_id, source_season_key, is_latest "
        f"FROM ({current_sql(SEASONS, snapshots)})"
    )
    flags = {}
    for cid, sk, latest in rows:
        if type(latest) is not bool:
            raise RuntimeError("C1 invalid source is_latest flag")
        flags[(str(cid), str(sk))] = latest
    return flags


def changed_pairs(previous, current):
    return {key for key in previous.keys() | current.keys()
            if previous.get(key) != current.get(key)}


def _encoded_pairs(values):
    return [[*key, value] for key, value in sorted(values.items())]


def _decoded_pairs(values):
    return {(cid, sk): value for cid, sk, value in values}


MANIFEST_BUCKETS = 64
MANIFEST_TARGET_TYPES = ("match", "league_season", "competition_profile", "competition_seasons")
MAX_APPEND_FILES = 256
MAX_APPEND_ROWS = 50_000
MAX_PROJECTION_ROWS = 100_000
# Trino crc32(varbinary) returns an unsigned, nonnegative BIGINT. One VARCHAR
# key avoids tuple/JSON encodings and delimiter ambiguity. NULL and empty keys
# deliberately share a bucket; routing collisions never establish equality.
MANIFEST_BUCKET_SQL = (
    "mod(crc32(to_utf8(coalesce(target_key, ''))), "
    f"BIGINT '{MANIFEST_BUCKETS}')"
)


def manifest_changes_sql(old, new, target_type, bucket):
    """One direction of an exact full-row bag difference in one hash bucket."""
    predicate = (
        f"target_type={literal(target_type)} "
        f"AND {MANIFEST_BUCKET_SQL}=BIGINT '{int(bucket)}'"
    )
    before = source_sql(MANIFEST, {MANIFEST: old}, predicate)
    after = source_sql(MANIFEST, {MANIFEST: new}, predicate)
    return f"""SELECT competition_id, source_season_key, target_type, entity_id FROM (
        SELECT * FROM {after} EXCEPT ALL SELECT * FROM {before})"""


def _compare_manifest_buckets(manager, old, new):
    """Consume at most 512 comparisons plus four bounded-key discoveries.

    64 buckets per type bound sequential fan-out independently of competition/
    season cardinality while splitting full-row comparison state. Discover the
    union of occupied buckets in BOTH pinned snapshots (at most 64 BIGINTs).
    Equal rows always route together; a changed key is compared in both its old
    and new buckets. EXCEPT ALL, never the routing hash, decides equality and
    preserves multiplicity, deletions, rollback and wide-column-only edits.

    target_type retains partition pruning. Buckets trade repeated scans of each
    type for smaller comparison state; NULL/empty keys and other skew can still
    exceed 2GB, and the fixed query bound does not guarantee the task deadline.
    Runtime validation is required. Propagate every failure, including expired
    snapshots, without retry or publication; refresh exhausts this iterator
    before any staging or checkpoint writes.
    """
    for target_type in MANIFEST_TARGET_TYPES:
        predicate = f"target_type={literal(target_type)}"
        before = source_sql(MANIFEST, {MANIFEST: old}, predicate)
        after = source_sql(MANIFEST, {MANIFEST: new}, predicate)
        # Materialize at most 64 keys, finishing discovery before comparisons.
        buckets = sorted(manager.execute_query(
            f"SELECT {MANIFEST_BUCKET_SQL} FROM {before} "
            f"UNION SELECT {MANIFEST_BUCKET_SQL} FROM {after}"
        ))
        for (bucket,) in buckets:
            for left, right in ((old, new), (new, old)):
                yield from manager.execute_query(
                    manifest_changes_sql(left, right, target_type, bucket)
                )


def _catalog_json(session, url, params, byte_limit, deadline):
    with session.get(url, params=params, timeout=(3, 8), stream=True, allow_redirects=False) as response:
        if response.status_code != 200:
            return None
        body = bytearray()
        for block in response.iter_content(65536):
            if len(body) + len(block) > byte_limit or time.monotonic() >= deadline:
                return None
            body.extend(block)
    doc = json.loads(body)
    return doc if isinstance(doc, dict) else None


def _retained_manifest_metadata():
    """Load this table's retained snapshots when Trino's recent metadata log rotated."""
    import requests

    uri = os.environ.get("ICEBERG_REST_URI", "http://lakekeeper:8181/catalog").rstrip("/") + "/v1"
    warehouse = os.environ.get("ICEBERG_REST_WAREHOUSE", "football")
    deadline = time.monotonic() + 15
    try:
        with requests.Session() as session:
            config = _catalog_json(session, uri + "/config", {"warehouse": warehouse}, 65_536, deadline)
            if config is None:
                return None
            defaults, overrides = config.get("defaults", {}), config.get("overrides", {})
            if not isinstance(defaults, dict) or not isinstance(overrides, dict):
                return None
            prefix = overrides.get("prefix", defaults.get("prefix", ""))
            if not isinstance(prefix, str) or any(p in (".", "..") for p in prefix.split("/")):
                return None
            prefix = quote(prefix.strip("/"), safe="/")
            table_url = "/".join(p for p in (uri, prefix, "namespaces/bronze/tables", MANIFEST) if p)
            return _catalog_json(session, table_url, {"snapshots": "all"}, 32 * 1024 * 1024, deadline)
    except (requests.RequestException, UnicodeDecodeError, json.JSONDecodeError):
        return None


def _retained_manifest_schema_matches(manager, required, known_schema_ids):
    doc = _retained_manifest_metadata()
    if not doc:
        return False
    location, meta = doc.get("metadata-location"), doc.get("metadata")
    if not isinstance(location, str) or not location or not isinstance(meta, dict):
        return False
    snapshots, schemas = meta.get("snapshots"), meta.get("schemas")
    if not isinstance(snapshots, list) or not isinstance(schemas, list):
        return False
    selected = {}
    for snapshot in snapshots:
        if not isinstance(snapshot, dict):
            return False
        sid = snapshot.get("snapshot-id")
        if type(sid) is int and sid in required:
            schema = snapshot.get("schema-id")
            if sid in selected or type(schema) is not int or schema < 0:
                return False
            selected[sid] = schema
    ids = set(selected.values()) | known_schema_ids
    if selected.keys() != required or len(ids) != 1:
        return False
    if sum(isinstance(s, dict) and type(s.get("schema-id")) is int and s["schema-id"] in ids
           for s in schemas) != 1:
        return False
    # Bind the REST document to the table actually selected by src_fotmob in
    # Trino, including when a newer metadata file was committed during the GET.
    recent = manager.execute_query(
        f'SELECT file FROM {PREFIX}"{MANIFEST}$metadata_log_entries" ORDER BY "timestamp" DESC LIMIT 32'
    )
    return any(path == location for (path,) in recent)


def _append_only_ancestry(manager, old, new):
    """Classify every commit from old to new, or return None to compare.

    Iceberg's replace operation preserves logical rows. We accept only rewrites
    with matching record counts; appends may lie before or after them. Every
    other history uses the exact comparison of the original pinned snapshots.
    """
    history = manager.execute_query(
        f"SELECT snapshot_id, parent_id, operation, "
        f"try_cast(element_at(summary, 'added-data-files') AS bigint), "
        f"try_cast(element_at(summary, 'deleted-data-files') AS bigint), "
        f"try_cast(element_at(summary, 'added-records') AS bigint), "
        f"try_cast(element_at(summary, 'deleted-records') AS bigint) "
        f'FROM {PREFIX}"{MANIFEST}$snapshots" ORDER BY committed_at DESC LIMIT 1024'
    )
    ancestry = {row[0]: row[1:] for row in history}
    if old not in ancestry:
        return None
    appends, rewrites, visited = {}, set(), set()
    interleaved = False
    snapshot = new
    while snapshot != old:
        if snapshot not in ancestry or snapshot in visited:
            return None
        visited.add(snapshot)
        parent, operation, added, deleted, added_rows, deleted_rows = ancestry[snapshot]
        if (
            operation == "append"
            and added is not None and added >= 1
            and not deleted and not deleted_rows
        ):
            appends[snapshot] = (added, added_rows)
            # Files appended before a rewrite no longer exist in the new snapshot.
            interleaved |= bool(rewrites)
        elif (
            operation == "replace"
            and deleted is not None and deleted > 0
            and added_rows is not None and added_rows >= 0
            and added_rows == deleted_rows
            and (added is None or added >= 1 or added_rows == 0)
        ):
            rewrites.add(snapshot)
        else:
            return None
        snapshot = parent
    return appends, rewrites, interleaved


def _projected_additions(manager, old, new):
    """Exact additions of an additive history as one key-level comparison per type.

    Without deletions a row is new exactly when its key has a higher
    multiplicity in new than in old. Four comparisons replace 512 bucket
    queries. Each result is capped at the overflow sentinel; a delta beyond
    MAX_PROJECTION_ROWS keeps that exact comparison before anything is yielded.
    """
    fields = "competition_id, source_season_key, target_type, entity_id"
    changes = []
    for target_type in MANIFEST_TARGET_TYPES:
        predicate = f"target_type={literal(target_type)}"
        added = source_sql(MANIFEST, {MANIFEST: new}, predicate)
        removed = source_sql(MANIFEST, {MANIFEST: old}, predicate)
        changes.extend(manager.execute_query(
            f"SELECT {fields} FROM (SELECT {fields} FROM {added} "
            f"EXCEPT ALL SELECT {fields} FROM {removed}) "
            f"LIMIT {MAX_PROJECTION_ROWS + 1}"
        ))
        if len(changes) > MAX_PROJECTION_ROWS:
            return None
    return changes


def _appended_manifest_rows(manager, old, new):
    """Return exact additions of an append-only history, or None to compare.

    A common snapshot schema is required whenever a rewrite took part. The
    additions are read from the appended files while every append is newer
    than every rewrite and their inventory stays within limits; otherwise as
    the key-level difference of the two pinned snapshots. Both paths keep
    multiplicity and every C1 target type.
    """
    classified = _append_only_ancestry(manager, old, new)
    if classified is None:
        return None
    appends, rewrites, interleaved = classified
    if rewrites:
        required = rewrites | {old, new}
        versions = ", ".join(str(int(sid)) for sid in sorted(required))
        schemas = list(manager.execute_query(
            f'SELECT latest_snapshot_id, latest_schema_id FROM {PREFIX}"{MANIFEST}$metadata_log_entries" '
            f"WHERE latest_snapshot_id IN ({versions}) GROUP BY 1, 2"
        ))
        schema_ids = {schema_id for _, schema_id in schemas}
        observed_ids = {sid for sid, _ in schemas}
        if (not observed_ids <= required or len(schema_ids) > 1
                or any(type(schema) is not int or schema < 0 for schema in schema_ids)):
            return None
        if observed_ids != required and not _retained_manifest_schema_matches(manager, required, schema_ids):
            return None
    if not appends:
        return []
    files_per_snapshot = {sid: added for sid, (added, _) in appends.items()}
    file_count = sum(files_per_snapshot.values())
    row_counts = [rows for _, rows in appends.values()]
    if interleaved or file_count > MAX_APPEND_FILES or (
        None not in row_counts and sum(row_counts) > MAX_APPEND_ROWS
    ):
        return _projected_additions(manager, old, new)

    versions = ", ".join(str(int(sid)) for sid in sorted(files_per_snapshot))
    files = list(manager.execute_query(
        f'SELECT added_snapshot_id, file_path, record_count FROM {PREFIX}"{MANIFEST}$files" '
        f"WHERE content = 0 AND added_snapshot_id IN ({versions}) LIMIT {file_count + 1}"
    ))
    if Counter(sid for sid, _, _ in files) != files_per_snapshot:
        return None
    counts = {path: count for _, path, count in files}
    if len(counts) != file_count or None in counts or any(
        count is None or count < 0 for count in counts.values()
    ):
        return None
    row_count = sum(counts.values())
    if row_count > MAX_APPEND_ROWS:
        return None
    paths = ", ".join(literal(path) for path in sorted(counts))
    rows = manager.execute_query(
        f'SELECT "$path", competition_id, source_season_key, target_type, entity_id '
        f'FROM {PREFIX}{MANIFEST} FOR VERSION AS OF {int(new)} '
        f'WHERE "$path" IN ({paths}) LIMIT {row_count + 1}'
    )
    observed = Counter()
    changes = []
    for path, competition, season, target_type, entity in rows:
        observed[path] += 1
        if target_type in MANIFEST_TARGET_TYPES:
            changes.append((competition, season, target_type, entity))
    return changes if observed == Counter(counts) else None


def manifest_changes(manager, old, new):
    appended = _appended_manifest_rows(manager, old, new)
    if appended is None:
        yield from _compare_manifest_buckets(manager, old, new)
    else:
        yield from appended


def merge_sql(stage):
    keys = ("deadline_day", "competition_id", "source_season_key", "match_id", "kind")
    return f"""MERGE INTO {TABLE} t USING {stage} s ON
        {" AND ".join(f't.{key} IS NOT DISTINCT FROM s.{key}' for key in keys)}
        WHEN MATCHED AND NOT s.complete THEN DELETE
        WHEN MATCHED THEN UPDATE SET
            {', '.join(f'{column}=s.{column}' for column in COLUMNS)}
        WHEN NOT MATCHED AND s.complete THEN INSERT ({', '.join(COLUMNS)})
            VALUES ({', '.join('s.' + column for column in COLUMNS)})"""


def _stage_rows(manager, stage, rows):
    chunk = []
    size = 0
    for row in rows:
        row = (*row, datetime.now(timezone.utc).replace(tzinfo=None))
        sql = "(" + ",".join(literal(value) for value in row) + ")"
        if len(sql.encode()) > 200_000:
            raise RuntimeError("C1 checkpoint/row exceeds staging limit")
        if chunk and size + len(sql.encode()) > 200_000:
            manager.execute_query(f"INSERT INTO {stage} VALUES " + ",".join(chunk))
            chunk, size = [], 0
        chunk.append(sql)
        size += len(sql.encode()) + 1
    if chunk:
        manager.execute_query(f"INSERT INTO {stage} VALUES " + ",".join(chunk))


def _checkpoint_header(checkpoint):
    """Keep unbounded inventories in the checksummed parts of a split checkpoint."""
    return {k: v for k, v in checkpoint.items()
            if k not in ("files", "scope_decisions", "seasons_latest")}


def _checkpoint_payloads(checkpoint_json, generation):
    """Keep legacy small checkpoints; bound SQL literals for larger inventories.

    json.dumps uses ASCII escapes, so 32k characters remain below the staging
    ceiling even after SQL quote escaping. Header and parts share one MERGE.
    """
    if len(checkpoint_json.encode()) <= 32_000:
        return [(None, "checkpoint", checkpoint_json)]
    parts = [checkpoint_json[i:i + 32_000]
             for i in range(0, len(checkpoint_json), 32_000)]
    header = _checkpoint_header(json.loads(checkpoint_json))
    header["checkpoint_storage"] = {"version": 1, "parts": len(parts), "sha256": generation}
    return [(None, "checkpoint", json.dumps(header, sort_keys=True)),
            *[(str(i), "checkpoint_part", part) for i, part in enumerate(parts)]]


def _validated_checkpoint(checkpoint):
    """Each semantic key must have one typed value before a delta can be trusted."""
    if checkpoint.get("detection") == 2:
        for name, types in (
            ("scope_decisions", (str, str)),
            ("seasons_latest", (str, str, bool)),
        ):
            rows = checkpoint.get(name)
            if (not isinstance(rows, list)
                    or any(not isinstance(row, list) or tuple(map(type, row)) != types
                           for row in rows)
                    or len({tuple(row[:-1]) for row in rows}) != len(rows)):
                raise RuntimeError(f"C1 invalid checkpoint {name}")
    return checkpoint


def _read_checkpoint(rows):
    """Validate one control-partition snapshot before consuming any inventory."""
    headers = [row for row in rows if row[3] == "checkpoint"]
    if len(headers) != 1:
        raise RuntimeError("C1 requires an approved bootstrap")
    cid, season, mid, _, generation, complete, payload = headers[0]
    if (cid, season, mid) != (None, None, None) or complete is not True:
        raise RuntimeError("C1 incomplete checkpoint")
    header = json.loads(payload)
    parts = [row for row in rows if row[3] == "checkpoint_part"]
    storage = header.get("checkpoint_storage")
    if storage is None:
        if parts:
            raise RuntimeError("C1 unexpected checkpoint parts")
        return _validated_checkpoint(header)
    if (not isinstance(storage, dict) or storage.get("version") != 1
            or type(storage.get("parts")) is not int or storage["parts"] < 1
            or len(parts) != storage["parts"] or storage.get("sha256") != generation):
        raise RuntimeError("C1 incomplete checkpoint parts")
    indexed = {}
    for cid, season, mid, _, part_generation, complete, payload in parts:
        if (cid is not None or season is not None or mid in indexed
                or part_generation != generation or complete is not True
                or not isinstance(payload, str)):
            raise RuntimeError("C1 invalid checkpoint part")
        indexed[mid] = payload
    if set(indexed) != {str(i) for i in range(len(parts))}:
        raise RuntimeError("C1 invalid checkpoint part indexes")
    payload = "".join(indexed[str(i)] for i in range(len(parts)))
    if hashlib.sha256(payload.encode()).hexdigest() != generation:
        raise RuntimeError("C1 checkpoint checksum mismatch")
    checkpoint = json.loads(payload)
    if _checkpoint_header(checkpoint) != {
        k: v for k, v in header.items() if k != "checkpoint_storage"
    }:
        raise RuntimeError("C1 checkpoint header mismatch")
    return _validated_checkpoint(checkpoint)


def build_writer_lock():
    """Retry acquisition on the wave's lock. A granted lease is never replayed."""
    from dags.scripts.run_fotmob_scraper import _WRITER_LOCK_KEY
    from scrapers.fotmob.writer_lock import WriterLockBusy, WriterLockLost, writer_lock

    @contextmanager
    def acquire():
        deadline = time.monotonic() + C1_LOCK_RETRY_BUDGET_SECONDS
        acquired = False
        while True:
            try:
                with writer_lock(
                    key=_WRITER_LOCK_KEY, wait_seconds=C1_LOCK_WAIT_SECONDS,
                    poll_seconds=C1_LOCK_POLL_SECONDS,
                ) as lease:
                    acquired = True
                    yield lease
                return
            except WriterLockLost:
                raise
            except WriterLockBusy:
                if acquired or time.monotonic() >= deadline:
                    raise
                _sleep(C1_LOCK_RETRY_SLEEP_SECONDS)
                if time.monotonic() >= deadline:
                    raise

    return acquire


def wait_for_wave():
    """Give a running wave a bounded head start before opening Trino.

    The head start is measured from the wave's own start. A wave that has
    already run for the whole window gets none: an hourly refresh used to spend
    a third of its task deadline waiting for backfill waves that run for hours.

    The probe is best effort: the writer lock, not this courtesy wait, guards
    correctness, so an infra failure (a live run saw transient docker DNS take
    down name resolution for the isolated metadb) must not fail the refresh.
    Retry the probe briefly, then proceed without waiting; acquisition of the
    lock itself stays fail-closed.
    """
    from scrapers.fotmob.maintenance import probe_wave

    deadline = time.monotonic() + C1_WAVE_WAIT_SECONDS
    failures = 0
    while time.monotonic() < deadline:
        try:
            running, _, started = probe_wave(with_start=True)
        except Exception:
            failures += 1
            if failures >= C1_WAVE_PROBE_ATTEMPTS:
                return
            _sleep(min(C1_WAVE_POLL_SECONDS, deadline - time.monotonic()))
            continue
        if not running:
            return
        remaining = deadline - time.monotonic()
        if started is not None:
            if started.tzinfo is None:
                started = started.replace(tzinfo=timezone.utc)
            age = (datetime.now(timezone.utc) - started).total_seconds()
            remaining = min(remaining, C1_WAVE_WAIT_SECONDS - age)
        if remaining <= 0:
            return
        # The last slice of the window: no further probe can change the outcome.
        _sleep(min(C1_WAVE_POLL_SECONDS, remaining))
        if remaining <= C1_WAVE_POLL_SECONDS:
            return


def _wave_running_now() -> bool:
    """Best effort: an unreachable metadb means no wave is known to run."""
    from scrapers.fotmob.maintenance import probe_wave

    try:
        running, _ = probe_wave()
    except Exception:
        return False
    return bool(running)


def _c1_publication_age_seconds(pywriter) -> float | None:
    """Seconds since the last C1 publication; compaction rewrites do not count."""
    try:
        c1_tbl = pywriter.load_table(C1_DATABASE, C1_TABLE_NAME)
    except Exception:
        return None
    published_ms = [
        snap.timestamp_ms
        for snap in c1_tbl.metadata.snapshots
        if str(getattr(getattr(snap.summary, "operation", None), "value", ""))
        != "replace"
    ]
    if not published_ms:
        return None
    return time.time() - max(published_ms) / 1000.0


def _defer_for_running_wave(pywriter, seasons: int) -> bool:
    if seasons <= C1_WAVE_SKIP_MIN_SEASONS:
        return False
    age = _c1_publication_age_seconds(pywriter)
    if age is None or age >= C1_WAVE_SKIP_MAX_STALE_SECONDS:
        return False
    return _wave_running_now()


class C1LockHoldOverrun(RuntimeError):
    """Publication held the writer lock longer than C1_MAX_LOCK_HOLD_SECONDS."""


class _HoldDeadlineManager:
    """Fence every publication statement against the same monotonic lease deadline."""

    def __init__(self, manager):
        self._manager = manager
        self._deadline = time.monotonic() + C1_MAX_LOCK_HOLD_SECONDS
        self._fired = threading.Event()

    def __getattr__(self, name):
        return getattr(self._manager, name)

    def remaining(self):
        remaining = self._deadline - time.monotonic()
        if self._fired.is_set() or remaining <= 0:
            raise C1LockHoldOverrun("C1 publication exceeded its writer lock hold deadline")
        return remaining

    def _expire(self):
        self._fired.set()
        try:
            cancel = getattr(self._manager, "cancel_active_query", None)
            if cancel is not None:
                cancel()
        except Exception:
            pass  # Best effort. The deadline still fences the next statement.

    def execute_query(self, sql):
        timer = threading.Timer(self.remaining(), self._expire)
        timer.daemon = True
        timer.start()
        try:
            result = self._manager.execute_query(sql)
        finally:
            # Cancellation I/O is best effort and may outlive the statement.
            # Releasing the writer lease must never wait for the timer thread.
            timer.cancel()
        self.remaining()
        return result


@contextmanager
def _write_lease(manager, writer_lock):
    if writer_lock is None:
        yield None
        return
    from scrapers.fotmob.writer_lock import WriterLockLost

    bind = getattr(manager, "set_write_authority", None)
    revoke = getattr(manager, "revoke_write_authority", None)
    with writer_lock() as authority:
        if callable(bind):
            bind(authority)
        try:
            yield authority
        except WriterLockLost as exc:
            if callable(revoke):
                revoke(exc)
            raise
        finally:
            if callable(bind):
                bind(None)


def _read_controls(manager):
    return list(manager.execute_query(
        f"SELECT competition_id, source_season_key, match_id, kind, generation, complete, "
        f"checkpoint_json FROM {TABLE} WHERE deadline_day=DATE '{CONTROL_DAY}' "
        "AND kind IN ('checkpoint','checkpoint_part')"
    ))


def _require_checkpoint_unchanged(manager, expected_controls):
    """Reject a publication that would overwrite or roll back another C1 run."""
    current = _read_controls(manager)
    if (Counter(tuple(row) for row in current)
            != Counter(tuple(row) for row in expected_controls)):
        raise RuntimeError("C1 checkpoint changed during refresh")


def _pin_file_inventories(manager, *, bootstrap):
    """Pin MATCHES/PAYLOADS around the live ``$files`` inventory reads.

    Trino Iceberg ``$files`` reads the live snapshot, whereas every later C1
    read (scope, seasons, manifest delta, closure, candidates, inputs) uses
    ``FOR VERSION AS OF`` on the returned pins. Only a MATCHES/PAYLOADS commit
    inside this short bracket can mix the inventory: MANIFEST, SCOPE and SEASONS
    are read through time travel only, and a commit after the bracket is the
    next refresh's delta. A busy wave lane is retried before any closure work
    runs. Bootstrap already holds the writer lease: one bracket.
    """
    attempts = 1 if bootstrap else C1_METADATA_PIN_ATTEMPTS
    for _ in range(attempts):
        before = snapshots(manager)
        files = {table: partition_fingerprints(manager, table)
                 for table in (MATCHES, PAYLOADS)}
        after = snapshots(manager)
        if all(after[table] == before[table] for table in (MATCHES, PAYLOADS)):
            return before, files
    raise RuntimeError("C1 source snapshots changed during refresh")


C1_DATABASE = "bronze"
C1_TABLE_NAME = "fotmob_c1_inputs"
_PYICEBERG_PAIR_SEASON_CHUNK = 64
_PYICEBERG_ID_CHUNK = 5_000
# Matches columns C1 reads, in the order the calendar pass unpacks them.
C1_CALENDAR_COLUMNS = (
    "competition_id",
    "source_season_key",
    "match_id",
    "utc_time",
    "finished",
    "cancelled",
    "_target_batch_id",
    "_observed_at",
    "_ingested_at",
)


def _resolve_pyiceberg_writer(manager):
    from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter

    if isinstance(manager, PyIcebergBronzeWriter):
        return manager
    getter = getattr(manager, "_get_pyiceberg_writer", None)
    if not callable(getter):
        return None
    candidate = getter()
    return candidate if isinstance(candidate, PyIcebergBronzeWriter) else None


def _c1_naive_utc(value):
    if value is None:
        return None
    if isinstance(value, datetime):
        parsed = value
    else:
        text = str(value).strip()
        if not text:
            return None
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if parsed.tzinfo is not None:
        return parsed.astimezone(timezone.utc).replace(tzinfo=None)
    return parsed


def _c1_ts_key(value) -> str:
    dt = _c1_naive_utc(value)
    return "" if dt is None else dt.isoformat(sep=" ", timespec="microseconds")


def _c1_json_norm(value):
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, datetime):
        return _c1_ts_key(value)
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value).hex()
    return str(value)


def _require_pyiceberg_snapshot(tbl, table_name: str, snapshot_id: int) -> int:
    sid = int(snapshot_id)
    if tbl.snapshot_by_id(sid) is None:
        raise RuntimeError(f"C1 expired or missing snapshot for {table_name}: {sid}")
    return sid


def _pyiceberg_partition_fingerprints(tbl, table_name: str, snapshot_id: int) -> dict[tuple[str, str], str]:
    sid = _require_pyiceberg_snapshot(tbl, table_name, snapshot_id)
    files_pa = tbl.inspect.files(snapshot_id=sid).select(
        ["content", "file_path", "file_size_in_bytes", "record_count", "partition"]
    )
    grouped: dict[tuple[str, str], list[tuple[str, int, int, int]]] = {}
    has_season = table_name in (MATCHES, PAYLOADS)
    for row in files_pa.to_pylist():
        part = row.get("partition") or {}
        cid_raw = part.get("competition_id")
        sk_raw = part.get("source_season_key") if has_season else ""
        key = (
            "" if cid_raw is None else str(cid_raw),
            "" if sk_raw is None else str(sk_raw),
        )
        grouped.setdefault(key, []).append(
            (
                str(row["file_path"]),
                int(row["file_size_in_bytes"]),
                int(row["record_count"]),
                int(row["content"]),
            )
        )
    return {
        key: hashlib.sha256(
            json.dumps(sorted(entries), separators=(",", ":")).encode("utf-8")
        ).hexdigest()
        for key, entries in grouped.items()
    }


def _c1_try_coerce_id_for_field(tbl, column: str, raw_val: str):
    from pyiceberg.types import IntegerType, LongType, StringType

    ftype = tbl.schema().find_field(column).field_type
    if isinstance(ftype, (LongType, IntegerType)):
        try:
            parsed = int(raw_val)
        except (TypeError, ValueError):
            return None
        return parsed if str(parsed) == str(raw_val) else None
    if isinstance(ftype, StringType):
        return str(raw_val)
    return raw_val


def _c1_balanced_or(terms):
    from pyiceberg.expressions import Or

    if len(terms) == 1:
        return terms[0]
    mid = len(terms) // 2
    return Or(_c1_balanced_or(terms[:mid]), _c1_balanced_or(terms[mid:]))


def _c1_pair_filter_chunks(tbl, pairs):
    from pyiceberg.expressions import And, EqualTo, In

    by_season: dict[str, list[object]] = {}
    for cid, sk in sorted(pairs):
        coerced = _c1_try_coerce_id_for_field(tbl, "competition_id", str(cid))
        if coerced is not None:
            by_season.setdefault(str(sk), []).append(coerced)
    season_terms = [
        And(EqualTo("source_season_key", sk), In("competition_id", cids))
        for sk, cids in sorted(by_season.items())
        if cids
    ]
    return [
        _c1_balanced_or(season_terms[idx : idx + _PYICEBERG_PAIR_SEASON_CHUNK])
        for idx in range(0, len(season_terms), _PYICEBERG_PAIR_SEASON_CHUNK)
    ]


def _c1_summary_int(props, key: str) -> int | None:
    raw = props.get(key)
    if raw is None or raw == "":
        return None
    try:
        return int(raw)
    except (TypeError, ValueError):
        return None


def _pyiceberg_classify_ancestry(tbl, old_sid: int, new_sid: int):
    """Classify snapshot ancestry from old_sid to new_sid, or return None.

    Mirrors Trino ``_append_only_ancestry``: pure ``replace`` commits with
    equal added/deleted record counts and zero delete files preserve logical
    rows, while ``append`` commits without interleaved rewrites expose exact
    added data files.
    """
    old_pin = _require_pyiceberg_snapshot(tbl, "table", old_sid)
    new_pin = _require_pyiceberg_snapshot(tbl, "table", new_sid)
    if old_pin == new_pin:
        return {"appends": {}, "rewrites": set(), "interleaved": False}
    old_snap = tbl.snapshot_by_id(old_pin)
    if old_snap is None:
        return None
    expected_schema_id = old_snap.schema_id

    appends: dict[int, tuple[int, int]] = {}
    rewrites: set[int] = set()
    visited: set[int] = set()
    interleaved = False
    sid: int | None = new_pin
    steps = 0
    while sid != old_pin:
        if sid is None or sid in visited or steps >= 1024:
            return None
        visited.add(sid)
        steps += 1
        snap = tbl.snapshot_by_id(sid)
        if snap is None or snap.summary is None:
            return None
        if snap.schema_id != expected_schema_id:
            return None
        op_raw = snap.summary.operation
        op = (
            op_raw.value.lower()
            if hasattr(op_raw, "value")
            else str(op_raw).lower()
        )
        props = snap.summary.additional_properties or {}
        for del_key in (
            "added-delete-files",
            "deleted-delete-files",
            "added-position-deletes",
            "deleted-position-deletes",
            "added-equality-deletes",
            "deleted-equality-deletes",
        ):
            val = _c1_summary_int(props, del_key)
            if val is not None and val != 0:
                return None

        if op == "replace":
            added_files = _c1_summary_int(props, "added-data-files")
            deleted_files = _c1_summary_int(props, "deleted-data-files")
            added_rows = _c1_summary_int(props, "added-records")
            deleted_rows = _c1_summary_int(props, "deleted-records")
            if (
                deleted_files is None
                or deleted_files <= 0
                or added_rows is None
                or added_rows < 0
                or deleted_rows is None
                or added_rows != deleted_rows
                or (added_files is not None and added_files < 1 and added_rows != 0)
            ):
                return None
            rewrites.add(sid)
        elif op == "append":
            added_files = _c1_summary_int(props, "added-data-files")
            added_rows = _c1_summary_int(props, "added-records")
            deleted_files = _c1_summary_int(props, "deleted-data-files") or 0
            deleted_rows = _c1_summary_int(props, "deleted-records") or 0
            if (
                added_files is None
                or added_files < 1
                or added_rows is None
                or added_rows < 0
                or deleted_files != 0
                or deleted_rows != 0
            ):
                return None
            appends[sid] = (added_files, added_rows)
            if rewrites:
                interleaved = True
        else:
            return None
        sid = snap.parent_snapshot_id
    return {"appends": appends, "rewrites": rewrites, "interleaved": interleaved}


def _c1_identity_partition_indexes(tbl, spec_id: int, col_names: Sequence[str]) -> dict[str, int]:
    from pyiceberg.transforms import IdentityTransform

    spec = tbl.specs().get(spec_id)
    if spec is None:
        return {}
    schema = tbl.schema()
    wanted = set(col_names)
    indexes: dict[str, int] = {}
    for pos, pfield in enumerate(spec.fields):
        if not isinstance(pfield.transform, IdentityTransform):
            continue
        try:
            src_name = schema.find_field(pfield.source_id).name
        except Exception:
            continue
        if src_name in wanted:
            indexes[src_name] = pos
    return indexes


def _c1_arrow_scan_tasks(tbl, tasks, selected_cols: Sequence[str]):
    if not tasks:
        return []
    available = {field.name for field in tbl.schema().fields}
    present = tuple(dict.fromkeys(col for col in selected_cols if col in available))
    if not present:
        return []
    # Stream: a list() here kept every Arrow batch of a full-universe scan
    # resident at once (the 28.12 OOM kills). All callers iterate once.
    return stream_pyiceberg_tasks(
        tbl,
        tasks,
        present,
        parquet_row_threshold=100_000,
    )


def _c1_value_mask(column, keep):
    """Boolean mask of rows whose Python value satisfies ``keep``.

    ``keep`` runs once per distinct value (``None`` included), so the result
    equals ``[keep(v) for v in column.to_pylist()]`` without converting rows.
    """
    if pa.types.is_null(column.type):
        return pa.array([bool(keep(None))] * len(column), type=pa.bool_())
    distinct = pc.unique(column).to_pylist()
    wanted = [value for value in distinct if value is not None and keep(value)]
    mask = pc.is_in(column, value_set=pa.array(wanted, type=column.type))
    if None in distinct and keep(None):
        mask = pc.or_(mask, pc.is_null(column))
    return mask


def _c1_project_columns(batch, columns: Sequence[str], present) -> pa.Table:
    """Project ``batch`` to ``columns``; absent columns become all-null."""
    arrays = [
        batch.column(col) if col in present else pa.nulls(batch.num_rows)
        for col in columns
    ]
    return pa.Table.from_arrays(arrays, names=list(columns))


def _c1_concat_parts(parts: list[pa.Table], columns: Sequence[str]) -> pa.Table:
    if not parts:
        return pa.Table.from_arrays(
            [pa.nulls(0) for _ in columns], names=list(columns)
        )
    return pa.concat_tables(parts, promote_options="permissive")


def _c1_scan_snapshot_for_pairs(
    tbl,
    table_name: str,
    snapshot_id: int,
    columns: tuple[str, ...],
    pairs,
    *,
    check_fn=None,
) -> pa.Table:
    """Rows of the requested pairs as one Arrow table, in scan order.

    ``.to_pylist()`` of the result equals the old list of row dicts.
    """
    from pyiceberg.expressions import AlwaysTrue

    sid = _require_pyiceberg_snapshot(tbl, table_name, snapshot_id)
    pair_set = {(str(cid), str(sk)) for cid, sk in pairs}
    if not pair_set:
        return _c1_concat_parts([], columns)
    available = {field.name for field in tbl.schema().fields}
    present = tuple(dict.fromkeys(col for col in columns if col in available))
    if check_fn is not None:
        check_fn(mutation=False)

    tasks = list(
        tbl.scan(
            row_filter=AlwaysTrue(),
            selected_fields=present or ("competition_id",),
            snapshot_id=sid,
        ).plan_files()
    )
    if check_fn is not None:
        check_fn(mutation=False)

    pruned_tasks = []
    unpruned_tasks = []
    spec_idx_cache: dict[int, tuple[int, int] | None] = {}
    for task in tasks:
        spec_id = task.file.spec_id
        if spec_id not in spec_idx_cache:
            idxs = _c1_identity_partition_indexes(
                tbl, spec_id, ("competition_id", "source_season_key")
            )
            spec_idx_cache[spec_id] = (
                (idxs["competition_id"], idxs["source_season_key"])
                if "competition_id" in idxs and "source_season_key" in idxs
                else None
            )
        pair_pos = spec_idx_cache[spec_id]
        if pair_pos is not None:
            part = task.file.partition
            cid_val = part[pair_pos[0]]
            sk_val = part[pair_pos[1]]
            if ("" if cid_val is None else str(cid_val), "" if sk_val is None else str(sk_val)) in pair_set:
                pruned_tasks.append(task)
        else:
            unpruned_tasks.append(task)

    # Rows stay columnar: a full-universe pass is ~5.5 M rows, and one Python
    # dict per row (the old to_pylist) cost ~5 GiB inside the wave's cgroup.
    parts: list[pa.Table] = []
    pair_cids = {cid for cid, _ in pair_set}
    pair_sks = {sk for _, sk in pair_set}
    try:
        if pruned_tasks:
            # Identity partitions already match a requested pair row for row.
            for batch in _c1_arrow_scan_tasks(
                tbl, pruned_tasks, present or ("competition_id",)
            ):
                if check_fn is not None:
                    check_fn(mutation=False)
                parts.append(_c1_project_columns(batch, columns, present))
        if unpruned_tasks:
            need_cols = tuple(
                dict.fromkeys((*present, "competition_id", "source_season_key"))
            )
            for batch in _c1_arrow_scan_tasks(tbl, unpruned_tasks, need_cols):
                if check_fn is not None:
                    check_fn(mutation=False)
                cid_col = batch.column("competition_id")
                sk_col = batch.column("source_season_key")
                # Coarse vectorised filter, then the exact pair check on the
                # survivors only.
                coarse = pc.and_(
                    _c1_value_mask(cid_col, lambda v: str(v) in pair_cids),
                    _c1_value_mask(sk_col, lambda v: str(v) in pair_sks),
                )
                batch = batch.filter(coarse)
                if not batch.num_rows:
                    continue
                exact = [
                    (str(cid), str(sk)) in pair_set
                    for cid, sk in zip(
                        batch.column("competition_id").to_pylist(),
                        batch.column("source_season_key").to_pylist(),
                    )
                ]
                batch = batch.filter(pa.array(exact, type=pa.bool_()))
                if batch.num_rows:
                    parts.append(_c1_project_columns(batch, columns, present))
    finally:
        pa.default_memory_pool().release_unused()
    if check_fn is not None:
        check_fn(mutation=False)
    return _c1_concat_parts(parts, columns)


def _c1_scan_snapshot_for_pairs_match_ids(
    tbl,
    table_name: str,
    snapshot_id: int,
    pairs,
    *,
    check_fn=None,
) -> set[str]:
    """Stream only match_id strings for pruned (competition_id, source_season_key) tasks."""
    from pyiceberg.expressions import AlwaysTrue

    sid = _require_pyiceberg_snapshot(tbl, table_name, snapshot_id)
    pair_set = {(str(cid), str(sk)) for cid, sk in pairs}
    if not pair_set:
        return set()
    available = {field.name for field in tbl.schema().fields}
    if "match_id" not in available:
        return set()
    if check_fn is not None:
        check_fn(mutation=False)

    tasks = list(
        tbl.scan(
            row_filter=AlwaysTrue(),
            selected_fields=("match_id",),
            snapshot_id=sid,
        ).plan_files()
    )
    if check_fn is not None:
        check_fn(mutation=False)

    pruned_tasks = []
    unpruned_tasks = []
    spec_idx_cache: dict[int, tuple[int, int] | None] = {}
    for task in tasks:
        spec_id = task.file.spec_id
        if spec_id not in spec_idx_cache:
            idxs = _c1_identity_partition_indexes(
                tbl, spec_id, ("competition_id", "source_season_key")
            )
            spec_idx_cache[spec_id] = (
                (idxs["competition_id"], idxs["source_season_key"])
                if "competition_id" in idxs and "source_season_key" in idxs
                else None
            )
        pair_pos = spec_idx_cache[spec_id]
        if pair_pos is not None:
            part = task.file.partition
            cid_val = part[pair_pos[0]]
            sk_val = part[pair_pos[1]]
            if ("" if cid_val is None else str(cid_val), "" if sk_val is None else str(sk_val)) in pair_set:
                pruned_tasks.append(task)
        else:
            unpruned_tasks.append(task)

    ids: set[str] = set()
    try:
        if pruned_tasks:
            for batch in _c1_arrow_scan_tasks(tbl, pruned_tasks, ("match_id",)):
                if check_fn is not None:
                    check_fn(mutation=False)
                for mid in batch.column("match_id").to_pylist():
                    if mid is not None:
                        ids.add(str(mid))
        if unpruned_tasks:
            need_cols = tuple(
                dict.fromkeys(("match_id", "competition_id", "source_season_key"))
            )
            for batch in _c1_arrow_scan_tasks(tbl, unpruned_tasks, need_cols):
                if check_fn is not None:
                    check_fn(mutation=False)
                mids = batch.column("match_id").to_pylist()
                cids = (
                    batch.column("competition_id").to_pylist()
                    if "competition_id" in batch.schema.names
                    else [None] * batch.num_rows
                )
                sks = (
                    batch.column("source_season_key").to_pylist()
                    if "source_season_key" in batch.schema.names
                    else [None] * batch.num_rows
                )
                for mid, cid, sk in zip(mids, cids, sks):
                    if mid is not None and (str(cid), str(sk)) in pair_set:
                        ids.add(str(mid))
    finally:
        pa.default_memory_pool().release_unused()
    if check_fn is not None:
        check_fn(mutation=False)
    return ids


def _c1_partition_date(d_val) -> date | None:
    if d_val is None:
        return None
    if isinstance(d_val, datetime):
        return d_val.date()
    if isinstance(d_val, date):
        return d_val
    if type(d_val) is int:
        return CONTROL_DAY + timedelta(days=d_val)
    return date.fromisoformat(str(d_val)[:10])


def _c1_scan_existing_inputs(c1_tbl, first_day: date, *, check_fn=None) -> list[tuple[date, str, str, str]]:
    from pyiceberg.expressions import And, EqualTo, GreaterThanOrEqual

    snap = c1_tbl.current_snapshot()
    if snap is None:
        return []
    if check_fn is not None:
        check_fn(mutation=False)
    input_filter = And(
        GreaterThanOrEqual("deadline_day", first_day),
        EqualTo("kind", "input"),
    )
    tasks = list(
        c1_tbl.scan(
            row_filter=input_filter,
            selected_fields=("deadline_day", "competition_id", "source_season_key", "match_id", "kind"),
            snapshot_id=int(snap.snapshot_id),
        ).plan_files()
    )
    pruned_tasks = []
    unpruned_tasks = []
    spec_idx_cache: dict[int, int | None] = {}
    for task in tasks:
        spec_id = task.file.spec_id
        if spec_id not in spec_idx_cache:
            idxs = _c1_identity_partition_indexes(c1_tbl, spec_id, ("deadline_day",))
            spec_idx_cache[spec_id] = idxs.get("deadline_day")
        day_pos = spec_idx_cache[spec_id]
        if day_pos is not None:
            d_val = _c1_partition_date(task.file.partition[day_pos])
            if d_val is not None and d_val >= first_day:
                pruned_tasks.append(task)
        else:
            unpruned_tasks.append(task)

    result: list[tuple[date, str, str, str]] = []
    try:
        for batch in _c1_arrow_scan_tasks(
            c1_tbl,
            [*pruned_tasks, *unpruned_tasks],
            ("deadline_day", "competition_id", "source_season_key", "match_id", "kind"),
        ):
            if check_fn is not None:
                check_fn(mutation=False)
            if batch.num_rows == 0:
                continue
            mask = pc.equal(pc.cast(batch.column("kind"), pa.string()), "input")
            if not pc.any(mask).as_py():
                continue
            filtered = batch.filter(mask)
            d_list = filtered.column("deadline_day").to_pylist()
            cid_list = filtered.column("competition_id").to_pylist()
            sk_list = filtered.column("source_season_key").to_pylist()
            mid_list = filtered.column("match_id").to_pylist()
            for d_val, cid_val, sk_val, mid_val in zip(d_list, cid_list, sk_list, mid_list):
                if not isinstance(d_val, date) or isinstance(d_val, datetime):
                    d_val = date.fromisoformat(str(d_val)[:10])
                if d_val < first_day:
                    continue
                result.append((d_val, str(cid_val), str(sk_val), str(mid_val)))
    finally:
        pa.default_memory_pool().release_unused()
    return result


def _c1_scan_existing_touched(
    c1_tbl,
    first_day: date,
    last_day: date,
    future_days: Sequence[date],
    *,
    check_fn=None,
) -> list[dict]:
    from pyiceberg.expressions import (
        And,
        EqualTo,
        GreaterThanOrEqual,
        In,
        LessThanOrEqual,
    )

    snap = c1_tbl.current_snapshot()
    if snap is None:
        return []
    if check_fn is not None:
        check_fn(mutation=False)
    future_list = sorted({d for d in future_days if d != CONTROL_DAY})
    future_set = set(future_list)
    day_terms = [
        EqualTo("deadline_day", CONTROL_DAY),
        And(
            GreaterThanOrEqual("deadline_day", first_day),
            LessThanOrEqual("deadline_day", last_day),
        ),
    ]
    if future_list:
        day_terms.append(In("deadline_day", future_list))
    touched_filter = _c1_balanced_or(day_terms)
    tasks = list(
        c1_tbl.scan(
            row_filter=touched_filter,
            snapshot_id=int(snap.snapshot_id),
        ).plan_files()
    )
    all_cols = tuple(field.name for field in c1_tbl.schema().fields)
    pruned_tasks = []
    unpruned_tasks = []
    spec_idx_cache: dict[int, int | None] = {}
    for task in tasks:
        spec_id = task.file.spec_id
        if spec_id not in spec_idx_cache:
            idxs = _c1_identity_partition_indexes(c1_tbl, spec_id, ("deadline_day",))
            spec_idx_cache[spec_id] = idxs.get("deadline_day")
        day_pos = spec_idx_cache[spec_id]
        if day_pos is not None:
            d_val = _c1_partition_date(task.file.partition[day_pos])
            if d_val is not None and (
                d_val == CONTROL_DAY
                or first_day <= d_val <= last_day
                or d_val in future_set
            ):
                pruned_tasks.append(task)
        else:
            unpruned_tasks.append(task)

    rows: list[dict] = []
    try:
        for batch in _c1_arrow_scan_tasks(c1_tbl, [*pruned_tasks, *unpruned_tasks], all_cols):
            if check_fn is not None:
                check_fn(mutation=False)
            for row in batch.to_pylist():
                d_val = row.get("deadline_day")
                if not isinstance(d_val, date) or isinstance(d_val, datetime):
                    d_val = date.fromisoformat(str(d_val)[:10])
                if (
                    d_val == CONTROL_DAY
                    or first_day <= d_val <= last_day
                    or d_val in future_set
                ):
                    rows.append(row)
    finally:
        pa.default_memory_pool().release_unused()
    return rows


def _c1_scan_snapshot_for_ids(
    tbl,
    table_name: str,
    snapshot_id: int,
    columns: tuple[str, ...],
    id_col: str,
    target_ids,
    *,
    partition_filter=None,
    check_fn=None,
) -> list[dict]:
    """Single-pass snapshot scan pruned by Iceberg column bounds and filtered in Arrow."""
    from pyiceberg.conversions import from_bytes

    target_str_set = {str(v) for v in target_ids if v is not None}
    if not target_str_set:
        return []
    sid = _require_pyiceberg_snapshot(tbl, table_name, snapshot_id)
    schema = tbl.schema()
    available = {field.name for field in schema.fields}
    if id_col not in available:
        return []
    coerced_values = {
        coerced
        for raw_s in target_str_set
        if (coerced := _c1_try_coerce_id_for_field(tbl, id_col, raw_s)) is not None
    }
    if not coerced_values:
        return []
    match_str_set = {str(v) for v in coerced_values}
    try:
        coerced_sorted = sorted(coerced_values)
    except TypeError:
        coerced_sorted = None

    out_present = tuple(col for col in columns if col in available)
    missing = [col for col in columns if col not in available]
    scan_cols = tuple(dict.fromkeys([*out_present, id_col]))
    id_field = schema.find_field(id_col)
    id_fid = id_field.field_id
    id_ftype = id_field.field_type

    if check_fn is not None:
        check_fn(mutation=False)
    scan = (
        tbl.scan(row_filter=partition_filter, selected_fields=scan_cols, snapshot_id=sid)
        if partition_filter is not None
        else tbl.scan(selected_fields=scan_cols, snapshot_id=sid)
    )
    tasks = list(scan.plan_files())
    if not tasks:
        return []
    if check_fn is not None:
        check_fn(mutation=False)

    if coerced_sorted is None:
        kept_tasks = tasks
    else:
        kept_tasks = []
        for task in tasks:
            df = task.file
            lows = df.lower_bounds or {}
            highs = df.upper_bounds or {}
            raw_lo = lows.get(id_fid)
            raw_hi = highs.get(id_fid)
            if raw_lo is None or raw_hi is None:
                kept_tasks.append(task)
                continue
            try:
                lo = from_bytes(id_ftype, raw_lo)
                hi = from_bytes(id_ftype, raw_hi)
                if lo > hi:
                    kept_tasks.append(task)
                    continue
                pos = bisect.bisect_left(coerced_sorted, lo)
                if pos < len(coerced_sorted) and coerced_sorted[pos] <= hi:
                    kept_tasks.append(task)
            except Exception:
                kept_tasks.append(task)

    if not kept_tasks:
        return []

    rows: list[dict] = []
    try:
        for batch in stream_pyiceberg_tasks(
            tbl,
            kept_tasks,
            scan_cols,
            row_filter=partition_filter,
            check_fn=(lambda: check_fn(mutation=False)) if check_fn is not None else None,
            parquet_row_threshold=100_000,
        ):
            if batch.num_rows == 0:
                continue
            id_vals = batch.column(id_col).to_pylist()
            match_idxs = [
                i
                for i, val in enumerate(id_vals)
                if val is not None and (val in coerced_values or str(val) in match_str_set)
            ]
            if not match_idxs:
                continue
            matched = batch.take(pa.array(match_idxs, type=pa.int32()))
            if out_present:
                batch_rows = matched.select(list(out_present)).to_pylist()
            else:
                batch_rows = [{} for _ in range(matched.num_rows)]
            if missing:
                for row in batch_rows:
                    for col in missing:
                        row.setdefault(col, None)
            rows.extend(batch_rows)
    finally:
        pa.default_memory_pool().release_unused()
    if check_fn is not None:
        check_fn(mutation=False)
    return rows


def _c1_scan_snapshot(tbl, table_name: str, snapshot_id: int, columns: tuple[str, ...], *, row_filter=None, check_fn=None):
    sid = _require_pyiceberg_snapshot(tbl, table_name, snapshot_id)
    available = {field.name for field in tbl.schema().fields}
    present = tuple(col for col in columns if col in available)
    missing = [col for col in columns if col not in available]
    if check_fn is not None:
        check_fn(mutation=False)
    scan = (
        tbl.scan(row_filter=row_filter, selected_fields=present or (), snapshot_id=sid)
        if row_filter is not None
        else tbl.scan(selected_fields=present or (), snapshot_id=sid)
    )
    if not present:
        count = scan.to_arrow().num_rows
        if check_fn is not None:
            check_fn(mutation=False)
        return [{col: None for col in columns} for _ in range(count)]
    tasks = list(scan.plan_files())
    rows: list[dict] = []
    try:
        for batch in stream_pyiceberg_tasks(
            tbl,
            tasks,
            present,
            row_filter=row_filter,
            check_fn=(lambda: check_fn(mutation=False)) if check_fn is not None else None,
            parquet_row_threshold=100_000,
        ):
            if missing:
                for row in batch.to_pylist():
                    for col in missing:
                        row.setdefault(col, None)
                    rows.append(row)
            else:
                rows.extend(batch.to_pylist())
    finally:
        pa.default_memory_pool().release_unused()
    if check_fn is not None:
        check_fn(mutation=False)
    return rows


def _c1_current_scope_and_seasons_pyiceberg(source_tables, pins, check_fn):
    from pyiceberg.expressions import EqualTo

    manifest_tbl = source_tables[MANIFEST]
    scope_tbl = source_tables[SCOPE]
    seasons_tbl = source_tables[SEASONS]

    def committed_batches(target_type: str) -> dict[str, str]:
        m_rows = _c1_scan_snapshot(
            manifest_tbl,
            MANIFEST,
            pins[MANIFEST],
            ("batch_id", "parser_version", "status"),
            row_filter=EqualTo("target_type", target_type),
            check_fn=check_fn,
        )
        out: dict[str, str] = {}
        for m in m_rows:
            pv = m.get("parser_version")
            st = m.get("status")
            bid = m.get("batch_id")
            if (
                bid is not None
                and pv in (PARSER_VERSION, LEGACY_PARSER_VERSION)
                and st in ("success", "not_modified")
            ):
                b_str = str(bid)
                if out.get(b_str) != PARSER_VERSION:
                    out[b_str] = str(pv)
        return out

    scope_committed = committed_batches("competition_profile")
    best_scope: dict[str, tuple[tuple[int, str, str, str], dict]] = {}
    if scope_committed:
        s_rows = _c1_scan_snapshot(
            scope_tbl,
            SCOPE,
            pins[SCOPE],
            (
                "competition_id",
                "decision",
                "_observed_at",
                "_ingested_at",
                "_target_batch_id",
            ),
            check_fn=check_fn,
        )
        for r in s_rows:
            bid = str(r.get("_target_batch_id") or "")
            pv = scope_committed.get(bid)
            if pv is None:
                continue
            cid_key = str(r["competition_id"])
            rank = (
                1 if pv == PARSER_VERSION else 0,
                _c1_ts_key(r.get("_observed_at")),
                _c1_ts_key(r.get("_ingested_at")),
                bid,
            )
            prev = best_scope.get(cid_key)
            if prev is None or rank >= prev[0]:
                best_scope[cid_key] = (rank, r)
    scope_map = {cid: str(pair[1]["decision"]) for cid, pair in best_scope.items()}

    seasons_committed = committed_batches("competition_seasons")
    best_seasons: dict[tuple[str, str], tuple[tuple[int, str, str, str], dict]] = {}
    if seasons_committed:
        se_rows = _c1_scan_snapshot(
            seasons_tbl,
            SEASONS,
            pins[SEASONS],
            (
                "competition_id",
                "source_season_key",
                "is_latest",
                "_observed_at",
                "_ingested_at",
                "_target_batch_id",
            ),
            check_fn=check_fn,
        )
        for r in se_rows:
            bid = str(r.get("_target_batch_id") or "")
            pv = seasons_committed.get(bid)
            if pv is None:
                continue
            nat = (str(r["competition_id"]), str(r["source_season_key"]))
            rank = (
                1 if pv == PARSER_VERSION else 0,
                _c1_ts_key(r.get("_observed_at")),
                _c1_ts_key(r.get("_ingested_at")),
                bid,
            )
            prev = best_seasons.get(nat)
            if prev is None or rank >= prev[0]:
                best_seasons[nat] = (rank, r)

    seasons_map: dict[tuple[str, str], bool] = {}
    for nat, (_, r) in best_seasons.items():
        latest = r.get("is_latest")
        if type(latest) is not bool:
            raise RuntimeError("C1 invalid source is_latest flag")
        seasons_map[nat] = latest
    return {"scope": scope_map, "seasons": seasons_map}


def _manifest_changes_pyiceberg(manifest_tbl, old_sid: int, new_sid: int, check_fn) -> list[tuple]:
    from pyiceberg.expressions import AlwaysTrue, EqualTo
    from pyiceberg.manifest import DataFileContent, ManifestEntryStatus
    from pyiceberg.table import FileScanTask

    old_pin = _require_pyiceberg_snapshot(manifest_tbl, MANIFEST, old_sid)
    new_pin = _require_pyiceberg_snapshot(manifest_tbl, MANIFEST, new_sid)
    if old_pin == new_pin:
        return []
    if check_fn is not None:
        check_fn(mutation=False)

    ancestry = _pyiceberg_classify_ancestry(manifest_tbl, old_pin, new_pin)
    if ancestry is not None and not ancestry["appends"]:
        return []

    if ancestry is not None and ancestry["appends"] and not ancestry["interleaved"]:
        append_sids = set(ancestry["appends"])
        expected_files = sum(af for af, _ in ancestry["appends"].values())
        expected_rows = sum(ar for _, ar in ancestry["appends"].values())
        new_snap = manifest_tbl.snapshot_by_id(new_pin)
        if new_snap is not None:
            added_files = []
            for mf in new_snap.manifests(manifest_tbl.io):
                if mf.added_snapshot_id not in append_sids:
                    continue
                for entry in mf.fetch_manifest_entry(manifest_tbl.io):
                    if (
                        entry.status == ManifestEntryStatus.ADDED
                        and entry.snapshot_id in append_sids
                    ):
                        added_files.append(entry.data_file)
            if (
                len(added_files) == expected_files
                and sum(df.record_count for df in added_files) == expected_rows
                and all(df.content == DataFileContent.DATA for df in added_files)
            ):
                tasks = [FileScanTask(df) for df in added_files]
                read_rows = 0
                changes: list[tuple] = []
                allowed_types = set(MANIFEST_TARGET_TYPES)
                try:
                    for batch in _c1_arrow_scan_tasks(
                        manifest_tbl,
                        tasks,
                        ("competition_id", "source_season_key", "target_type", "entity_id"),
                    ):
                        if check_fn is not None:
                            check_fn(mutation=False)
                        read_rows += batch.num_rows
                        cids = batch.column("competition_id").to_pylist()
                        sks = batch.column("source_season_key").to_pylist()
                        tts = batch.column("target_type").to_pylist()
                        eids = batch.column("entity_id").to_pylist()
                        for cid, sk, tt, eid in zip(cids, sks, tts, eids):
                            if tt in allowed_types:
                                changes.append((cid, sk, tt, eid))
                finally:
                    pa.default_memory_pool().release_unused()
                if read_rows == expected_rows:
                    if check_fn is not None:
                        check_fn(mutation=False)
                    return changes

    schema_cols = tuple(sorted(field.name for field in manifest_tbl.schema().fields))
    col_positions = {col: idx for idx, col in enumerate(schema_cols)}
    cid_pos = col_positions.get("competition_id")
    sk_pos = col_positions.get("source_season_key")
    tt_pos = col_positions.get("target_type")
    eid_pos = col_positions.get("entity_id")

    def bag_for_tasks(tasks: list):
        if check_fn is not None:
            check_fn(mutation=False)
        counts: Counter[bytes] = Counter()
        meta: dict[bytes, tuple] = {}
        if not tasks:
            return counts, meta
        try:
            for batch in _c1_arrow_scan_tasks(manifest_tbl, tasks, schema_cols):
                if check_fn is not None:
                    check_fn(mutation=False)
                n_rows = batch.num_rows
                if n_rows == 0:
                    continue
                col_lists = [batch.column(col).to_pylist() for col in schema_cols]
                for idx in range(n_rows):
                    normalized = [
                        _c1_json_norm(col_lists[c_i][idx])
                        for c_i in range(len(schema_cols))
                    ]
                    digest = hashlib.sha256(
                        json.dumps(normalized, separators=(",", ":")).encode("utf-8")
                    ).digest()
                    counts[digest] += 1
                    if digest not in meta:
                        meta[digest] = (
                            col_lists[cid_pos][idx] if cid_pos is not None else None,
                            col_lists[sk_pos][idx] if sk_pos is not None else None,
                            col_lists[tt_pos][idx] if tt_pos is not None else None,
                            col_lists[eid_pos][idx] if eid_pos is not None else None,
                        )
        finally:
            pa.default_memory_pool().release_unused()
        if check_fn is not None:
            check_fn(mutation=False)
        return counts, meta

    changes = []
    for target_type in MANIFEST_TARGET_TYPES:
        old_tasks = list(
            manifest_tbl.scan(
                row_filter=EqualTo("target_type", target_type),
                snapshot_id=old_pin,
                selected_fields=schema_cols,
            ).plan_files()
        )
        new_tasks = list(
            manifest_tbl.scan(
                row_filter=EqualTo("target_type", target_type),
                snapshot_id=new_pin,
                selected_fields=schema_cols,
            ).plan_files()
        )

        def _sig(task):
            if task.delete_files:
                return None
            return (
                task.file.file_path,
                task.file.file_size_in_bytes,
                task.file.record_count,
            )

        old_sigs = Counter(s for t in old_tasks if (s := _sig(t)) is not None)
        new_sigs = Counter(s for t in new_tasks if (s := _sig(t)) is not None)
        common = old_sigs & new_sigs

        rem_old_common = Counter(common)
        diff_old_tasks = []
        for t in old_tasks:
            s = _sig(t)
            if s is not None and rem_old_common[s] > 0:
                rem_old_common[s] -= 1
            else:
                diff_old_tasks.append(t)

        rem_new_common = Counter(common)
        diff_new_tasks = []
        for t in new_tasks:
            s = _sig(t)
            if s is not None and rem_new_common[s] > 0:
                rem_new_common[s] -= 1
            else:
                diff_new_tasks.append(t)

        before_counts, before_meta = bag_for_tasks(diff_old_tasks)
        after_counts, after_meta = bag_for_tasks(diff_new_tasks)
        for digest, mult in (after_counts - before_counts).items():
            changes.extend([after_meta[digest]] * mult)
        for digest, mult in (before_counts - after_counts).items():
            changes.extend([before_meta[digest]] * mult)
    return changes


def _read_controls_pyiceberg(pywriter, check_fn=None) -> list[tuple]:
    from pyiceberg.exceptions import NoSuchTableError
    from pyiceberg.expressions import And, EqualTo, In

    if check_fn is not None:
        check_fn(mutation=False)
    try:
        c1_tbl = pywriter.load_table(C1_DATABASE, C1_TABLE_NAME)
    except NoSuchTableError:
        return []
    rows = (
        c1_tbl.scan(
            row_filter=And(
                EqualTo("deadline_day", CONTROL_DAY),
                In("kind", ["checkpoint", "checkpoint_part"]),
            ),
            selected_fields=(
                "competition_id",
                "source_season_key",
                "match_id",
                "kind",
                "generation",
                "complete",
                "checkpoint_json",
            ),
        )
        .to_arrow()
        .to_pylist()
    )
    if check_fn is not None:
        check_fn(mutation=False)
    return [
        (
            r.get("competition_id"),
            r.get("source_season_key"),
            r.get("match_id"),
            r.get("kind"),
            r.get("generation"),
            r.get("complete"),
            r.get("checkpoint_json"),
        )
        for r in rows
    ]


def _require_checkpoint_unchanged_pyiceberg(pywriter, expected_controls, check_fn=None) -> None:
    current = _read_controls_pyiceberg(pywriter, check_fn=check_fn)
    if Counter(tuple(row) for row in current) != Counter(
        tuple(row) for row in expected_controls
    ):
        raise RuntimeError("C1 checkpoint changed during refresh")


def _refresh_pyiceberg(
    manager,
    pywriter,
    *,
    first_day=None,
    last_day=None,
    writer_lock=None,
    defer_large_during_wave=False,
):
    from pyiceberg.exceptions import CommitFailedException, NoSuchTableError
    from pyiceberg.expressions import (
        And,
        EqualTo,
        GreaterThanOrEqual,
        In,
        LessThanOrEqual,
        Or,
    )
    from pyiceberg.io.pyarrow import schema_to_pyarrow

    from scrapers.base.pyiceberg_writer import rows_to_aligned_arrow
    from scrapers.fotmob.trino_instrumentation import (
        coerce_rows_for_arrow_schema,
        ensure_fotmob_pyiceberg_table,
    )

    bootstrap = first_day is not None
    if bootstrap and writer_lock is not None:
        with _write_lease(manager, writer_lock):
            return _refresh_pyiceberg(
                manager,
                pywriter,
                first_day=first_day,
                last_day=last_day,
            )

    manager_check = getattr(manager, "check_write_authority", None)

    def check_authority(*, mutation: bool = False, lease_authority=None) -> None:
        if callable(manager_check):
            manager_check(mutation=mutation)
        elif lease_authority is not None and hasattr(lease_authority, "check"):
            lease_authority.check()

    if bootstrap:
        first_day = date.fromisoformat(str(first_day))
        last_day = date.fromisoformat(str(last_day))
        if first_day <= CONTROL_DAY or last_day < first_day:
            raise ValueError("invalid C1 bootstrap range")
        check_authority(mutation=True)
        ensure_fotmob_pyiceberg_table(
            pywriter,
            C1_DATABASE,
            C1_TABLE_NAME,
            partition_cols=("deadline_day",),
        )
        check_authority(mutation=True)

    controls = _read_controls_pyiceberg(pywriter, check_fn=check_authority)
    previous = None if bootstrap else _read_checkpoint(controls)
    if previous is not None and (
        previous.get("contract_version") != CONTRACT_VERSION
        or previous.get("parser_versions") != [PARSER_VERSION, LEGACY_PARSER_VERSION]
    ):
        raise RuntimeError("C1 contract changed; approved rebootstrap required")
    if not bootstrap:
        first_day = date.fromisoformat(previous["first_day"])
        last_day = max(
            date.fromisoformat(previous["last_day"]),
            datetime.now(timezone.utc).date() - timedelta(days=1),
        )

    source_tables = {}
    before: dict[str, int] = {}
    for table_name in SOURCES:
        check_authority(mutation=False)
        try:
            tbl = pywriter.load_table(C1_DATABASE, table_name)
        except NoSuchTableError as exc:
            raise RuntimeError(f"C1 source has no snapshot: {table_name}") from exc
        snap = tbl.current_snapshot()
        if snap is None:
            raise RuntimeError(f"C1 source has no snapshot: {table_name}")
        source_tables[table_name] = tbl
        before[table_name] = int(snap.snapshot_id)

    files = {
        table_name: _pyiceberg_partition_fingerprints(
            source_tables[table_name], table_name, before[table_name]
        )
        for table_name in (MATCHES, PAYLOADS)
    }
    semantic = _c1_current_scope_and_seasons_pyiceberg(
        source_tables, before, check_authority
    )
    all_pairs = set(files[MATCHES])
    has_semantics = previous is not None and previous.get("detection") == 2
    affected = set() if has_semantics else set(all_pairs)

    target_inputs_cache: list[tuple[date, str, str, str]] | None = None

    def _get_target_inputs() -> list[tuple[date, str, str, str]]:
        nonlocal target_inputs_cache
        if target_inputs_cache is None:
            try:
                c1_read_tbl = pywriter.load_table(C1_DATABASE, C1_TABLE_NAME)
                target_inputs_cache = _c1_scan_existing_inputs(
                    c1_read_tbl, first_day, check_fn=check_authority
                )
            except NoSuchTableError:
                target_inputs_cache = []
        return target_inputs_cache

    if previous is not None:
        for table_name in (MATCHES, PAYLOADS):
            prev_files = _decoded_pairs(previous["files"][table_name])
            old_sid = int(previous["snapshots"][table_name])
            new_sid = before[table_name]
            if old_sid != new_sid:
                ancestry = _pyiceberg_classify_ancestry(
                    source_tables[table_name], old_sid, new_sid
                )
                if ancestry is not None and not ancestry["appends"]:
                    continue
            if prev_files and any(len(digest) != 64 for digest in prev_files.values()):
                # Seamless upgrade from a Trino-checksum checkpoint without false
                # full-universe rebuild: compare pinned old_sid vs new_sid with SHA-256.
                if old_sid != new_sid:
                    old_sha_files = _pyiceberg_partition_fingerprints(
                        source_tables[table_name], table_name, old_sid
                    )
                    affected |= changed_pairs(old_sha_files, files[table_name])
            else:
                affected |= changed_pairs(prev_files, files[table_name])

        changed_competitions: set[str] = set()
        ids: set[str] = set()
        if before[MANIFEST] != int(previous["snapshots"][MANIFEST]):
            for cid, sk, target_type, mid in _manifest_changes_pyiceberg(
                source_tables[MANIFEST],
                int(previous["snapshots"][MANIFEST]),
                before[MANIFEST],
                check_authority,
            ):
                if target_type in ("competition_profile", "competition_seasons"):
                    changed_competitions.add(str(cid))
                elif target_type == "match":
                    ids.add(str(mid))
                    if cid is not None and sk is not None:
                        affected.add((str(cid), str(sk)))
                else:
                    affected.add((str(cid), str(sk)))
        if has_semantics:
            changed_competitions |= changed_pairs(
                dict(previous["scope_decisions"]), semantic["scope"]
            )
            old_seasons = _decoded_pairs(previous["seasons_latest"])
            affected |= changed_pairs(old_seasons, semantic["seasons"])
            old_latest = {cid for (cid, _), latest in old_seasons.items() if latest}
            new_latest = {
                cid for (cid, _), latest in semantic["seasons"].items() if latest
            }
            changed_competitions |= old_latest ^ new_latest
        affected |= {pair for pair in all_pairs if pair[0] in changed_competitions}

        forward_scanned_pairs: set[tuple[str, str]] = set()
        reverse_searched_ids: set[str] = set()
        while True:
            known = set(affected)
            new_pairs = affected - forward_scanned_pairs
            if new_pairs:
                for table_name in (MATCHES, PAYLOADS):
                    tbl = source_tables[table_name]
                    old_sid = int(previous["snapshots"][table_name])
                    new_sid = before[table_name]
                    sids = (new_sid,) if old_sid == new_sid else (old_sid, new_sid)
                    for sid in sids:
                        ids.update(
                            _c1_scan_snapshot_for_pairs_match_ids(
                                tbl,
                                table_name,
                                sid,
                                new_pairs,
                                check_fn=check_authority,
                            )
                        )
                ids.update(
                    mid
                    for _, cid, sk, mid in _get_target_inputs()
                    if (cid, sk) in new_pairs and mid is not None
                )
                forward_scanned_pairs.update(new_pairs)

            if ids:
                new_ids = ids - reverse_searched_ids
                if new_ids:
                    matches_tbl = source_tables[MATCHES]
                    for r in _c1_scan_snapshot_for_ids(
                        matches_tbl,
                        MATCHES,
                        before[MATCHES],
                        ("competition_id", "source_season_key"),
                        "match_id",
                        new_ids,
                        check_fn=check_authority,
                    ):
                        pair = (
                            str(r["competition_id"]),
                            str(r["source_season_key"]),
                        )
                        if pair in all_pairs:
                            affected.add(pair)
                    for _, cid, sk, mid in _get_target_inputs():
                        if mid in new_ids:
                            affected.add((cid, sk))
                    reverse_searched_ids.update(new_ids)

            if affected == known:
                break
    else:
        affected |= {(cid, sk) for _, cid, sk, _ in _get_target_inputs()}

    if (
        defer_large_during_wave
        and not bootstrap
        and _defer_for_running_wave(pywriter, len(affected))
    ):
        # Nothing is published and the checkpoint is not advanced.
        return {"skipped": "wave_running", "seasons": len(affected), "rows": 0}

    checkpoint = {
        "contract_version": CONTRACT_VERSION,
        "detection": 2,
        "scope_decisions": [list(row) for row in sorted(semantic["scope"].items())],
        "seasons_latest": _encoded_pairs(semantic["seasons"]),
        "parser_versions": [PARSER_VERSION, LEGACY_PARSER_VERSION],
        "first_day": str(first_day),
        "last_day": str(last_day),
        "snapshots": before,
        "files": {table_name: _encoded_pairs(values) for table_name, values in files.items()},
    }
    checkpoint_json = json.dumps(checkpoint, sort_keys=True)
    generation = hashlib.sha256(checkpoint_json.encode()).hexdigest()
    replacements: dict[tuple, tuple] = {}

    if affected:
        matches_tbl = source_tables[MATCHES]
        raw_matches = _c1_scan_snapshot_for_pairs(
            matches_tbl,
            MATCHES,
            before[MATCHES],
            C1_CALENDAR_COLUMNS,
            affected,
            check_fn=check_authority,
        )

        nonempty_batches = {
            str(value)
            for value in pc.unique(raw_matches.column("_target_batch_id")).to_pylist()
            if value is not None
        }
        ls_manifests = _c1_scan_snapshot(
            source_tables[MANIFEST],
            MANIFEST,
            before[MANIFEST],
            (
                "batch_id",
                "competition_id",
                "source_season_key",
                "parser_version",
                "status",
                "completed_at",
            ),
            row_filter=EqualTo("target_type", "league_season"),
            check_fn=check_authority,
        )
        best_ls: dict[tuple[str, str], tuple[tuple[int, str, str], dict]] = {}
        for m in ls_manifests:
            cid_val = m.get("competition_id")
            sk_val = m.get("source_season_key")
            if cid_val is None or sk_val is None:
                continue
            pair_key = (str(cid_val), str(sk_val))
            if pair_key not in affected:
                continue
            pv = m.get("parser_version")
            st = m.get("status")
            eligible = (
                pv == PARSER_VERSION
                and st in ("success", "not_modified", "not_available")
            ) or (
                pv == LEGACY_PARSER_VERSION and st in ("success", "not_modified")
            )
            if not eligible:
                continue
            if st != "not_available" and str(m.get("batch_id")) not in nonempty_batches:
                continue
            rank = (
                1 if pv == PARSER_VERSION else 0,
                _c1_ts_key(m.get("completed_at")),
                str(m.get("batch_id") or ""),
            )
            prev = best_ls.get(pair_key)
            if prev is None or rank >= prev[0]:
                best_ls[pair_key] = (rank, m)

        committed_ls = {
            str(w["batch_id"]): str(w["parser_version"])
            for _, w in best_ls.values()
            if w.get("status") in ("success", "not_modified")
            and w.get("batch_id") is not None
        }

        # Only rows of a committed calendar batch can win; filter them in
        # Arrow and keep each winner as a compact tuple, not a row dict.
        calendar_rows = raw_matches.filter(
            _c1_value_mask(
                raw_matches.column("_target_batch_id"),
                lambda value: str(value or "") in committed_ls,
            )
        )
        best_calendar: dict[
            tuple[str, str, str], tuple[tuple[int, str, str, str], tuple]
        ] = {}
        for chunk in calendar_rows.to_batches(max_chunksize=65_536):
            for (
                cid_v, sk_v, mid_v, utc_v, fin_v, canc_v, bid_v, obs_v, ing_v,
            ) in zip(*(chunk.column(col).to_pylist() for col in C1_CALENDAR_COLUMNS)):
                bid = str(bid_v or "")
                pv = committed_ls[bid]
                nat = (str(cid_v), str(sk_v), str(mid_v))
                rank = (
                    1 if pv == PARSER_VERSION else 0,
                    _c1_ts_key(obs_v),
                    _c1_ts_key(ing_v),
                    bid,
                )
                prev = best_calendar.get(nat)
                if prev is None or rank >= prev[0]:
                    best_calendar[nat] = (rank, (cid_v, sk_v, mid_v, utc_v, fin_v, canc_v))
        del calendar_rows

        comps_with_latest = {
            cid for (cid, _), is_lat in semantic["seasons"].items() if is_lat
        }
        first_day_dt = datetime.combine(first_day, datetime.min.time())
        candidates: list[dict] = []
        for _, (cid_v, sk_v, mid_v, utc_v, fin_v, canc_v) in best_calendar.values():
            if canc_v is not False:
                continue
            cid_str = str(cid_v)
            sk_str = str(sk_v)
            if semantic["scope"].get(cid_str) != "included":
                continue
            if fin_v is not True:
                if (
                    semantic["seasons"].get((cid_str, sk_str)) is False
                    and cid_str in comps_with_latest
                ):
                    continue
            kickoff = _c1_naive_utc(utc_v)
            if kickoff is None or mid_v is None:
                continue
            deadline = kickoff + timedelta(hours=26)
            if deadline < first_day_dt:
                continue
            candidates.append(
                {
                    "competition_id": cid_str,
                    "source_season_key": sk_str,
                    "match_id_raw": mid_v,
                    "match_id": str(mid_v),
                    "deadline": deadline,
                    "deadline_day": deadline.date(),
                }
            )

        if candidates:
            cand_mids_str = sorted({c["match_id"] for c in candidates})
            payloads_tbl = source_tables[PAYLOADS]
            payload_first_ingested: dict[str, datetime] = {}
            for r in _c1_scan_snapshot_for_ids(
                payloads_tbl,
                PAYLOADS,
                before[PAYLOADS],
                ("match_id", "_ingested_at"),
                "match_id",
                cand_mids_str,
                check_fn=check_authority,
            ):
                mid_s = str(r.get("match_id"))
                ing = _c1_naive_utc(r.get("_ingested_at"))
                if ing is None:
                    continue
                prev_ing = payload_first_ingested.get(mid_s)
                if prev_ing is None or ing < prev_ing:
                    payload_first_ingested[mid_s] = ing

            manifest_tbl = source_tables[MANIFEST]
            na_runs_by_mid: dict[str, set[str]] = {}
            na_min_ts: dict[str, datetime] = {}
            na_max_ts: dict[str, datetime] = {}
            succ_by_mid: Counter[str] = Counter()
            for r in _c1_scan_snapshot_for_ids(
                manifest_tbl,
                MANIFEST,
                before[MANIFEST],
                ("entity_id", "status", "error_code", "run_id", "completed_at"),
                "entity_id",
                cand_mids_str,
                partition_filter=EqualTo("target_type", "match"),
                check_fn=check_authority,
            ):
                mid_s = str(r.get("entity_id"))
                st = r.get("status")
                if st == "success":
                    succ_by_mid[mid_s] += 1
                elif (
                    st == "not_available"
                    and r.get("error_code") == "source_data_not_found"
                ):
                    if r.get("run_id") is not None:
                        na_runs_by_mid.setdefault(mid_s, set()).add(
                            str(r["run_id"])
                        )
                    comp_dt = _c1_naive_utc(r.get("completed_at"))
                    if comp_dt is not None:
                        prev_min = na_min_ts.get(mid_s)
                        if prev_min is None or comp_dt < prev_min:
                            na_min_ts[mid_s] = comp_dt
                        prev_max = na_max_ts.get(mid_s)
                        if prev_max is None or comp_dt > prev_max:
                            na_max_ts[mid_s] = comp_dt

            cand_mid_set = set(cand_mids_str)
            raw_by_mid: dict[str, list[dict]] = {}
            # Only candidate matches become row dicts.
            for r in raw_matches.filter(
                _c1_value_mask(
                    raw_matches.column("match_id"),
                    lambda value: value is not None and str(value) in cand_mid_set,
                )
            ).to_pylist():
                raw_by_mid.setdefault(str(r["match_id"]), []).append(r)

            cands_by_mid_day: dict[tuple[str, date], list[dict]] = {}
            for c in candidates:
                cands_by_mid_day.setdefault(
                    (c["match_id"], c["deadline_day"]), []
                ).append(c)

            snap_metrics: dict[tuple[str, date], tuple[datetime | None, int]] = {}
            for (mid_s, d_day), md_rows in cands_by_mid_day.items():
                s_rows = raw_by_mid.get(mid_s, ())
                if not s_rows:
                    continue
                ingested_cutoff = datetime.combine(
                    d_day, datetime.min.time()
                ) - timedelta(days=4)
                iso_cutoff = (
                    datetime.combine(d_day, datetime.min.time()) - timedelta(days=3)
                ).strftime("%Y-%m-%dT%H:%M:%S")
                first_ft: datetime | None = None
                saw_unfinished = 0
                for md in md_rows:
                    md_deadline = md["deadline"]
                    unfin_start = md_deadline - timedelta(hours=23)
                    for s in s_rows:
                        s_ing = _c1_naive_utc(s.get("_ingested_at"))
                        if s_ing is None or s_ing < ingested_cutoff:
                            continue
                        s_utc = s.get("utc_time")
                        if s_utc is None or str(s_utc) < iso_cutoff:
                            continue
                        s_obs = _c1_naive_utc(s.get("_observed_at"))
                        if s.get("finished") is True:
                            if s_obs is not None and (
                                first_ft is None or s_obs < first_ft
                            ):
                                first_ft = s_obs
                        elif s.get("finished") is False:
                            if (
                                s_obs is not None
                                and unfin_start <= s_obs < md_deadline
                            ):
                                saw_unfinished += 1
                snap_metrics[(mid_s, d_day)] = (first_ft, saw_unfinished)

            for c in sorted(
                candidates,
                key=lambda item: (
                    item["deadline_day"],
                    item["competition_id"],
                    item["source_season_key"],
                    item["match_id"],
                ),
            ):
                mid_s = c["match_id"]
                d_day = c["deadline_day"]
                key = (
                    d_day,
                    c["competition_id"],
                    c["source_season_key"],
                    mid_s,
                    "input",
                )
                if key in replacements:
                    raise RuntimeError("C1 duplicate natural key")
                na_runs = len(na_runs_by_mid.get(mid_s, ()))
                na_spread = (
                    int((na_max_ts[mid_s] - na_min_ts[mid_s]).total_seconds())
                    if mid_s in na_min_ts and mid_s in na_max_ts
                    else 0
                )
                succ_cnt = int(succ_by_mid.get(mid_s, 0))
                first_ft, saw_unfin = snap_metrics.get((mid_s, d_day), (None, 0))
                replacements[key] = (
                    *key,
                    c["deadline"],
                    payload_first_ingested.get(mid_s),
                    na_runs,
                    na_spread,
                    succ_cnt,
                    first_ft,
                    saw_unfin,
                    generation,
                    True,
                    None,
                )

    if affected:
        for d_val, cid_str, sk_str, mid_str in _get_target_inputs():
            if (cid_str, sk_str) not in affected:
                continue
            key = (d_val, cid_str, sk_str, mid_str, "input")
            if key not in replacements:
                replacements[key] = (*key, *([None] * 7), generation, False, None)

    day_cursor = first_day
    while day_cursor <= last_day:
        key = (day_cursor, None, None, None, "day")
        replacements[key] = (*key, *([None] * 7), generation, True, None)
        day_cursor += timedelta(days=1)

    for mid_part, kind_part, payload in _checkpoint_payloads(
        checkpoint_json, generation
    ):
        key = (CONTROL_DAY, None, None, mid_part, kind_part)
        replacements[key] = (*key, *([None] * 7), generation, True, payload)

    for cid_ctrl, season_ctrl, mid_ctrl, kind_ctrl, *_ in controls:
        key = (CONTROL_DAY, cid_ctrl, season_ctrl, mid_ctrl, kind_ctrl)
        if key not in replacements:
            replacements[key] = (*key, *([None] * 7), generation, False, None)

    if not bootstrap:
        _require_checkpoint_unchanged_pyiceberg(
            pywriter, controls, check_fn=check_authority
        )

    touched_days = {key[0] for key in replacements}
    future_days = sorted(
        d for d in touched_days if d != CONTROL_DAY and not (first_day <= d <= last_day)
    )
    day_terms = [
        EqualTo("deadline_day", CONTROL_DAY),
        And(
            GreaterThanOrEqual("deadline_day", first_day),
            LessThanOrEqual("deadline_day", last_day),
        ),
    ]
    if future_days:
        day_terms.append(In("deadline_day", future_days))
    touched_filter = _c1_balanced_or(day_terms)

    with _write_lease(manager, writer_lock) as lease_authority:
        hold_deadline = (
            None if bootstrap else (time.monotonic() + C1_MAX_LOCK_HOLD_SECONDS)
        )

        def check_publish_fence(*, mutation: bool = True) -> None:
            if hold_deadline is not None and time.monotonic() >= hold_deadline:
                raise C1LockHoldOverrun(
                    "C1 publication exceeded its writer lock hold deadline"
                )
            check_authority(mutation=mutation, lease_authority=lease_authority)

        for attempt in range(pywriter._max_commit_retries):
            check_publish_fence(mutation=True)
            c1_tbl = ensure_fotmob_pyiceberg_table(
                pywriter,
                C1_DATABASE,
                C1_TABLE_NAME,
                partition_cols=("deadline_day",),
            )
            _require_checkpoint_unchanged_pyiceberg(
                pywriter,
                controls,
                check_fn=lambda mutation=False: check_publish_fence(mutation=mutation),
            )
            existing_touched = _c1_scan_existing_touched(
                c1_tbl,
                first_day,
                last_day,
                future_days,
                check_fn=lambda mutation=False: check_publish_fence(mutation=mutation),
            )
            publish_ts = datetime.now(timezone.utc).replace(tzinfo=None)
            final_rows: list[dict] = []
            for r in existing_touched:
                d_val = r["deadline_day"]
                if not isinstance(d_val, date) or isinstance(d_val, datetime):
                    d_val = date.fromisoformat(str(d_val)[:10])
                r_key = (
                    d_val,
                    r.get("competition_id"),
                    r.get("source_season_key"),
                    r.get("match_id"),
                    r.get("kind"),
                )
                if r_key not in replacements:
                    final_rows.append(dict(r))
            for val in replacements.values():
                if val[13] is not True:
                    continue
                row_dict = dict(zip(COLUMNS, (*val, publish_ts)))
                final_rows.append(row_dict)

            target_pa_schema = schema_to_pyarrow(c1_tbl.schema())
            coerced_rows = coerce_rows_for_arrow_schema(final_rows, target_pa_schema)
            aligned_arrow = rows_to_aligned_arrow(coerced_rows, target_pa_schema)
            props = {
                "dpf.source": getattr(manager, "source", "fotmob:c1-inputs"),
                "dpf.operation": "c1-refresh",
                "dpf.generation": generation,
            }
            check_publish_fence(mutation=True)
            try:
                with c1_tbl.transaction() as tx:
                    if existing_touched:
                        tx.delete(touched_filter, snapshot_properties=props)
                    if aligned_arrow.num_rows > 0:
                        tx.append(aligned_arrow, snapshot_properties=props)
                break
            except CommitFailedException:
                if attempt >= pywriter._max_commit_retries - 1:
                    raise
                check_publish_fence(mutation=True)
                delay = min(
                    pywriter._retry_cap_seconds,
                    pywriter._retry_base_seconds * (2**attempt),
                )
                if hold_deadline is not None and time.monotonic() + delay >= hold_deadline:
                    raise C1LockHoldOverrun(
                        "C1 publication exceeded its writer lock hold deadline"
                    )
                pywriter._sleep(delay)
                check_publish_fence(mutation=True)
        check_publish_fence(mutation=True)

    return {
        "generation": generation,
        "seasons": len(affected),
        "rows": len(replacements),
    }


def refresh(
    manager, *, first_day=None, last_day=None, writer_lock=None, stage_manager=None,
    defer_large_during_wave=False,
):
    """Pin reads first and lease only shared writes; first_day is bootstrap only.

    A missing/expired previous snapshot fails closed. Rebootstrap in an approved
    window rather than guessing which commits/partitions were lost. Bootstrap
    keeps one lease for the whole operation; the normal refresh leases only the
    final publication after all reads and candidate staging have completed.

    The private candidate table is staged by ``stage_manager``. It defaults to
    ``manager`` and must never take a lease: a refresh manager refuses lease-free
    mutations once it has published, which would doom every retry.

    ``defer_large_during_wave`` (PyIceberg path) skips a large rebuild while a
    wave runs; see ``C1_WAVE_SKIP_MIN_SEASONS``.
    """
    pywriter = _resolve_pyiceberg_writer(manager)
    if pywriter is not None:
        return _refresh_pyiceberg(
            manager,
            pywriter,
            first_day=first_day,
            last_day=last_day,
            writer_lock=writer_lock,
            defer_large_during_wave=defer_large_during_wave,
        )
    bootstrap = first_day is not None
    staging = stage_manager or manager
    if bootstrap and writer_lock is not None:
        with _write_lease(manager, writer_lock):
            return refresh(
                manager, first_day=first_day, last_day=last_day,
            )
    if bootstrap:
        first_day = date.fromisoformat(str(first_day))
        last_day = date.fromisoformat(str(last_day))
        if first_day <= CONTROL_DAY or last_day < first_day:
            raise ValueError("invalid C1 bootstrap range")
        manager.execute_query(f"CREATE TABLE IF NOT EXISTS {TABLE} {DDL}")
    controls = _read_controls(manager)
    previous = None if bootstrap else _read_checkpoint(controls)
    if previous is not None and (
        previous.get("contract_version") != CONTRACT_VERSION
        or previous.get("parser_versions") != [PARSER_VERSION, LEGACY_PARSER_VERSION]
    ):
        raise RuntimeError("C1 contract changed; approved rebootstrap required")
    if not bootstrap:
        first_day = date.fromisoformat(previous["first_day"])
        last_day = max(date.fromisoformat(previous["last_day"]),
                       datetime.now(timezone.utc).date() - timedelta(days=1))
    # Keep the $files bracket free of the slower time-traveled reads below.
    before, files = _pin_file_inventories(manager, bootstrap=bootstrap)
    semantic = {
        "scope": scope_decisions(manager, before),
        "seasons": seasons_latest(manager, before),
    }
    all_pairs = set(files[MATCHES])
    # A legacy checkpoint gets one full pass while retaining its evidence for
    # deletions and shared-ID closure. The same MERGE upgrades its detector.
    has_semantics = previous is not None and previous.get("detection") == 2
    affected = set() if has_semantics else set(all_pairs)
    if previous is not None:
        for table in (MATCHES, PAYLOADS):
            affected |= changed_pairs(_decoded_pairs(previous["files"][table]), files[table])
        changed_competitions = set()
        ids = set()
        if before[MANIFEST] != previous["snapshots"][MANIFEST]:
            for cid, sk, target_type, mid in manifest_changes(
                manager, previous["snapshots"][MANIFEST], before[MANIFEST]
            ):
                if target_type in ("competition_profile", "competition_seasons"):
                    changed_competitions.add(str(cid))
                elif target_type == "match":
                    ids.add(str(mid))
                    if cid is not None and sk is not None:
                        affected.add((str(cid), str(sk)))
                else:
                    affected.add((str(cid), str(sk)))
        if has_semantics:
            changed_competitions |= changed_pairs(
                dict(previous["scope_decisions"]), semantic["scope"]
            )
            old_seasons = _decoded_pairs(previous["seasons_latest"])
            affected |= changed_pairs(old_seasons, semantic["seasons"])
            # Unfinished-match candidacy also depends on the existence of any
            # latest season in the competition, including outside all_pairs.
            old_latest = {cid for (cid, _), latest in old_seasons.items() if latest}
            new_latest = {cid for (cid, _), latest in semantic["seasons"].items() if latest}
            changed_competitions |= old_latest ^ new_latest
        affected |= {pair for pair in all_pairs if pair[0] in changed_competitions}
        # Pool legacy evidence across natural keys. Find IDs in changed physical
        # seasons in both snapshots, then every season containing them. Deleted
        # evidence may have no published input in its own physical season.
        # The pinned current ID-to-pair relation is fixed; each newly found ID
        # needs only one reverse source search as the closure grows.
        reverse_searched_ids = set()
        while True:
            known = set(affected)
            if affected:
                for table in (MATCHES, PAYLOADS):
                    predicates = _pair_predicates(affected, physical=table == MATCHES)
                    old = previous["snapshots"]
                    versions = (before,) if old[table] == before[table] else (old, before)
                    for version in versions:
                        for predicate in predicates:
                            ids |= {str(row[0]) for row in manager.execute_query(
                                f"SELECT DISTINCT match_id FROM {source_sql(table, version, predicate)}"
                            )}
                for predicate in _pair_predicates(affected):
                    ids |= {str(row[0]) for row in manager.execute_query(
                        f"SELECT DISTINCT match_id FROM {TABLE} WHERE kind='input' "
                        f"AND deadline_day >= DATE '{first_day}' "
                        f"AND {predicate}"
                    )}
            if ids:
                id_predicates = _id_predicates(ids)
                new_ids = ids - reverse_searched_ids
                reverse_matches = _reverse_matches_plan(all_pairs, new_ids, before)
                for sql in reverse_matches:
                    for row in manager.execute_query(sql):
                        pair = (str(row[0]), str(row[1]))
                        if pair in all_pairs:
                            affected.add(pair)
                reverse_searched_ids.update(new_ids)
                affected |= _reverse_target_pairs(manager, ids, id_predicates, first_day)
            if affected == known:
                break
    else:
        affected |= {(str(row[0]), str(row[1])) for row in manager.execute_query(
            f"SELECT DISTINCT competition_id, source_season_key FROM {TABLE} "
            f"WHERE kind='input' AND deadline_day >= DATE '{first_day}'"
        )}
    checkpoint = {
        "contract_version": CONTRACT_VERSION,
        "detection": 2,
        "scope_decisions": [list(row) for row in sorted(semantic["scope"].items())],
        "seasons_latest": _encoded_pairs(semantic["seasons"]),
        "parser_versions": [PARSER_VERSION, LEGACY_PARSER_VERSION],
        "first_day": str(first_day), "last_day": str(last_day), "snapshots": before,
        "files": {table: _encoded_pairs(values) for table, values in files.items()},
    }
    checkpoint_json = json.dumps(checkpoint, sort_keys=True)
    generation = hashlib.sha256(checkpoint_json.encode()).hexdigest()
    replacements = {}
    # Cache future eligible matches too. A new deadline day only needs its
    # completeness marker; its inputs were populated on the last source commit.
    if affected:
        candidates_stage = PREFIX + "fotmob_c1_candidates__stg_" + uuid4().hex
        staging.execute_query(
            f"CREATE TABLE {candidates_stage} AS "
            + candidates_sql(affected, before, first_day)
        )
        try:
            records = manager.execute_query(inputs_sql(
                affected, before, first_day, None, candidates_table=candidates_stage
            ))
        finally:
            staging.execute_query(f"DROP TABLE IF EXISTS {candidates_stage}")
        for record in records:
            day, cid, sk, mid, *inputs = record
            day = date.fromisoformat(str(day))
            key = (day, str(cid), str(sk), str(mid), "input")
            if key in replacements:
                raise RuntimeError("C1 duplicate natural key")
            replacements[key] = (*key, *inputs, generation, True, None)
    existing = manager.execute_query(
        f"SELECT deadline_day, competition_id, source_season_key, match_id, kind FROM {TABLE} "
        f"WHERE kind='input' AND deadline_day >= DATE '{first_day}' "
        f"AND {pairs_sql(affected)}"
    )
    for record in existing:
        key = (date.fromisoformat(str(record[0])), *record[1:])
        if key not in replacements:
            replacements[key] = (*key, *([None] * 7), generation, False, None)
    day = first_day
    while day <= last_day:
        key = (day, None, None, None, "day")
        replacements[key] = (*key, *([None] * 7), generation, True, None)
        day += timedelta(days=1)
    for mid, kind, payload in _checkpoint_payloads(checkpoint_json, generation):
        key = (CONTROL_DAY, None, None, mid, kind)
        replacements[key] = (*key, *([None] * 7), generation, True, payload)
    # Shrinking inventories/rebootstrap must not leave previous parts behind.
    # Tombstones are published atomically with the new header, inputs and parts.
    for cid, season, mid, kind, *_ in controls:
        key = (CONTROL_DAY, cid, season, mid, kind)
        if key not in replacements:
            replacements[key] = (*key, *([None] * 7), generation, False, None)
    stage = PREFIX + "fotmob_c1_inputs__stg_" + uuid4().hex
    # Another C1 run already published: fail now instead of waiting for the lease.
    if not bootstrap:
        _require_checkpoint_unchanged(manager, controls)
    with _write_lease(manager, writer_lock):
        publisher = manager if bootstrap else _HoldDeadlineManager(manager)
        created = published = False
        try:
            publisher.execute_query(f"CREATE TABLE {stage} {DDL}")
            created = True
            _stage_rows(publisher, stage, replacements.values())
            # A concurrent C1 publication (a lost lease) must never be
            # overwritten or rolled back by this MERGE.
            _require_checkpoint_unchanged(publisher, controls)
            publisher.execute_query(merge_sql(stage))
            published = True
        finally:
            # A cancelled CREATE may already have made the stage visible.
            # Preserve the publication error if raw cleanup also fails.
            if created or not bootstrap:
                try:
                    manager.execute_query(f"DROP TABLE IF EXISTS {stage}")
                except Exception:
                    if published or bootstrap:
                        raise
        if not bootstrap:
            publisher.remaining()
    return {"generation": generation, "seasons": len(affected), "rows": len(replacements)}


def run_refresh(**context):
    conf = (context.get("dag_run").conf or {}) if context.get("dag_run") else {}
    if conf:
        raise ValueError("C1 bootstrap is manual and requires an approved window")
    wait_for_wave()
    from scrapers.fotmob.trino_instrumentation import FotMobIcebergWriter
    from scrapers.fotmob.writer_lock import WriterLockBusy

    writer = FotMobIcebergWriter(run_id="c1-inputs")
    # A concurrent C1 run can publish under a lost lease or an expired snapshot
    # pin; the failed attempt publishes nothing, so retry from freshly pinned
    # snapshots instead of burning the whole slot.
    attempts = C1_REFRESH_ATTEMPTS
    while True:
        attempts -= 1
        try:
            return refresh(
                writer,
                writer_lock=build_writer_lock(),
                defer_large_during_wave=True,
            )
        except WriterLockBusy:
            raise
        except RuntimeError as error:
            message = str(error)
            if attempts <= 0 or not (
                "snapshots changed" in message or "checkpoint changed" in message
            ):
                raise
