"""Zero-Trino PyIceberg read and telemetry helpers for SofaScore lanes (#2728)."""

from __future__ import annotations

import logging
import math
import os
from collections import defaultdict
from datetime import datetime, timezone
from itertools import zip_longest
from typing import Any, Collection, Mapping, Optional, Sequence

import pyarrow as pa

from scrapers.base.iceberg_writer import _pyiceberg_s3_properties
from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter, WriteSpec
from scrapers.sofascore import iceberg_writer as _ss_writer
from scrapers.sofascore.iceberg_writer import (
    _ensure_and_evolve_pyiceberg_table,
    _is_null_like,
)
from scrapers.sofascore.match_deadline import match_deadline

logger = logging.getLogger(__name__)

_HISTORY_ENDPOINTS = frozenset({"event", "incidents", "lineups", "shotmap", "statistics"})
_HISTORY_TERMINAL = frozenset({"success", "legitimate_empty", "not_supported"})
_UNPLAYED_OWED_EXCLUDED = frozenset({"postponed", "canceled"})
_SCHEDULE_PENDING_TERMINAL = frozenset({"finished", "postponed", "canceled"})
_HISTORY_DONE_STATUSES = frozenset({"finished", "canceled", "cancelled"})
_HISTORY_LIVE_STATUSES = frozenset({"inprogress", "interrupted"})
_PLAYER_SOURCE_TABLES = (
    "sofascore_lineups",
    "sofascore_event_player_stats",
    "sofascore_player_ratings",
)
_INCIDENT_PLAYER_COLUMNS = (
    "player_id",
    "player_in_id",
    "player_out_id",
    "assist1_id",
    "assist2_id",
)

_PROXY_TRAFFIC_ARROW_SCHEMA = pa.schema(
    [
        pa.field("run_ts", pa.timestamp("us"), nullable=True),
        pa.field("run_date", pa.date32(), nullable=True),
        pa.field("source", pa.string(), nullable=True),
        pa.field("dag_run_id", pa.string(), nullable=True),
        pa.field("total_mb", pa.float64(), nullable=True),
        pa.field("top_domains", pa.string(), nullable=True),
        pa.field("entity", pa.string(), nullable=True),
        pa.field("run_key", pa.string(), nullable=True),
        pa.field("gateway_id", pa.string(), nullable=True),
        pa.field("request_count", pa.int64(), nullable=True),
        pa.field("retry_count", pa.int64(), nullable=True),
        pa.field("failure_count", pa.int64(), nullable=True),
        pa.field("failed_attempt_count", pa.int64(), nullable=True),
        pa.field("decoded_response_body_bytes", pa.int64(), nullable=True),
        pa.field("decoded_response_body_mb", pa.float64(), nullable=True),
        pa.field("wire_mb", pa.float64(), nullable=True),
        pa.field("estimated_wire_response_mb", pa.float64(), nullable=True),
        pa.field("provider_metered_bytes", pa.int64(), nullable=True),
    ]
)


def _resolve_writer(pywriter: Optional[PyIcebergBronzeWriter]) -> PyIcebergBronzeWriter:
    return pywriter if pywriter is not None else _ss_writer.get_sofascore_pyiceberg_writer()


def _normalize_id_str(value: Any) -> Optional[str]:
    """Normalize varchar/bigint/double IDs without '.0' or scientific-notation drift."""
    if _is_null_like(value) or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if not math.isfinite(value):
            return None
        if value.is_integer():
            return str(int(value))
        return str(value)
    text = str(value).strip()
    return text or None


def _normalize_exact_int(value: Any) -> Optional[int]:
    """Parse an integer ID from int/float/str, rejecting fractional or non-numeric values."""
    if _is_null_like(value) or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not math.isfinite(value) or not value.is_integer():
            return None
        return int(value)
    text = str(value).strip()
    if not text:
        return None
    try:
        return int(text)
    except ValueError:
        try:
            num = float(text)
        except ValueError:
            return None
        if not math.isfinite(num) or not num.is_integer():
            return None
        return int(num)


def _normalize_float(value: Any) -> Optional[float]:
    if _is_null_like(value) or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        num = float(value)
        return num if math.isfinite(num) else None
    text = str(value).strip()
    if not text:
        return None
    try:
        num = float(text)
    except ValueError:
        return None
    return num if math.isfinite(num) else None


def _to_naive_utc(value: Any) -> Optional[datetime]:
    if _is_null_like(value):
        return None
    if hasattr(value, "to_pydatetime"):
        value = value.to_pydatetime()
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            return value.astimezone(timezone.utc).replace(tzinfo=None)
        return value
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        try:
            parsed = datetime.fromisoformat(text)
        except ValueError:
            return None
        if parsed.tzinfo is not None:
            return parsed.astimezone(timezone.utc).replace(tzinfo=None)
        return parsed
    return None


def _ingested_sort_key(value: Any) -> tuple[int, float]:
    """Comparable sort key for ``ORDER BY _ingested_at DESC`` deduplication."""
    if _is_null_like(value) or isinstance(value, bool):
        return (0, 0.0)
    if isinstance(value, (int, float)):
        num = float(value)
        return (1, num) if math.isfinite(num) else (0, 0.0)
    dt = _to_naive_utc(value)
    if dt is not None:
        return (1, dt.replace(tzinfo=timezone.utc).timestamp())
    return (0, 0.0)


def _coerce_filter_for_iceberg_field(value: Any, iceberg_type: Any) -> Any:
    from pyiceberg.types import (
        BooleanType,
        DoubleType,
        FloatType,
        IntegerType,
        LongType,
        StringType,
    )

    if isinstance(iceberg_type, StringType):
        return str(value)
    if isinstance(iceberg_type, (IntegerType, LongType)):
        if isinstance(value, bool):
            raise TypeError(f"Expected integer filter value, got bool {value!r}")
        return int(value)
    if isinstance(iceberg_type, (FloatType, DoubleType)):
        if isinstance(value, bool):
            raise TypeError(f"Expected float filter value, got bool {value!r}")
        return float(value)
    if isinstance(iceberg_type, BooleanType):
        if isinstance(value, bool):
            return value
        raise TypeError(f"Expected bool filter value, got {type(value).__name__}")
    return value


def _scan_projected_columns(
    pywriter: PyIcebergBronzeWriter,
    database: str,
    table: str,
    columns: Sequence[str],
    *,
    scope_filter: Optional[Mapping[str, Any]] = None,
) -> Optional[ tuple[int, dict[str, list[Any]]] ]:
    """Project *columns* via ``pywriter.scan_keys``; returns ``None`` if table is absent."""
    from pyiceberg.exceptions import NoSuchTableError

    try:
        target = pywriter.load_table(database, table)
    except NoSuchTableError:
        return None

    fields_by_name = {field.name: field for field in target.schema().fields}
    coerced_filter: Optional[dict[str, Any]] = None
    if scope_filter:
        coerced_filter = {}
        for col, raw_val in scope_filter.items():
            field = fields_by_name.get(col)
            if field is None:
                return 0, {c: [] for c in columns}
            coerced_filter[col] = _coerce_filter_for_iceberg_field(
                raw_val, field.field_type
            )

    present_cols = tuple(dict.fromkeys(c for c in columns if c in fields_by_name))
    if not present_cols:
        # Still evaluate row count if needed, or return 0 columns when none exist.
        anchor_col = next(iter(fields_by_name))
        arrow_table = pywriter.scan_keys(
            database, table, (anchor_col,), scope_filter=coerced_filter
        )
        n = arrow_table.num_rows
        return n, {c: [None] * n for c in columns}

    arrow_table = pywriter.scan_keys(
        database, table, present_cols, scope_filter=coerced_filter
    )
    n = arrow_table.num_rows
    col_data = {
        col: arrow_table[col].to_pylist() if col in arrow_table.column_names else [None] * n
        for col in columns
    }
    return n, col_data


def _latest_schedule_records(
    pywriter: PyIcebergBronzeWriter,
    *,
    ss_only: bool,
    extra_columns: Sequence[str] = (),
    scope_filter: Optional[Mapping[str, Any]] = None,
) -> Optional[list[dict[str, Any]]]:
    """Deduplicate ``bronze.sofascore_schedule`` by ``(league, season, game_id)`` latest ``_ingested_at``."""
    base_cols = ("league", "season", "game_id", "_ingested_at")
    all_cols = tuple(dict.fromkeys((*base_cols, *extra_columns)))
    scanned = _scan_projected_columns(
        pywriter,
        "bronze",
        "sofascore_schedule",
        all_cols,
        scope_filter=scope_filter,
    )
    if scanned is None:
        return None
    row_count, cols = scanned
    if row_count == 0:
        return []

    leagues = cols["league"]
    seasons = cols["season"]
    game_ids = cols["game_id"]
    ingested = cols["_ingested_at"]

    best_idx: dict[tuple[str, str, Optional[str]], tuple[tuple[int, float], int]] = {}
    for idx in range(row_count):
        raw_lg = leagues[idx]
        raw_sn = seasons[idx]
        if _is_null_like(raw_lg) or _is_null_like(raw_sn):
            continue
        lg = str(raw_lg)
        if ss_only and not lg.startswith("SS-"):
            continue
        sn = str(raw_sn)
        gid = _normalize_id_str(game_ids[idx])
        key = (lg, sn, gid)
        sort_key = _ingested_sort_key(ingested[idx])
        prev = best_idx.get(key)
        if prev is None or sort_key >= prev[0]:
            best_idx[key] = (sort_key, idx)

    records: list[dict[str, Any]] = []
    for (lg, sn, gid), (_sk, idx) in best_idx.items():
        rec: dict[str, Any] = {
            "league": lg,
            "season": sn,
            "game_id": gid,
            "_ingested_at": ingested[idx],
        }
        for extra in extra_columns:
            rec[extra] = cols[extra][idx]
        records.append(rec)
    return records


def read_schedule_sweep_partitions(
    window_hours: int,
    *,
    grace_hours: int = 6,
    pywriter: Optional[PyIcebergBronzeWriter] = None,
    now_ts: Optional[float] = None,
) -> tuple[
    dict[tuple[str, str], Optional[int]],
    set[tuple[str, str]],
    set[tuple[str, str]],
]:
    """Return ``(known, due, played)`` partitions of ``bronze.sofascore_schedule``."""
    writer = _resolve_writer(pywriter)
    now = float(now_ts) if now_ts is not None else datetime.now(timezone.utc).timestamp()
    records = _latest_schedule_records(
        writer,
        ss_only=True,
        extra_columns=("status_type", "start_timestamp"),
    )
    if not records:
        return {}, set(), set()

    grace_cutoff = now - float(grace_hours) * 3600.0
    due_low = now - float(int(window_hours)) * 3600.0
    due_high = now + 6.0 * 3600.0

    newest_by_part: dict[tuple[str, str], Optional[float]] = {}
    owed_by_part: dict[tuple[str, str], int] = defaultdict(int)
    seen_parts: set[tuple[str, str]] = set()
    due: set[tuple[str, str]] = set()

    for rec in records:
        part = (rec["league"], rec["season"])
        seen_parts.add(part)
        newest_by_part.setdefault(part, None)

        raw_status = rec["status_type"]
        status = "unknown" if _is_null_like(raw_status) else str(raw_status)
        start_ts = _normalize_float(rec["start_timestamp"])

        if status == "finished" and start_ts is not None:
            prev_newest = newest_by_part[part]
            if prev_newest is None or start_ts > prev_newest:
                newest_by_part[part] = start_ts

        if (
            start_ts is None or start_ts < grace_cutoff
        ) and status not in _UNPLAYED_OWED_EXCLUDED:
            owed_by_part[part] += 1

        if start_ts is not None and due_low <= start_ts <= due_high:
            due.add(part)

    known: dict[tuple[str, str], Optional[int]] = {}
    played: set[tuple[str, str]] = set()
    for part in seen_parts:
        newest = newest_by_part.get(part)
        owed = owed_by_part.get(part, 0)
        if newest is not None or owed > 0:
            played.add(part)
            known[part] = int(newest) if newest is not None else None

    return known, due, played


def read_overdue_schedule_partitions(
    *,
    seasons: Collection[str],
    grace_hours: int = 6,
    recent_days: Optional[int] = None,
    pywriter: Optional[PyIcebergBronzeWriter] = None,
    now_ts: Optional[float] = None,
) -> dict[tuple[str, str], Optional[int]]:
    """Return ``(league, season) -> oldest_start_ts`` for overdue non-terminal games."""
    writer = _resolve_writer(pywriter)
    allowed_seasons = {str(s) for s in seasons}
    if not allowed_seasons:
        return {}
    now = float(now_ts) if now_ts is not None else datetime.now(timezone.utc).timestamp()
    records = _latest_schedule_records(
        writer,
        ss_only=True,
        extra_columns=("status_type", "start_timestamp"),
    )
    if not records:
        return {}

    grace_cutoff = now - float(grace_hours) * 3600.0
    recent_cutoff = (
        now - float(recent_days) * 86400.0 if recent_days is not None else None
    )

    oldest_by_part: dict[tuple[str, str], float] = {}
    for rec in records:
        sn = rec["season"]
        if sn not in allowed_seasons:
            continue
        start_ts = _normalize_float(rec["start_timestamp"])
        if start_ts is None or start_ts >= grace_cutoff:
            continue
        if recent_cutoff is not None and start_ts < recent_cutoff:
            continue
        raw_status = rec["status_type"]
        status = "unknown" if _is_null_like(raw_status) else str(raw_status)
        if status == "finished" or status in _UNPLAYED_OWED_EXCLUDED:
            continue
        part = (rec["league"], sn)
        prev = oldest_by_part.get(part)
        if prev is None or start_ts < prev:
            oldest_by_part[part] = start_ts

    return {part: int(ts) for part, ts in oldest_by_part.items()}


def read_pending_refresh_partitions(
    *,
    pywriter: Optional[PyIcebergBronzeWriter] = None,
    now_ts: Optional[float] = None,
) -> list[tuple[str, str, int, Optional[int], int, int, Optional[int]]]:
    """Return refresh census rows ``(league, season, pending, min_open, open_cnt, sid, max_overdue)``."""
    writer = _resolve_writer(pywriter)
    now = float(now_ts) if now_ts is not None else datetime.now(timezone.utc).timestamp()

    records = _latest_schedule_records(
        writer,
        ss_only=True,
        extra_columns=(
            "season_id",
            "status_type",
            "start_timestamp",
            "changes_change_timestamp",
        ),
    )
    if not records:
        return []

    completed: set[tuple[str, str, str]] = set()
    status_scan = _scan_projected_columns(
        writer,
        "bronze",
        "sofascore_match_capture_status",
        ("league", "season", "match_id", "capture_complete"),
        scope_filter={"capture_complete": True},
    )
    if status_scan is not None:
        s_count, s_cols = status_scan
        for idx in range(s_count):
            if s_cols["capture_complete"][idx] is not True:
                continue
            lg = s_cols["league"][idx]
            sn = s_cols["season"][idx]
            mid = _normalize_id_str(s_cols["match_id"][idx])
            if not _is_null_like(lg) and not _is_null_like(sn) and mid is not None:
                completed.add((str(lg), str(sn), mid))

    mismatched: set[tuple[str, str, str]] = set()
    rejected_scan = _scan_projected_columns(
        writer,
        "bronze",
        "sofascore_rejected_rows",
        ("league", "season", "reason_code", "natural_key"),
        scope_filter={"reason_code": "season_mismatch"},
    )
    if rejected_scan is not None:
        r_count, r_cols = rejected_scan
        for idx in range(r_count):
            if r_cols["reason_code"][idx] != "season_mismatch":
                continue
            lg = r_cols["league"][idx]
            sn = r_cols["season"][idx]
            nk = r_cols["natural_key"][idx]
            if not _is_null_like(lg) and not _is_null_like(sn) and not _is_null_like(nk):
                mismatched.add((str(lg), str(sn), str(nk)))

    grouped_deadlines: dict[tuple[str, str, int], list[Optional[int]]] = defaultdict(list)
    seen_distinct: set[tuple[str, str, str, int, Optional[int]]] = set()

    for rec in records:
        if rec["status_type"] != "finished":
            continue
        gid = rec["game_id"]
        sid = _normalize_exact_int(rec["season_id"])
        if gid is None or sid is None:
            continue
        lg = rec["league"]
        sn = rec["season"]
        if (lg, sn, gid) in completed:
            continue
        if (lg, sn, f"{sid}|{gid}") in mismatched:
            continue

        start_ts = _normalize_float(rec["start_timestamp"])
        change_ts = _normalize_float(rec["changes_change_timestamp"])
        dl = match_deadline(start_ts, change_ts)
        row_key = (lg, sn, gid, sid, dl)
        if row_key in seen_distinct:
            continue
        seen_distinct.add(row_key)
        grouped_deadlines[(lg, sn, sid)].append(dl)

    out: list[tuple[str, str, int, Optional[int], int, int, Optional[int]]] = []
    for (lg, sn, sid), deadlines in grouped_deadlines.items():
        open_dls = [dl for dl in deadlines if dl is not None and dl >= now]
        overdue_dls = [dl for dl in deadlines if dl is not None and dl < now]
        out.append(
            (
                lg,
                sn,
                len(deadlines),
                int(min(open_dls)) if open_dls else None,
                len(open_dls),
                int(sid),
                int(max(overdue_dls)) if overdue_dls else None,
            )
        )
    return out


def read_season_fields_census(
    *,
    window_hours: int,
    pywriter: Optional[PyIcebergBronzeWriter] = None,
    now_ts: Optional[float] = None,
) -> list[tuple[str, str, Any]]:
    """Return ``(league, season, last_ingested)`` for ongoing schedule partitions."""
    writer = _resolve_writer(pywriter)
    now = float(now_ts) if now_ts is not None else datetime.now(timezone.utc).timestamp()
    records = _latest_schedule_records(
        writer,
        ss_only=False,
        extra_columns=("start_timestamp",),
    )
    if not records:
        return []

    low = now - float(int(window_hours)) * 3600.0
    high = now + 6.0 * 3600.0
    ongoing: set[tuple[str, str]] = set()
    for rec in records:
        start_ts = _normalize_float(rec["start_timestamp"])
        if start_ts is not None and low <= start_ts <= high:
            ongoing.add((rec["league"], rec["season"]))

    if not ongoing:
        return []

    table_age: dict[tuple[str, str], tuple[tuple[int, float], Any]] = {}
    lt_scan = _scan_projected_columns(
        writer,
        "bronze",
        "sofascore_league_table",
        ("league", "season", "_ingested_at"),
    )
    if lt_scan is not None:
        lt_count, lt_cols = lt_scan
        for idx in range(lt_count):
            lg = lt_cols["league"][idx]
            sn = lt_cols["season"][idx]
            ing = lt_cols["_ingested_at"][idx]
            if _is_null_like(lg) or _is_null_like(sn) or _is_null_like(ing):
                continue
            part = (str(lg), str(sn))
            if part not in ongoing:
                continue
            sk = _ingested_sort_key(ing)
            prev = table_age.get(part)
            if prev is None or sk > prev[0]:
                table_age[part] = (sk, ing)

    return [
        (lg, sn, table_age[(lg, sn)][1] if (lg, sn) in table_age else None)
        for lg, sn in sorted(ongoing)
    ]


def read_history_inventory_rows(
    *,
    aliases_map: Mapping[str, int],
    saved_cohort: Sequence[tuple[int, int, str, str]] = (),
    pywriter: Optional[PyIcebergBronzeWriter] = None,
    now_ts: Optional[float] = None,
) -> tuple[list[tuple[int, int, int, int, int]], list[tuple[Any, ...]]]:
    """Compute ``(scope_rows, july_rows)`` for ``history_inventory.from_rows`` via PyIceberg."""
    writer = _resolve_writer(pywriter)
    now = float(now_ts) if now_ts is not None else datetime.now(timezone.utc).timestamp()

    term_eps: dict[tuple[int, int, str], set[str]] = defaultdict(set)
    raw_eps: dict[tuple[int, int, str], set[str]] = defaultdict(set)
    manifest_scan = _scan_projected_columns(
        writer,
        "ops",
        "sofascore_capture_manifest",
        (
            "source_tournament_id",
            "source_season_id",
            "target_type",
            "target_id",
            "endpoint",
            "freshness_key",
            "status",
            "raw_blob_key",
        ),
        scope_filter={"target_type": "event", "freshness_key": "final"},
    )
    if manifest_scan is not None:
        m_count, m_cols = manifest_scan
        for idx in range(m_count):
            if (
                m_cols["target_type"][idx] != "event"
                or m_cols["freshness_key"][idx] != "final"
            ):
                continue
            ep = m_cols["endpoint"][idx]
            if ep not in _HISTORY_ENDPOINTS:
                continue
            tid = _normalize_exact_int(m_cols["source_tournament_id"][idx])
            sid = _normalize_exact_int(m_cols["source_season_id"][idx])
            mid = _normalize_id_str(m_cols["target_id"][idx])
            if tid is None or sid is None or mid is None:
                continue
            triple = (tid, sid, mid)
            st = m_cols["status"][idx]
            blob = m_cols["raw_blob_key"][idx]
            if st in _HISTORY_TERMINAL:
                term_eps[triple].add(ep)
            if (not _is_null_like(blob) and str(blob).strip() != "") or st == "not_supported":
                raw_eps[triple].add(ep)

    terminal_triples = {k for k, eps in term_eps.items() if len(eps) == 5}
    raw_triples = {k for k, eps in raw_eps.items() if len(eps) == 5}

    term_sids_by_tid_mid: dict[tuple[int, str], set[int]] = defaultdict(set)
    for tid, sid, mid in terminal_triples:
        term_sids_by_tid_mid[(tid, mid)].add(sid)
    raw_sids_by_tid_mid: dict[tuple[int, str], set[int]] = defaultdict(set)
    for tid, sid, mid in raw_triples:
        raw_sids_by_tid_mid[(tid, mid)].add(sid)

    published: set[tuple[str, str, str]] = set()
    published_aliases: set[tuple[int, str, str]] = set()
    pub_scan = _scan_projected_columns(
        writer,
        "bronze",
        "sofascore_match_capture_status",
        ("league", "season", "match_id", "capture_complete"),
        scope_filter={"capture_complete": True},
    )
    if pub_scan is not None:
        p_count, p_cols = pub_scan
        for idx in range(p_count):
            if p_cols["capture_complete"][idx] is not True:
                continue
            raw_lg = p_cols["league"][idx]
            raw_sn = p_cols["season"][idx]
            mid = _normalize_id_str(p_cols["match_id"][idx])
            if _is_null_like(raw_lg) or _is_null_like(raw_sn) or mid is None:
                continue
            lg = str(raw_lg)
            sn = str(raw_sn)
            published.add((lg, sn, mid))
            alias_tid = aliases_map.get(lg)
            if alias_tid is not None:
                published_aliases.add((alias_tid, sn, mid))

    sched_records = _latest_schedule_records(
        writer,
        ss_only=False,
        extra_columns=("season_id", "status_type", "start_timestamp"),
    )
    finished_by_pair: dict[tuple[int, int], set[str]] = defaultdict(set)
    closed_by_pair: dict[tuple[int, int], set[str]] = defaultdict(set)
    future_by_pair: dict[tuple[int, int], int] = defaultdict(int)
    seen_pairs: set[tuple[int, int]] = set()

    for rec in sched_records or ():
        lg = rec["league"]
        tid = aliases_map.get(lg)
        if tid is None:
            continue
        sid = _normalize_exact_int(rec["season_id"])
        if sid is None:
            continue
        pair = (tid, sid)
        seen_pairs.add(pair)

        raw_status = rec["status_type"]
        status = None if _is_null_like(raw_status) else str(raw_status)
        gid = rec["game_id"]
        sn = rec["season"]

        if status == "finished" and gid is not None:
            finished_by_pair[pair].add(gid)
            if (lg, sn, gid) in published and (tid, sid, gid) in terminal_triples:
                closed_by_pair[pair].add(gid)

        start_ts = _normalize_float(rec["start_timestamp"])
        if (
            status is not None
            and status not in _HISTORY_DONE_STATUSES
            and (
                (start_ts is not None and start_ts >= now)
                or status in _HISTORY_LIVE_STATUSES
            )
        ):
            future_by_pair[pair] += 1

    scope_rows = [
        (
            tid,
            sid,
            len(finished_by_pair[pair]),
            len(closed_by_pair[pair]),
            future_by_pair[pair],
        )
        for pair in sorted(seen_pairs)
        for tid, sid in (pair,)
    ]

    july_targets: set[tuple[Optional[int], str, str]] = {
        (int(tid), str(season), str(mid)) for tid, _sid, mid, season in saved_cohort
    }
    stats_scan = _scan_projected_columns(
        writer,
        "bronze",
        "sofascore_match_stats",
        ("league", "season", "match_id", "_ingested_at"),
    )
    if stats_scan is not None:
        st_count, st_cols = stats_scan
        first_ingested: dict[tuple[str, str, str], datetime] = {}
        for idx in range(st_count):
            raw_lg = st_cols["league"][idx]
            raw_sn = st_cols["season"][idx]
            mid = _normalize_id_str(st_cols["match_id"][idx])
            dt = _to_naive_utc(st_cols["_ingested_at"][idx])
            if _is_null_like(raw_lg) or _is_null_like(raw_sn) or mid is None or dt is None:
                continue
            key = (str(raw_lg), str(raw_sn), mid)
            prev_dt = first_ingested.get(key)
            if prev_dt is None or dt < prev_dt:
                first_ingested[key] = dt

        july_start = datetime(2026, 7, 1, 0, 0, 0)
        july_end = datetime(2026, 8, 1, 0, 0, 0)
        for (lg, sn, mid), dt in first_ingested.items():
            if july_start <= dt < july_end:
                july_targets.add((aliases_map.get(lg), sn, mid))

    july_rows: list[tuple[Any, ...]] = []
    if july_targets:
        events_aliases: set[tuple[int, str, str]] = set()
        ev_scan = _scan_projected_columns(
            writer,
            "bronze",
            "sofascore_events",
            ("league", "season", "match_id"),
        )
        if ev_scan is not None:
            ev_count, ev_cols = ev_scan
            for idx in range(ev_count):
                raw_lg = ev_cols["league"][idx]
                raw_sn = ev_cols["season"][idx]
                mid = _normalize_id_str(ev_cols["match_id"][idx])
                if _is_null_like(raw_lg) or _is_null_like(raw_sn) or mid is None:
                    continue
                alias_tid = aliases_map.get(str(raw_lg))
                if alias_tid is not None:
                    events_aliases.add((alias_tid, str(raw_sn), mid))

        for tid, sn, mid in sorted(
            july_targets, key=lambda item: (-1 if item[0] is None else item[0], item[1], item[2])
        ):
            has_event = tid is not None and (tid, sn, mid) in events_aliases
            is_pub = tid is not None and (tid, sn, mid) in published_aliases
            raw_sids = sorted(raw_sids_by_tid_mid.get((tid, mid), ())) if tid is not None else []
            term_sids = sorted(term_sids_by_tid_mid.get((tid, mid), ())) if tid is not None else []
            if not raw_sids and not term_sids:
                july_rows.append((tid, sn, mid, has_event, is_pub, None, None))
            else:
                for r_sid, t_sid in zip_longest(raw_sids, term_sids, fillvalue=None):
                    july_rows.append((tid, sn, mid, has_event, is_pub, r_sid, t_sid))

    return scope_rows, july_rows


def read_finished_schedule_matches(
    league: str,
    season: str,
    *,
    source_season_id: Optional[int] = None,
    limit: Optional[int] = None,
    pywriter: Optional[PyIcebergBronzeWriter] = None,
) -> tuple[list[str], dict[str, Optional[int]]]:
    """Read finished match IDs (ordered by ``max(start_timestamp) DESC NULLS LAST``) and deadlines."""
    writer = _resolve_writer(pywriter)
    records = _latest_schedule_records(
        writer,
        ss_only=False,
        extra_columns=(
            "season_id",
            "status_type",
            "start_timestamp",
            "changes_change_timestamp",
        ),
        scope_filter={"league": str(league), "season": str(season)},
    )
    if records is None:
        return [], {}

    expected_sid = int(source_season_id) if source_season_id is not None else None
    max_start_by_gid: dict[str, Optional[float]] = {}
    deadlines: dict[str, Optional[int]] = {}

    for rec in records:
        if rec["status_type"] != "finished":
            continue
        gid = rec["game_id"]
        if gid is None:
            continue
        if expected_sid is not None:
            row_sid = _normalize_exact_int(rec["season_id"])
            if row_sid != expected_sid:
                continue

        start_ts = _normalize_float(rec["start_timestamp"])
        change_ts = _normalize_float(rec["changes_change_timestamp"])
        if gid not in max_start_by_gid:
            max_start_by_gid[gid] = start_ts
        elif start_ts is not None:
            prev_ts = max_start_by_gid[gid]
            if prev_ts is None or start_ts > prev_ts:
                max_start_by_gid[gid] = start_ts

        dl = match_deadline(start_ts, change_ts)
        prev_dl = deadlines.get(gid)
        if gid not in deadlines or prev_dl is None or (dl is not None and dl < prev_dl):
            deadlines[gid] = dl

    ordered = sorted(
        max_start_by_gid.keys(),
        key=lambda gid: (
            max_start_by_gid[gid] is not None,
            max_start_by_gid[gid] if max_start_by_gid[gid] is not None else float("-inf"),
            _normalize_exact_int(gid) or 0,
        ),
        reverse=True,
    )
    if limit:
        ordered = ordered[: int(limit)]
    return ordered, deadlines


def read_schedule_is_pending(
    league: str,
    season: str,
    *,
    grace_hours: int = 6,
    pywriter: Optional[PyIcebergBronzeWriter] = None,
    now_ts: Optional[float] = None,
) -> bool:
    """True when the partition has schedule rows and zero overdue unplayed matches."""
    writer = _resolve_writer(pywriter)
    records = _latest_schedule_records(
        writer,
        ss_only=False,
        extra_columns=("status_type", "start_timestamp"),
        scope_filter={"league": str(league), "season": str(season)},
    )
    if not records:
        return False

    now = float(now_ts) if now_ts is not None else datetime.now(timezone.utc).timestamp()
    cutoff = now - float(grace_hours) * 3600.0
    for rec in records:
        raw_status = rec["status_type"]
        status = "unknown" if _is_null_like(raw_status) else str(raw_status)
        if status in _SCHEDULE_PENDING_TERMINAL:
            continue
        start_ts = _normalize_float(rec["start_timestamp"])
        if start_ts is None or start_ts < cutoff:
            return False
    return True


def read_published_capture_status_ids(
    league: str,
    season: str,
    match_ids: Collection[str],
    *,
    pywriter: Optional[PyIcebergBronzeWriter] = None,
) -> set[str]:
    """Return subset of *match_ids* with ``capture_complete = True`` in Bronze."""
    wanted = {str(mid) for mid in match_ids}
    if not wanted:
        return set()
    writer = _resolve_writer(pywriter)
    scanned = _scan_projected_columns(
        writer,
        "bronze",
        "sofascore_match_capture_status",
        ("match_id", "capture_complete"),
        scope_filter={
            "league": str(league),
            "season": str(season),
            "capture_complete": True,
        },
    )
    if scanned is None:
        return set()
    count, cols = scanned
    published: set[str] = set()
    for idx in range(count):
        if cols["capture_complete"][idx] is not True:
            continue
        mid = _normalize_id_str(cols["match_id"][idx])
        if mid is not None and mid in wanted:
            published.add(mid)
    return published


def read_observed_player_ids(
    league: str,
    season: str,
    *,
    limit: Optional[int] = None,
    pywriter: Optional[PyIcebergBronzeWriter] = None,
) -> list[str]:
    """Resolve distinct participant player IDs across match Bronze tables via PyIceberg."""
    from pyiceberg.exceptions import NoSuchTableError

    writer = _resolve_writer(pywriter)
    player_ids: set[str] = set()
    found_any_table = False
    partition_filter = {"league": str(league), "season": str(season)}

    for table_name in _PLAYER_SOURCE_TABLES:
        try:
            target = writer.load_table("bronze", table_name)
        except NoSuchTableError:
            continue
        field_names = {field.name for field in target.schema().fields}
        if "player_id" not in field_names:
            continue
        found_any_table = True
        scanned = _scan_projected_columns(
            writer,
            "bronze",
            table_name,
            ("player_id",),
            scope_filter=partition_filter,
        )
        if scanned is None:
            continue
        _, cols = scanned
        for raw_pid in cols["player_id"]:
            pid = _normalize_id_str(raw_pid)
            if pid is not None:
                player_ids.add(pid)

    try:
        inc_target = writer.load_table("bronze", "sofascore_incidents")
    except NoSuchTableError:
        inc_target = None

    if inc_target is not None:
        inc_fields = {field.name for field in inc_target.schema().fields}
        present_inc_cols = tuple(
            col for col in _INCIDENT_PLAYER_COLUMNS if col in inc_fields
        )
        if present_inc_cols:
            found_any_table = True
            scanned = _scan_projected_columns(
                writer,
                "bronze",
                "sofascore_incidents",
                present_inc_cols,
                scope_filter=partition_filter,
            )
            if scanned is not None:
                _, cols = scanned
                for col in present_inc_cols:
                    for raw_pid in cols[col]:
                        pid = _normalize_id_str(raw_pid)
                        if pid is not None:
                            player_ids.add(pid)

    if not found_any_table:
        logger.warning("No SofaScore match-player Bronze tables exist yet")
        return []

    ordered = sorted(player_ids)
    if limit:
        ordered = ordered[: int(limit)]
    return ordered


def record_sofascore_traffic_pyiceberg(
    summary: Mapping[str, Any],
    *,
    dag_run_id: str = "",
    pywriter: Optional[PyIcebergBronzeWriter] = None,
) -> bool:
    """Persist one passive residential-traffic row to ``ops.proxy_traffic_runs`` via PyIceberg."""
    MIB = 1024 * 1024
    try:
        raw_provider = summary.get("provider_metered_bytes")
        provider_bytes: Optional[int] = None
        if raw_provider is not None and not isinstance(raw_provider, bool):
            parsed_provider = int(raw_provider)
            if parsed_provider >= 0:
                provider_bytes = parsed_provider

        raw_total_mb = summary.get("total_mb")
        has_decoded = (
            bool(summary.get("telemetry_available", raw_total_mb is not None))
            and raw_total_mb is not None
        )
        if has_decoded:
            total_mb = float(raw_total_mb)
        elif provider_bytes is not None:
            total_mb = round(provider_bytes / MIB, 4)
        else:
            raise ValueError("decoded proxy traffic telemetry is unavailable")

        decoded_bytes = summary.get("decoded_response_body_bytes")
        decoded_mb = summary.get("decoded_response_body_mb")
        wire_mb = summary.get("wire_mb")
        estimated_wire_mb = summary.get("estimated_wire_response_mb")
        failures = int(summary.get("failures") or 0)
        top = summary.get("top_domains") or []
        top_str = ", ".join(
            f"{d.get('host')}={d.get('mb')}" for d in top if isinstance(d, Mapping) and d.get("host")
        )
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        run_date = now.date()

        row = {
            "run_ts": now,
            "run_date": run_date,
            "source": str(summary.get("source") or "sofascore"),
            "dag_run_id": str(dag_run_id),
            "total_mb": total_mb,
            "top_domains": top_str,
            "entity": str(summary.get("entity") or ""),
            "run_key": str(summary.get("run_key") or ""),
            "gateway_id": str(summary.get("gateway_id") or ""),
            "request_count": int(summary.get("requests") or 0),
            "retry_count": int(summary.get("retries") or 0),
            "failure_count": failures,
            "failed_attempt_count": int(summary.get("failed_attempts") or failures),
            "decoded_response_body_bytes": int(decoded_bytes) if decoded_bytes is not None else None,
            "decoded_response_body_mb": float(decoded_mb) if decoded_mb is not None else None,
            "wire_mb": float(wire_mb) if wire_mb is not None else None,
            "estimated_wire_response_mb": float(estimated_wire_mb) if estimated_wire_mb is not None else None,
            "provider_metered_bytes": provider_bytes,
        }

        writer = _resolve_writer(pywriter)
        if getattr(writer, "_catalog_factory", None) is None:
            _pyiceberg_s3_properties(os.environ)
        _ensure_and_evolve_pyiceberg_table(
            writer,
            "ops",
            "proxy_traffic_runs",
            _PROXY_TRAFFIC_ARROW_SCHEMA,
            ("run_date",),
        )
        writer.commit_batch(
            [row],
            WriteSpec(
                database="ops",
                table="proxy_traffic_runs",
                mode="append",
                natural_key=(),
                scope_filter={"run_date": run_date},
                source="sofascore",
            ),
        )
        logger.info(
            "PROXY_TRAFFIC persisted via PyIceberg source=%s total=%.2f MB run=%s",
            row["source"],
            total_mb,
            dag_run_id or "?",
        )
        return True
    except Exception as exc:  # noqa: BLE001 — telemetry must never fail an ingest
        logger.warning(
            "proxy_traffic: PyIceberg record_traffic_run skipped (non-fatal): %s", exc
        )
        return False
