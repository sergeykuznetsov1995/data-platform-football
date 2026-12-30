"""Smart daily auto-refresh for all Transfermarkt players via batched tmapi signals.

Workflow per bounded run:
1. Read the player universe from ``bronze.transfermarkt_squad_memberships`` (Zero Trino).
2. Filter due players whose last scan is missing or older than ``min_rescan_hours``
   (rotated oldest-first so multi-run or interrupted sweeps remain fair).
3. Pack due player IDs into ``https://tmapi.transfermarkt.technology/players?ids[]=...``
   packets (<= 100 IDs and <= 2000 query bytes each) and fetch through the official
   metered gateway (isolated ``tmapi`` permit lane) archiving every response in S3 raw store.
4. Compare each parsed ``PlayerSignal.signature`` against durable state; record only
   genuinely changed players (``market_value_changed``, ``club_changed``, ``contract_changed``,
   ``attributes_changed``, or ``new_player``) in ``changed_queue``.
5. Re-fetch only the minimal affected career endpoints for queued changed players and
   commit batched updates through ``PyIcebergBronzeWriter.commit_upsert_scopes`` +
   ``ops.transfermarkt_core_receipts_v1`` readback verification.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import sqlite3
import time
from collections.abc import Callable, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

from scrapers.base.atomic_state import atomic_write_json
from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter, WriteSpec
from scrapers.base.raw_pipeline import RawRecord
from scrapers.transfermarkt import core
from scrapers.transfermarkt.careers_replay import (
    CAREER_REPLAY_ENTITIES,
    CAREER_REPLAY_TABLES,
    FENCED_MV_PLAYER_IDS,
    parse_scope_plan_to_batches,
)
from scrapers.transfermarkt.client import (
    ProxyFilterLeaseProvider,
    SourceStreamPaused,
    TransfermarktHttpClient,
)
from scrapers.transfermarkt.models import (
    ProxyRequiredError,
    SharedTrafficLedger,
)
from scrapers.transfermarkt.orchestrator import (
    AchievementHolderTarget,
    CoreScopePlan,
    SectionTarget,
    _requests as build_core_requests,
    planned_urls,
)
from scrapers.transfermarkt.raw_store import RawResponseStore
from scrapers.transfermarkt.squads_replay import canonical_bronze_league
from scrapers.transfermarkt.tmapi import (
    MAX_PLAYER_IDS,
    MAX_PLAYERS_QUERY_BYTES,
    PlayerSignal,
    TmapiSchemaError,
    normalize_market_value,
    parse_player_signals,
    players_url,
)
from scrapers.transfermarkt.writer import (
    BRONZE_DB,
    CORE_RECEIPTS_TABLE_NAME,
    OPS_DB,
    ensure_core_tables,
    transfermarkt_write_lock_context,
    verify_committed_receipt_ids,
)
from scrapers.utils.rate_limiter import RateLimiter

DEFAULT_DAILY_REFRESH_DIR = Path("/opt/airflow/logs/transfermarkt-core/daily-refresh")
LEGACY_JSON_STATE_FILE = "player-signals-state.json"
DEFAULT_STATE_FILE = "player-signals-state.sqlite3"
DEFAULT_MIN_RESCAN_HOURS = 20.0
_SQLITE_SUFFIXES = frozenset({".sqlite3", ".sqlite", ".db"})
_DAILY_STATE_SQLITE_SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value TEXT
);
CREATE TABLE IF NOT EXISTS players_state (
    player_id TEXT PRIMARY KEY,
    signature TEXT,
    mv_eur INTEGER,
    mv_date TEXT,
    club_ids_json TEXT NOT NULL DEFAULT '[]',
    contract_until TEXT,
    scanned_at TEXT,
    raw_capture_id TEXT,
    missing_in_tmapi INTEGER NOT NULL DEFAULT 0,
    missing_reason TEXT
);
CREATE INDEX IF NOT EXISTS idx_players_state_scanned_at
    ON players_state(scanned_at);
CREATE TABLE IF NOT EXISTS changed_queue (
    player_id TEXT PRIMARY KEY,
    league TEXT NOT NULL,
    season TEXT NOT NULL,
    edition_id TEXT NOT NULL,
    club_id TEXT NOT NULL,
    reasons_json TEXT NOT NULL,
    detected_at TEXT NOT NULL,
    first_detected_at TEXT NOT NULL,
    signal_capture_id TEXT,
    revision INTEGER NOT NULL DEFAULT 1
);
CREATE INDEX IF NOT EXISTS idx_changed_queue_age
    ON changed_queue(first_detected_at);
"""
DEFAULT_EDITION_YEAR_FALLBACK = "2026"
DEFAULT_CYCLE_VERSION = "tm-daily-refresh-v1"
STOP_STATUS_CODES = frozenset({202, 405, 429})

_PLAYER_ID_RE = re.compile(r"[1-9][0-9]*")
MISSING_REASON_TMAPI_OMITTED = "tmapi_omitted"
MISSING_REASON_CAREER_404 = "career_endpoints_404"
logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class PlayerUniverseEntry:
    """Canonical bronze identity and fallback competition context for one player."""

    player_id: str
    league: str
    season: str
    edition_id: str
    club_id: str


@dataclass(frozen=True)
class SignalPacket:
    """Single bounded tmapi /players batch request."""

    packet_index: int
    player_ids: tuple[str, ...]
    url: str


@dataclass(frozen=True)
class ScanSummary:
    """Structured report for a bounded player signal sweep."""

    universe_total: int
    due_players: int
    packets_planned: int
    packets_fetched: int
    players_scanned: int
    players_changed: int
    players_unchanged: int
    players_seeded: int
    packet_errors: int
    stopped_reason: str | None
    requests: int
    provider_metered_bytes: int
    players_missing: int = 0


@dataclass(frozen=True)
class RefreshSummary:
    """Structured report for targeted Bronze refresh of queued changed players."""

    queued_total: int
    players_planned: int
    players_refreshed: int
    players_signal_only: int
    players_failed: int
    commits_executed: int
    receipts_written: int
    rows_written_by_entity: Mapping[str, int]
    stopped_reason: str | None
    requests: int
    provider_metered_bytes: int
    players_missing_skipped: int = 0


def _record_missing_player_tombstone(
    state: dict[str, Any],
    pid: str,
    *,
    observed_at: str,
    raw_capture_id: str | None,
    reason: str = MISSING_REASON_TMAPI_OMITTED,
) -> None:
    """Persist a missing-player tombstone and drop stale refresh queue items."""
    players_map = state["players"]
    prev = players_map.get(pid)
    tombstone = dict(prev) if isinstance(prev, Mapping) else {"signature": None}
    tombstone.update(
        {
            "scanned_at": observed_at,
            "raw_capture_id": raw_capture_id,
            "missing_in_tmapi": True,
            "missing_reason": reason,
        }
    )
    players_map[pid] = tombstone
    state["changed_queue"].pop(pid, None)


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _utc_iso(moment: datetime | None = None) -> str:
    dt = moment or _utc_now()
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).isoformat(timespec="microseconds")


def _parse_iso(raw: Any) -> datetime | None:
    if not isinstance(raw, str) or not raw.strip():
        return None
    try:
        dt = datetime.fromisoformat(raw.strip())
    except ValueError:
        return None
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def derive_edition_id(
    season: str | None, *, fallback: str = DEFAULT_EDITION_YEAR_FALLBACK
) -> str:
    """Derive 4-digit source edition year using ``core.saison_year``."""
    raw = str(season or "").strip()
    if not raw or not raw.isdecimal():
        return fallback
    try:
        return str(core.saison_year(raw))
    except ValueError:
        return fallback


def season_sort_key(season: str | None) -> tuple[int, int]:
    """Return a chronological ``(start_year, end_year)`` key for a squad season.

    Split seasons use the ``YYZZ`` slug (``2627`` -> 2026/2027); calendar-year
    leagues use the plain year (``2026`` -> 2026/2026).  Comparing raw strings
    ranks ``2526`` above ``2026`` and so picks an older European context over a
    current calendar-year one.  Unknown values sort first.
    """
    raw = str(season or "").strip()
    if len(raw) != 4 or not raw.isdecimal():
        return (-1, -1)
    first, second = int(raw[:2]), int(raw[2:])
    if second == (first + 1) % 100:
        start = 2000 + first
        if start > _utc_now().year + 1:
            start = 1900 + first
        return (start, start + 1)
    year = int(raw)
    return (year, year)


def _traffic_snapshot(client: Any) -> Mapping[str, Any]:
    ledger = getattr(client, "traffic_ledger", None)
    return ledger.snapshot() if ledger is not None else {}


def load_player_universe(
    writer: PyIcebergBronzeWriter,
    *,
    leagues: Sequence[str] | None = None,
    players: Sequence[str] | None = None,
    limit: int | None = None,
    offset: int = 0,
) -> list[PlayerUniverseEntry]:
    """Load unique active players from ``bronze.transfermarkt_squad_memberships``."""
    if offset < 0:
        raise ValueError("offset must be >= 0")
    if limit is not None and limit < 0:
        raise ValueError("limit must be >= 0")

    league_filter: frozenset[str] | None = None
    if leagues is not None:
        normalized: set[str] = set()
        for lg in leagues:
            token = str(lg).strip()
            if token:
                normalized.add(token.upper())
                normalized.add(canonical_bronze_league(token).upper())
        league_filter = frozenset(normalized)

    player_filter = (
        frozenset(str(pid).strip() for pid in players if str(pid).strip())
        if players is not None
        else None
    )

    arrow_tbl = writer.scan_table(
        BRONZE_DB,
        "transfermarkt_squad_memberships",
        selected_fields=("league", "season", "club_id", "player_id"),
    )
    if arrow_tbl.num_rows == 0:
        return []

    raw_leagues = arrow_tbl["league"].to_pylist()
    raw_seasons = arrow_tbl["season"].to_pylist()
    raw_clubs = arrow_tbl["club_id"].to_pylist()
    raw_players = arrow_tbl["player_id"].to_pylist()

    best_by_player: dict[
        str, tuple[tuple[tuple[int, int], str, str], PlayerUniverseEntry]
    ] = {}
    for lg, sea, cid, pid in zip(raw_leagues, raw_seasons, raw_clubs, raw_players, strict=True):
        pid_str = str(pid or "").strip()
        if not _PLAYER_ID_RE.fullmatch(pid_str):
            continue
        if player_filter is not None and pid_str not in player_filter:
            continue
        raw_lg = str(lg or "").strip()
        bronze_lg = canonical_bronze_league(raw_lg)
        if league_filter is not None and (
            raw_lg.upper() not in league_filter and bronze_lg.upper() not in league_filter
        ):
            continue
        season_str = str(sea or "").strip()
        club_str = str(cid or "").strip()
        rank = (season_sort_key(season_str), bronze_lg, club_str)
        entry = PlayerUniverseEntry(
            player_id=pid_str,
            league=bronze_lg,
            season=season_str or "2627",
            edition_id=derive_edition_id(season_str),
            club_id=club_str or "0",
        )
        prev = best_by_player.get(pid_str)
        if prev is None or rank > prev[0]:
            best_by_player[pid_str] = (rank, entry)

    ordered = [
        best_by_player[pid][1]
        for pid in sorted(best_by_player, key=lambda item: int(item))
    ]
    if offset:
        ordered = ordered[offset:]
    if limit is not None:
        ordered = ordered[:limit]
    return ordered


def pack_signal_packets(player_ids: Sequence[str]) -> list[SignalPacket]:
    """Pack unique valid player IDs into bounded tmapi /players request packets."""
    unique_ids: list[str] = []
    seen: set[str] = set()
    for raw_pid in player_ids:
        pid = str(raw_pid or "").strip()
        if not _PLAYER_ID_RE.fullmatch(pid):
            raise ValueError(f"invalid positive player_id: {raw_pid!r}")
        if pid not in seen:
            seen.add(pid)
            unique_ids.append(pid)

    packets: list[SignalPacket] = []
    batch: list[str] = []
    for pid in unique_ids:
        candidate = [*batch, pid]
        query_bytes = len(urlencode([("ids[]", item) for item in candidate]).encode("ascii"))
        if batch and (len(candidate) > MAX_PLAYER_IDS or query_bytes > MAX_PLAYERS_QUERY_BYTES):
            packets.append(
                SignalPacket(
                    packet_index=len(packets),
                    player_ids=tuple(batch),
                    url=players_url(batch),
                )
            )
            batch = [pid]
        else:
            batch = candidate
    if batch:
        packets.append(
            SignalPacket(
                packet_index=len(packets),
                player_ids=tuple(batch),
                url=players_url(batch),
            )
        )
    return packets


def _is_sqlite_state_path(path: Path) -> bool:
    return path.suffix.lower() in _SQLITE_SUFFIXES


def _ensure_no_unmigrated_legacy_json(path: Path) -> None:
    if not _is_sqlite_state_path(path) or path.exists():
        return
    legacy = path.parent / LEGACY_JSON_STATE_FILE
    if legacy.exists():
        raise RuntimeError(
            f"Unmigrated legacy state {legacy} exists while {path} is missing; "
            "run migrate-state first"
        )


def _canonical_player_tuple(pid: str, rec: Mapping[str, Any]) -> tuple[Any, ...]:
    mv_eur = rec.get("mv_eur")
    club_ids = [str(c) for c in (rec.get("club_ids") or ())]
    return (
        str(pid),
        rec.get("signature"),
        int(mv_eur) if mv_eur is not None else None,
        rec.get("mv_date"),
        tuple(club_ids),
        rec.get("contract_until"),
        rec.get("scanned_at"),
        rec.get("raw_capture_id"),
        bool(rec.get("missing_in_tmapi")),
        rec.get("missing_reason"),
    )


def _canonical_queue_tuple(pid: str, rec: Mapping[str, Any]) -> tuple[Any, ...]:
    reasons = tuple(sorted({str(r) for r in (rec.get("reasons") or ())}))
    detected_at = str(rec.get("detected_at") or "")
    first_detected_at = str(rec.get("first_detected_at") or detected_at)
    return (
        str(pid),
        str(rec.get("league") or ""),
        str(rec.get("season") or ""),
        str(rec.get("edition_id") or ""),
        str(rec.get("club_id") or ""),
        reasons,
        detected_at,
        first_detected_at,
        rec.get("signal_capture_id"),
    )


def _digest_records(rows: Sequence[tuple[Any, ...]]) -> str:
    hasher = hashlib.sha256()
    for row in sorted(rows, key=lambda item: int(item[0]) if str(item[0]).isdecimal() else str(item[0])):
        hasher.update(
            json.dumps(row, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        )
        hasher.update(b"\n")
    return hasher.hexdigest()


class DailyRefreshSqliteStore:
    """WAL-mode SQLite store for incremental daily player signals and change queue."""

    def __init__(self, path: Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(str(self.path), timeout=30.0, isolation_level=None)
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.execute("PRAGMA busy_timeout=30000")
        self.conn.execute("PRAGMA foreign_keys=ON")
        self.conn.executescript(_DAILY_STATE_SQLITE_SCHEMA)
        if self.get_meta("version") is None:
            self.set_meta("version", "2")

    def close(self) -> None:
        self.conn.close()

    def __enter__(self) -> "DailyRefreshSqliteStore":
        return self

    def __exit__(self, *_args: Any) -> None:
        self.close()

    @contextmanager
    def write_tx(self):
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            yield
        except BaseException:
            self.conn.execute("ROLLBACK")
            raise
        else:
            self.conn.execute("COMMIT")

    def get_meta(self, key: str) -> str | None:
        row = self.conn.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
        return str(row[0]) if row is not None and row[0] is not None else None

    def set_meta(self, key: str, value: str | None) -> None:
        self.conn.execute(
            "INSERT INTO meta (key, value) VALUES (?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (key, value),
        )

    def mark_scan_started(self, run_id: str) -> None:
        with self.write_tx():
            self.set_meta("active_scan_run_id", str(run_id))

    def mark_scan_finished(self, run_id: str) -> None:
        with self.write_tx():
            if self.get_meta("active_scan_run_id") == str(run_id):
                self.set_meta("active_scan_run_id", None)
            self.set_meta("last_completed_scan_run_id", str(run_id))

    def load_scanned_at_map(self) -> dict[str, str]:
        return {
            str(pid): str(scanned_at)
            for pid, scanned_at in self.conn.execute(
                "SELECT player_id, scanned_at FROM players_state WHERE scanned_at IS NOT NULL"
            )
        }

    def get_players_map(self, player_ids: Sequence[str]) -> dict[str, dict[str, Any]]:
        if not player_ids:
            return {}
        result: dict[str, dict[str, Any]] = {}
        ids = [str(pid) for pid in player_ids]
        for start in range(0, len(ids), 500):
            batch = ids[start : start + 500]
            placeholders = ",".join("?" for _ in batch)
            rows = self.conn.execute(
                "SELECT player_id, signature, mv_eur, mv_date, club_ids_json, "
                "contract_until, scanned_at, raw_capture_id, missing_in_tmapi, missing_reason "
                f"FROM players_state WHERE player_id IN ({placeholders})",
                batch,
            ).fetchall()
            for (
                pid,
                sig,
                mv_eur,
                mv_date,
                club_ids_json,
                contract_until,
                scanned_at,
                raw_capture_id,
                missing_flag,
                missing_reason,
            ) in rows:
                rec: dict[str, Any] = {
                    "signature": sig,
                    "mv_eur": int(mv_eur) if mv_eur is not None else None,
                    "mv_date": mv_date,
                    "club_ids": json.loads(club_ids_json or "[]"),
                    "contract_until": contract_until,
                    "scanned_at": scanned_at,
                    "raw_capture_id": raw_capture_id,
                }
                if missing_flag:
                    rec["missing_in_tmapi"] = True
                    if missing_reason is not None:
                        rec["missing_reason"] = missing_reason
                result[str(pid)] = rec
        return result

    def upsert_player_row(self, pid: str, rec: Mapping[str, Any]) -> None:
        mv_eur = rec.get("mv_eur")
        self.conn.execute(
            "INSERT INTO players_state ("
            "player_id, signature, mv_eur, mv_date, club_ids_json, contract_until, "
            "scanned_at, raw_capture_id, missing_in_tmapi, missing_reason"
            ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(player_id) DO UPDATE SET "
            "signature = excluded.signature, "
            "mv_eur = excluded.mv_eur, "
            "mv_date = excluded.mv_date, "
            "club_ids_json = excluded.club_ids_json, "
            "contract_until = excluded.contract_until, "
            "scanned_at = excluded.scanned_at, "
            "raw_capture_id = excluded.raw_capture_id, "
            "missing_in_tmapi = excluded.missing_in_tmapi, "
            "missing_reason = excluded.missing_reason",
            (
                str(pid),
                rec.get("signature"),
                int(mv_eur) if mv_eur is not None else None,
                rec.get("mv_date"),
                json.dumps([str(c) for c in (rec.get("club_ids") or ())], separators=(",", ":")),
                rec.get("contract_until"),
                rec.get("scanned_at"),
                rec.get("raw_capture_id"),
                1 if rec.get("missing_in_tmapi") else 0,
                rec.get("missing_reason"),
            ),
        )

    def apply_scan_packet(
        self,
        *,
        player_ids: Sequence[str],
        signals: Mapping[str, PlayerSignal],
        entry_by_id: Mapping[str, PlayerUniverseEntry],
        scanned_at: str,
        raw_capture_id: str | None,
        seed_only: bool,
    ) -> tuple[int, int, int, int, int]:
        scanned = changed = unchanged = seeded = missing = 0
        with self.write_tx():
            prev_map = self.get_players_map(player_ids)
            for pid in player_ids:
                if pid not in signals:
                    prev = prev_map.get(pid)
                    tombstone = dict(prev) if isinstance(prev, Mapping) else {"signature": None}
                    tombstone.update(
                        {
                            "scanned_at": scanned_at,
                            "raw_capture_id": raw_capture_id,
                            "missing_in_tmapi": True,
                            "missing_reason": MISSING_REASON_TMAPI_OMITTED,
                        }
                    )
                    self.upsert_player_row(pid, tombstone)
                    self.conn.execute("DELETE FROM changed_queue WHERE player_id = ?", (pid,))
                    missing += 1
                    continue

                signal = signals[pid]
                prev = prev_map.get(pid)
                reasons = diff_player_signal(prev, signal, seed_only=seed_only)
                self.upsert_player_row(
                    pid,
                    signal_state_record(
                        signal, scanned_at=scanned_at, raw_capture_id=raw_capture_id
                    ),
                )
                scanned += 1
                if prev is None and seed_only:
                    seeded += 1
                elif reasons:
                    changed += 1
                    meta = entry_by_id[pid]
                    existing_q = self.conn.execute(
                        "SELECT reasons_json, first_detected_at, revision "
                        "FROM changed_queue WHERE player_id = ?",
                        (pid,),
                    ).fetchone()
                    if existing_q is not None:
                        prev_reasons = json.loads(existing_q[0] or "[]")
                        merged_reasons = sorted(set(prev_reasons) | set(reasons))
                        first_detected_at = str(existing_q[1] or scanned_at)
                        next_rev = int(existing_q[2]) + 1
                    else:
                        merged_reasons = sorted(set(reasons))
                        first_detected_at = scanned_at
                        next_rev = 1
                    self.conn.execute(
                        "INSERT INTO changed_queue ("
                        "player_id, league, season, edition_id, club_id, "
                        "reasons_json, detected_at, first_detected_at, signal_capture_id, revision"
                        ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
                        "ON CONFLICT(player_id) DO UPDATE SET "
                        "league = excluded.league, "
                        "season = excluded.season, "
                        "edition_id = excluded.edition_id, "
                        "club_id = excluded.club_id, "
                        "reasons_json = excluded.reasons_json, "
                        "detected_at = excluded.detected_at, "
                        "first_detected_at = excluded.first_detected_at, "
                        "signal_capture_id = excluded.signal_capture_id, "
                        "revision = excluded.revision",
                        (
                            pid,
                            meta.league,
                            meta.season,
                            meta.edition_id,
                            meta.club_id,
                            json.dumps(merged_reasons, separators=(",", ":")),
                            scanned_at,
                            first_detected_at,
                            raw_capture_id,
                            next_rev,
                        ),
                    )
                else:
                    unchanged += 1
            self.set_meta("last_scan_at", scanned_at)
        return scanned, changed, unchanged, seeded, missing

    def queue_count(self) -> int:
        return int(self.conn.execute("SELECT COUNT(*) FROM changed_queue").fetchone()[0])

    def fetch_due_queue(
        self,
        *,
        limit: int | None = None,
        exclude_pids: set[str] | frozenset[str] = frozenset(),
    ) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT player_id, league, season, edition_id, club_id, reasons_json, "
            "detected_at, first_detected_at, signal_capture_id, revision "
            "FROM changed_queue "
            "ORDER BY first_detected_at ASC, CAST(player_id AS INTEGER) ASC"
        ).fetchall()
        items: list[dict[str, Any]] = []
        for row in rows:
            pid = str(row[0])
            if pid in exclude_pids:
                continue
            items.append(
                {
                    "player_id": pid,
                    "league": str(row[1]),
                    "season": str(row[2]),
                    "edition_id": str(row[3]),
                    "club_id": str(row[4]),
                    "reasons": json.loads(row[5] or "[]"),
                    "detected_at": str(row[6]),
                    "first_detected_at": str(row[7]),
                    "signal_capture_id": row[8],
                    "revision": int(row[9]),
                }
            )
            if limit is not None and len(items) >= limit:
                break
        return items

    def _complete_queue_row_locked(
        self,
        *,
        pid: str,
        claimed_revision: int,
        handled_reasons: Sequence[str],
        claimed_signal_capture_id: str | None,
    ) -> None:
        current = self.conn.execute(
            "SELECT reasons_json, signal_capture_id, revision "
            "FROM changed_queue WHERE player_id = ?",
            (pid,),
        ).fetchone()
        if current is None:
            return
        cur_reasons = json.loads(current[0] or "[]")
        cur_capture_id = current[1]
        cur_revision = int(current[2])
        if cur_revision == claimed_revision:
            self.conn.execute(
                "DELETE FROM changed_queue WHERE player_id = ? AND revision = ?",
                (pid, claimed_revision),
            )
            return
        remaining_reasons = sorted(set(cur_reasons) - set(handled_reasons))
        if not remaining_reasons and cur_capture_id == claimed_signal_capture_id:
            self.conn.execute(
                "DELETE FROM changed_queue WHERE player_id = ? AND revision = ?",
                (pid, cur_revision),
            )
        else:
            updated_reasons = remaining_reasons if remaining_reasons else sorted(set(cur_reasons))
            self.conn.execute(
                "UPDATE changed_queue SET reasons_json = ? WHERE player_id = ? AND revision = ?",
                (json.dumps(updated_reasons, separators=(",", ":")), pid, cur_revision),
            )

    def complete_queue_items(
        self,
        items: Sequence[tuple[str, int, Sequence[str], str | None]],
        *,
        refreshed_at: str,
        tombstones: Sequence[tuple[str, str, str | None, str]] = (),
    ) -> None:
        with self.write_tx():
            for pid, observed_at, raw_capture_id, reason in tombstones:
                prev = self.get_players_map([pid]).get(pid)
                tombstone = dict(prev) if isinstance(prev, Mapping) else {"signature": None}
                tombstone.update(
                    {
                        "scanned_at": observed_at,
                        "raw_capture_id": raw_capture_id,
                        "missing_in_tmapi": True,
                        "missing_reason": reason,
                    }
                )
                self.upsert_player_row(pid, tombstone)
            for pid, claimed_revision, handled_reasons, claimed_capture_id in items:
                self._complete_queue_row_locked(
                    pid=pid,
                    claimed_revision=claimed_revision,
                    handled_reasons=handled_reasons,
                    claimed_signal_capture_id=claimed_capture_id,
                )
            self.set_meta("last_refresh_at", refreshed_at)

    def export_state_dict(self) -> dict[str, Any]:
        players: dict[str, dict[str, Any]] = {}
        for (
            pid,
            sig,
            mv_eur,
            mv_date,
            club_ids_json,
            contract_until,
            scanned_at,
            raw_capture_id,
            missing_flag,
            missing_reason,
        ) in self.conn.execute(
            "SELECT player_id, signature, mv_eur, mv_date, club_ids_json, "
            "contract_until, scanned_at, raw_capture_id, missing_in_tmapi, missing_reason "
            "FROM players_state"
        ):
            rec: dict[str, Any] = {
                "signature": sig,
                "mv_eur": int(mv_eur) if mv_eur is not None else None,
                "mv_date": mv_date,
                "club_ids": json.loads(club_ids_json or "[]"),
                "contract_until": contract_until,
                "scanned_at": scanned_at,
                "raw_capture_id": raw_capture_id,
            }
            if missing_flag:
                rec["missing_in_tmapi"] = True
                if missing_reason is not None:
                    rec["missing_reason"] = missing_reason
            players[str(pid)] = rec
        queue: dict[str, dict[str, Any]] = {}
        for (
            pid,
            league,
            season,
            edition_id,
            club_id,
            reasons_json,
            detected_at,
            first_detected_at,
            signal_capture_id,
        ) in self.conn.execute(
            "SELECT player_id, league, season, edition_id, club_id, reasons_json, "
            "detected_at, first_detected_at, signal_capture_id FROM changed_queue"
        ):
            queue[str(pid)] = {
                "player_id": str(pid),
                "league": str(league),
                "season": str(season),
                "edition_id": str(edition_id),
                "club_id": str(club_id),
                "reasons": json.loads(reasons_json or "[]"),
                "detected_at": str(detected_at),
                "first_detected_at": str(first_detected_at),
                "signal_capture_id": signal_capture_id,
            }
        return {
            "version": 2,
            "players": players,
            "changed_queue": queue,
            "last_scan_at": self.get_meta("last_scan_at"),
            "last_refresh_at": self.get_meta("last_refresh_at"),
        }

    def replace_from_state_dict(self, state: Mapping[str, Any]) -> None:
        players_map = state.get("players") or {}
        queue_map = state.get("changed_queue") or {}
        with self.write_tx():
            self.conn.execute("DELETE FROM players_state")
            self.conn.execute("DELETE FROM changed_queue")
            self.conn.executemany(
                "INSERT INTO players_state ("
                "player_id, signature, mv_eur, mv_date, club_ids_json, contract_until, "
                "scanned_at, raw_capture_id, missing_in_tmapi, missing_reason"
                ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [
                    (
                        str(pid),
                        rec.get("signature"),
                        int(rec["mv_eur"]) if rec.get("mv_eur") is not None else None,
                        rec.get("mv_date"),
                        json.dumps(
                            [str(c) for c in (rec.get("club_ids") or ())],
                            separators=(",", ":"),
                        ),
                        rec.get("contract_until"),
                        rec.get("scanned_at"),
                        rec.get("raw_capture_id"),
                        1 if rec.get("missing_in_tmapi") else 0,
                        rec.get("missing_reason"),
                    )
                    for pid, rec in players_map.items()
                    if isinstance(rec, Mapping)
                ],
            )
            self.conn.executemany(
                "INSERT INTO changed_queue ("
                "player_id, league, season, edition_id, club_id, "
                "reasons_json, detected_at, first_detected_at, signal_capture_id, revision"
                ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1)",
                [
                    (
                        str(pid),
                        str(rec.get("league") or "INT"),
                        str(rec.get("season") or "2627"),
                        str(rec.get("edition_id") or derive_edition_id(rec.get("season"))),
                        str(rec.get("club_id") or "0"),
                        json.dumps(
                            sorted({str(r) for r in (rec.get("reasons") or ())}),
                            separators=(",", ":"),
                        ),
                        str(rec.get("detected_at") or ""),
                        str(rec.get("first_detected_at") or rec.get("detected_at") or ""),
                        rec.get("signal_capture_id"),
                    )
                    for pid, rec in queue_map.items()
                    if isinstance(rec, Mapping)
                ],
            )
            self.set_meta("version", "2")
            self.set_meta("last_scan_at", state.get("last_scan_at"))
            self.set_meta("last_refresh_at", state.get("last_refresh_at"))

    def status_counts(
        self,
        *,
        now: datetime,
        min_rescan_hours: float = DEFAULT_MIN_RESCAN_HOURS,
        universe_count: int | None = None,
    ) -> dict[str, Any]:
        tracked = int(self.conn.execute("SELECT COUNT(*) FROM players_state").fetchone()[0])
        cutoff = now - timedelta(hours=min_rescan_hours) if min_rescan_hours > 0 else None
        fresh = 0
        for (raw_ts,) in self.conn.execute(
            "SELECT scanned_at FROM players_state WHERE scanned_at IS NOT NULL"
        ):
            dt = _parse_iso(raw_ts)
            if dt is not None and (cutoff is None or dt > cutoff):
                fresh += 1
        stale = tracked - fresh
        never_scanned = max(0, universe_count - tracked) if universe_count is not None else None
        due_total = (never_scanned + stale) if never_scanned is not None else stale
        return {
            "universe_players": universe_count,
            "tracked_players": tracked,
            "fresh_players": fresh,
            "stale_players": stale,
            "never_scanned_players": never_scanned,
            "due_players": due_total,
            "changed_queue_players": self.queue_count(),
            "last_scan_at": self.get_meta("last_scan_at"),
            "last_refresh_at": self.get_meta("last_refresh_at"),
        }


def mark_scan_started(state_path: Path, run_id: str) -> None:
    if not _is_sqlite_state_path(state_path):
        return
    _ensure_no_unmigrated_legacy_json(state_path)
    with DailyRefreshSqliteStore(state_path) as store:
        store.mark_scan_started(run_id)


def mark_scan_finished(state_path: Path, run_id: str) -> None:
    if not _is_sqlite_state_path(state_path):
        return
    if not state_path.exists():
        return
    with DailyRefreshSqliteStore(state_path) as store:
        store.mark_scan_finished(run_id)


def migrate_daily_state_json_to_sqlite(
    json_path: Path,
    sqlite_path: Path,
    *,
    overwrite: bool = False,
) -> dict[str, Any]:
    """Atomically migrate legacy JSON daily state into a verified WAL SQLite DB."""
    started = time.monotonic()
    src = Path(json_path)
    dst = Path(sqlite_path)
    if not src.exists():
        raise FileNotFoundError(f"Legacy JSON state not found: {src}")
    if dst.exists() and not overwrite:
        raise FileExistsError(f"Destination SQLite DB already exists: {dst}")

    raw_bytes = src.read_bytes()
    json_sha256 = hashlib.sha256(raw_bytes).hexdigest()
    raw = json.loads(raw_bytes.decode("utf-8"))
    if not isinstance(raw, dict):
        raise ValueError(f"Invalid daily refresh state JSON: {src}")
    players_raw = raw.get("players")
    queue_raw = raw.get("changed_queue")
    if not isinstance(players_raw, dict) or not isinstance(queue_raw, dict):
        raise ValueError("Legacy state JSON must contain dict 'players' and 'changed_queue'")

    expected_players = [_canonical_player_tuple(str(pid), rec) for pid, rec in players_raw.items()]
    expected_queue = [_canonical_queue_tuple(str(pid), rec) for pid, rec in queue_raw.items()]
    expected_players_digest = _digest_records(expected_players)
    expected_queue_digest = _digest_records(expected_queue)

    dst.parent.mkdir(parents=True, exist_ok=True)
    tmp_db = dst.parent / f".{dst.name}.tmp.{os.getpid()}"
    for suffix in ("", "-wal", "-shm"):
        Path(f"{tmp_db}{suffix}").unlink(missing_ok=True)

    migrated_at = _utc_iso()
    try:
        with DailyRefreshSqliteStore(tmp_db) as store:
            store.replace_from_state_dict(raw)
            with store.write_tx():
                store.set_meta("migrated_from_json_sha256", json_sha256)
                store.set_meta("migrated_at", migrated_at)

            integrity = store.conn.execute("PRAGMA integrity_check").fetchone()[0]
            if integrity != "ok":
                raise RuntimeError(f"SQLite integrity check failed: {integrity}")

            exported = store.export_state_dict()
            actual_players = [
                _canonical_player_tuple(pid, rec) for pid, rec in exported["players"].items()
            ]
            actual_queue = [
                _canonical_queue_tuple(pid, rec) for pid, rec in exported["changed_queue"].items()
            ]
            if len(actual_players) != len(expected_players):
                raise RuntimeError(
                    f"Players count mismatch after migration: {len(actual_players)} != {len(expected_players)}"
                )
            if len(actual_queue) != len(expected_queue):
                raise RuntimeError(
                    f"Queue count mismatch after migration: {len(actual_queue)} != {len(expected_queue)}"
                )
            if _digest_records(actual_players) != expected_players_digest:
                raise RuntimeError("Players canonical digest mismatch after migration")
            if _digest_records(actual_queue) != expected_queue_digest:
                raise RuntimeError("Changed queue canonical digest mismatch after migration")
            if exported.get("last_scan_at") != raw.get("last_scan_at"):
                raise RuntimeError("last_scan_at mismatch after migration")
            if exported.get("last_refresh_at") != raw.get("last_refresh_at"):
                raise RuntimeError("last_refresh_at mismatch after migration")

            store.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        for suffix in ("-wal", "-shm"):
            Path(f"{tmp_db}{suffix}").unlink(missing_ok=True)
        os.chmod(tmp_db, 0o644)
        os.replace(tmp_db, dst)
        for suffix in ("-wal", "-shm"):
            Path(f"{dst}{suffix}").unlink(missing_ok=True)
    except BaseException:
        for suffix in ("", "-wal", "-shm"):
            Path(f"{tmp_db}{suffix}").unlink(missing_ok=True)
        raise

    return {
        "json_path": str(src),
        "sqlite_path": str(dst),
        "json_bytes": len(raw_bytes),
        "sqlite_bytes": dst.stat().st_size,
        "json_sha256": json_sha256,
        "players_count": len(expected_players),
        "changed_queue_count": len(expected_queue),
        "players_digest": expected_players_digest,
        "changed_queue_digest": expected_queue_digest,
        "migrated_at": migrated_at,
        "elapsed_seconds": round(time.monotonic() - started, 3),
    }


def _empty_state() -> dict[str, Any]:
    return {
        "version": 1,
        "players": {},
        "changed_queue": {},
        "last_scan_at": None,
        "last_refresh_at": None,
    }


def load_daily_state(path: Path) -> dict[str, Any]:
    """Load durable signal + change-queue state (SQLite WAL or legacy JSON)."""
    if _is_sqlite_state_path(path):
        _ensure_no_unmigrated_legacy_json(path)
        if not path.exists():
            return _empty_state()
        with DailyRefreshSqliteStore(path) as store:
            return store.export_state_dict()
    if not path.exists():
        return _empty_state()
    raw = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError(f"Invalid daily refresh state file: {path}")
    state = _empty_state()
    if isinstance(raw.get("players"), dict):
        state["players"] = dict(raw["players"])
    if isinstance(raw.get("changed_queue"), dict):
        state["changed_queue"] = dict(raw["changed_queue"])
    state["last_scan_at"] = raw.get("last_scan_at")
    state["last_refresh_at"] = raw.get("last_refresh_at")
    return state


def save_daily_state(path: Path, state: Mapping[str, Any]) -> None:
    """Persist durable daily refresh state atomically."""
    if _is_sqlite_state_path(path):
        with DailyRefreshSqliteStore(path) as store:
            store.replace_from_state_dict(state)
        return
    atomic_write_json(path, dict(state))


def signal_state_record(
    signal: PlayerSignal, *, scanned_at: str, raw_capture_id: str | None
) -> dict[str, Any]:
    """Build compact per-player persisted signal summary."""
    return {
        "signature": signal.signature,
        "mv_eur": normalize_market_value(signal.market_value_eur),
        "mv_date": signal.market_value_date,
        "club_ids": list(signal.club_ids),
        "contract_until": signal.contract_until,
        "scanned_at": scanned_at,
        "raw_capture_id": raw_capture_id,
    }


def diff_player_signal(
    prev: Mapping[str, Any] | None,
    signal: PlayerSignal,
    *,
    seed_only: bool = False,
) -> tuple[str, ...]:
    """Classify semantic differences between persisted and live tmapi PlayerSignal."""
    if prev is None:
        return () if seed_only else ("new_player",)
    if (
        prev.get("missing_in_tmapi") is True
        and prev.get("missing_reason") != MISSING_REASON_CAREER_404
    ):
        # The scan tombstone dropped any queued change for this player.  Requeue
        # a reappearing player in full so that change still reaches Bronze.
        # Career-404 tombstones are not requeued: that would refetch the same
        # 404 endpoints every day.
        return ("new_player",)
    if prev.get("signature") == signal.signature:
        return ()

    reasons: set[str] = set()
    prev_mv = (prev.get("mv_eur"), prev.get("mv_date"))
    curr_mv = (normalize_market_value(signal.market_value_eur), signal.market_value_date)
    if prev_mv != curr_mv:
        reasons.add("market_value_changed")
    if [str(c) for c in (prev.get("club_ids") or ())] != list(signal.club_ids):
        reasons.add("club_changed")
    if prev.get("contract_until") != signal.contract_until:
        reasons.add("contract_changed")
    if not reasons:
        reasons.add("attributes_changed")
    return tuple(sorted(reasons))


def filter_due_players(
    universe: Sequence[PlayerUniverseEntry],
    state: Mapping[str, Any],
    *,
    now: datetime,
    min_rescan_hours: float = DEFAULT_MIN_RESCAN_HOURS,
) -> list[PlayerUniverseEntry]:
    """Return due players ordered oldest-scanned first (never-scanned first)."""
    players_state = state.get("players") or {}
    cutoff = (
        now - timedelta(hours=min_rescan_hours)
        if min_rescan_hours > 0
        else None
    )
    due: list[tuple[tuple[int, str, int], PlayerUniverseEntry]] = []
    for entry in universe:
        prev = players_state.get(entry.player_id)
        scanned_dt = _parse_iso(prev.get("scanned_at")) if isinstance(prev, Mapping) else None
        if cutoff is not None and scanned_dt is not None and scanned_dt > cutoff:
            continue
        sort_key = (
            (0, "", int(entry.player_id))
            if scanned_dt is None
            else (1, scanned_dt.isoformat(), int(entry.player_id))
        )
        due.append((sort_key, entry))
    due.sort(key=lambda pair: pair[0])
    return [entry for _, entry in due]


def _decode_packet_payload(outcome: Any, raw_store: RawResponseStore | None) -> Any:
    if isinstance(getattr(outcome, "value", None), Mapping):
        return outcome.value
    if raw_store is not None and getattr(outcome, "raw_capture_id", None):
        body, _ = raw_store.load_capture(outcome.raw_capture_id)
        return json.loads(body.decode("utf-8"))
    return None


def filter_due_players_sqlite(
    store: DailyRefreshSqliteStore,
    universe: Sequence[PlayerUniverseEntry],
    *,
    now: datetime,
    min_rescan_hours: float = DEFAULT_MIN_RESCAN_HOURS,
) -> list[PlayerUniverseEntry]:
    """Return due players oldest-scanned first reading only (player_id, scanned_at)."""
    scanned_map = store.load_scanned_at_map()
    cutoff = now - timedelta(hours=min_rescan_hours) if min_rescan_hours > 0 else None
    due: list[tuple[tuple[int, str, int], PlayerUniverseEntry]] = []
    for entry in universe:
        scanned_dt = _parse_iso(scanned_map.get(entry.player_id))
        if cutoff is not None and scanned_dt is not None and scanned_dt > cutoff:
            continue
        sort_key = (
            (0, "", int(entry.player_id))
            if scanned_dt is None
            else (1, scanned_dt.isoformat(), int(entry.player_id))
        )
        due.append((sort_key, entry))
    due.sort(key=lambda pair: pair[0])
    return [entry for _, entry in due]


def scan_player_signals(
    *,
    universe: Sequence[PlayerUniverseEntry],
    state_path: Path,
    client: TransfermarktHttpClient,
    raw_store: RawResponseStore | None = None,
    cycle_id: str,
    now: datetime | None = None,
    min_rescan_hours: float = DEFAULT_MIN_RESCAN_HOURS,
    max_packets: int | None = None,
    max_duration_seconds: float | None = None,
    seed_only: bool = False,
    checkpoint_every_packets: int = 10,
    stop_check: Callable[[], bool] | None = None,
) -> ScanSummary:
    """Sweep due players with batched tmapi /players packets and queue diffs."""
    if max_packets is not None and max_packets < 0:
        raise ValueError("max_packets must be >= 0")

    current_time = now or _utc_now()
    use_sqlite = _is_sqlite_state_path(state_path)
    sqlite_store: DailyRefreshSqliteStore | None = None
    state: dict[str, Any] | None = None
    if use_sqlite:
        _ensure_no_unmigrated_legacy_json(state_path)
        sqlite_store = DailyRefreshSqliteStore(state_path)
        due = filter_due_players_sqlite(
            sqlite_store, universe, now=current_time, min_rescan_hours=min_rescan_hours
        )
    else:
        state = load_daily_state(state_path)
        due = filter_due_players(
            universe, state, now=current_time, min_rescan_hours=min_rescan_hours
        )
    entry_by_id = {entry.player_id: entry for entry in due}
    packets = pack_signal_packets([entry.player_id for entry in due])
    if max_packets is not None:
        packets = packets[:max_packets]

    packets_fetched = 0
    players_scanned = 0
    players_changed = 0
    players_unchanged = 0
    players_seeded = 0
    players_missing = 0
    packet_errors = 0
    consecutive_packet_errors = 0
    stopped_reason: str | None = None
    started_monotonic = time.monotonic()

    try:
        for packet in packets:
            if stop_check is not None and stop_check():
                stopped_reason = "signal_stop"
                break
            if (
                max_duration_seconds is not None
                and max_duration_seconds > 0
                and (time.monotonic() - started_monotonic) >= max_duration_seconds
            ):
                stopped_reason = "max_duration_reached"
                break

            try:
                outcome = client.fetch(
                    packet.url,
                    as_json=True,
                    max_attempts=3,
                    label="tmapi_players_signal",
                    context={
                        "cycle_id": cycle_id,
                        "scope_id": f"daily-signal-pkt-{packet.packet_index}",
                    },
                )
            except (SourceStreamPaused, ProxyRequiredError) as exc:
                stopped_reason = f"stop_signal:{type(exc).__name__}:{exc}"
                break

            status_code = int(getattr(outcome, "status_code", 0) or 0)
            error_text = str(getattr(outcome, "error", None) or "")
            if (
                status_code in STOP_STATUS_CODES
                or "challenge" in error_text.lower()
                or "paused" in error_text.lower()
            ):
                stopped_reason = f"challenge_stop:{status_code}:{error_text}"
                break

            if not getattr(outcome, "ok", False) and status_code != 200:
                logger.warning(
                    "Signal packet %s failed: status=%s error=%s",
                    packet.packet_index,
                    status_code,
                    error_text,
                )
                packet_errors += 1
                consecutive_packet_errors += 1
                if "circuit is open" in error_text.lower():
                    stopped_reason = f"circuit_open:{error_text}"
                    break
                if consecutive_packet_errors >= 5:
                    stopped_reason = (
                        f"consecutive_packet_errors:{consecutive_packet_errors}:{error_text}"
                    )
                    break
                continue

            payload = _decode_packet_payload(outcome, raw_store)
            try:
                signals = parse_player_signals(
                    payload, expected_ids=packet.player_ids, allow_missing=True
                )
            except (TmapiSchemaError, ValueError, TypeError, json.JSONDecodeError) as exc:
                logger.warning(
                    "Invalid tmapi signal payload on packet %s: %s",
                    packet.packet_index,
                    exc,
                )
                packet_errors += 1
                consecutive_packet_errors += 1
                if consecutive_packet_errors >= 5:
                    stopped_reason = (
                        f"consecutive_packet_errors:{consecutive_packet_errors}:{exc}"
                    )
                    break
                continue

            consecutive_packet_errors = 0
            packets_fetched += 1
            scanned_at = _utc_iso(current_time if now is not None else None)
            missing_ids = [pid for pid in packet.player_ids if pid not in signals]
            if missing_ids:
                logger.warning(
                    "Packet %s omitted %s player IDs (sample=%s)",
                    packet.packet_index,
                    len(missing_ids),
                    missing_ids[:10],
                )

            if sqlite_store is not None:
                p_scan, p_chg, p_unchg, p_seed, p_miss = sqlite_store.apply_scan_packet(
                    player_ids=packet.player_ids,
                    signals=signals,
                    entry_by_id=entry_by_id,
                    scanned_at=scanned_at,
                    raw_capture_id=getattr(outcome, "raw_capture_id", None),
                    seed_only=seed_only,
                )
                players_scanned += p_scan
                players_changed += p_chg
                players_unchanged += p_unchg
                players_seeded += p_seed
                players_missing += p_miss
                continue

            assert state is not None
            state["last_scan_at"] = scanned_at
            players_map = state["players"]
            queue_map = state["changed_queue"]

            for pid in packet.player_ids:
                if pid not in signals:
                    _record_missing_player_tombstone(
                        state,
                        pid,
                        observed_at=scanned_at,
                        raw_capture_id=getattr(outcome, "raw_capture_id", None),
                    )
                    players_missing += 1
                    continue
                signal = signals[pid]
                prev = players_map.get(pid)
                reasons = diff_player_signal(prev, signal, seed_only=seed_only)
                players_map[pid] = signal_state_record(
                    signal,
                    scanned_at=scanned_at,
                    raw_capture_id=getattr(outcome, "raw_capture_id", None),
                )
                players_scanned += 1
                if prev is None and seed_only:
                    players_seeded += 1
                elif reasons:
                    players_changed += 1
                    meta = entry_by_id[pid]
                    prev_q = queue_map.get(pid)
                    merged_reasons = sorted(
                        set(prev_q.get("reasons", []) if isinstance(prev_q, Mapping) else [])
                        | set(reasons)
                    )
                    first_detected_at = (
                        prev_q.get("first_detected_at") or prev_q.get("detected_at")
                        if isinstance(prev_q, Mapping)
                        else None
                    ) or scanned_at
                    queue_map[pid] = {
                        "player_id": pid,
                        "league": meta.league,
                        "season": meta.season,
                        "edition_id": meta.edition_id,
                        "club_id": meta.club_id,
                        "reasons": merged_reasons,
                        "detected_at": scanned_at,
                        "first_detected_at": first_detected_at,
                        "signal_capture_id": getattr(outcome, "raw_capture_id", None),
                    }
                else:
                    players_unchanged += 1

            if checkpoint_every_packets > 0 and packets_fetched % checkpoint_every_packets == 0:
                save_daily_state(state_path, state)
    finally:
        if sqlite_store is not None:
            sqlite_store.close()
        elif state is not None:
            save_daily_state(state_path, state)

    snap = _traffic_snapshot(client)
    return ScanSummary(
        universe_total=len(universe),
        due_players=len(due),
        packets_planned=len(packets),
        packets_fetched=packets_fetched,
        players_scanned=players_scanned,
        players_changed=players_changed,
        players_unchanged=players_unchanged,
        players_seeded=players_seeded,
        packet_errors=packet_errors,
        stopped_reason=stopped_reason,
        requests=int(snap.get("requests", 0)),
        provider_metered_bytes=int(snap.get("provider_metered_bytes", 0)),
        players_missing=players_missing,
    )


def build_targeted_refresh_plan(
    entry: Mapping[str, Any], *, cycle_id: str, full_careers: bool = False
) -> CoreScopePlan:
    """Build minimal CoreScopePlan matching a queued player's detected change reasons."""
    pid = str(entry["player_id"]).strip()
    reasons = set(entry.get("reasons") or ())
    league = canonical_bronze_league(str(entry.get("league") or "INT"))
    season = str(entry.get("season") or "2627")
    edition_id = str(entry.get("edition_id") or derive_edition_id(season))
    scope_id = f"daily-refresh-{league}-{pid}"

    if full_careers:
        mv_ids = () if pid in FENCED_MV_PLAYER_IDS else (pid,)
        transfer_ids = mv_ids
        holders = (AchievementHolderTarget("player", pid),)
        sections = (
            SectionTarget(
                "player_injury_history",
                f"https://tmapi.transfermarkt.technology/player/{pid}/injury",
            ),
            SectionTarget(
                "player_absence_history",
                f"https://tmapi.transfermarkt.technology/player/{pid}/absence",
            ),
            SectionTarget(
                "national_career",
                f"https://tmapi.transfermarkt.technology/player/{pid}/national-career-history",
            ),
        )
    else:
        need_mv = bool(
            reasons & {"market_value_changed", "new_player"}
        ) and pid not in FENCED_MV_PLAYER_IDS
        need_transfers = bool(
            reasons & {"club_changed", "new_player"}
        ) and pid not in FENCED_MV_PLAYER_IDS
        mv_ids = (pid,) if need_mv else ()
        transfer_ids = (pid,) if need_transfers else ()
        holders = ()
        sections = ()

    return CoreScopePlan(
        league=league,
        season=season,
        scope_id=scope_id,
        cycle_id=cycle_id,
        edition_id=edition_id,
        market_value_player_ids=mv_ids,
        transfer_player_ids=transfer_ids,
        achievement_holders=holders,
        section_targets=sections,
    )


def _fetch_scope_raw_records(
    *,
    scope_plan: CoreScopePlan,
    client: TransfermarktHttpClient,
    raw_store: RawResponseStore,
    cycle_id: str,
) -> tuple[list[RawRecord], str | None]:
    records: list[RawRecord] = []
    for request, _ in build_core_requests(scope_plan):
        try:
            outcome = client.fetch(
                request.url,
                as_json=True,
                max_attempts=4,
                label=request.label,
                context={"cycle_id": cycle_id, "scope_id": scope_plan.scope_id},
            )
        except (SourceStreamPaused, ProxyRequiredError) as exc:
            return [], f"stop_signal:{type(exc).__name__}:{exc}"

        status_code = int(getattr(outcome, "status_code", 0) or 0)
        error_text = str(getattr(outcome, "error", None) or "")
        if (
            status_code in STOP_STATUS_CODES
            or "challenge" in error_text.lower()
            or "paused" in error_text.lower()
        ):
            return [], f"challenge_stop:{status_code}:{error_text}"
        if not getattr(outcome, "raw_capture_id", None):
            raise RuntimeError(
                f"{request.label}: missing raw capture ({status_code} {error_text})"
            )
        pop_fn = getattr(client, "pop_verified_capture", None)
        cached_pair = pop_fn(outcome.raw_capture_id) if callable(pop_fn) else None
        if cached_pair is not None:
            body, rec = cached_pair
        else:
            body, rec = raw_store.load_capture(outcome.raw_capture_id)
        records.append(
            RawRecord(
                capture_id=rec.capture_id,
                endpoint=request.label,
                url=request.url,
                status_code=rec.status_code,
                body_sha256=rec.content_hash,
                fetched_at=rec.fetched_at,
                raw_uri=rec.raw_uri,
                body=body,
            )
        )
    return records, None


def _commit_refresh_chunk(
    chunk: Sequence[tuple[str, Sequence[Any], Sequence[dict[str, Any]]]],
    *,
    writer: PyIcebergBronzeWriter,
    cycle_id: str,
    ensured_entities: set[str] | None = None,
    receipts_table_ensured: bool = False,
) -> tuple[int, dict[str, int], int]:
    """Commit parsed native plans for changed players in one Iceberg transaction per entity."""
    if not chunk:
        return 0, {entity: 0 for entity in CAREER_REPLAY_ENTITIES}, 0

    commits_executed = 0
    rows_written_by_entity = {entity: 0 for entity in CAREER_REPLAY_ENTITIES}
    receipts_written = 0
    batch_prefix = f"tm-daily-refresh-{chunk[0][0]}-{chunk[-1][0]}"
    touched_entities: set[str] = set()
    for _, native_plans, _ in chunk:
        for nplan in native_plans:
            touched_entities.add(nplan.entity)

    ordered_entities = tuple(e for e in CAREER_REPLAY_ENTITIES if e in touched_entities)
    lock_factory = transfermarkt_write_lock_context()
    with lock_factory():
        if ensured_entities is None:
            ensure_core_tables(writer, ordered_entities)
        else:
            missing_entities = tuple(e for e in ordered_entities if e not in ensured_entities)
            if missing_entities or not receipts_table_ensured:
                ensure_core_tables(writer, missing_entities)
                ensured_entities.update(missing_entities)

        for entity in ordered_entities:
            merged_scopes: dict[
                tuple[tuple[str, Any], ...], tuple[dict[str, Any], list[dict[str, Any]]]
            ] = {}
            for _, native_plans, _ in chunk:
                for nplan in native_plans:
                    if nplan.entity != entity or not nplan.rows:
                        continue
                    scope_pairs = tuple(
                        zip(nplan.scope_columns, nplan.scope_values, strict=True)
                    )
                    if not scope_pairs:
                        raise ValueError(f"Missing scope for entity {entity!r}")
                    if scope_pairs not in merged_scopes:
                        merged_scopes[scope_pairs] = (dict(scope_pairs), [])
                    merged_scopes[scope_pairs][1].extend(dict(r) for r in nplan.rows)
            if merged_scopes:
                res = writer.commit_upsert_scopes(
                    list(merged_scopes.values()),
                    database=BRONZE_DB,
                    table=CAREER_REPLAY_TABLES[entity],
                    natural_key=core.CORE_NATURAL_KEYS[entity],
                    source="transfermarkt",
                    batch_id=f"{batch_prefix}-{entity}",
                )
                commits_executed += 1
                rows_written_by_entity[entity] += res.rows_written

        all_receipts = [dict(r) for _, _, receipts in chunk for r in receipts]
        if all_receipts:
            res = writer.commit_batch(
                all_receipts,
                WriteSpec(
                    database=OPS_DB,
                    table=CORE_RECEIPTS_TABLE_NAME,
                    mode="append",
                    natural_key=("receipt_id",),
                    scope_filter={"cycle_id": cycle_id},
                    source="transfermarkt",
                    batch_id=f"{batch_prefix}-receipts",
                ),
            )
            commits_executed += 1
            receipts_written += res.rows_written

            expected_rids = {str(r["receipt_id"]) for r in all_receipts}
            verify_committed_receipt_ids(
                writer,
                cycle_id=cycle_id,
                expected_rids=expected_rids,
            )

    return commits_executed, rows_written_by_entity, receipts_written


def _queue_age_key(pid: str, entry: Any) -> tuple[datetime, int]:
    """Oldest queued change first so later (higher) player IDs never starve."""
    detected = None
    if isinstance(entry, Mapping):
        detected = _parse_iso(entry.get("first_detected_at")) or _parse_iso(
            entry.get("detected_at")
        )
    return (detected or datetime.min.replace(tzinfo=timezone.utc), int(pid))


def _refresh_changed_players_sqlite(
    *,
    state_path: Path,
    client: TransfermarktHttpClient,
    raw_store: RawResponseStore,
    writer: PyIcebergBronzeWriter,
    cycle_id: str,
    universe_version: str,
    limit_players: int | None,
    players_per_commit: int,
    full_careers: bool,
    max_duration_seconds: float | None,
    stop_check: Callable[[], bool] | None,
    await_scan_run_id: str | None,
    poll_interval_seconds: float,
    scan_startup_grace_seconds: float,
) -> RefreshSummary:
    _ensure_no_unmigrated_legacy_json(state_path)
    players_refreshed = 0
    players_signal_only = 0
    players_missing_skipped = 0
    players_failed = 0
    players_planned = 0
    commits_executed = 0
    receipts_written = 0
    rows_written_by_entity = {entity: 0 for entity in CAREER_REPLAY_ENTITIES}
    stopped_reason: str | None = None
    pending_chunk: list[tuple[str, Sequence[Any], Sequence[dict[str, Any]]]] = []
    pending_meta: list[tuple[str, int, tuple[str, ...], str | None]] = []
    attempted_pids: set[str] = set()
    ensured_entities: set[str] = set()
    receipts_table_ensured = False
    started_monotonic = time.monotonic()

    with DailyRefreshSqliteStore(state_path) as store:
        queued_total = store.queue_count()

        def _flush_pending() -> None:
            nonlocal commits_executed, receipts_written, players_refreshed, receipts_table_ensured
            if not pending_chunk:
                return
            commits, row_counts, rec_count = _commit_refresh_chunk(
                pending_chunk,
                writer=writer,
                cycle_id=cycle_id,
                ensured_entities=ensured_entities,
                receipts_table_ensured=receipts_table_ensured,
            )
            receipts_table_ensured = True
            commits_executed += commits
            receipts_written += rec_count
            for entity, count in row_counts.items():
                rows_written_by_entity[entity] += count
            store.complete_queue_items(pending_meta, refreshed_at=_utc_iso())
            players_refreshed += len(pending_chunk)
            pending_chunk.clear()
            pending_meta.clear()

        try:
            while True:
                if stop_check is not None and stop_check():
                    stopped_reason = "signal_stop"
                    break
                if (
                    max_duration_seconds is not None
                    and max_duration_seconds > 0
                    and (time.monotonic() - started_monotonic) >= max_duration_seconds
                ):
                    stopped_reason = "max_duration_reached"
                    break
                remaining_limit = (
                    None if limit_players is None else max(0, limit_players - players_planned)
                )
                if remaining_limit == 0:
                    break

                batch = store.fetch_due_queue(
                    limit=remaining_limit,
                    exclude_pids=attempted_pids,
                )
                if not batch:
                    if pending_chunk:
                        _flush_pending()
                    if await_scan_run_id is None:
                        break
                    active_scan = store.get_meta("active_scan_run_id")
                    completed_scan = store.get_meta("last_completed_scan_run_id")
                    elapsed = time.monotonic() - started_monotonic
                    if completed_scan == await_scan_run_id:
                        break
                    waiting = active_scan == await_scan_run_id or (
                        elapsed < scan_startup_grace_seconds
                        and completed_scan != await_scan_run_id
                    )
                    if not waiting:
                        break
                    sleep_for = poll_interval_seconds
                    if max_duration_seconds is not None and max_duration_seconds > 0:
                        rem_s = max_duration_seconds - elapsed
                        if rem_s <= 0:
                            stopped_reason = "max_duration_reached"
                            break
                        sleep_for = min(sleep_for, rem_s)
                    time.sleep(max(0.05, sleep_for))
                    continue

                for entry in batch:
                    if stop_check is not None and stop_check():
                        stopped_reason = "signal_stop"
                        break
                    if (
                        max_duration_seconds is not None
                        and max_duration_seconds > 0
                        and (time.monotonic() - started_monotonic) >= max_duration_seconds
                    ):
                        stopped_reason = "max_duration_reached"
                        break
                    pid = entry["player_id"]
                    attempted_pids.add(pid)
                    players_planned += 1
                    claimed_rev = int(entry["revision"])
                    claimed_reasons = tuple(str(r) for r in (entry.get("reasons") or ()))
                    claimed_cap_id = entry.get("signal_capture_id")

                    tracked = store.get_players_map([pid]).get(pid)
                    if isinstance(tracked, Mapping) and tracked.get("missing_in_tmapi") is True:
                        logger.warning(
                            "Skipping targeted refresh for tombstoned player %s (missing_in_tmapi)",
                            pid,
                        )
                        store.complete_queue_items(
                            [(pid, claimed_rev, claimed_reasons, claimed_cap_id)],
                            refreshed_at=_utc_iso(),
                        )
                        players_missing_skipped += 1
                        continue

                    try:
                        scope_plan = build_targeted_refresh_plan(
                            entry, cycle_id=cycle_id, full_careers=full_careers
                        )
                        urls = planned_urls(scope_plan)
                    except Exception as exc:
                        logger.warning("Invalid targeted refresh plan for player %s: %s", pid, exc)
                        players_failed += 1
                        continue

                    if not urls:
                        store.complete_queue_items(
                            [(pid, claimed_rev, claimed_reasons, claimed_cap_id)],
                            refreshed_at=_utc_iso(),
                        )
                        players_signal_only += 1
                        continue

                    try:
                        records, stop_sig = _fetch_scope_raw_records(
                            scope_plan=scope_plan,
                            client=client,
                            raw_store=raw_store,
                            cycle_id=cycle_id,
                        )
                        if stop_sig is not None:
                            stopped_reason = stop_sig
                            break
                        if records and all(rec.status_code in (404, 410) for rec in records):
                            logger.warning(
                                "Skipping targeted refresh for deleted player %s: all %d endpoints returned 404/410",
                                pid,
                                len(records),
                            )
                            store.complete_queue_items(
                                [(pid, claimed_rev, claimed_reasons, claimed_cap_id)],
                                refreshed_at=_utc_iso(),
                                tombstones=[
                                    (
                                        pid,
                                        _utc_iso(),
                                        records[-1].capture_id,
                                        MISSING_REASON_CAREER_404,
                                    )
                                ],
                            )
                            players_missing_skipped += 1
                            continue
                        extracted_at = max(rec.fetched_at for rec in records)
                        _, native_plans, receipt_rows = parse_scope_plan_to_batches(
                            scope_plan,
                            records,
                            universe_version=universe_version,
                            extracted_at=extracted_at,
                        )
                    except Exception as exc:
                        logger.warning("Targeted refresh failed for player %s: %s", pid, exc)
                        players_failed += 1
                        continue

                    pending_chunk.append((pid, native_plans, receipt_rows))
                    pending_meta.append((pid, claimed_rev, claimed_reasons, claimed_cap_id))
                    if len(pending_chunk) >= players_per_commit:
                        _flush_pending()

                if stopped_reason is not None:
                    break
            if pending_chunk:
                _flush_pending()
        except BaseException:
            raise

    snap = _traffic_snapshot(client)
    return RefreshSummary(
        queued_total=queued_total,
        players_planned=players_planned,
        players_refreshed=players_refreshed,
        players_signal_only=players_signal_only,
        players_failed=players_failed,
        commits_executed=commits_executed,
        receipts_written=receipts_written,
        rows_written_by_entity=rows_written_by_entity,
        stopped_reason=stopped_reason,
        requests=int(snap.get("requests", 0)),
        provider_metered_bytes=int(snap.get("provider_metered_bytes", 0)),
        players_missing_skipped=players_missing_skipped,
    )


def refresh_changed_players(
    *,
    state_path: Path,
    client: TransfermarktHttpClient,
    raw_store: RawResponseStore,
    writer: PyIcebergBronzeWriter,
    cycle_id: str,
    universe_version: str = DEFAULT_CYCLE_VERSION,
    limit_players: int | None = None,
    players_per_commit: int = 100,
    full_careers: bool = False,
    max_duration_seconds: float | None = None,
    stop_check: Callable[[], bool] | None = None,
    checkpoint_every_skips: int = 50,
    await_scan_run_id: str | None = None,
    poll_interval_seconds: float = 2.0,
    scan_startup_grace_seconds: float = 15.0,
) -> RefreshSummary:
    """Re-fetch minimal changed career endpoints and commit batched Bronze updates."""
    if players_per_commit < 1:
        raise ValueError("players_per_commit must be >= 1")
    if checkpoint_every_skips < 1:
        raise ValueError("checkpoint_every_skips must be >= 1")
    if limit_players is not None and limit_players < 0:
        raise ValueError("limit_players must be >= 0")

    if _is_sqlite_state_path(state_path):
        return _refresh_changed_players_sqlite(
            state_path=state_path,
            client=client,
            raw_store=raw_store,
            writer=writer,
            cycle_id=cycle_id,
            universe_version=universe_version,
            limit_players=limit_players,
            players_per_commit=players_per_commit,
            full_careers=full_careers,
            max_duration_seconds=max_duration_seconds,
            stop_check=stop_check,
            await_scan_run_id=await_scan_run_id,
            poll_interval_seconds=poll_interval_seconds,
            scan_startup_grace_seconds=scan_startup_grace_seconds,
        )

    state = load_daily_state(state_path)
    players_map: dict[str, Any] = state["players"]
    queue_map: dict[str, dict[str, Any]] = state["changed_queue"]
    queued_total = len(queue_map)
    ordered_pids = sorted(
        queue_map, key=lambda item: _queue_age_key(item, queue_map[item])
    )
    if limit_players is not None:
        ordered_pids = ordered_pids[:limit_players]

    players_refreshed = 0
    players_signal_only = 0
    players_missing_skipped = 0
    players_failed = 0
    commits_executed = 0
    receipts_written = 0
    rows_written_by_entity = {entity: 0 for entity in CAREER_REPLAY_ENTITIES}
    stopped_reason: str | None = None
    pending_chunk: list[tuple[str, Sequence[Any], Sequence[dict[str, Any]]]] = []
    started_monotonic = time.monotonic()
    unsaved_skips = 0
    ensured_entities: set[str] = set()
    receipts_table_ensured = False

    def _note_skip() -> None:
        # Skips change only the queue.  Rewriting the whole (~85 MB) state per
        # skipped player wasted the refresh time cap, so save in batches; the
        # chunk flush and the ``finally`` save below persist the remainder.
        nonlocal unsaved_skips
        state["last_refresh_at"] = _utc_iso()
        unsaved_skips += 1
        if unsaved_skips >= checkpoint_every_skips:
            save_daily_state(state_path, state)
            unsaved_skips = 0

    def _flush_pending() -> None:
        nonlocal commits_executed, receipts_written, players_refreshed, unsaved_skips, receipts_table_ensured
        if not pending_chunk:
            return
        commits, row_counts, rec_count = _commit_refresh_chunk(
            pending_chunk,
            writer=writer,
            cycle_id=cycle_id,
            ensured_entities=ensured_entities,
            receipts_table_ensured=receipts_table_ensured,
        )
        receipts_table_ensured = True
        commits_executed += commits
        receipts_written += rec_count
        for entity, count in row_counts.items():
            rows_written_by_entity[entity] += count
        for pid, _, _ in pending_chunk:
            queue_map.pop(pid, None)
            players_refreshed += 1
        state["last_refresh_at"] = _utc_iso()
        save_daily_state(state_path, state)
        unsaved_skips = 0
        pending_chunk.clear()

    try:
        for pid in ordered_pids:
            if stop_check is not None and stop_check():
                stopped_reason = "signal_stop"
                break
            if (
                max_duration_seconds is not None
                and max_duration_seconds > 0
                and (time.monotonic() - started_monotonic) >= max_duration_seconds
            ):
                stopped_reason = "max_duration_reached"
                break

            entry = queue_map[pid]
            tracked = players_map.get(pid)
            if isinstance(tracked, Mapping) and tracked.get("missing_in_tmapi") is True:
                logger.warning(
                    "Skipping targeted refresh for tombstoned player %s (missing_in_tmapi)",
                    pid,
                )
                queue_map.pop(pid, None)
                players_missing_skipped += 1
                _note_skip()
                continue

            try:
                scope_plan = build_targeted_refresh_plan(
                    entry, cycle_id=cycle_id, full_careers=full_careers
                )
                urls = planned_urls(scope_plan)
            except Exception as exc:
                logger.warning("Invalid targeted refresh plan for player %s: %s", pid, exc)
                players_failed += 1
                continue

            if not urls:
                queue_map.pop(pid, None)
                players_signal_only += 1
                _note_skip()
                continue

            try:
                records, stop_sig = _fetch_scope_raw_records(
                    scope_plan=scope_plan,
                    client=client,
                    raw_store=raw_store,
                    cycle_id=cycle_id,
                )
                if stop_sig is not None:
                    stopped_reason = stop_sig
                    break
                if records and all(rec.status_code in (404, 410) for rec in records):
                    logger.warning(
                        "Skipping targeted refresh for deleted player %s: all %d endpoints returned 404/410",
                        pid,
                        len(records),
                    )
                    _record_missing_player_tombstone(
                        state,
                        pid,
                        observed_at=_utc_iso(),
                        raw_capture_id=records[-1].capture_id,
                        reason=MISSING_REASON_CAREER_404,
                    )
                    players_missing_skipped += 1
                    _note_skip()
                    continue
                extracted_at = max(rec.fetched_at for rec in records)
                _, native_plans, receipt_rows = parse_scope_plan_to_batches(
                    scope_plan,
                    records,
                    universe_version=universe_version,
                    extracted_at=extracted_at,
                )
            except Exception as exc:
                logger.warning("Targeted refresh failed for player %s: %s", pid, exc)
                players_failed += 1
                continue

            pending_chunk.append((pid, native_plans, receipt_rows))
            if len(pending_chunk) >= players_per_commit:
                _flush_pending()

        if pending_chunk:
            _flush_pending()
    finally:
        save_daily_state(state_path, state)

    snap = _traffic_snapshot(client)
    return RefreshSummary(
        queued_total=queued_total,
        players_planned=len(ordered_pids),
        players_refreshed=players_refreshed,
        players_signal_only=players_signal_only,
        players_failed=players_failed,
        commits_executed=commits_executed,
        receipts_written=receipts_written,
        rows_written_by_entity=rows_written_by_entity,
        stopped_reason=stopped_reason,
        requests=int(snap.get("requests", 0)),
        provider_metered_bytes=int(snap.get("provider_metered_bytes", 0)),
        players_missing_skipped=players_missing_skipped,
    )


def daily_refresh_status(
    state: Mapping[str, Any],
    *,
    universe_count: int | None = None,
    now: datetime | None = None,
    min_rescan_hours: float = DEFAULT_MIN_RESCAN_HOURS,
) -> dict[str, Any]:
    """Summarize tracked signals, due freshness, and changed queue depth."""
    current_time = now or _utc_now()
    players_map = state.get("players") or {}
    queue_map = state.get("changed_queue") or {}
    cutoff = current_time - timedelta(hours=min_rescan_hours) if min_rescan_hours > 0 else None
    fresh_count = 0
    for rec in players_map.values():
        dt = _parse_iso(rec.get("scanned_at")) if isinstance(rec, Mapping) else None
        if dt is not None and (cutoff is None or dt > cutoff):
            fresh_count += 1
    stale_count = len(players_map) - fresh_count
    never_scanned = max(0, universe_count - len(players_map)) if universe_count is not None else None
    due_total = (
        (never_scanned + stale_count) if never_scanned is not None else stale_count
    )
    return {
        "universe_players": universe_count,
        "tracked_players": len(players_map),
        "fresh_players": fresh_count,
        "stale_players": stale_count,
        "never_scanned_players": never_scanned,
        "due_players": due_total,
        "changed_queue_players": len(queue_map),
        "last_scan_at": state.get("last_scan_at"),
        "last_refresh_at": state.get("last_refresh_at"),
    }


def daily_refresh_status_from_path(
    path: Path,
    *,
    universe_count: int | None = None,
    now: datetime | None = None,
    min_rescan_hours: float = DEFAULT_MIN_RESCAN_HOURS,
) -> dict[str, Any]:
    """Summarize freshness and queue depth without loading full JSON when on SQLite."""
    if _is_sqlite_state_path(path):
        _ensure_no_unmigrated_legacy_json(path)
        if not path.exists():
            return daily_refresh_status(
                _empty_state(),
                universe_count=universe_count,
                now=now,
                min_rescan_hours=min_rescan_hours,
            )
        with DailyRefreshSqliteStore(path) as store:
            return store.status_counts(
                now=now or _utc_now(),
                min_rescan_hours=min_rescan_hours,
                universe_count=universe_count,
            )
    return daily_refresh_status(
        load_daily_state(path),
        universe_count=universe_count,
        now=now,
        min_rescan_hours=min_rescan_hours,
    )


def build_live_client(
    *,
    cycle_id: str,
    task_id: str = "daily_refresh",
    rate_max_requests: int = 11,
    request_attempt_budget: int = 12000,
    lane: str = "default",
) -> TransfermarktHttpClient:
    """Build metered gateway client on the official Transfermarkt proxy control lane."""
    control_url = os.environ["TM_PROXY_CONTROL_URL"].strip()
    if not control_url:
        raise ValueError("TM_PROXY_CONTROL_URL must be configured")
    provider = ProxyFilterLeaseProvider(control_url)
    ledger = SharedTrafficLedger(
        hard_provider_bytes=200 * 1024 * 1024,
        soft_provider_bytes=195 * 1024 * 1024,
        retry_limit=400,
    )
    lease_metadata: dict[str, Any] = {
        "dag_id": os.getenv("TM_DAG_ID", "").strip() or "dag_ingest_transfermarkt",
        "run_id": cycle_id,
        "task_id": task_id,
        "scope": "daily_refresh",
    }
    if lane == "tmapi":
        lease_metadata["lane"] = "tmapi"
    elif lane not in ("", "default", "web"):
        raise ValueError(f"Unsupported Transfermarkt client lane: {lane!r}")
    client = TransfermarktHttpClient(
        lease_provider=provider,
        traffic_ledger=ledger,
        raw_store=RawResponseStore.from_env(),
        require_raw_store=True,
        rate_limiter=RateLimiter(
            max_requests=rate_max_requests, window_seconds=60, burst_size=3
        ),
        lease_metadata=lease_metadata,
        lease_ttl_seconds=3600,
        timeout_seconds=30,
    )
    client.begin_request_scope(request_attempt_budget=request_attempt_budget)
    return client
