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

import json
import logging
import os
import re
import time
from collections.abc import Callable, Mapping, Sequence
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
DEFAULT_STATE_FILE = "player-signals-state.json"
DEFAULT_MIN_RESCAN_HOURS = 20.0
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


def _empty_state() -> dict[str, Any]:
    return {
        "version": 1,
        "players": {},
        "changed_queue": {},
        "last_scan_at": None,
        "last_refresh_at": None,
    }


def load_daily_state(path: Path) -> dict[str, Any]:
    """Load durable signal + change-queue state JSON from disk."""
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
            state["last_scan_at"] = scanned_at
            players_map = state["players"]
            queue_map = state["changed_queue"]

            missing_ids = [pid for pid in packet.player_ids if pid not in signals]
            if missing_ids:
                logger.warning(
                    "Packet %s omitted %s player IDs (sample=%s)",
                    packet.packet_index,
                    len(missing_ids),
                    missing_ids[:10],
                )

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
) -> RefreshSummary:
    """Re-fetch minimal changed career endpoints and commit batched Bronze updates."""
    if players_per_commit < 1:
        raise ValueError("players_per_commit must be >= 1")
    if checkpoint_every_skips < 1:
        raise ValueError("checkpoint_every_skips must be >= 1")
    if limit_players is not None and limit_players < 0:
        raise ValueError("limit_players must be >= 0")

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


def build_live_client(
    *,
    cycle_id: str,
    task_id: str = "daily_refresh",
    rate_max_requests: int = 11,
    request_attempt_budget: int = 12000,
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
    client = TransfermarktHttpClient(
        lease_provider=provider,
        traffic_ledger=ledger,
        raw_store=RawResponseStore.from_env(),
        require_raw_store=True,
        rate_limiter=RateLimiter(
            max_requests=rate_max_requests, window_seconds=60, burst_size=3
        ),
        lease_metadata={
            "dag_id": os.getenv("TM_DAG_ID", "").strip() or "dag_ingest_transfermarkt",
            "run_id": cycle_id,
            "task_id": task_id,
            "scope": "daily_refresh",
        },
        lease_ttl_seconds=3600,
        timeout_seconds=30,
    )
    client.begin_request_scope(request_attempt_budget=request_attempt_budget)
    return client
