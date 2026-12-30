"""Unified Zero-Trino PyIceberg raw replay for Transfermarkt Wave 2 careers and T1-T13 sections."""

from __future__ import annotations

import hashlib
import json
import logging
from collections import Counter
from collections.abc import Mapping, Sequence
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from contextlib import AbstractContextManager
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

from scrapers.base.atomic_state import atomic_write_json
from scrapers.base.pyiceberg_writer import (
    PyIcebergBronzeWriter,
    WriteSpec,
    _normalize_key_tuple,
    deduplicate_rows,
)
from scrapers.base.raw_pipeline import (
    PlanItem,
    RawRecord,
    ReplayEntry,
    TableBatch,
    verify_replay_parity,
)
from scrapers.transfermarkt import core, native_writer, orchestrator, section_catalog, sections
from scrapers.transfermarkt.models import FetchOutcome, FetchStatus
from scrapers.transfermarkt.orchestrator import (
    AchievementHolderTarget,
    AttendanceEditionTarget,
    ClubTarget,
    ClubValueTarget,
    CoreRun,
    CoreScopePlan,
    RefereeDirectoryTarget,
    RumourCompetitionTarget,
    SectionTarget,
)
from scrapers.transfermarkt.raw_store import RawResponseStore, RawStoreError
from scrapers.transfermarkt.squads_replay import canonical_bronze_league
from scrapers.transfermarkt.writer import (
    BRONZE_DB,
    CORE_RECEIPTS_TABLE_NAME,
    OPS_DB,
    ensure_core_tables,
    is_missing_iceberg_table_error,
    plan_to_table_batches,
    transfermarkt_write_lock_context,
    verify_committed_receipt_ids,
)

DEFAULT_WAVE2_SNAPSHOT_ID = "tm-discovery-a2ebd091db6bf721bed2e0c0"
DEFAULT_WAVE2_CAREERS_CYCLE_ID = "tm-wave2-careers-raw-20261218"
FENCED_MV_PLAYER_IDS = frozenset({"192279", "262749"})
logger = logging.getLogger(__name__)

CAREER_REPLAY_ENTITIES: tuple[str, ...] = (
    "market_value_points",
    "transfer_events",
    "achievement_observations",
    "player_injury_history_observations",
    "player_absence_history_observations",
    "national_career_aggregate_observations",
)
TMAPI_CAREER_ENTITIES: frozenset[str] = frozenset(
    {
        "achievement_observations",
        "player_injury_history_observations",
        "player_absence_history_observations",
        "national_career_aggregate_observations",
    }
)
CAREER_REPLAY_TABLES: Mapping[str, str] = {
    entity: core.CORE_TABLES[entity] for entity in CAREER_REPLAY_ENTITIES
}
REQUIRED_TMAPI_CAREER_LABELS = frozenset(
    {
        "player_achievement",
        "player_injury_history",
        "player_absence_history",
        "national_career",
    }
)
ALL_PLAYER_CAREER_LABELS = REQUIRED_TMAPI_CAREER_LABELS | frozenset(
    {"market_value_points", "transfer_events"}
)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


class _SimpleRawRecord:
    """Adapter carrying RawRecord attributes expected by CoreRun request_raw_loader."""

    def __init__(self, rec: RawRecord, *, scope_id: str, cycle_id: str) -> None:
        self.capture_id = rec.capture_id
        self.endpoint = rec.endpoint
        self.url = rec.url
        self.status_code = rec.status_code
        self.content_hash = rec.body_sha256
        self.fetched_at = rec.fetched_at
        self.scope_id = scope_id
        self.cycle_id = cycle_id


def _offline_fetch_and_loader(
    raw_records: Sequence[RawRecord],
    *,
    scope_id: str,
    cycle_id: str,
):
    """Build deterministic offline fetch + request_raw_loader callables from RawRecords."""
    by_url: dict[str, RawRecord] = {}
    for rec in raw_records:
        if rec.url in by_url and by_url[rec.url].capture_id != rec.capture_id:
            raise ValueError(f"Conflicting captures supplied for URL {rec.url!r}")
        by_url[rec.url] = rec

    def fetch(url: str, *, as_json: bool, label: str, context=None, validator=None):
        _ = (context, validator)
        rec = by_url.get(url)
        if rec is None:
            return FetchOutcome(status=FetchStatus.RETRY_EXHAUSTED, error="fixture_missing")
        if rec.endpoint != label:
            raise ValueError(
                f"Capture endpoint mismatch for {url}: expected {label!r}, got {rec.endpoint!r}"
            )
        evidence = {
            "raw_capture_id": rec.capture_id,
            "raw_body_hash": rec.body_sha256,
            "raw_fetched_at": orchestrator._normalise_ts(rec.fetched_at),
            "status_code": rec.status_code,
        }
        if rec.status_code != 200 and not (
            label == "club_stadium" and rec.status_code == 404
        ):
            return FetchOutcome(
                status=FetchStatus.RETRY_EXHAUSTED,
                error=f"http_{rec.status_code}",
                **evidence,
            )
        if rec.status_code == 404:
            return FetchOutcome(
                status=FetchStatus.RETRY_EXHAUSTED,
                error="http_404",
                **evidence,
            )
        text = rec.body.decode("utf-8")
        if as_json:
            try:
                val = json.loads(text, parse_int=sections.parse_json_integer)
            except ValueError:
                return FetchOutcome(
                    status=FetchStatus.SCHEMA_ERROR,
                    error="invalid_json",
                    **evidence,
                )
        else:
            val = text
        return FetchOutcome(status=FetchStatus.OK, value=val, **evidence)

    def load(capture_id: str, url: str):
        rec = by_url[url]
        if rec.capture_id != capture_id:
            raise ValueError(
                f"Capture ID mismatch for {url}: expected {rec.capture_id}, got {capture_id}"
            )
        return rec.body, _SimpleRawRecord(rec, scope_id=scope_id, cycle_id=cycle_id)

    return fetch, load


def build_player_career_scope_plan(
    *,
    player_id: str,
    league: str,
    season: str,
    edition_id: str,
    cycle_id: str,
    scope_id: str | None = None,
    include_mv_and_transfers: bool | None = None,
) -> CoreScopePlan:
    """Build canonical CoreScopePlan covering the 6 career endpoints of one player."""
    pid = str(player_id).strip()
    bronze_league = canonical_bronze_league(league)
    resolved_scope_id = scope_id or f"wave2-career-{league}-{pid}"
    if include_mv_and_transfers is None:
        include_mv_and_transfers = pid not in FENCED_MV_PLAYER_IDS
    mv_ids = (pid,) if include_mv_and_transfers else ()
    return CoreScopePlan(
        league=bronze_league,
        season=str(season),
        scope_id=resolved_scope_id,
        cycle_id=cycle_id,
        edition_id=str(edition_id),
        market_value_player_ids=mv_ids,
        transfer_player_ids=mv_ids,
        achievement_holders=(AchievementHolderTarget("player", pid),),
        section_targets=(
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
        ),
    )


def scope_plan_from_plan_item(item: PlanItem, *, cycle_id: str) -> CoreScopePlan:
    """Derive a CoreScopePlan for player careers or any Core / T1-T13 section PlanItem."""
    explicit = item.metadata.get("core_scope_plan")
    if isinstance(explicit, CoreScopePlan):
        if cycle_id and explicit.cycle_id in {"", "adhoc"}:
            return replace(explicit, cycle_id=cycle_id)
        return explicit
    if isinstance(explicit, Mapping):
        from dags.scripts import run_transfermarkt_core as core_cli

        raw_explicit_cycle = str(explicit.get("cycle_id") or "")
        resolved_cycle = (
            cycle_id
            if (not raw_explicit_cycle or raw_explicit_cycle == "adhoc") and cycle_id
            else raw_explicit_cycle
        )
        return core_cli.build_scope_plan(
            league=canonical_bronze_league(str(explicit["league"])),
            season=str(explicit["season"]),
            edition_id=str(explicit.get("edition_id") or "") or None,
            scope_id=str(explicit.get("scope_id") or item.scope.get("scope_id") or item.item_id),
            cycle_id=resolved_cycle,
            clubs=tuple(explicit.get("clubs") or ()),
            players=tuple(explicit.get("players") or ()),
            coaches=tuple(explicit.get("coaches") or ()),
            options=(
                core_cli.section_options(dict(explicit["sections"]))
                if "sections" in explicit and explicit["sections"]
                else None
            ),
        )

    league = canonical_bronze_league(str(item.scope["league"]))
    season = str(item.scope["season"])
    edition_id = str(item.scope.get("edition_id") or core.saison_year(season))
    scope_id = str(item.scope.get("scope_id") or item.item_id)

    if item.endpoint == "player_career":
        include_mv = item.metadata.get("include_mv_and_transfers")
        return build_player_career_scope_plan(
            player_id=str(item.scope["player_id"]),
            league=league,
            season=season,
            edition_id=edition_id,
            cycle_id=cycle_id,
            scope_id=scope_id,
            include_mv_and_transfers=include_mv if isinstance(include_mv, bool) else None,
        )

    if item.endpoint in section_catalog.BY_ENDPOINT:
        extra_targets = tuple(
            SectionTarget(str(t["endpoint"]), str(t["url"]))
            for t in (item.metadata.get("paired_section_targets") or ())
        )
        return CoreScopePlan(
            league=league,
            season=season,
            scope_id=scope_id,
            cycle_id=cycle_id,
            edition_id=edition_id,
            section_targets=(SectionTarget(item.endpoint, item.url), *extra_targets),
        )

    if item.endpoint == "attendance":
        comp_id = str(item.scope.get("competition_id") or league)
        return CoreScopePlan(
            league=league,
            season=season,
            scope_id=scope_id,
            cycle_id=cycle_id,
            edition_id=edition_id,
            attendance_editions=(
                AttendanceEditionTarget(
                    comp_id,
                    int(edition_id),
                    str(item.metadata.get("slug") or ""),
                    start_url=item.url,
                ),
            ),
        )

    if item.endpoint == "club_values":
        comp_id = str(item.scope.get("competition_id") or league)
        return CoreScopePlan(
            league=league,
            season=season,
            scope_id=scope_id,
            cycle_id=cycle_id,
            edition_id=edition_id,
            club_value_targets=(
                ClubValueTarget(
                    comp_id,
                    slug=str(item.metadata.get("slug") or ""),
                    stichtag=str(item.metadata.get("stichtag") or ""),
                ),
            ),
        )

    if item.endpoint in {"player_achievement", "club_achievement", "coach_achievement"}:
        rtype = item.endpoint.removesuffix("_achievement")
        rid = str(item.scope["recipient_id"])
        return CoreScopePlan(
            league=league,
            season=season,
            scope_id=scope_id,
            cycle_id=cycle_id,
            edition_id=edition_id,
            achievement_holders=(
                AchievementHolderTarget(
                    rtype,
                    rid,
                    slug=str(item.metadata.get("slug") or ""),
                ),
            ),
        )

    if item.endpoint == "rumours":
        comp_id = str(item.scope.get("competition_id") or league)
        return CoreScopePlan(
            league=league,
            season=season,
            scope_id=scope_id,
            cycle_id=cycle_id,
            edition_id=edition_id,
            rumour_competitions=(
                RumourCompetitionTarget(
                    comp_id,
                    name=str(item.metadata.get("competition_name") or comp_id),
                    slug=str(item.metadata.get("slug") or "-"),
                ),
            ),
        )

    if item.endpoint == "referee_directory":
        comp_id = str(item.scope.get("competition_id") or league)
        return CoreScopePlan(
            league=league,
            season=season,
            scope_id=scope_id,
            cycle_id=cycle_id,
            edition_id=edition_id,
            referee_directories=(
                RefereeDirectoryTarget(
                    comp_id,
                    edition_id,
                    slug=str(item.metadata.get("slug") or comp_id),
                    route=str(item.metadata.get("route") or "wettbewerb"),
                ),
            ),
        )

    if item.endpoint == "referee_profile":
        return CoreScopePlan(
            league=league,
            season=season,
            scope_id=scope_id,
            cycle_id=cycle_id,
            edition_id=edition_id,
            referee_profile_ids=(str(item.scope["referee_id"]),),
        )

    if item.endpoint == "representation":
        pids = tuple(str(pid) for pid in item.metadata["player_ids"])
        return CoreScopePlan(
            league=league,
            season=season,
            scope_id=scope_id,
            cycle_id=cycle_id,
            edition_id=edition_id,
            representation_player_ids=pids,
        )

    if item.endpoint == "market_value_points":
        return CoreScopePlan(
            league=league,
            season=season,
            scope_id=scope_id,
            cycle_id=cycle_id,
            edition_id=edition_id,
            market_value_player_ids=(str(item.scope["player_id"]),),
        )

    if item.endpoint == "transfer_events":
        return CoreScopePlan(
            league=league,
            season=season,
            scope_id=scope_id,
            cycle_id=cycle_id,
            edition_id=edition_id,
            transfer_player_ids=(str(item.scope["player_id"]),),
        )

    if item.endpoint == "coach_profile":
        return CoreScopePlan(
            league=league,
            season=season,
            scope_id=scope_id,
            cycle_id=cycle_id,
            edition_id=edition_id,
            coach_profile_ids=(
                (str(item.scope["coach_id"]), str(item.metadata["coach_slug"])),
            ),
        )

    if item.endpoint in {"squad", "coach_history"}:
        club_id = str(item.scope["club_id"])
        club_slug = str(item.metadata["club_slug"])
        club_name = str(item.metadata.get("club_name") or "")
        return CoreScopePlan(
            league=league,
            season=season,
            scope_id=scope_id,
            cycle_id=cycle_id,
            edition_id=edition_id,
            clubs=(
                ClubTarget(
                    club_id=club_id,
                    club_slug=club_slug,
                    club_name=club_name,
                    squad_url=item.url if item.endpoint == "squad" else "",
                    coach_history_url=item.url if item.endpoint == "coach_history" else "",
                ),
            ),
        )

    raise ValueError(f"Unsupported replay endpoint: {item.endpoint!r}")


def parse_scope_plan_to_batches(
    scope_plan: CoreScopePlan,
    raw_records: Sequence[RawRecord],
    *,
    universe_version: str,
    extracted_at: str,
    min_replace_ratio: float = 0.9,
) -> tuple[tuple[TableBatch, ...], tuple[native_writer.NativeWritePlan, ...], tuple[dict[str, Any], ...]]:
    """Run CoreRun offline over *raw_records* and emit TableBatches, NativeWritePlans, and receipts."""
    if not raw_records:
        raise ValueError(f"No raw records provided for scope {scope_plan.scope_id}")

    canonical_extracted_at = orchestrator._normalise_ts(extracted_at)
    newest_capture_clock = max(
        orchestrator._normalise_ts(rec.fetched_at) for rec in raw_records
    )
    if canonical_extracted_at < newest_capture_clock:
        canonical_extracted_at = newest_capture_clock

    fetch, loader = _offline_fetch_and_loader(
        raw_records,
        scope_id=scope_plan.scope_id,
        cycle_id=scope_plan.cycle_id,
    )
    collected_plans: list[native_writer.NativeWritePlan] = []
    runner = CoreRun(
        fetch,
        request_raw_loader=loader,
        universe_version=universe_version,
        extracted_at=canonical_extracted_at,
    )
    report = runner.run(scope_plan, collect_plans=collected_plans)

    failed = [
        f"{o['entity']}:{o['status']}:{o['status_reason']}"
        for o in report.outcomes
        if o["status"] not in core.CONCLUSIVE_CORE_STATUSES
    ]
    if failed:
        raise ValueError(
            f"Replay parse failed for {scope_plan.scope_id}: {', '.join(failed)}"
        )
    if not collected_plans:
        return (), (), ()

    native_writer.validate_run_plans(collected_plans)
    run_id = report.outcomes[0]["run_id"]
    plan_hashes, bundle_digest = native_writer._bundle_identity(collected_plans, run_id)

    all_batches: list[TableBatch] = []
    receipt_rows: list[dict[str, Any]] = []
    for plan, plan_hash in zip(collected_plans, plan_hashes, strict=True):
        batches, _proof, receipt_row = plan_to_table_batches(
            plan,
            run_id=run_id,
            bundle_digest=bundle_digest,
            universe_version=universe_version,
            committed_at=canonical_extracted_at,
            plan_hash=plan_hash,
            min_replace_ratio=min_replace_ratio,
        )
        all_batches.extend(batches)
        receipt_rows.append(receipt_row)

    return tuple(all_batches), tuple(collected_plans), tuple(receipt_rows)


class TransfermarktRawReplayParser:
    """Pure raw_pipeline.ReplayParserProtocol covering Wave 2 careers and T1-T13 sections."""

    def __init__(
        self,
        *,
        cycle_id: str,
        universe_version: str = DEFAULT_WAVE2_SNAPSHOT_ID,
        extracted_at: str | None = None,
        min_replace_ratio: float = 0.9,
    ) -> None:
        self.cycle_id = cycle_id
        self.universe_version = universe_version
        self.extracted_at = orchestrator._normalise_ts(extracted_at or _utc_now_iso())
        self.min_replace_ratio = min_replace_ratio

    def parse(
        self, item: PlanItem, raw_records: Sequence[RawRecord]
    ) -> tuple[TableBatch, ...]:
        scope_plan = scope_plan_from_plan_item(item, cycle_id=self.cycle_id)
        batches, _plans, _receipts = parse_scope_plan_to_batches(
            scope_plan,
            raw_records,
            universe_version=self.universe_version,
            extracted_at=self.extracted_at,
            min_replace_ratio=self.min_replace_ratio,
        )
        return batches


@dataclass(frozen=True)
class PlayerCareerCapturePlan:
    """One Wave 2 player's archived career capture bundle ready for Bronze replay."""

    player_id: str
    league: str
    season: str
    edition_id: str
    scope_id: str
    captures: tuple[tuple[str, str, str], ...]  # (label, url, capture_id)
    include_mv_and_transfers: bool

    @property
    def bronze_league(self) -> str:
        return canonical_bronze_league(self.league)


@dataclass(frozen=True)
class PlayerCareerReplayResult:
    """Per-player outcome of a Wave 2 careers replay."""

    player_id: str
    league: str
    season: str
    edition_id: str
    scope_id: str
    status: str
    rows_by_entity: Mapping[str, int]
    receipts_written: int
    error: str | None = None


@dataclass(frozen=True)
class Wave2CareersReplaySummary:
    """Aggregate report across a Wave 2 careers PyIceberg replay run."""

    players_planned: int
    players_committed: int
    players_skipped: int
    players_failed: int
    rows_written_by_entity: Mapping[str, int]
    receipts_written: int
    commits_executed: int
    parity_checked: int
    results: tuple[PlayerCareerReplayResult, ...]
    players_invalid_complete: int = 0


@dataclass(frozen=True)
class _ParsedPlayerCareer:
    plan: PlayerCareerCapturePlan
    native_plans: tuple[native_writer.NativeWritePlan, ...]
    rows_by_entity: Mapping[str, tuple[dict[str, Any], ...]]
    receipt_rows: tuple[dict[str, Any], ...]


def load_existing_career_players_from_receipts(
    writer: PyIcebergBronzeWriter,
    *,
    cycle_id: str | None = None,
) -> dict[str, set[str]]:
    """Scan ops.transfermarkt_core_receipts_v1 via scan_keys to map player_id -> covered entities."""
    scope_filter = {"cycle_id": cycle_id} if cycle_id else None
    try:
        arrow = writer.scan_keys(
            OPS_DB,
            CORE_RECEIPTS_TABLE_NAME,
            ("entity", "scope_values_json"),
            scope_filter=scope_filter,
        )
    except Exception as exc:
        if is_missing_iceberg_table_error(exc):
            return {}
        raise

    if arrow.num_rows == 0:
        return {}

    covered: dict[str, set[str]] = {}
    career_set = frozenset(CAREER_REPLAY_ENTITIES)
    for entity, scope_json in zip(
        arrow["entity"].to_pylist(),
        arrow["scope_values_json"].to_pylist(),
    ):
        if entity not in career_set or not scope_json:
            continue
        try:
            pairs = dict(json.loads(scope_json))
        except (TypeError, ValueError):
            continue
        pid = pairs.get("player_id")
        if pid is None and pairs.get("recipient_type") == "player":
            pid = pairs.get("recipient_id")
        if pid:
            covered.setdefault(str(pid), set()).add(str(entity))
    return covered


def build_wave2_career_plans(
    careers_checkpoint: Mapping[str, Mapping[str, Any]],
    *,
    progress: Mapping[str, Mapping[str, Any]] | None = None,
    existing_player_entities: Mapping[str, set[str]] | None = None,
    players: Sequence[str] | None = None,
    leagues: Sequence[str] | None = None,
    ignore_progress: bool = False,
    upsert_existing: bool = False,
    limit: int | None = None,
    invalid_players: list[str] | None = None,
) -> list[PlayerCareerCapturePlan]:
    """Build deterministic PlayerCareerCapturePlans from wave2-careers-raw-checkpoint.json."""
    if limit is not None and limit < 0:
        raise ValueError("limit must be >= 0")

    player_filter = frozenset(str(p) for p in players) if players is not None else None
    league_filter = (
        frozenset(canonical_bronze_league(lg) for lg in leagues)
        if leagues is not None
        else None
    )
    progress_map = progress or {}
    existing_map = existing_player_entities or {}
    plans: list[PlayerCareerCapturePlan] = []

    for raw_pid in sorted(careers_checkpoint, key=lambda k: (len(str(k)), str(k))):
        entry = careers_checkpoint[raw_pid]
        pid = str(entry.get("player_id") or raw_pid)
        if player_filter is not None and pid not in player_filter:
            continue
        raw_league = str(entry.get("league") or "")
        if league_filter is not None and canonical_bronze_league(raw_league) not in league_filter:
            continue
        if not entry.get("complete"):
            continue
        if not ignore_progress and progress_map.get(pid, {}).get("verified"):
            continue

        captures_map = entry.get("captures") or {}
        by_label: dict[str, tuple[str, str]] = {}
        for url, meta in captures_map.items():
            if not isinstance(meta, Mapping):
                continue
            label = str(meta.get("label") or "")
            cap_id = str(meta.get("capture_id") or "")
            status_code = int(meta.get("status_code") or 0)
            if label and cap_id and status_code == 200:
                by_label[label] = (str(url), cap_id)

        if not (REQUIRED_TMAPI_CAREER_LABELS <= set(by_label)):
            logger.warning(
                "Skipping complete=True career checkpoint entry %s (%s): missing 200 TMAPI captures (have=%s)",
                pid,
                raw_league,
                sorted(by_label),
            )
            if invalid_players is not None:
                invalid_players.append(pid)
            continue
        has_mv = "market_value_points" in by_label and "transfer_events" in by_label
        if not has_mv and pid not in FENCED_MV_PLAYER_IDS:
            logger.warning(
                "Skipping complete=True career checkpoint entry %s (%s): missing 200 MV/transfer captures (have=%s)",
                pid,
                raw_league,
                sorted(by_label),
            )
            if invalid_players is not None:
                invalid_players.append(pid)
            continue

        if not upsert_existing and not ignore_progress:
            # Fast skip only if receipts already show ALL required career entities committed.
            required_entities = (
                TMAPI_CAREER_ENTITIES
                if not has_mv
                else frozenset(CAREER_REPLAY_ENTITIES)
            )
            if required_entities <= existing_map.get(pid, set()):
                continue

        season = str(entry["season"])
        edition_id = str(entry["edition_id"])
        scope_id = f"wave2-career-{raw_league}-{pid}"
        ordered_labels = [
            lbl
            for lbl in (
                "market_value_points",
                "transfer_events",
                "player_achievement",
                "player_injury_history",
                "player_absence_history",
                "national_career",
            )
            if lbl in by_label
        ]
        captures = tuple(
            (lbl, by_label[lbl][0], by_label[lbl][1]) for lbl in ordered_labels
        )
        plans.append(
            PlayerCareerCapturePlan(
                player_id=pid,
                league=raw_league,
                season=season,
                edition_id=edition_id,
                scope_id=scope_id,
                captures=captures,
                include_mv_and_transfers=has_mv,
            )
        )
        if limit is not None and len(plans) >= limit:
            break

    return plans


def _load_player_raw_records(
    raw_store: RawResponseStore,
    plan: PlayerCareerCapturePlan,
) -> tuple[RawRecord, ...]:
    already_verified_sha = isinstance(raw_store, RawResponseStore)
    records: list[RawRecord] = []
    for label, expected_url, capture_id in plan.captures:
        body, rec = raw_store.load_capture(capture_id)
        if rec.status_code != 200 or rec.url != expected_url:
            raise ValueError(
                f"Capture metadata mismatch for player {plan.player_id} ({label}): "
                f"status={rec.status_code} url={rec.url!r} expected={expected_url!r}"
            )
        if not already_verified_sha:
            actual_sha = hashlib.sha256(body).hexdigest()
            if actual_sha != rec.content_hash:
                raise ValueError(
                    f"Capture SHA-256 mismatch for {capture_id}: {actual_sha} != {rec.content_hash}"
                )
        records.append(
            RawRecord(
                capture_id=rec.capture_id,
                endpoint=rec.endpoint,
                url=rec.url,
                status_code=rec.status_code,
                body_sha256=rec.content_hash,
                fetched_at=rec.fetched_at,
                raw_uri=rec.raw_uri,
                body=body,
            )
        )
    return tuple(records)


def _parse_loaded_player_career(
    plan: PlayerCareerCapturePlan,
    raw_records: tuple[RawRecord, ...],
    *,
    pinned_extracted_at: str | None,
    cycle_id: str,
    universe_version: str,
    verify_parity: bool,
) -> tuple[_ParsedPlayerCareer, int]:
    """Pure picklable CPU parser for one loaded player's raw captures."""
    player_extracted_at = pinned_extracted_at or max(
        orchestrator._normalise_ts(rec.fetched_at) for rec in raw_records
    )
    scope_plan = build_player_career_scope_plan(
        player_id=plan.player_id,
        league=plan.league,
        season=plan.season,
        edition_id=plan.edition_id,
        cycle_id=cycle_id,
        scope_id=plan.scope_id,
        include_mv_and_transfers=plan.include_mv_and_transfers,
    )
    batches, native_plans, receipt_rows = parse_scope_plan_to_batches(
        scope_plan,
        raw_records,
        universe_version=universe_version,
        extracted_at=player_extracted_at,
    )
    parity_delta = 0
    if verify_parity:
        replay_parser = TransfermarktRawReplayParser(
            cycle_id=cycle_id,
            universe_version=universe_version,
            extracted_at=player_extracted_at,
        )
        plan_item = PlanItem(
            item_id=f"career:{plan.player_id}",
            endpoint="player_career",
            url=plan.captures[0][1],
            scope={
                "player_id": plan.player_id,
                "league": plan.bronze_league,
                "season": plan.season,
                "edition_id": plan.edition_id,
                "scope_id": plan.scope_id,
            },
            metadata={
                "include_mv_and_transfers": plan.include_mv_and_transfers
            },
        )
        replay_batches = replay_parser.parse(plan_item, raw_records)
        verify_replay_parity(batches, replay_batches)
        parity_delta = 1
    rows_by_entity: dict[str, tuple[dict[str, Any], ...]] = {
        entity: () for entity in CAREER_REPLAY_ENTITIES
    }
    for nplan in native_plans:
        rows_by_entity[nplan.entity] = tuple(dict(r) for r in nplan.rows)
    return (
        _ParsedPlayerCareer(
            plan=plan,
            native_plans=native_plans,
            rows_by_entity=rows_by_entity,
            receipt_rows=receipt_rows,
        ),
        parity_delta,
    )


def _commit_scoped_native_plan(
    writer: PyIcebergBronzeWriter,
    nplan: native_writer.NativeWritePlan,
    *,
    batch_id: str,
) -> int:
    scope_filter = dict(
        zip(nplan.scope_columns, nplan.scope_values, strict=True)
    )
    mode = "replace_scope" if nplan.write_mode == "replace" else "upsert_scope"
    res = writer.commit_batch(
        tuple(dict(r) for r in nplan.rows),
        WriteSpec(
            database=BRONZE_DB,
            table=nplan.table,
            mode=mode,
            natural_key=nplan.natural_keys,
            scope_filter=scope_filter,
            source="transfermarkt",
            batch_id=batch_id,
            allow_empty_replace=(mode == "replace_scope" and len(nplan.rows) == 0),
        ),
    )
    return res.rows_written


def _flush_careers_chunk(
    chunk: Sequence[_ParsedPlayerCareer],
    *,
    writer: PyIcebergBronzeWriter,
    cycle_id: str,
    upsert_existing: bool,
    lock_ctx: Callable[[], AbstractContextManager[Any]],
    existing_player_entities: Mapping[str, set[str]] | None = None,
    ensure_tables: bool = True,
) -> tuple[int, dict[str, int], int]:
    """Commit a chunk of parsed player careers to Bronze + ops receipts via PyIceberg."""
    _ = (upsert_existing, existing_player_entities)
    if not chunk:
        return 0, {entity: 0 for entity in CAREER_REPLAY_ENTITIES}, 0

    commits_executed = 0
    rows_written_by_entity = {entity: 0 for entity in CAREER_REPLAY_ENTITIES}
    receipts_written = 0
    batch_prefix = (
        f"tm-wave2-careers-{chunk[0].plan.player_id}-{chunk[-1].plan.player_id}"
    )

    with lock_ctx():
        if ensure_tables:
            ensure_core_tables(writer, CAREER_REPLAY_ENTITIES)

        for entity in CAREER_REPLAY_ENTITIES:
            merged_scopes: dict[
                tuple[tuple[str, Any], ...], tuple[dict[str, Any], list[dict[str, Any]]]
            ] = {}
            replace_plans: list[tuple[str, native_writer.NativeWritePlan]] = []

            for item in chunk:
                for nplan in item.native_plans:
                    if nplan.entity != entity:
                        continue
                    if nplan.write_mode == "replace":
                        replace_plans.append((item.plan.player_id, nplan))
                        continue
                    if not nplan.rows:
                        continue
                    scope_pairs = tuple(
                        zip(nplan.scope_columns, nplan.scope_values, strict=True)
                    )
                    if not scope_pairs:
                        raise ValueError(
                            f"Missing scope columns/values for merge entity {entity!r}"
                        )
                    if scope_pairs not in merged_scopes:
                        merged_scopes[scope_pairs] = (dict(scope_pairs), [])
                    merged_scopes[scope_pairs][1].extend(
                        dict(r) for r in nplan.rows
                    )

            for pid, nplan in replace_plans:
                written = _commit_scoped_native_plan(
                    writer,
                    nplan,
                    batch_id=f"{batch_prefix}-{pid}-{entity}",
                )
                commits_executed += 1
                rows_written_by_entity[entity] += written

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

        all_receipts: list[dict[str, Any]] = []
        for item in chunk:
            all_receipts.extend(item.receipt_rows)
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

            # Verify committed chunk receipts are readable before marking progress verified.
            expected_rids = {str(r["receipt_id"]) for r in all_receipts}
            verify_committed_receipt_ids(
                writer,
                cycle_id=cycle_id,
                expected_rids=expected_rids,
            )

    return commits_executed, rows_written_by_entity, receipts_written


def replay_wave2_careers(
    *,
    careers_checkpoint: Mapping[str, Mapping[str, Any]],
    raw_store: RawResponseStore,
    writer: PyIcebergBronzeWriter,
    progress_path: Path | None = None,
    cycle_id: str = DEFAULT_WAVE2_CAREERS_CYCLE_ID,
    universe_version: str = DEFAULT_WAVE2_SNAPSHOT_ID,
    extracted_at: str | None = None,
    players: Sequence[str] | None = None,
    leagues: Sequence[str] | None = None,
    limit: int | None = None,
    players_per_commit: int = 100,
    ignore_progress: bool = False,
    upsert_existing: bool = False,
    verify_parity: bool = False,
    lock_factory: Callable[[], AbstractContextManager[Any]] | None = None,
    io_workers: int = 16,
    parse_workers: int = 1,
) -> Wave2CareersReplaySummary:
    """Replay archived Wave 2 player career captures into Bronze + receipts via PyIceberg."""
    if players_per_commit < 1:
        raise ValueError("players_per_commit must be >= 1")
    if io_workers < 1:
        raise ValueError("io_workers must be >= 1")
    if parse_workers < 1:
        raise ValueError("parse_workers must be >= 1")

    pinned_extracted_at = (
        orchestrator._normalise_ts(extracted_at) if extracted_at is not None else None
    )
    lock_ctx = lock_factory or transfermarkt_write_lock_context()

    progress: dict[str, dict[str, Any]] = {}
    if progress_path is not None and progress_path.exists():
        progress = json.loads(progress_path.read_text(encoding="utf-8"))

    existing_player_entities = (
        {}
        if (upsert_existing or ignore_progress)
        else load_existing_career_players_from_receipts(writer, cycle_id=cycle_id)
    )

    invalid_players: list[str] = []
    plans = build_wave2_career_plans(
        careers_checkpoint,
        progress=progress,
        existing_player_entities=existing_player_entities,
        players=players,
        leagues=leagues,
        ignore_progress=ignore_progress,
        upsert_existing=upsert_existing,
        limit=limit,
        invalid_players=invalid_players,
    )

    results: list[PlayerCareerReplayResult] = []
    player_filter = frozenset(str(p) for p in players) if players is not None else None
    league_filter = (
        frozenset(canonical_bronze_league(lg) for lg in leagues)
        if leagues is not None
        else None
    )
    if not ignore_progress:
        for raw_pid, entry in sorted(careers_checkpoint.items()):
            pid = str(entry.get("player_id") or raw_pid)
            if player_filter is not None and pid not in player_filter:
                continue
            raw_league = str(entry.get("league") or "")
            if (
                league_filter is not None
                and canonical_bronze_league(raw_league) not in league_filter
            ):
                continue
            existing_prog = progress.get(pid)
            if existing_prog and existing_prog.get("verified"):
                results.append(
                    PlayerCareerReplayResult(
                        player_id=pid,
                        league=raw_league,
                        season=str(entry.get("season") or ""),
                        edition_id=str(entry.get("edition_id") or ""),
                        scope_id=str(
                            existing_prog.get("scope_id")
                            or f"wave2-career-{raw_league}-{pid}"
                        ),
                        status="skipped_already_verified",
                        rows_by_entity=dict(existing_prog.get("by_entity") or {}),
                        receipts_written=0,
                    )
                )

    players_committed = 0
    players_skipped = len(results)
    players_failed = 0
    parity_checked = 0
    total_rows_written = {entity: 0 for entity in CAREER_REPLAY_ENTITIES}
    total_receipts_written = 0
    total_commits = 0
    buffer: list[_ParsedPlayerCareer] = []
    tables_ensured = False

    def _flush_buffer() -> None:
        nonlocal players_committed, total_receipts_written, total_commits, tables_ensured
        if not buffer:
            return
        chunk = list(buffer)
        buffer.clear()
        commits, rows_written, receipts_written = _flush_careers_chunk(
            chunk,
            writer=writer,
            cycle_id=cycle_id,
            upsert_existing=upsert_existing,
            lock_ctx=lock_ctx,
            existing_player_entities=existing_player_entities,
            ensure_tables=not tables_ensured,
        )
        tables_ensured = True
        total_commits += commits
        total_receipts_written += receipts_written
        for entity, count in rows_written.items():
            total_rows_written[entity] += count

        verified_at = _utc_now_iso()
        for item in chunk:
            counts = {
                entity: len(item.rows_by_entity.get(entity, ()))
                for entity in CAREER_REPLAY_ENTITIES
            }
            progress[item.plan.player_id] = {
                "verified": True,
                "verified_at_utc": verified_at,
                "cycle_id": cycle_id,
                "include_mv_and_transfers": item.plan.include_mv_and_transfers,
                "player_id": item.plan.player_id,
                "league": item.plan.bronze_league,
                "season": item.plan.season,
                "edition_id": item.plan.edition_id,
                "scope_id": item.plan.scope_id,
                "rows": sum(counts.values()),
                "receipts": len(item.receipt_rows),
                "by_entity": counts,
                "dq_passed": True,
                "writer": "pyiceberg",
            }
            players_committed += 1
            results.append(
                PlayerCareerReplayResult(
                    player_id=item.plan.player_id,
                    league=item.plan.bronze_league,
                    season=item.plan.season,
                    edition_id=item.plan.edition_id,
                    scope_id=item.plan.scope_id,
                    status="committed",
                    rows_by_entity=counts,
                    receipts_written=len(item.receipt_rows),
                )
            )
        if progress_path is not None:
            atomic_write_json(progress_path, progress)

    _parse_errors = (
        core.CoreParseError,
        RawStoreError,
        ValueError,
        KeyError,
        FileNotFoundError,
        OSError,
    )

    def _record_parse_error(plan: PlayerCareerCapturePlan, exc: BaseException) -> None:
        nonlocal players_failed
        players_failed += 1
        results.append(
            PlayerCareerReplayResult(
                player_id=plan.player_id,
                league=plan.bronze_league,
                season=plan.season,
                edition_id=plan.edition_id,
                scope_id=plan.scope_id,
                status="parse_error",
                rows_by_entity={},
                receipts_written=0,
                error=str(exc),
            )
        )

    def _load_one(plan: PlayerCareerCapturePlan) -> tuple[PlayerCareerCapturePlan, tuple[RawRecord, ...] | None, BaseException | None]:
        try:
            return plan, _load_player_raw_records(raw_store, plan), None
        except _parse_errors as exc:
            return plan, None, exc

    def _parse_one(
        pair: tuple[PlayerCareerCapturePlan, tuple[RawRecord, ...]],
    ) -> tuple[PlayerCareerCapturePlan, _ParsedPlayerCareer | None, int, BaseException | None]:
        plan, raw_records = pair
        try:
            parsed, delta = _parse_loaded_player_career(
                plan,
                raw_records,
                pinned_extracted_at=pinned_extracted_at,
                cycle_id=cycle_id,
                universe_version=universe_version,
                verify_parity=verify_parity,
            )
            return plan, parsed, delta, None
        except _parse_errors as exc:
            return plan, None, 0, exc

    for start in range(0, len(plans), players_per_commit):
        window = plans[start : start + players_per_commit]
        if io_workers > 1 and len(window) > 1:
            with ThreadPoolExecutor(max_workers=min(io_workers, len(window))) as pool:
                load_results = list(pool.map(_load_one, window))
        else:
            load_results = [_load_one(plan) for plan in window]

        loaded: list[tuple[PlayerCareerCapturePlan, tuple[RawRecord, ...]]] = []
        for plan, raw_records, exc in load_results:
            if exc is not None or raw_records is None:
                _record_parse_error(plan, exc or ValueError("missing raw records"))
            else:
                loaded.append((plan, raw_records))

        if parse_workers > 1 and len(loaded) > 1:
            with ProcessPoolExecutor(max_workers=min(parse_workers, len(loaded))) as pool:
                futures = [
                    (
                        plan,
                        pool.submit(
                            _parse_loaded_player_career,
                            plan,
                            raw_records,
                            pinned_extracted_at=pinned_extracted_at,
                            cycle_id=cycle_id,
                            universe_version=universe_version,
                            verify_parity=verify_parity,
                        ),
                    )
                    for plan, raw_records in loaded
                ]
                for plan, fut in futures:
                    try:
                        parsed, delta = fut.result()
                    except _parse_errors as exc:
                        _record_parse_error(plan, exc)
                    else:
                        parity_checked += delta
                        buffer.append(parsed)
        else:
            for pair in loaded:
                plan, parsed, delta, exc = _parse_one(pair)
                if exc is not None or parsed is None:
                    _record_parse_error(plan, exc or ValueError("parse returned None"))
                else:
                    parity_checked += delta
                    buffer.append(parsed)

        if buffer:
            _flush_buffer()

    return Wave2CareersReplaySummary(
        players_planned=len(plans),
        players_committed=players_committed,
        players_skipped=players_skipped,
        players_failed=players_failed,
        rows_written_by_entity=total_rows_written,
        receipts_written=total_receipts_written,
        commits_executed=total_commits,
        parity_checked=parity_checked,
        results=tuple(results),
        players_invalid_complete=len(invalid_players),
    )


def verify_careers_readback(
    writer: PyIcebergBronzeWriter,
    *,
    progress: Mapping[str, Mapping[str, Any]],
    players: Sequence[str] | None = None,
    leagues: Sequence[str] | None = None,
    cycle_id: str | None = None,
) -> dict[str, Any]:
    """Verify via PyIceberg scan_keys that all verified Wave 2 career players exist in Bronze & ops."""
    player_filter = frozenset(str(p) for p in players) if players is not None else None
    league_filter = (
        frozenset(canonical_bronze_league(lg) for lg in leagues)
        if leagues is not None
        else None
    )

    counts_by_entity_player: dict[str, Counter[str]] = {}
    duplicate_key_entities: dict[str, int] = {}

    for entity in CAREER_REPLAY_ENTITIES:
        nk = core.CORE_NATURAL_KEYS[entity]
        owner_cols = (
            ("recipient_type", "recipient_id")
            if entity == "achievement_observations"
            else ("player_id",)
        )
        cols = tuple(dict.fromkeys((*owner_cols, *nk)))
        try:
            arrow = writer.scan_keys(BRONZE_DB, CAREER_REPLAY_TABLES[entity], cols)
        except Exception as exc:
            if is_missing_iceberg_table_error(exc):
                counts_by_entity_player[entity] = Counter()
                continue
            raise

        counter: Counter[str] = Counter()
        seen_keys: set[tuple[Any, ...]] = set()
        dups = 0
        for row in arrow.to_pylist():
            if entity == "achievement_observations":
                if str(row.get("recipient_type") or "") != "player":
                    continue
                pid = str(row.get("recipient_id") or "")
            else:
                pid = str(row.get("player_id") or "")
            if pid:
                counter[pid] += 1
            key_tuple = _normalize_key_tuple(row, nk)
            if key_tuple in seen_keys:
                dups += 1
            else:
                seen_keys.add(key_tuple)
        counts_by_entity_player[entity] = counter
        if dups:
            duplicate_key_entities[entity] = dups

    receipt_counts_by_player: Counter[str] = Counter()
    receipt_entities_by_player: dict[str, set[str]] = {}
    receipt_rows_by_cycle_player_entity: dict[tuple[str, str, str], int] = {}
    try:
        rec_arrow = writer.scan_keys(
            OPS_DB,
            CORE_RECEIPTS_TABLE_NAME,
            ("receipt_id", "cycle_id", "entity", "scope_values_json", "row_count"),
            scope_filter={"cycle_id": cycle_id} if cycle_id else None,
        )
    except Exception as exc:
        if not is_missing_iceberg_table_error(exc):
            raise
        rec_arrow = None

    if rec_arrow is not None and rec_arrow.num_rows > 0:
        career_set = frozenset(CAREER_REPLAY_ENTITIES)
        seen_receipt_ids: set[str] = set()
        for row in rec_arrow.to_pylist():
            rid = str(row.get("receipt_id") or "")
            if rid in seen_receipt_ids:
                duplicate_key_entities["ops.transfermarkt_core_receipts_v1"] = (
                    duplicate_key_entities.get("ops.transfermarkt_core_receipts_v1", 0) + 1
                )
            seen_receipt_ids.add(rid)
            entity_name = str(row.get("entity") or "")
            if entity_name not in career_set or not row.get("scope_values_json"):
                continue
            try:
                pairs = dict(json.loads(row["scope_values_json"]))
            except (TypeError, ValueError):
                continue
            pid = pairs.get("player_id")
            if pid is None and pairs.get("recipient_type") == "player":
                pid = pairs.get("recipient_id")
            if pid:
                spid = str(pid)
                rcycle = str(row.get("cycle_id") or "")
                receipt_counts_by_player[spid] += 1
                receipt_entities_by_player.setdefault(spid, set()).add(entity_name)
                if row.get("row_count") is not None:
                    receipt_rows_by_cycle_player_entity[(rcycle, spid, entity_name)] = int(
                        row["row_count"]
                    )

    checks: list[dict[str, Any]] = []
    failed_players: list[dict[str, Any]] = []
    all_passed = not duplicate_key_entities

    for pid, entry in sorted(progress.items(), key=lambda item: (len(str(item[0])), str(item[0]))):
        if player_filter is not None and pid not in player_filter:
            continue
        if (
            league_filter is not None
            and canonical_bronze_league(str(entry.get("league") or "")) not in league_filter
        ):
            continue
        if not entry.get("verified"):
            continue
        expected_by_entity = entry.get("by_entity") or {}
        expected_receipts = int(entry.get("receipts", 0))
        entry_cycle = str(cycle_id or entry.get("cycle_id") or "")
        include_mv = entry.get("include_mv_and_transfers")
        if include_mv is None:
            include_mv = pid not in FENCED_MV_PLAYER_IDS and expected_receipts >= len(
                CAREER_REPLAY_ENTITIES
            )
        required_entities = (
            frozenset(CAREER_REPLAY_ENTITIES) if include_mv else TMAPI_CAREER_ENTITIES
        )
        covered_entities = receipt_entities_by_player.get(pid, set())
        actual_by_entity = {
            entity: int(counts_by_entity_player[entity][pid])
            for entity in CAREER_REPLAY_ENTITIES
        }
        actual_receipts = int(receipt_counts_by_player[pid])

        ok = actual_receipts >= expected_receipts and (required_entities <= covered_entities)
        for entity in CAREER_REPLAY_ENTITIES:
            exp_count = int(expected_by_entity.get(entity, 0))
            if actual_by_entity[entity] < exp_count:
                ok = False
            if entry_cycle and entity in required_entities:
                rec_count = receipt_rows_by_cycle_player_entity.get(
                    (entry_cycle, pid, entity)
                )
                if rec_count is None or rec_count != exp_count:
                    ok = False

        record = {
            "player_id": pid,
            "league": entry.get("league"),
            "passed": ok,
            "expected_by_entity": {
                e: int(expected_by_entity.get(e, 0)) for e in CAREER_REPLAY_ENTITIES
            },
            "actual_by_entity": actual_by_entity,
            "expected_receipts": expected_receipts,
            "actual_receipts": actual_receipts,
            "missing_receipt_entities": sorted(required_entities - covered_entities),
        }
        checks.append(record)
        if not ok:
            all_passed = False
            failed_players.append(record)

    return {
        "passed": all_passed,
        "checked_players": len(checks),
        "failed_players": failed_players,
        "duplicate_key_entities": duplicate_key_entities,
        "totals_by_entity": {
            entity: sum(counts_by_entity_player[entity].values())
            for entity in CAREER_REPLAY_ENTITIES
        },
        "checks": checks,
    }


def wave2_careers_status(
    *,
    careers_checkpoint: Mapping[str, Mapping[str, Any]],
    progress: Mapping[str, Mapping[str, Any]],
    writer: PyIcebergBronzeWriter | None = None,
) -> dict[str, Any]:
    """Summarize Wave 2 career raw collection vs Bronze PyIceberg replay status."""
    total_checkpoint = len(careers_checkpoint)
    complete_raw = sum(1 for v in careers_checkpoint.values() if v.get("complete"))
    verified_progress = sum(1 for v in progress.values() if v.get("verified"))
    out: dict[str, Any] = {
        "checkpoint_players_total": total_checkpoint,
        "checkpoint_players_complete": complete_raw,
        "progress_players_verified": verified_progress,
        "pending_complete_players": sum(
            1
            for pid, v in careers_checkpoint.items()
            if v.get("complete") and not progress.get(str(v.get("player_id") or pid), {}).get("verified")
        ),
    }
    if writer is not None:
        bronze_rows: dict[str, int] = {}
        for entity, table in CAREER_REPLAY_TABLES.items():
            try:
                nk_first = core.CORE_NATURAL_KEYS[entity][0]
                bronze_rows[entity] = writer.scan_keys(
                    BRONZE_DB, table, (nk_first,)
                ).num_rows
            except Exception as exc:
                if is_missing_iceberg_table_error(exc):
                    bronze_rows[entity] = 0
                else:
                    raise
        out["bronze_rows_by_entity"] = bronze_rows
    return out


__all__ = [
    "CAREER_REPLAY_ENTITIES",
    "CAREER_REPLAY_TABLES",
    "DEFAULT_WAVE2_CAREERS_CYCLE_ID",
    "DEFAULT_WAVE2_SNAPSHOT_ID",
    "FENCED_MV_PLAYER_IDS",
    "PlayerCareerCapturePlan",
    "PlayerCareerReplayResult",
    "ReplayEntry",
    "TransfermarktRawReplayParser",
    "Wave2CareersReplaySummary",
    "build_player_career_scope_plan",
    "build_wave2_career_plans",
    "load_existing_career_players_from_receipts",
    "parse_scope_plan_to_batches",
    "replay_wave2_careers",
    "scope_plan_from_plan_item",
    "verify_careers_readback",
    "wave2_careers_status",
]
