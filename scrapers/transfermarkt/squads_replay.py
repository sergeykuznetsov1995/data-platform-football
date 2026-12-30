"""Zero-Trino PyIceberg replay for Transfermarkt Wave 3 squad captures."""

from __future__ import annotations

import hashlib
import json
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence

from scrapers.base.atomic_state import atomic_write_json
from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter, WriteSpec
from scrapers.transfermarkt import core, native_writer, orchestrator, registry
from scrapers.transfermarkt.raw_first_pilot import transfermarkt_write_lock_context
from scrapers.transfermarkt.raw_store import RawResponseStore, RawStoreError

BRONZE_DB = "bronze"
OPS_DB = "ops"
SQUAD_ENTITIES: tuple[str, ...] = (
    "squad_memberships",
    "player_attribute_observations",
    "player_contract_observations",
)
SQUAD_TABLES: Mapping[str, str] = {
    entity: core.CORE_TABLES[entity] for entity in SQUAD_ENTITIES
}
CORE_RECEIPTS_TABLE = "transfermarkt_core_receipts_v1"
DEFAULT_SNAPSHOT_ID = "tm-discovery-a2ebd091db6bf721bed2e0c0"
DEFAULT_CYCLE_ID = "tm-wave3-squads-20261215"


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def canonical_bronze_league(competition_id: str) -> str:
    """Normalize Transfermarkt competition_id (e.g. 'ofb') to Bronze league key ('OFB')."""
    return str(competition_id).strip().upper()


@dataclass(frozen=True)
class ClubSquadCapture:
    """One club's verified squad capture scheduled for Bronze replay."""

    club_id: str
    club_slug: str
    club_name: str
    squad_url: str
    capture_id: str


@dataclass(frozen=True)
class CompetitionReplayPlan:
    """Replay plan for one competition scope in Wave 3."""

    competition_id: str
    edition_id: str
    season: str
    scope_id: str
    clubs: tuple[ClubSquadCapture, ...]
    skipped_existing: tuple[str, ...]
    missing_clubs: tuple[str, ...]

    @property
    def bronze_league(self) -> str:
        """Canonical uppercase Bronze league identifier matching ScopeContext."""
        return canonical_bronze_league(self.competition_id)


@dataclass(frozen=True)
class CompetitionReplayResult:
    """Outcome of replaying one competition scope."""

    competition_id: str
    season: str
    edition_id: str
    scope_id: str
    status: str
    clubs_written: int
    skipped_existing: int
    missing_clubs: int
    rows_by_entity: Mapping[str, int]
    receipts_written: int
    error: str | None = None


@dataclass(frozen=True)
class Wave3ReplaySummary:
    """Aggregate summary across one Wave 3 PyIceberg replay run."""

    competitions_planned: int
    competitions_committed: int
    competitions_skipped: int
    competitions_failed: int
    clubs_written: int
    rows_written_by_entity: Mapping[str, int]
    receipts_written: int
    commits_executed: int
    results: tuple[CompetitionReplayResult, ...]


@dataclass(frozen=True)
class _ParsedCompetition:
    plan: CompetitionReplayPlan
    rows_by_entity: Mapping[str, list[dict[str, Any]]]
    receipt_rows: list[dict[str, Any]]
    by_club_memberships: tuple[tuple[str, tuple[dict[str, Any], ...]], ...]


def load_existing_squad_clubs(writer: PyIcebergBronzeWriter) -> set[tuple[str, str, str]]:
    """Read distinct committed (league, season, club_id) keys directly via PyIceberg."""
    arrow = writer.scan_table(
        BRONZE_DB,
        SQUAD_TABLES["squad_memberships"],
        selected_fields=("league", "season", "club_id"),
    )
    if arrow.num_rows == 0:
        return set()
    leagues = arrow["league"].to_pylist()
    seasons = arrow["season"].to_pylist()
    clubs = arrow["club_id"].to_pylist()
    return {
        (str(league), str(season), str(club_id))
        for league, season, club_id in zip(leagues, seasons, clubs)
        if league is not None and season is not None and club_id is not None
    }


def build_wave3_competition_plans(
    plan_doc: Mapping[str, Any],
    clubs_doc: Mapping[str, Any],
    squads_checkpoint: Mapping[str, Mapping[str, Any]],
    *,
    existing_squad_clubs: set[tuple[str, str, str]],
    progress: Mapping[str, Mapping[str, Any]] | None = None,
    leagues: Sequence[str] | None = None,
    ignore_progress: bool = False,
    replace_existing: bool = False,
    limit: int | None = None,
) -> list[CompetitionReplayPlan]:
    """Build ordered CompetitionReplayPlans matching Wave 3 checkpoint rules."""
    if limit is not None and limit < 0:
        raise ValueError("limit must be >= 0")

    league_filter = frozenset(str(cid) for cid in leagues) if leagues is not None else None
    by_comp = clubs_doc.get("by_competition") or {}
    progress_map = progress or {}
    plans: list[CompetitionReplayPlan] = []

    for row in plan_doc.get("scopes") or ():
        cid = str(row["competition_id"])
        if league_filter is not None and cid not in league_filter:
            continue
        if not ignore_progress and progress_map.get(cid, {}).get("verified"):
            continue

        comp_clubs = by_comp.get(cid)
        if not comp_clubs or not comp_clubs.get("club_ids"):
            continue

        eid = str(row["edition_id"])
        season = str(row["canonical_season"])
        saison_year = int(eid)
        scope_id = registry.deterministic_scope_id(cid, eid)

        club_targets: list[ClubSquadCapture] = []
        skipped_existing: list[str] = []
        missing_clubs: list[str] = []

        for raw_club_id in comp_clubs["club_ids"]:
            club_id = str(raw_club_id)
            if (
                not replace_existing
                and (canonical_bronze_league(cid), season, club_id) in existing_squad_clubs
            ):
                skipped_existing.append(club_id)
                continue

            entry = squads_checkpoint.get(f"{club_id}:{saison_year}")
            if not entry or entry.get("status") != "ok" or not entry.get("capture_id"):
                if entry and entry.get("status") == "not_found":
                    continue
                missing_clubs.append(club_id)
                continue
            if not entry.get("players"):
                continue

            url = orchestrator.squad_url(str(entry["slug"]), club_id, saison_year)
            club_targets.append(
                ClubSquadCapture(
                    club_id=club_id,
                    club_slug=str(entry["slug"]),
                    club_name=str(entry["name"]),
                    squad_url=url,
                    capture_id=str(entry["capture_id"]),
                )
            )

        plans.append(
            CompetitionReplayPlan(
                competition_id=cid,
                edition_id=eid,
                season=season,
                scope_id=scope_id,
                clubs=tuple(club_targets),
                skipped_existing=tuple(skipped_existing),
                missing_clubs=tuple(missing_clubs),
            )
        )
        if limit is not None and len(plans) >= limit:
            break

    return plans


def _build_receipt_row(
    *,
    outcome: core.LaneOutcome,
    plan: native_writer.NativeWritePlan,
    capture: core.SourceCapture,
    league: str,
    season: str,
    club_id: str,
    extracted_at: str,
) -> dict[str, Any]:
    plan_sha256 = plan.plan_sha256()
    physical_hash = native_writer._digest(
        native_writer._sorted_rows(outcome.rows, core.CORE_NATURAL_KEYS[outcome.entity])
    )
    receipt_id = native_writer._receipt_id(plan_sha256, outcome.run_id, physical_hash)
    scope_values_json = json.dumps(
        [["league", league], ["season", season], ["club_id", club_id]],
        separators=(",", ":"),
        ensure_ascii=False,
    )
    status_counts = dict(Counter(str(row["observation_status"]) for row in outcome.rows))
    committed_batch = (
        str(outcome.rows[0]["_batch_id"])
        if outcome.rows
        else core._batch_id(outcome.run_id)
    )
    return {
        "receipt_id": receipt_id,
        "target_table": f"iceberg.{BRONZE_DB}.{core.CORE_TABLES[outcome.entity]}",
        "entity": outcome.entity,
        "scope_id": outcome.scope.scope_id,
        "cycle_id": outcome.scope.cycle_id,
        "run_id": outcome.run_id,
        "universe_version": outcome.universe_version,
        "source_capture_id": capture.capture_id,
        "source_body_hash": capture.body_hash,
        "parser_revision": outcome.parser_revision,
        "schema_revision": outcome.schema_revision,
        "natural_key_columns_json": json.dumps(
            list(core.CORE_NATURAL_KEYS[outcome.entity]), separators=(",", ":")
        ),
        "replace_key_columns_json": json.dumps(
            list(core.CORE_SCOPE_COLUMNS[outcome.entity]), separators=(",", ":")
        ),
        "scope_values_json": scope_values_json,
        "expected_rows": len(outcome.rows),
        "row_count": len(outcome.rows),
        "status_counts_json": json.dumps(
            status_counts, sort_keys=True, separators=(",", ":")
        ),
        "observation_status": outcome.status,
        "status_reason": outcome.status_reason,
        "status_proof": outcome.proof or "",
        "plan_sha256": plan_sha256,
        "physical_hash": physical_hash,
        "committed_batch": committed_batch,
        "committed_at": extracted_at,
        "captured_at": capture.captured_at,
    }


def parse_club_squad_capture(
    raw_store: RawResponseStore,
    *,
    league: str,
    season: str,
    edition_id: str,
    scope_id: str,
    cycle_id: str,
    universe_version: str,
    extracted_at: str,
    club: ClubSquadCapture,
) -> tuple[dict[str, tuple[dict[str, Any], ...]], tuple[dict[str, Any], ...]]:
    """Load, verify, and parse one archived club squad capture into Bronze rows & receipts."""
    canonical_extracted_at = orchestrator._normalise_ts(extracted_at)
    body, record = raw_store.load_capture(club.capture_id)
    if record.status_code != 200 or record.url != club.squad_url:
        raise ValueError(
            f"Capture metadata mismatch for {league}/{season}/{club.club_id}: "
            f"status={record.status_code} url={record.url!r} expected={club.squad_url!r}"
        )
    body_sha256 = hashlib.sha256(body).hexdigest()
    if body_sha256 != record.content_hash:
        raise ValueError(
            f"Capture body hash mismatch for {club.capture_id}: "
            f"{body_sha256} != {record.content_hash}"
        )

    capture = core.SourceCapture(
        url=record.url,
        endpoint="squad",
        body=body,
        capture_id=record.capture_id,
        body_hash=record.content_hash,
        captured_at=orchestrator._normalise_ts(record.fetched_at),
        status_code=record.status_code,
    )
    scope = core.ScopeContext(
        league=league,
        season=season,
        scope_id=scope_id,
        cycle_id=cycle_id,
        edition_id=edition_id,
        club_id=club.club_id,
        club_name=club.club_name,
    )
    outcomes = core.extract_squad_observations(
        capture,
        scope,
        extracted_at=canonical_extracted_at,
        universe_version=universe_version,
    )

    rows_by_entity: dict[str, tuple[dict[str, Any], ...]] = {
        entity: () for entity in SQUAD_ENTITIES
    }
    receipt_rows: list[dict[str, Any]] = []
    scope_values = {"league": league, "season": season, "club_id": club.club_id}

    for outcome in outcomes:
        if outcome.status not in core.CONCLUSIVE_CORE_STATUSES:
            raise ValueError(
                f"Non-conclusive squad outcome for {league}/{season}/{club.club_id} "
                f"({outcome.entity}): {outcome.status} {outcome.status_reason}"
            )
        plan = core.plan_for_outcome(
            outcome,
            captured_at=capture.captured_at,
            scope_values=scope_values,
        )
        rows_by_entity[outcome.entity] = tuple(dict(row) for row in outcome.rows)
        receipt_rows.append(
            _build_receipt_row(
                outcome=outcome,
                plan=plan,
                capture=capture,
                league=league,
                season=season,
                club_id=club.club_id,
                extracted_at=canonical_extracted_at,
            )
        )

    return rows_by_entity, tuple(receipt_rows)


def _progress_entry(
    plan: CompetitionReplayPlan,
    *,
    clubs_written: int,
    rows_by_entity: Mapping[str, int],
    receipts_written: int,
    verified_at_utc: str,
) -> dict[str, Any]:
    entry: dict[str, Any] = {
        "verified": True,
        "verified_at_utc": verified_at_utc,
        "scope_id": plan.scope_id,
        "season": plan.season,
        "edition_id": plan.edition_id,
        "clubs_written": clubs_written,
        "skipped_existing": len(plan.skipped_existing),
        "rows": sum(rows_by_entity.values()),
        "receipts": receipts_written,
        "dq_passed": True,
        "writer": "pyiceberg",
    }
    if clubs_written > 0:
        entry["by_entity"] = dict(rows_by_entity)
    return entry


def _flush_competition_chunk(
    chunk: list[_ParsedCompetition],
    *,
    writer: PyIcebergBronzeWriter,
    cycle_id: str,
    replace_existing: bool,
    min_replace_ratio: float,
    lock_ctx: Callable[[], AbstractContextManager[Any]],
) -> tuple[int, dict[str, int], int]:
    """Commit a chunk of parsed competitions under the shared writer lock."""
    if not chunk:
        return 0, {entity: 0 for entity in SQUAD_ENTITIES}, 0

    commits_executed = 0
    rows_written_by_entity = {entity: 0 for entity in SQUAD_ENTITIES}
    receipts_written = 0

    all_rows_by_entity: dict[str, list[dict[str, Any]]] = {
        entity: [] for entity in SQUAD_ENTITIES
    }
    all_receipts: list[dict[str, Any]] = []
    for item in chunk:
        for entity in SQUAD_ENTITIES:
            all_rows_by_entity[entity].extend(item.rows_by_entity[entity])
        all_receipts.extend(item.receipt_rows)

    append_scope = (
        {
            "league": chunk[0].plan.bronze_league,
            "season": chunk[0].plan.season,
        }
        if len(chunk) == 1
        else {}
    )
    batch_id = f"tm-wave3-pyiceberg-{chunk[0].plan.bronze_league}-{chunk[-1].plan.bronze_league}"

    with lock_ctx():
        if replace_existing:
            for item in chunk:
                for club_id, club_rows in item.by_club_memberships:
                    if not club_rows:
                        continue
                    res = writer.commit_batch(
                        club_rows,
                        WriteSpec(
                            database=BRONZE_DB,
                            table=SQUAD_TABLES["squad_memberships"],
                            mode="replace_scope",
                            natural_key=core.CORE_NATURAL_KEYS["squad_memberships"],
                            scope_filter={
                                "league": item.plan.bronze_league,
                                "season": item.plan.season,
                                "club_id": club_id,
                            },
                            source="transfermarkt",
                            batch_id=f"{batch_id}-club-{club_id}",
                            min_replace_ratio=min_replace_ratio,
                            allow_empty_replace=False,
                        ),
                    )
                    commits_executed += 1
                    rows_written_by_entity["squad_memberships"] += res.rows_written
            merge_entities: tuple[str, ...] = (
                "player_attribute_observations",
                "player_contract_observations",
            )
        else:
            merge_entities = SQUAD_ENTITIES

        for entity in merge_entities:
            entity_rows = all_rows_by_entity[entity]
            if not entity_rows:
                continue
            res = writer.commit_batch(
                entity_rows,
                WriteSpec(
                    database=BRONZE_DB,
                    table=SQUAD_TABLES[entity],
                    mode="append",
                    natural_key=core.CORE_NATURAL_KEYS[entity],
                    scope_filter=append_scope,
                    source="transfermarkt",
                    batch_id=f"{batch_id}-{entity}",
                ),
            )
            commits_executed += 1
            rows_written_by_entity[entity] += res.rows_written

        if all_receipts:
            res = writer.commit_batch(
                all_receipts,
                WriteSpec(
                    database=OPS_DB,
                    table=CORE_RECEIPTS_TABLE,
                    mode="append",
                    natural_key=("receipt_id",),
                    scope_filter={"cycle_id": cycle_id},
                    source="transfermarkt",
                    batch_id=f"{batch_id}-receipts",
                ),
            )
            commits_executed += 1
            receipts_written += res.rows_written

    return commits_executed, rows_written_by_entity, receipts_written


def replay_wave3_squads(
    *,
    plan_doc: Mapping[str, Any],
    clubs_doc: Mapping[str, Any],
    squads_checkpoint: Mapping[str, Mapping[str, Any]],
    raw_store: RawResponseStore,
    writer: PyIcebergBronzeWriter,
    progress_path: Path | None = None,
    cycle_id: str = DEFAULT_CYCLE_ID,
    universe_version: str = DEFAULT_SNAPSHOT_ID,
    extracted_at: str | None = None,
    leagues: Sequence[str] | None = None,
    limit: int | None = None,
    leagues_per_commit: int = 10,
    ignore_progress: bool = False,
    replace_existing: bool = False,
    min_replace_ratio: float = 0.9,
    lock_factory: Callable[[], AbstractContextManager[Any]] | None = None,
    io_workers: int = 16,
) -> Wave3ReplaySummary:
    """Replay archived Wave 3 squad captures into Bronze + receipts using PyIceberg."""
    if leagues_per_commit < 1:
        raise ValueError("leagues_per_commit must be >= 1")
    if io_workers < 1:
        raise ValueError("io_workers must be >= 1")

    canonical_extracted_at = orchestrator._normalise_ts(extracted_at or _utc_now_iso())
    lock_ctx = lock_factory or transfermarkt_write_lock_context()

    progress: dict[str, dict[str, Any]] = {}
    if progress_path is not None and progress_path.exists():
        progress = json.loads(progress_path.read_text(encoding="utf-8"))

    existing_squad_clubs: set[tuple[str, str, str]] = (
        set() if replace_existing else load_existing_squad_clubs(writer)
    )
    plans = build_wave3_competition_plans(
        plan_doc,
        clubs_doc,
        squads_checkpoint,
        existing_squad_clubs=existing_squad_clubs,
        progress=progress,
        leagues=leagues,
        ignore_progress=ignore_progress,
        replace_existing=replace_existing,
        limit=limit,
    )

    results: list[CompetitionReplayResult] = []
    league_filter = frozenset(str(cid) for cid in leagues) if leagues is not None else None
    if not ignore_progress:
        for row in plan_doc.get("scopes") or ():
            cid = str(row["competition_id"])
            if league_filter is not None and cid not in league_filter:
                continue
            existing_entry = progress.get(cid)
            if existing_entry and existing_entry.get("verified"):
                results.append(
                    CompetitionReplayResult(
                        competition_id=cid,
                        season=str(row["canonical_season"]),
                        edition_id=str(row["edition_id"]),
                        scope_id=str(
                            existing_entry.get("scope_id")
                            or registry.deterministic_scope_id(cid, str(row["edition_id"]))
                        ),
                        status="skipped_already_verified",
                        clubs_written=0,
                        skipped_existing=int(existing_entry.get("skipped_existing", 0)),
                        missing_clubs=0,
                        rows_by_entity=dict(existing_entry.get("by_entity") or {}),
                        receipts_written=0,
                    )
                )

    competitions_committed = 0
    competitions_skipped = len(results)
    competitions_failed = 0
    total_clubs_written = 0
    total_rows_written = {entity: 0 for entity in SQUAD_ENTITIES}
    total_receipts_written = 0
    total_commits = 0
    buffer: list[_ParsedCompetition] = []

    def _flush_buffer() -> None:
        nonlocal competitions_committed, total_clubs_written, total_receipts_written, total_commits
        if not buffer:
            return
        chunk = list(buffer)
        buffer.clear()
        commits, rows_written, receipts_written = _flush_competition_chunk(
            chunk,
            writer=writer,
            cycle_id=cycle_id,
            replace_existing=replace_existing,
            min_replace_ratio=min_replace_ratio,
            lock_ctx=lock_ctx,
        )
        total_commits += commits
        total_receipts_written += receipts_written
        for entity, count in rows_written.items():
            total_rows_written[entity] += count

        verified_at = _utc_now_iso()
        for item in chunk:
            counts = {entity: len(item.rows_by_entity[entity]) for entity in SQUAD_ENTITIES}
            receipts_count = len(item.receipt_rows)
            progress[item.plan.competition_id] = _progress_entry(
                item.plan,
                clubs_written=len(item.plan.clubs),
                rows_by_entity=counts,
                receipts_written=receipts_count,
                verified_at_utc=verified_at,
            )
            competitions_committed += 1
            total_clubs_written += len(item.plan.clubs)
            results.append(
                CompetitionReplayResult(
                    competition_id=item.plan.competition_id,
                    season=item.plan.season,
                    edition_id=item.plan.edition_id,
                    scope_id=item.plan.scope_id,
                    status="committed",
                    clubs_written=len(item.plan.clubs),
                    skipped_existing=len(item.plan.skipped_existing),
                    missing_clubs=len(item.plan.missing_clubs),
                    rows_by_entity=counts,
                    receipts_written=receipts_count,
                )
            )
        if progress_path is not None:
            atomic_write_json(progress_path, progress)

    for plan in plans:
        if plan.missing_clubs:
            competitions_skipped += 1
            results.append(
                CompetitionReplayResult(
                    competition_id=plan.competition_id,
                    season=plan.season,
                    edition_id=plan.edition_id,
                    scope_id=plan.scope_id,
                    status="skipped_missing_clubs",
                    clubs_written=0,
                    skipped_existing=len(plan.skipped_existing),
                    missing_clubs=len(plan.missing_clubs),
                    rows_by_entity={},
                    receipts_written=0,
                )
            )
            continue

        if not plan.clubs:
            prev = progress.get(plan.competition_id) or {}
            if not (prev.get("verified") and int(prev.get("clubs_written", 0)) > 0):
                progress[plan.competition_id] = _progress_entry(
                    plan,
                    clubs_written=0,
                    rows_by_entity={},
                    receipts_written=0,
                    verified_at_utc=_utc_now_iso(),
                )
                if progress_path is not None:
                    atomic_write_json(progress_path, progress)
            competitions_skipped += 1
            results.append(
                CompetitionReplayResult(
                    competition_id=plan.competition_id,
                    season=plan.season,
                    edition_id=plan.edition_id,
                    scope_id=plan.scope_id,
                    status="skipped_all_existing",
                    clubs_written=0,
                    skipped_existing=len(plan.skipped_existing),
                    missing_clubs=0,
                    rows_by_entity={},
                    receipts_written=0,
                )
            )
            continue

        comp_rows: dict[str, list[dict[str, Any]]] = {entity: [] for entity in SQUAD_ENTITIES}
        comp_receipts: list[dict[str, Any]] = []
        by_club_memberships: list[tuple[str, tuple[dict[str, Any], ...]]] = []

        try:
            def _parse_one_club(club: ClubSquadCapture):
                return club, parse_club_squad_capture(
                    raw_store,
                    league=plan.bronze_league,
                    season=plan.season,
                    edition_id=plan.edition_id,
                    scope_id=plan.scope_id,
                    cycle_id=cycle_id,
                    universe_version=universe_version,
                    extracted_at=canonical_extracted_at,
                    club=club,
                )

            if io_workers > 1 and len(plan.clubs) > 1:
                with ThreadPoolExecutor(
                    max_workers=min(io_workers, len(plan.clubs))
                ) as pool:
                    club_outputs = list(pool.map(_parse_one_club, plan.clubs))
            else:
                club_outputs = [_parse_one_club(club) for club in plan.clubs]

            for club, (club_rows, club_receipts) in club_outputs:
                for entity in SQUAD_ENTITIES:
                    comp_rows[entity].extend(club_rows[entity])
                comp_receipts.extend(club_receipts)
                by_club_memberships.append(
                    (club.club_id, club_rows["squad_memberships"])
                )
        except (
            core.CoreParseError,
            RawStoreError,
            ValueError,
            KeyError,
            FileNotFoundError,
            OSError,
        ) as exc:
            competitions_failed += 1
            results.append(
                CompetitionReplayResult(
                    competition_id=plan.competition_id,
                    season=plan.season,
                    edition_id=plan.edition_id,
                    scope_id=plan.scope_id,
                    status="parse_error",
                    clubs_written=0,
                    skipped_existing=len(plan.skipped_existing),
                    missing_clubs=0,
                    rows_by_entity={},
                    receipts_written=0,
                    error=str(exc),
                )
            )
            continue

        buffer.append(
            _ParsedCompetition(
                plan=plan,
                rows_by_entity=comp_rows,
                receipt_rows=comp_receipts,
                by_club_memberships=tuple(by_club_memberships),
            )
        )
        if len(buffer) >= leagues_per_commit:
            _flush_buffer()

    _flush_buffer()

    return Wave3ReplaySummary(
        competitions_planned=len(plans),
        competitions_committed=competitions_committed,
        competitions_skipped=competitions_skipped,
        competitions_failed=competitions_failed,
        clubs_written=total_clubs_written,
        rows_written_by_entity=total_rows_written,
        receipts_written=total_receipts_written,
        commits_executed=total_commits,
        results=tuple(results),
    )


def verify_squads_readback(
    writer: PyIcebergBronzeWriter,
    *,
    progress: Mapping[str, Mapping[str, Any]],
    leagues: Sequence[str] | None = None,
) -> dict[str, Any]:
    """Verify via PyIceberg scans that Bronze tables hold all verified Wave 3 leagues."""
    league_filter = frozenset(str(cid) for cid in leagues) if leagues is not None else None
    counts_by_entity_league: dict[str, Counter[tuple[str, str]]] = {}
    clubs_by_league: dict[tuple[str, str], set[str]] = {}

    for entity in SQUAD_ENTITIES:
        arrow = writer.scan_table(
            BRONZE_DB,
            SQUAD_TABLES[entity],
            selected_fields=("league", "season", "club_id"),
        )
        counter: Counter[tuple[str, str]] = Counter()
        if arrow.num_rows > 0:
            l_col = arrow["league"].to_pylist()
            s_col = arrow["season"].to_pylist()
            c_col = arrow["club_id"].to_pylist()
            for lg, ss, cid in zip(l_col, s_col, c_col):
                key = (str(lg), str(ss))
                counter[key] += 1
                if entity == "squad_memberships":
                    clubs_by_league.setdefault(key, set()).add(str(cid))
        counts_by_entity_league[entity] = counter

    checks: list[dict[str, Any]] = []
    all_passed = True
    for comp_id, entry in sorted(progress.items()):
        if league_filter is not None and comp_id not in league_filter:
            continue
        if not entry.get("verified"):
            continue
        clubs_written = int(entry.get("clubs_written", 0))
        season = str(entry.get("season", ""))
        by_entity = entry.get("by_entity") or {}
        key = (canonical_bronze_league(comp_id), season)
        actual_counts = {
            entity: int(counts_by_entity_league[entity][key])
            for entity in SQUAD_ENTITIES
        }
        actual_clubs = len(clubs_by_league.get(key, set()))
        ok = True
        if clubs_written > 0:
            if actual_clubs == 0:
                ok = False
            for entity in SQUAD_ENTITIES:
                expected_min = int(by_entity.get(entity, 0))
                if actual_counts[entity] < expected_min:
                    ok = False
        if not ok:
            all_passed = False
        checks.append(
            {
                "competition_id": comp_id,
                "season": season,
                "clubs_written": clubs_written,
                "actual_clubs_in_bronze": actual_clubs,
                "expected_by_entity": dict(by_entity),
                "actual_by_entity": actual_counts,
                "ok": ok,
            }
        )

    return {
        "passed": all_passed,
        "checked_leagues": len(checks),
        "failed_leagues": [c["competition_id"] for c in checks if not c["ok"]],
        "details": checks,
    }


def wave3_replay_status(
    *,
    plan_doc: Mapping[str, Any],
    progress: Mapping[str, Mapping[str, Any]],
    writer: PyIcebergBronzeWriter | None = None,
) -> dict[str, Any]:
    """Return a concise status snapshot of Wave 3 progress and Iceberg squad coverage."""
    planned_ids = [str(row["competition_id"]) for row in plan_doc.get("scopes") or ()]
    verified_ids = [
        cid for cid in planned_ids if (progress.get(cid) or {}).get("verified")
    ]
    report: dict[str, Any] = {
        "total_planned_competitions": len(planned_ids),
        "verified_in_progress": len(verified_ids),
        "remaining_in_progress": len(planned_ids) - len(verified_ids),
    }
    if writer is not None:
        arrow = writer.scan_table(
            BRONZE_DB,
            SQUAD_TABLES["squad_memberships"],
            selected_fields=("league", "season", "club_id"),
        )
        distinct_clubs = (
            len(
                {
                    (str(lg), str(ss), str(cid))
                    for lg, ss, cid in zip(
                        arrow["league"].to_pylist(),
                        arrow["season"].to_pylist(),
                        arrow["club_id"].to_pylist(),
                    )
                }
            )
            if arrow.num_rows > 0
            else 0
        )
        report["bronze_squad_memberships_rows"] = arrow.num_rows
        report["bronze_squad_memberships_distinct_clubs"] = distinct_clubs
    return report
