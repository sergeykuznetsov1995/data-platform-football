#!/usr/bin/env python3
"""Prepare immutable network-free SofaScore season/match/player plans."""

# ruff: noqa: E402 -- executable DAG helper must add the repo root first.

from __future__ import annotations

import argparse
import hashlib
import hmac
import os
import re
import sys
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Iterable, Optional, Sequence

ROOT = Path(__file__).resolve().parents[2]
try:
    sys.path.remove(str(ROOT))
except ValueError:
    pass
sys.path.insert(0, str(ROOT))

from scrapers.sofascore import trino_accounting
from scrapers.sofascore.catalog import SofaScoreCatalog
from scrapers.sofascore.manifest import ManifestKey, ManifestStatus, preload_manifest_scope
from scrapers.sofascore.match_deadline import match_deadline_sql
from scrapers.sofascore.pipeline import (
    EVENT_PATHS,
    PLAYER_PATHS,
    build_capture_runtime,
    build_event_spec,
    build_player_spec,
)
from scrapers.sofascore.raw_store import RawPayloadNotFound
from scrapers.sofascore.scraper import SofaScoreScraper, _season_label
from scrapers.sofascore.season_pipeline import (
    REFEREE_PROFILE_ENDPOINT,
    SeasonPlanningError,
    plan_season_fields_partition,
    plan_season_partition,
    squad_player_ids,
)
from scrapers.sofascore.workload_plan import (
    SeasonWorkload,
    WorkloadPolicyUnavailable,
    load_static_workload_policy,
    production_season_shape,
    team_count_band,
)
from scrapers.sofascore.workload_runtime import (
    PartitionWorkload,
    allocations_for_partition,
    build_partitioned_plan,
    load_plan,
    plan_path_for_run,
    target_ids,
    write_plan,
    write_target_order,
)


VALID_PHASES = frozenset({"season", "season_fields", "targets", "players"})
SEASON_EVIDENCE = frozenset({"pages", "bronze"})
SOFASCORE_BUDGET_ARTIFACT_ID_ENV = "SOFASCORE_PROXY_BUDGET_ARTIFACT_ID"
_LOWERCASE_SHA256 = re.compile(r"[0-9a-f]{64}")
_ZERO_SHA256 = "0" * 64
# #946 4d: the weekly player capture is the single most expensive phase, so the
# club leagues are spread over ``modulus`` Saturdays instead of all running on
# every one.  Both defaults are env-tunable because turning the rotation on/off
# must NOT rotate the runtime fingerprint (config, not code).  Below
# MIN_LEAGUES the rotation collapses to modulus=1 (everything due every week) —
# today's two-league cadence therefore stays byte-for-byte unchanged.
PLAYER_ROTATION_MODULUS_DEFAULT = 4
PLAYER_ROTATION_MIN_LEAGUES_DEFAULT = 10


def _load_pinned_workload_policy(artifact_path: os.PathLike[str] | str):
    required_artifact_id = os.environ.get(SOFASCORE_BUDGET_ARTIFACT_ID_ENV, "")
    if _LOWERCASE_SHA256.fullmatch(required_artifact_id) is None:
        raise WorkloadPolicyUnavailable(
            f"{SOFASCORE_BUDGET_ARTIFACT_ID_ENV} must be exactly 64 lowercase "
            "hexadecimal characters"
        )
    if required_artifact_id == _ZERO_SHA256:
        raise WorkloadPolicyUnavailable(
            f"{SOFASCORE_BUDGET_ARTIFACT_ID_ENV} cannot use the CI/render-only "
            "zero placeholder"
        )
    policy = load_static_workload_policy(artifact_path)
    if not hmac.compare_digest(policy.artifact_id, required_artifact_id):
        raise WorkloadPolicyUnavailable(
            "SofaScore workload policy does not match the required artifact pin"
        )
    return policy


class PlayerEvidenceNotReady(RuntimeError):
    """The season's match evidence has not closed yet; profiles must wait.

    The players phase replays a scope whose matches already committed Bronze,
    so an unfinished match raw/manifest is an everyday early-season state,
    not a defect: the scope defers green (exit 0) and comes back later,
    instead of poisoning the lane's failure memory (#1374).
    """


class SourceHasNoPlayers(RuntimeError):
    """All finished matches are terminal in manifest with zero lineup/squad rows."""


_TERMINAL_NO_PLAYER_STATUSES = frozenset({
    ManifestStatus.NOT_SUPPORTED,
    ManifestStatus.LEGITIMATE_EMPTY,
})


def _manifest_confirms_no_players(
    runtime,
    *,
    source_tournament_id: int | str,
    source_season_id: int | str,
    match_ids: Iterable[str],
    match_freshness: str,
) -> bool:
    """True only when every finished match has a terminal 0-row lineup manifest."""
    match_list = list(match_ids)
    if not match_list:
        return False
    manifest_store = getattr(runtime, "manifest_store", None)
    if manifest_store is None:
        return False
    for match_id in match_list:
        rec = manifest_store.get(
            ManifestKey(
                source_tournament_id=str(source_tournament_id),
                source_season_id=str(source_season_id),
                target_type="event",
                target_id=str(match_id),
                endpoint="lineups",
                freshness_key=str(match_freshness),
            )
        )
        status = getattr(rec, "status", None) if rec is not None else None
        if status not in _TERMINAL_NO_PLAYER_STATUSES:
            return False
        row_count = getattr(rec, "row_count", None)
        is_zero = not isinstance(row_count, bool) and isinstance(row_count, int) and row_count == 0
        if status == ManifestStatus.LEGITIMATE_EMPTY:
            if not is_zero:
                return False
        elif row_count is not None and not is_zero:
            return False
    return True


@dataclass(frozen=True)
class CompetitionSeason:
    league: str
    season: str


def normalize_explicit_match_ids(values: Sequence[str]) -> tuple[str, ...]:
    """Validate a controller's exact immutable match universe."""
    if isinstance(values, (str, bytes)) or not values:
        raise ValueError("explicit_match_ids must be a non-empty sequence")
    if any(
        not isinstance(value, str) or re.fullmatch(r"[1-9][0-9]*", value) is None
        for value in values
    ):
        raise ValueError("explicit_match_ids must contain positive canonical string IDs")
    if len(set(values)) != len(values):
        raise ValueError("explicit_match_ids cannot contain duplicate IDs")
    return tuple(sorted(values, key=int))


def _positive_env_int(name: str, default: int) -> int:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be a positive integer") from exc
    if value < 1:
        raise ValueError(f"{name} must be a positive integer")
    return value


def player_rotation_modulus(club_league_count: int) -> int:
    """Effective rotation modulus for the current club scope.

    A small scope gains nothing from spreading (each league still needs its
    weekly refresh), so the rotation only engages once the club scope reaches
    ``SOFASCORE_PLAYER_ROTATION_MIN_LEAGUES``.
    """

    modulus = _positive_env_int(
        "SOFASCORE_PLAYER_ROTATION_MODULUS", PLAYER_ROTATION_MODULUS_DEFAULT
    )
    min_leagues = _positive_env_int(
        "SOFASCORE_PLAYER_ROTATION_MIN_LEAGUES", PLAYER_ROTATION_MIN_LEAGUES_DEFAULT
    )
    if club_league_count < min_leagues:
        return 1
    return modulus


def player_rotation_cohort(league: str, *, modulus: int) -> int:
    """Stable rotation slot of one league.

    SHA-256 of the canonical id, not :func:`hash` (PYTHONHASHSEED-salted, so it
    would differ between the DAG gate process and the planner subprocess) and
    not the league's index in the active scope (onboarding one league would
    reshuffle everybody else's slot).
    """

    if isinstance(modulus, bool) or not isinstance(modulus, int) or modulus < 1:
        raise ValueError("rotation modulus must be a positive integer")
    digest = hashlib.sha256(str(league).encode("utf-8")).hexdigest()
    return int(digest, 16) % modulus


def player_rotation_due(
    league: str,
    *,
    rotation_date: Optional[date],
    club_league_count: int,
    is_tournament: bool = False,
    force: bool = False,
) -> bool:
    """True when this league's players must be captured in ``rotation_date``'s week.

    ``rotation_date=None`` means "no rotation" (a caller that does not pass a
    date keeps the pre-#946 behaviour: every league every run).  A manual
    ``force`` run and cup tournaments (their player universe is short-lived and
    explosive) are always due.
    """

    if force or is_tournament or rotation_date is None:
        return True
    modulus = player_rotation_modulus(club_league_count)
    if modulus == 1:
        return True
    # A continuous, Monday-aligned week counter — NOT the ISO week number. In a
    # 53-week ISO year ``iso_week % modulus`` collides week 53 with week 1 of the
    # next year (53 % 4 == 1 == 1 % 4), double-booking one cohort and starving
    # another. ``(toordinal() - 1) // 7`` increments by exactly one per ISO week
    # and buckets Monday–Sunday identically, so two dates in the same ISO week
    # still resolve to the same cohort (the gate/planner determinism invariant).
    week_index = (rotation_date.toordinal() - 1) // 7
    return player_rotation_cohort(league, modulus=modulus) == week_index % modulus


def _parse_rotation_boundary(value: str) -> Optional[date]:
    """Parse the rotation boundary as a plain date or a full ISO datetime.

    The rotation gate resolves the master ``data_interval_end`` (a datetime) and
    the DAG passes that same boundary to the planner, so the planner must accept
    both ``YYYY-MM-DD`` and a timezone-aware ISO datetime, taking its date.
    """

    text = str(value).strip()
    if not text:
        return None
    try:
        return date.fromisoformat(text)
    except ValueError:
        pass
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00")).date()
    except ValueError:
        return None


def _trino_connect():
    try:
        import trino
        from trino.auth import BasicAuthentication
    except ImportError as exc:
        raise RuntimeError(
            "Trino client is required to prepare SofaScore targets"
        ) from exc
    user = os.environ.get("TRINO_USER", "airflow")
    password = os.environ.get("TRINO_PASSWORD")
    if password:
        return trino_accounting.counted_connection(trino.dbapi.connect(
            host=os.environ.get("TRINO_HOST", "trino"),
            port=int(os.environ.get("TRINO_PORT", "8443")),
            user=user,
            catalog="iceberg",
            http_scheme="https",
            auth=BasicAuthentication(user, password),
            verify=False,
        ))
    return trino_accounting.counted_connection(trino.dbapi.connect(
        host=os.environ.get("TRINO_HOST", "trino"),
        port=int(os.environ.get("TRINO_PORT", "8080")),
        user=user,
        catalog="iceberg",
    ))


def _missing_table(exc: BaseException) -> bool:
    message = str(exc).upper()
    return any(
        marker in message
        for marker in ("TABLE_NOT_FOUND", "TABLE NOT FOUND", "DOES NOT EXIST")
    )


def _query_partition_ids(
    table: str,
    column: str,
    *,
    league: str,
    season: str,
    predicate: str = "",
    source_season_id: int | None = None,
) -> set[str]:
    connection = _trino_connect()
    cursor = None
    try:
        cursor = connection.cursor()
        sql = (
            f"SELECT DISTINCT CAST({column} AS varchar) "
            f"FROM iceberg.bronze.{table} "
            "WHERE league = ? AND CAST(season AS varchar) = ?"
            + (f" AND ({predicate})" if predicate else "")
        )
        if source_season_id is not None:
            sql += " AND CAST(season_id AS bigint) = ?"
        cursor.execute(sql, (league, season) + (
            (int(source_season_id),) if source_season_id is not None else ()
        ))
        return {str(row[0]) for row in cursor.fetchall() if row and row[0] is not None}
    except Exception as exc:
        if _missing_table(exc):
            return set()
        raise RuntimeError(f"workload probe failed on bronze.{table}: {exc}") from exc
    finally:
        close_cursor = getattr(cursor, "close", None)
        if callable(close_cursor):
            try:
                close_cursor()
            except Exception:
                pass
        connection.close()


def _finished_match_ids(
    league: str, season: str, source_season_id: int | None = None
) -> set[str]:
    from scrapers.sofascore.iceberg_writer import use_pyiceberg_bronze_writer

    if use_pyiceberg_bronze_writer():
        from scrapers.sofascore.iceberg_reads import read_finished_schedule_matches

        try:
            ids, _ = read_finished_schedule_matches(
                league,
                season,
                source_season_id=source_season_id,
            )
            return set(ids)
        except Exception as exc:
            raise RuntimeError(
                f"workload probe failed on bronze.sofascore_schedule: {exc}"
            ) from exc

    return _query_partition_ids(
        "sofascore_schedule",
        "game_id",
        league=league,
        season=season,
        predicate="status_type = 'finished'",
        source_season_id=source_season_id,
    )


def _finished_match_deadlines(
    league: str, season: str, source_season_id: int | None = None
) -> dict[str, Optional[int]]:
    """Finished games of the partition with their deadline (#1359).

    The same rows as ``_finished_match_ids`` plus the match's deadline (end +
    24 h, ``scrapers.sofascore.match_deadline``), so the refresh lane spends
    its window on the matches that can still make it first.
    """
    from scrapers.sofascore.iceberg_writer import use_pyiceberg_bronze_writer

    if use_pyiceberg_bronze_writer():
        from scrapers.sofascore.iceberg_reads import read_finished_schedule_matches

        try:
            _, deadlines = read_finished_schedule_matches(
                league,
                season,
                source_season_id=source_season_id,
            )
            return deadlines
        except Exception as exc:
            raise RuntimeError(
                f"workload probe failed on bronze.sofascore_schedule: {exc}"
            ) from exc

    connection = _trino_connect()
    cursor = None
    try:
        cursor = connection.cursor()
        cursor.execute(
            "SELECT DISTINCT CAST(game_id AS varchar), CAST("
            + match_deadline_sql()
            + " AS bigint) FROM iceberg.bronze.sofascore_schedule "
            "WHERE league = ? AND CAST(season AS varchar) = ? "
            "AND status_type = 'finished'"
            + (" AND CAST(season_id AS bigint) = ?" if source_season_id is not None else ""),
            (league, season) + ((int(source_season_id),) if source_season_id is not None else ()),
        )
        deadlines: dict[str, Optional[int]] = {}
        for row in cursor.fetchall():
            if not row or row[0] is None:
                continue
            deadline = int(row[1]) if row[1] is not None else None
            previous = deadlines.get(str(row[0]))
            if previous is None or (deadline is not None and deadline < previous):
                deadlines[str(row[0])] = deadline
        return deadlines
    except Exception as exc:
        if _missing_table(exc):
            return {}
        raise RuntimeError(
            f"workload probe failed on bronze.sofascore_schedule: {exc}"
        ) from exc
    finally:
        close_cursor = getattr(cursor, "close", None)
        if callable(close_cursor):
            try:
                close_cursor()
            except Exception:
                pass
        connection.close()


def _deadline_order(
    pending: Sequence[str],
    deadlines: dict[str, Optional[int]],
    now: float,
    debt_only: bool = False,
) -> tuple[str, ...]:
    """Open deadlines first, nearest first; then the debt, the most recently
    missed deadline first (#1751: an id order re-collected the oldest misses
    first, so a match cap never reached the fresh ones).

    ``debt_only`` is the debt scope of a season whose open matches run in a
    scope of their own earlier in the batch (#1358/#1359): it keeps the debt.
    """

    open_ids = [
        match_id for match_id in pending
        if deadlines.get(match_id) is not None and deadlines[match_id] >= now
    ]
    open_ids.sort(key=lambda match_id: (deadlines[match_id], int(match_id)))
    chosen = set(open_ids)
    rest = tuple(sorted(
        (match_id for match_id in pending if match_id not in chosen),
        key=lambda match_id: (-(deadlines.get(match_id) or 0), int(match_id)),
    ))
    return rest if debt_only else tuple(open_ids) + rest


def _observed_player_ids(league: str, season: str) -> set[str]:
    """Read the match-derived Bronze universe, never an older universe snapshot.

    The production runner owns the schema-aware UNION over lineups, event
    player stats, ratings and incident actors.  Reusing it here keeps planning
    and the pre-capture race check byte-for-byte consistent while deliberately
    excluding ``sofascore_player_universe``: that table belongs to an earlier
    player phase and would make a new plan stale by construction.
    """

    with SofaScoreScraper(leagues=[league], seasons=[season]) as scraper:
        return {
            str(value)
            for value in scraper._resolve_player_ids_from_bronze(
                league,
                season,
                limit=None,
            )
        }


def _needs_network(runtime, spec) -> bool:
    existing = runtime.manifest_store.get(spec.key)
    if (existing and existing.is_terminal) or not spec.supported:
        return False
    try:
        _, raw = runtime.raw_store.load_bytes(spec.raw_target)
    except RawPayloadNotFound:
        return True
    return not spec.raw_replays_offline(raw.http_status)


def _pending_targets(runtime, ids: Iterable[str], build_specs) -> tuple[str, ...]:
    from concurrent.futures import ThreadPoolExecutor

    ordered_ids = sorted({str(value) for value in ids}, key=int)
    to_probe: list[tuple[str, object]] = []
    for target_id in ordered_ids:
        for spec in build_specs(target_id):
            existing = runtime.manifest_store.get(spec.key)
            if (existing and existing.is_terminal) or not spec.supported:
                continue
            to_probe.append((target_id, spec))

    if not to_probe:
        return ()

    def _probe(spec) -> bool:
        try:
            _, raw = runtime.raw_store.load_bytes(spec.raw_target)
        except RawPayloadNotFound:
            return True
        return not spec.raw_replays_offline(raw.http_status)

    if len(to_probe) == 1:
        results = [_probe(to_probe[0][1])]
    else:
        with ThreadPoolExecutor(max_workers=min(8, len(to_probe))) as pool:
            results = list(pool.map(lambda item: _probe(item[1]), to_probe))

    pending_ids = {
        target_id for (target_id, _spec), needed in zip(to_probe, results) if needed
    }
    return tuple(target_id for target_id in ordered_ids if target_id in pending_ids)


def _scope_max_matches() -> Optional[int]:
    """#1358: the refresh lane's per-scope match ceiling, or ``None``."""

    if not os.environ.get("SOFASCORE_SCOPE_MAX_MATCHES", "").strip():
        return None
    return _positive_env_int("SOFASCORE_SCOPE_MAX_MATCHES", 1)


def _cap_pending_matches(pending: Sequence[str], limit: Optional[int]) -> tuple[str, ...]:
    """Keep the first ``limit`` pending matches; the rest wait for the next run.

    The order of ``pending`` is the order the scope should spend its window
    in; the runner reports the cut-off matches as ``remaining_matches``.
    """

    pending = tuple(pending)
    if limit is None or len(pending) <= limit:
        return pending
    print(
        f"SofaScore targets plan keeps {limit} of {len(pending)} pending "
        "matches (SOFASCORE_SCOPE_MAX_MATCHES); the rest waits for the next run",
        file=sys.stderr,
    )
    return pending[:limit]


def _season_freshness_key() -> str:
    return os.environ.get(
        "SOFASCORE_SEASON_FRESHNESS_KEY", ""
    ).strip() or "day-" + datetime.now(timezone.utc).strftime("%Y-%m-%d")


def _season_fields_freshness_key() -> str:
    """#1368: one admission day, one key — not an ISO week.

    A weekly key plus an "older than 7 days" admission gate cannot honour a
    rolling <= 7-day freshness contract (two consecutive-week captures drift
    past seven days apart).  The refresh lane admits a partition at a renewal
    interval below the contract instead, and the admission day's key makes
    every retry of that day a zero-byte no-op while a terminal manifest
    exists.  Values must stay distinct from "final", the ingest day keys and
    "repair-*".
    """
    return os.environ.get(
        "SOFASCORE_SEASON_FIELDS_FRESHNESS_KEY", ""
    ).strip() or "season-fields-" + datetime.now(timezone.utc).strftime(
        "%Y-%m-%d"
    )


def _player_freshness_key() -> str:
    return os.environ.get(
        "SOFASCORE_PLAYER_FRESHNESS_KEY", ""
    ).strip() or "week-" + datetime.now(timezone.utc).strftime("%G-W%V")


def prepare_workload_plan(
    *,
    dag_id: str,
    base_run_id: str,
    phase: str,
    competition_seasons: Sequence[CompetitionSeason],
    artifact_path: os.PathLike[str] | str,
    output_path: Optional[os.PathLike[str] | str] = None,
    raw_store_uri: Optional[str] = None,
    manifest_backend: Optional[str] = None,
    manifest_store=None,
    force_replace: bool = False,
    allow_inactive_season: bool = False,
    players_rotation_date: Optional[date] = None,
    players_force: bool = False,
    season_freshness_key: Optional[str] = None,
    season_evidence: str = "pages",
    explicit_match_ids: Optional[Sequence[str]] = None,
    recheck_match_ids: Optional[Sequence[str]] = None,
) -> Path:
    """Snapshot local work, sign it, and atomically persist one phase plan.

    ``season_evidence="bronze"`` (targets phase only) plans matches straight
    from the finished games in ``bronze.sofascore_schedule`` — the refresh
    lane's daily event feed — without season pages or a season-shape class:
    a pending season has no team pages and no measured team-count band.
    ``explicit_match_ids`` replaces schedule discovery for one history scope
    and signs the complete immutable list, including local replay-only targets.
    ``recheck_match_ids`` (#2768) signs an explicit subset of finished matches
    under ``force_replace=True`` (``repair-*``) for one post-maturity recheck.
    """

    if phase not in VALID_PHASES:
        raise ValueError(f"phase must be one of {sorted(VALID_PHASES)}")
    if season_evidence not in SEASON_EVIDENCE:
        raise ValueError(f"season_evidence must be one of {sorted(SEASON_EVIDENCE)}")
    if season_evidence == "bronze" and phase != "targets":
        raise ValueError("season_evidence=bronze is only valid for the targets phase")
    if explicit_match_ids is not None and recheck_match_ids is not None:
        raise ValueError("explicit_match_ids and recheck_match_ids are mutually exclusive")
    explicit_ids = None
    if explicit_match_ids is not None:
        explicit_ids = normalize_explicit_match_ids(explicit_match_ids)
        if phase != "targets" or season_evidence != "bronze":
            raise ValueError("explicit_match_ids requires targets with bronze evidence")
        if len(competition_seasons) != 1 or force_replace:
            raise ValueError("explicit_match_ids requires one scope without force_replace")
        scope_cap = _scope_max_matches()
        if scope_cap is not None and len(explicit_ids) > scope_cap:
            raise ValueError("explicit_match_ids exceeds SOFASCORE_SCOPE_MAX_MATCHES")
    recheck_ids = None
    if recheck_match_ids is not None:
        recheck_ids = normalize_explicit_match_ids(recheck_match_ids)
        if phase != "targets" or season_evidence != "bronze":
            raise ValueError("recheck_match_ids requires targets with bronze evidence")
        if len(competition_seasons) != 1 or not force_replace:
            raise ValueError("recheck_match_ids requires one scope with force_replace")
        scope_cap = _scope_max_matches()
        if scope_cap is not None and len(recheck_ids) > scope_cap:
            raise ValueError("recheck_match_ids exceeds SOFASCORE_SCOPE_MAX_MATCHES")
    signed_override_ids = explicit_ids if explicit_ids is not None else recheck_ids
    if not str(base_run_id).strip() or "::" in str(base_run_id):
        raise ValueError("base_run_id must be non-empty and cannot contain '::'")
    phase_run_id = f"{base_run_id}::{phase}"
    if season_freshness_key is not None and not str(
        season_freshness_key
    ).strip():
        raise ValueError("season_freshness_key cannot be blank")
    season_freshness = (
        str(season_freshness_key).strip()
        if season_freshness_key is not None
        else f"repair-{base_run_id}"
        if force_replace
        else _season_fields_freshness_key()
        if phase == "season_fields"
        else _season_freshness_key()
    )
    player_freshness = (
        f"repair-{base_run_id}" if force_replace else _player_freshness_key()
    )
    match_freshness = f"repair-{base_run_id}" if force_replace else "final"
    freshness_keys = {
        "season": season_freshness,
        "match": match_freshness,
        "player": player_freshness,
    }
    policy = _load_pinned_workload_policy(artifact_path)
    destination = (
        Path(output_path) if output_path else plan_path_for_run(dag_id, phase_run_id)
    )
    if destination.exists():
        existing = load_plan(destination)
        if (
            existing.dag_id != dag_id
            or existing.run_id != phase_run_id
            or existing.artifact_id != policy.artifact_id
        ):
            raise RuntimeError(
                "existing immutable workload plan has different provenance"
            )
        if signed_override_ids is not None:
            item = competition_seasons[0]
            allocations = allocations_for_partition(
                existing, league=item.league,
                canonical_season=_season_label(item.league, item.season), scope="match",
            )
            signed_ids = tuple(sorted(
                (target for allocation in allocations for target in target_ids(allocation)),
                key=int,
            ))
            expected_freshness_ok = (
                existing.freshness_key("match").startswith("repair-")
                if recheck_ids is not None
                else existing.freshness_key("match") == "final"
            )
            if signed_ids != signed_override_ids or not expected_freshness_ok:
                raise RuntimeError("existing immutable workload plan has different explicit match IDs")
        return destination
    target_order: list[str] = []
    runtime = build_capture_runtime(
        run_id=phase_run_id,
        task_id=f"prepare-{phase}",
        raw_store_uri=raw_store_uri,
        manifest_backend=manifest_backend,
        **({"manifest_store": manifest_store} if manifest_store is not None else {}),
    )
    catalog = SofaScoreCatalog.load()
    from utils.medallion_config import (
        get_active_season,
        get_season_team_count,
        is_single_year_competition,
    )

    workloads: list[PartitionWorkload] = []
    incomplete_partitions: list[str] = []
    considered_partitions = 0
    max_pages = int(os.environ.get("SOFASCORE_SEASON_MAX_PAGES", "50"))
    club_league_count = sum(
        1 for item in competition_seasons if not is_single_year_competition(item.league)
    )
    for item in competition_seasons:
        tournament = catalog.competition(item.league)
        if not tournament.capture_allowed:
            raise RuntimeError(f"{item.league} is not capture-eligible")
        canonical = _season_label(item.league, item.season)
        if not allow_inactive_season:
            if (
                is_single_year_competition(item.league)
                and get_active_season(item.league) is None
            ):
                workloads.append(
                    PartitionWorkload(
                        item.league,
                        canonical,
                        tournament.unique_tournament_id,
                    )
                )
                continue
        if phase == "players" and not player_rotation_due(
            item.league,
            rotation_date=players_rotation_date,
            club_league_count=club_league_count,
            is_tournament=is_single_year_competition(item.league),
            force=players_force,
        ):
            # A league outside this week's cohort is dropped from the signed
            # plan entirely — no Trino/squad reads, and its capture task (which
            # the DAG's rotation gate short-circuits) would fail loudly on the
            # missing partition if it ever ran anyway.
            continue
        source_season = catalog.resolve_source_season(
            tournament.unique_tournament_id, canonical
        )
        if source_season is None:
            raise RuntimeError(
                f"{item.league} {canonical} has no discovered SofaScore season"
            )
        # #1357: one manifest SELECT for the whole scope; every later
        # per-endpoint read of this scope is answered from memory.
        preload_manifest_scope(
            runtime.manifest_store,
            tournament.unique_tournament_id,
            source_season.season_id,
        )
        drop_reason = None
        season_plan = None
        fields_only = phase == "season_fields"
        if fields_only or season_evidence == "pages":
            try:
                # #1368: the fields phase plans ONLY the four normalized
                # season endpoints on its own admission-day key.  Dispatching
                # it before the generic branch keeps unrelated schedule or
                # referee evidence from failing a cheap renewal.
                season_plan = (
                    plan_season_fields_partition(
                        runtime.raw_store,
                        runtime.manifest_store,
                        source_tournament_id=tournament.unique_tournament_id,
                        source_season_id=source_season.season_id,
                        freshness_key=season_freshness,
                        paid_proxy=True,
                    )
                    if fields_only
                    else plan_season_partition(
                        runtime.raw_store,
                        runtime.manifest_store,
                        source_tournament_id=tournament.unique_tournament_id,
                        source_season_id=source_season.season_id,
                        freshness_key=season_freshness,
                        event_freshness_key="final",
                        paid_proxy=True,
                        max_pages=max_pages,
                    )
                )
            except SeasonPlanningError as exc:
                # A defect in ONE league's stored state (schema-rejected raw,
                # a canonicalised referee without slug evidence #1081, an
                # aggregate tournament past max_pages) must not cost every
                # other league its plan — the 2026-08-20 shape one layer up.
                # Only the planner's own verdict is isolated; config and
                # Trino errors are systemic and still fail the phase.
                drop_reason = f"season planning failed: {exc}"
            # The class is keyed by the season's byte-driving shape, not by
            # the tournament: format comes from the discovered registry
            # season, the team-count band from competitions.yaml.  An
            # unconfigured season raises MedallionConfigError here and fails
            # the phase — a silently skipped league is exactly the fail-open
            # we refuse.  #1368 signs the fields capture under the SAME
            # measured season class: its four endpoints are a subset of the
            # class's static endpoints, so the signed byte ceiling stays an
            # upper bound of what the phase can spend.
            shape = production_season_shape(
                season_format=source_season.format,
                team_count_band=team_count_band(
                    get_season_team_count(item.league, canonical)
                ),
                max_pages_per_direction=max_pages,
            )
        # Only leagues that actually reach this point are candidates for the
        # plan: inactive competitions and leagues outside this week's rotation
        # already skipped above and must not dilute the all-dropped guard.
        considered_partitions += 1
        if phase in {"season", "season_fields"} and season_plan is not None:
            workloads.append(
                PartitionWorkload(
                    item.league,
                    canonical,
                    tournament.unique_tournament_id,
                    season_workload=SeasonWorkload(
                        tournament.unique_tournament_id,
                        source_season.season_id,
                        shape,
                        pending=bool(season_plan.missing_raw_keys) or force_replace,
                        # #1368: a fields-only renewal never signs a schedule
                        # chunk; its allocation unit stays the scope identity.
                        schedule_chunk=(
                            None
                            if fields_only
                            else getattr(season_plan, "schedule_chunk", None)
                        ),
                    ),
                )
            )
            continue
        if season_plan is not None:
            # Two different signals, both required. Missing raw is "we never
            # fetched it"; an incomplete plan is "we fetched it but the
            # manifest never reached a terminal state" — the shape of a
            # capture that died AFTER writing raw, which is exactly how a
            # league fails in production. Referee profiles are captured with
            # the season but are an attribute of the match, not season
            # evidence, and they only become discoverable AFTER the match
            # phase, so both phases use the referee-tolerant view of both
            # signals (a profile stuck on 410/403 or a canonicalised id
            # otherwise drops the league's matches every day).
            blocking_missing = tuple(
                key
                for key in season_plan.missing_raw_keys
                if key.endpoint != REFEREE_PROFILE_ENDPOINT
            )
            if blocking_missing:
                drop_reason = f"{len(blocking_missing)} missing raw keys"
            elif not season_plan.match_phase_ready:
                drop_reason = "season manifest is not terminal"
            elif phase == "players" and season_plan.player_universe_evidence_gaps:
                # Proceed with the available universe (scheduled + participant
                # + match evidence) and emit an explicit source-incompleteness
                # marker so source /teams omissions do not loop forever.
                print(
                    f"SofaScore players plan notes source-incomplete participants "
                    f"for {item.league} {canonical}: "
                    + "; ".join(season_plan.player_universe_evidence_gaps),
                    file=sys.stderr,
                )
        if drop_reason is not None:
            # A league whose season raw is still incomplete simply has nothing
            # to capture yet — it resumes on the next run. Failing the phase
            # here made ONE stuck league cost every other league its details:
            # on 2026-08-20 FRA-Ligue 1/2 died on a season defect and all
            # fourteen leagues went upstream_failed. Plan it clean-empty (the
            # shape already used for an out-of-window competition) instead.
            # At 1504 tournaments an all-or-nothing plan means zero details
            # every single day.
            incomplete_partitions.append(f"{item.league}={canonical}")
            print(
                f"SofaScore {phase} plan drops {item.league} {canonical}: "
                f"{drop_reason}",
                file=sys.stderr,
            )
            workloads.append(
                PartitionWorkload(
                    item.league,
                    canonical,
                    tournament.unique_tournament_id,
                )
            )
            continue
        # #1358/#1359: a refresh scope with a match ceiling spends its window
        # by deadline, so it reads the deadlines along with the ids.
        scope_cap = _scope_max_matches() if phase == "targets" else None
        deadlines: dict[str, Optional[int]] = {}
        if signed_override_ids is not None:
            matches = set(signed_override_ids)
        elif scope_cap is not None:
            deadlines = _finished_match_deadlines(
                item.league, canonical, source_season.season_id
            )
            matches = set(deadlines)
        else:
            matches = _finished_match_ids(item.league, canonical, source_season.season_id)
        def event_specs(target_id: str):
            return tuple(
                build_event_spec(
                    source_tournament_id=tournament.unique_tournament_id,
                    source_season_id=source_season.season_id,
                    target_id=target_id,
                    endpoint=endpoint,
                    freshness_key=match_freshness,
                    paid_proxy=True,
                    allow_not_supported_404=(recheck_ids is not None),
                )
                for endpoint in EVENT_PATHS
            )

        # Sign the full explicit universe, including terminal and replay-only
        # targets absent from schedule. Runtime resumes endpoints normally.
        pending_matches = (
            signed_override_ids if signed_override_ids is not None
            else _pending_targets(runtime, matches, event_specs)
        )
        if phase == "targets":
            if scope_cap is not None and signed_override_ids is None:
                pending_matches = _cap_pending_matches(
                    _deadline_order(
                        pending_matches,
                        deadlines,
                        datetime.now(timezone.utc).timestamp(),
                        os.environ.get("SOFASCORE_SCOPE_DEBT_ONLY", "").strip() == "1",
                    ),
                    scope_cap,
                )
                target_order.extend(pending_matches)
            # This snapshot is intentionally match-only.  Player evidence is
            # not stable until every match allocation has committed Bronze.
            workloads.append(
                PartitionWorkload(
                    item.league,
                    canonical,
                    tournament.unique_tournament_id,
                    pending_match_ids=pending_matches,
                )
            )
            continue

        if pending_matches:
            raise PlayerEvidenceNotReady(
                f"{item.league} match raw/manifest is incomplete; "
                "players cannot be planned"
            )
        registered = set(squad_player_ids(runtime.raw_store, season_plan))
        observed = _observed_player_ids(item.league, canonical)
        universe = tuple(sorted(registered | observed, key=int))
        if not universe and matches:
            if _manifest_confirms_no_players(
                runtime,
                source_tournament_id=tournament.unique_tournament_id,
                source_season_id=source_season.season_id,
                match_ids=matches,
                match_freshness=match_freshness,
            ):
                raise SourceHasNoPlayers(
                    f"{item.league} has no player evidence in SofaScore squads or finished matches"
                )
            # Finished matches with unverified or non-empty lineup manifest mean
            # evidence was lost; fail closed rather than silently skipping.
            raise RuntimeError(
                f"{item.league} player universe is empty after squads and matches"
            )

        def player_specs(target_id: str):
            return tuple(
                build_player_spec(
                    source_tournament_id=tournament.unique_tournament_id,
                    source_season_id=source_season.season_id,
                    target_id=target_id,
                    endpoint=endpoint,
                    freshness_key=player_freshness,
                    paid_proxy=True,
                )
                for endpoint in PLAYER_PATHS
            )

        workloads.append(
            PartitionWorkload(
                item.league,
                canonical,
                tournament.unique_tournament_id,
                player_universe_ids=universe,
                pending_player_ids=_pending_targets(runtime, universe, player_specs),
            )
        )
    # Isolating one stuck league must not turn into a silent empty run: if
    # NOTHING could be planned, that is a systemic outage, not pagination noise.
    if incomplete_partitions and len(incomplete_partitions) == considered_partitions:
        message = (
            f"every SofaScore partition was dropped from the {phase} plan — "
            "season raw is incomplete for "
            + ", ".join(incomplete_partitions)
        )
        if phase == "players":
            # For the players phase this is "not yet", not "broken": its plan
            # has no work until every match allocation committed Bronze, so
            # the scope defers green instead of failing (#1374).
            raise PlayerEvidenceNotReady(message)
        raise RuntimeError(message)
    plan = build_partitioned_plan(
        policy,
        dag_id=dag_id,
        run_id=phase_run_id,
        freshness_keys=freshness_keys,
        partitions=workloads,
    )
    written = write_plan(destination, plan)
    # #1359: the signed plan groups targets by id; the runner takes the
    # deadline order from beside it (``order_allocations``).
    write_target_order(written, target_order)
    return written


def main(argv=None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dag-id", default="dag_ingest_sofascore")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--phase", required=True, choices=sorted(VALID_PHASES))
    parser.add_argument(
        "--competition-season",
        action="append",
        required=True,
        help="LEAGUE=CANONICAL_SEASON; repeat for every enabled competition",
    )
    parser.add_argument(
        "--artifact",
        default=os.environ.get("SOFASCORE_PROXY_BUDGET_ARTIFACT", ""),
        help="static SofaScore workload policy (schema v4) mounted for this run",
    )
    parser.add_argument("--output")
    parser.add_argument("--raw-store-uri")
    parser.add_argument("--manifest-backend")
    parser.add_argument("--force-replace", action="store_true")
    parser.add_argument("--allow-inactive-season", action="store_true")
    parser.add_argument(
        "--players-rotation-date",
        help=(
            "Run boundary as YYYY-MM-DD or a full ISO datetime (the master "
            "data-interval end the rotation gate uses); its week selects the "
            "club cohort of the players phase. Omitted = no rotation (every "
            "league is due)."
        ),
    )
    parser.add_argument(
        "--players-force",
        action="store_true",
        help="Plan every league's players regardless of the weekly rotation.",
    )
    parser.add_argument(
        "--season-evidence",
        choices=sorted(SEASON_EVIDENCE),
        default="pages",
        help=(
            "Where the targets phase takes its schedule evidence from: the "
            "captured season pages (default) or the finished games already in "
            "bronze.sofascore_schedule (refresh lane; no season pages needed)."
        ),
    )
    args = parser.parse_args(argv)
    if not args.artifact:
        parser.error("--artifact or SOFASCORE_PROXY_BUDGET_ARTIFACT is required")
    rotation_date = None
    if args.players_rotation_date:
        rotation_date = _parse_rotation_boundary(args.players_rotation_date)
        if rotation_date is None:
            parser.error(
                "--players-rotation-date must be YYYY-MM-DD or an ISO datetime"
            )
    pairs = []
    for token in args.competition_season:
        if "=" not in token:
            parser.error("--competition-season must be LEAGUE=SEASON")
        league, season = token.rsplit("=", 1)
        pairs.append(CompetitionSeason(league.strip(), season.strip()))
    path = prepare_workload_plan(
        dag_id=args.dag_id,
        base_run_id=args.run_id,
        phase=args.phase,
        competition_seasons=pairs,
        artifact_path=args.artifact,
        output_path=args.output,
        raw_store_uri=args.raw_store_uri,
        manifest_backend=args.manifest_backend,
        force_replace=args.force_replace,
        allow_inactive_season=args.allow_inactive_season,
        players_rotation_date=rotation_date,
        players_force=args.players_force,
        season_evidence=args.season_evidence,
    )
    print(path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
