"""Durable newest-first planning state for the SofaScore all-men campaign."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import tempfile
import time
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Collection, Iterable, Mapping, Sequence

from scrapers.sofascore.denominator import Denominator, load_denominator
from scrapers.sofascore.workload_plan import (
    WorkloadPlanError,
    production_season_shape,
    season_workload_class,
    team_count_band,
)

try:
    import fcntl
except ImportError:  # pragma: no cover - production is Linux
    fcntl = None


logger = logging.getLogger(__name__)

STATE_SCHEMA_VERSION = 1
FAILURES_SCHEMA_VERSION = 1
DEFAULT_FIRST_START_YEAR = 2025
DEFAULT_MAX_SCOPE_ATTEMPTS = 3
# How long a parked scope waits before it is worth ONE more attempt.  Parking
# holds the deeper seasons of its tournament on purpose, and the only thing
# that used to clear a park was a validated success of the parked scope itself
# — which a parked scope can never have, because it is never planned.  So a
# tournament whose newest season failed three times lost its ENTIRE older
# history, permanently and silently: seven tournaments were already in that
# state in the live campaign on 2026-08-26 (code review of PR #1216).  A
# cooldown makes the park a pause instead of a grave: one retry per window, and
# a scope that fails again is parked again for another window, so a genuinely
# broken season still cannot loop on paid traffic.
DEFAULT_PARK_COOLDOWN_HOURS = 24
# A scope that failed ``max_scope_attempts`` times IN A ROW at zero source
# requests with the same reason is not unlucky, it is deterministic: the same
# stored raw replays into the same error for free, and a park only thinned
# that to once a day (291:84027 — 25 attempts, #1351, урок 101).  Such a scope
# is quarantined and does not block deeper seasons. Season mismatches wait
# for a relevant mapping/contract change; other errors get one attempt per
# release. A manual lift removes the entry from failures.json.
QUARANTINE_REASON_CHARS = 200
UNKNOWN_RELEASE = "unknown"
# #1358: only an upper bound on the number of scopes; the 2 h window decides
# how many actually go (a small-scope queue must be able to fill it: the 2 h
# window over the smallest scope's estimate, 7200 / 60 s, is 120 scopes).
DEFAULT_REFRESH_BATCH_SIZE = 128
# #1359: ``deadline`` for every scheduled slot; ``backlog`` (manual conf) plans
# only the seasons without an open deadline.
REFRESH_QUEUE_MODES = frozenset({"deadline", "backlog"})
DEFAULT_REFRESH_RESULT_DIR = "/opt/airflow/runtime/sofascore/all-men/refresh-results"
# #1358: a refresh scope is sized by its own volume, not by the worst case of
# the slowest one.  Measured on the refresh lane 29-30.09 (Camoufox v152, 56
# scopes of 1-16 matches): a scope task takes ~33 s plus ~12 s a match.  The
# old 180 s + 25 s (20-25.09, the v135 browser) planned 28 scopes into the 2 h
# window that really ran 28-34 min of it — 16 of them at one match.  15 s and
# 45 s keep a margin over the measurement; a scope that runs slower than its
# estimate still stops ``partial`` at its own deadline.
DEFAULT_REFRESH_SECONDS_PER_MATCH = 15
# Browser warm-up, Trino plan probes and the final MERGE of one scope.
REFRESH_SCOPE_OVERHEAD_SECONDS = 45
# A scope that does not fit the rest of the window whole is sliced; a slice
# thinner than this is not worth its warm-up and closes the batch.
REFRESH_MIN_SLICE_MATCHES = 20
# One task never runs longer than this, whatever its estimate says.
REFRESH_MAX_SCOPE_TIMEOUT_SECONDS = 2 * 3600
# The runner stops taking allocations this long before its timeout, and an
# allocation (``match_batch_25`` of the signed policy: up to 25 matches) may
# start only if it fits at twice its estimate (``run_sofascore_scraper``:
# ``SCOPE_STOP_MARGIN_SECONDS``, ``ALLOCATION_OVERRUN_FACTOR``).  The timeout
# leaves that room over the estimate for the last allocation of the scope.
REFRESH_RUNNER_STOP_MARGIN_SECONDS = 300
REFRESH_ALLOCATION_MATCHES = 25
REFRESH_ALLOCATION_OVERRUN_FACTOR = 2
# #2117: a deadline missed this recently is fresh debt.  While there is any, the
# open tier of a deadline plan leaves this part of the window to the debt tier:
# 31.10-02.11 the open tier of 107-163 seasons took 7065-7170 s of the 7200 s
# window in six plans running, and no missed deadline was re-collected.
REFRESH_FRESH_DEBT_SECONDS = 48 * 3600
REFRESH_DEBT_RESERVE_SECONDS = 1800
# #1374: the players lane replays the history lane's closed scopes for player
# profiles; it never runs inside the history lane's own batch.
DEFAULT_PLAYERS_BATCH_SIZE = 9
DEFAULT_PLAYERS_RESULT_DIR = "/opt/airflow/runtime/sofascore/all-men/players-results"


def refresh_timeout_headroom(seconds_per_match: int) -> int:
    """Seconds a scope's timeout keeps over its estimate (Astra #1358 r2)."""

    return (
        REFRESH_ALLOCATION_MATCHES
        * seconds_per_match
        * (REFRESH_ALLOCATION_OVERRUN_FACTOR - 1)
        + REFRESH_RUNNER_STOP_MARGIN_SECONDS
    )


def late_recheck_min_timeout_s(
    match_count: int,
    seconds_per_match: int = DEFAULT_REFRESH_SECONDS_PER_MATCH,
) -> int:
    """Minimum scope timeout so allocation 0 fits run_sofascore_scraper's stop margin (#2768)."""
    first_batch = max(1, min(int(match_count), REFRESH_ALLOCATION_MATCHES))
    return (
        REFRESH_RUNNER_STOP_MARGIN_SECONDS
        + REFRESH_SCOPE_OVERHEAD_SECONDS
        + first_batch * int(seconds_per_match) * REFRESH_ALLOCATION_OVERRUN_FACTOR
        + 60
    )


def late_recheck_recommended_timeout_s(
    match_count: int,
    seconds_per_match: int = DEFAULT_REFRESH_SECONDS_PER_MATCH,
) -> int:
    """Recommended scope timeout covering all allocations plus runner stop margin (#2768)."""
    n = max(1, int(match_count))
    estimate = REFRESH_SCOPE_OVERHEAD_SECONDS + n * int(seconds_per_match)
    return max(
        late_recheck_min_timeout_s(n, seconds_per_match),
        int(estimate * 1.5) + REFRESH_RUNNER_STOP_MARGIN_SECONDS + 60,
    )
# Per-match byte ceiling of the SIGNED workload policy (``match_batch_25_*``:
# ``hard_task_bytes`` 1 233 561 for 25 matches).  The policy file is signed and
# is not edited here; the ceiling is derived from its own number.
REFRESH_BYTES_PER_MATCH = 1_233_561 // 25


@dataclass(frozen=True)
class SeasonTarget:
    """One refresh target and the Bronze partition it writes into."""

    tournament_id: int
    season_id: int
    league: str
    canonical_season: str

    @property
    def pair(self) -> tuple[int, int]:
        return (self.tournament_id, self.season_id)

    @property
    def partition(self) -> tuple[str, str]:
        return (self.league, self.canonical_season)


def _coerce_refresh_id(value: Any) -> int | None:
    """Return a non-boolean integer identifier, or ``None`` when malformed."""

    if isinstance(value, bool):
        return None
    try:
        identifier = int(value)
    except (TypeError, ValueError, OverflowError):
        return None
    if isinstance(value, float) and not value.is_integer():
        return None
    return identifier


def _refresh_snapshot_tournaments(
    snapshot: Mapping[str, Any],
) -> list[tuple[int, str, list[Any]]]:
    """Return ready refresh records, logging and skipping malformed entries."""

    tournaments = snapshot.get("tournaments", ())
    if not isinstance(tournaments, list):
        logger.warning("invalid refresh snapshot tournaments; expected a list")
        return []
    ready: list[tuple[int, str, list[Any]]] = []
    for tournament in tournaments:
        if not isinstance(tournament, Mapping):
            logger.warning("invalid refresh snapshot tournament; skipped")
            continue
        if tournament.get("metadata_status") != "ready":
            continue
        tournament_id = _coerce_refresh_id(tournament.get("unique_tournament_id"))
        capture_key = tournament.get("capture_key")
        seasons = tournament.get("seasons")
        if tournament_id is None or not capture_key or not isinstance(seasons, list):
            logger.warning("invalid refresh snapshot ready tournament; skipped")
            continue
        ready.append((tournament_id, str(capture_key), seasons))
    return ready


def _refresh_snapshot_seasons(
    tournament_id: int,
    seasons: list[Any],
    *,
    require_start_year: bool,
) -> list[tuple[Mapping[str, Any], int, int | None, str]]:
    """Return usable refresh seasons, logging and skipping malformed entries."""

    usable: list[tuple[Mapping[str, Any], int, int | None, str]] = []
    for season in seasons:
        if not isinstance(season, Mapping):
            logger.warning(
                "invalid refresh snapshot season for tournament %s; skipped",
                tournament_id,
            )
            continue
        if str(season.get("metadata_status") or "pending") == "excluded":
            continue
        season_id = _coerce_refresh_id(season.get("source_season_id"))
        canonical = season.get("canonical_season")
        start_year = season.get("start_year")
        if (
            season_id is None
            or not canonical
            or (
                require_start_year
                and (isinstance(start_year, bool) or not isinstance(start_year, int))
            )
        ):
            logger.warning(
                "invalid refresh snapshot season for tournament %s; skipped",
                tournament_id,
            )
            continue
        usable.append((
            season,
            season_id,
            start_year if isinstance(start_year, int) else None,
            str(canonical),
        ))
    return usable


def current_season_targets(
    snapshot: Mapping[str, Any],
    exclude_tournament_ids: frozenset[int],
    denominator: Denominator | None = None,
    *,
    debt_partitions: Collection[tuple[str, str]] = (),
) -> list[SeasonTarget]:
    """Newest season plus explicitly requested debt seasons of ready tournaments.

    The order is stable so callers walk a fixed sequence.  An ``excluded``
    season is never a target; a tournament whose seasons are all excluded is
    skipped.  Ties retain the first matching season in snapshot order.  A
    tournament with denominator ``queue_priority 0`` (esoccer, student;
    #1353) is never a target.
    """

    denominator = load_denominator() if denominator is None else denominator
    targets: list[SeasonTarget] = []
    for tournament_id, capture_key, seasons in _refresh_snapshot_tournaments(snapshot):
        if tournament_id in exclude_tournament_ids:
            continue
        if denominator.queue_priority(tournament_id) == 0:
            continue
        newest: tuple[int, SeasonTarget] | None = None
        for _season, season_id, start_year, canonical in _refresh_snapshot_seasons(
            tournament_id, seasons, require_start_year=True
        ):
            if start_year is None:  # Guard the dynamic helper contract.
                continue
            if (capture_key, canonical) in debt_partitions:
                targets.append(SeasonTarget(
                    tournament_id=tournament_id, season_id=season_id,
                    league=capture_key, canonical_season=canonical,
                ))
            if newest is None or start_year > newest[0]:
                newest = (
                    start_year,
                    SeasonTarget(
                        tournament_id=tournament_id,
                        season_id=season_id,
                        league=capture_key,
                        canonical_season=canonical,
                    ),
                )
        if newest is not None and newest[1] not in targets:
            targets.append(newest[1])
    targets.sort(key=lambda target: target.pair)
    return targets


def current_release(environ: Mapping[str, str] | None = None) -> str:
    """The running release: sha8 of ``SOFASCORE_RELEASE_ROOT`` or ``unknown``.

    Delivery pins ``/opt/sofascore/releases/release-<sha8>``; its basename is
    what a quarantine is bound to.
    """

    root = str((os.environ if environ is None else environ).get(
        "SOFASCORE_RELEASE_ROOT"
    ) or "").strip().rstrip("/")
    name = os.path.basename(root)
    if name.startswith("release-"):
        name = name[len("release-"):]
    return name or UNKNOWN_RELEASE


def read_scope_outcome(result_path: str | Path | None) -> tuple[str, int | None]:
    """Reason class and source requests of one failed attempt (#1351).

    Read from the scope-cycle result the task wrote: the first ``errors[]``
    line up to its ``; attempts: [`` tail (the final cause, as the watchdog
    classifier reads it) and the sum of the phases' ``source_request_count``
    (``request_count`` where a failure report has only that).  An unreadable
    result is an unknown outcome: ``None`` never extends a no-traffic streak.
    """

    try:
        result = json.loads(Path(str(result_path)).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return "scope result is unreadable", None
    if not isinstance(result, Mapping):
        return "scope result is unreadable", None
    errors = result.get("errors") or []
    reason = str(errors[0]) if errors else "scope result has no errors[]"
    reason = (reason.splitlines() or [""])[0]
    reason = reason.split("; attempts: [", 1)[0]
    counts = [
        phase.get("source_request_count", phase.get("request_count"))
        for phase in result.get("phases") or []
        if isinstance(phase, Mapping)
    ]
    counts = [int(value) for value in counts if value is not None]
    return reason, (sum(counts) if counts else None)


def read_scope_rejects(result_path: str | Path | None) -> int:
    """Endpoints a green scope journaled as rejects instead of publishing (#1352).

    Sum of the phases' ``rejected_endpoints`` in the scope-cycle result; an
    unreadable result counts as 0 (nothing to replay is known).
    """

    try:
        result = json.loads(Path(str(result_path)).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return 0
    if not isinstance(result, Mapping):
        return 0
    total = 0
    for phase in result.get("phases") or []:
        if isinstance(phase, Mapping):
            try:
                total += int(phase.get("rejected_endpoints") or 0)
            except (TypeError, ValueError):
                continue
    return total


def rejects_await_release(attempts: Mapping[str, Any], release: str) -> bool:
    """A completed scope with journaled rejects gets ONE free replay per release.

    ``completed_rejected_endpoints`` > 0 and the last attempt was on another
    release: the new release may carry the parser/contract fix, and the
    replay reads raw only. Same release -> wait (no replay every cycle).
    """

    try:
        rejected = int(attempts.get("completed_rejected_endpoints") or 0)
    except (TypeError, ValueError):
        return False
    return rejected > 0 and attempts.get("last_release") != release


# Bump only when season identity validation/selection changes, not each release.
SEASON_ALIGNMENT_CONTRACT_VERSION = 1


def season_alignment_identity(tournament_id: int, season: Mapping[str, Any]) -> str:
    """Identity of the inputs that can repair a deterministic season mismatch."""
    return hashlib.sha256(json.dumps({
        "contract": SEASON_ALIGNMENT_CONTRACT_VERSION,
        "tournament_id": int(tournament_id),
        "source_season_id": int(season["source_season_id"]),
        "canonical_season": str(season["canonical_season"]),
        "season_format": str(season.get("season_format") or ""),
    }, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _quarantine_applies(attempts: Mapping[str, Any], release: str,
                        season_identity: str) -> bool:
    if "season_mismatch:" in str(attempts.get("last_reason") or ""):
        # Legacy records get one attempt to establish their input identity.
        return attempts.get("season_alignment_identity") == season_identity
    return attempts.get("last_release") == release


def is_quarantined_record(attempts: Mapping[str, Any], max_scope_attempts: int) -> bool:
    """Failure record whose no-traffic streak reached the attempt ceiling."""

    return int(attempts.get("streak_no_traffic", 0) or 0) >= max_scope_attempts


def park_has_cooled(
    attempts: Mapping[str, Any],
    moment: datetime,
    cooldown_hours: int = DEFAULT_PARK_COOLDOWN_HOURS,
) -> bool:
    """True when a parked scope has waited long enough for one more attempt.

    A record without a readable ``last_at`` stays parked: guessing "long ago"
    from a missing timestamp would unpark everything at once.
    """

    if cooldown_hours <= 0:
        return False
    try:
        last_at = datetime.fromisoformat(str(attempts.get("last_at") or ""))
    except ValueError:
        return False
    if last_at.tzinfo is None:
        last_at = last_at.replace(tzinfo=timezone.utc)
    return moment - last_at >= timedelta(hours=cooldown_hours)


class CampaignPlanningError(ValueError):
    """The frozen campaign cannot produce a safe next capture batch."""


def env_int(name: str, default: int | None, lo: int, hi: int) -> int | None:
    """Read an integer knob at DAG parse; anything set but invalid fails closed."""

    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError:
        value = None
    if value is None or not lo <= value <= hi:
        raise ValueError(f"{name} must be an integer in [{lo}, {hi}], got {raw!r}")
    return value


def _canonical_json(value: object) -> bytes:
    return json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")


def _snapshot_digest(snapshot: Mapping[str, Any]) -> str:
    unsigned = dict(snapshot)
    unsigned.pop("snapshot_id", None)
    return hashlib.sha256(_canonical_json(unsigned)).hexdigest()


def campaign_scope_key(
    campaign_id: str, tournament_id: int, source_season_id: int
) -> str:
    return f"{campaign_id}:{int(tournament_id)}:{int(source_season_id)}"


def plan_historical_batch(
    snapshot: Mapping[str, Any],
    *,
    completed: Iterable[str],
    batch_size: int = 1,
    first_start_year: int = DEFAULT_FIRST_START_YEAR,
    snapshot_path: str = "/opt/airflow/runtime/sofascore/all-men/snapshot.json",
    policy_path: str = "/opt/airflow/configs/sofascore/all_mens_campaign.json",
    result_dir: str = "/opt/airflow/logs/sofascore-all-men/results",
    workload_artifact: str = (
        "/opt/airflow/runtime/sofascore/proxy_budget_canary.json"
    ),
    dag_run_id: str = "manual",
    authorized_season_classes: Iterable[str] | None = None,
    task_env: Mapping[str, str] | None = None,
    failures: Mapping[str, Mapping[str, Any]] | None = None,
    max_scope_attempts: int = DEFAULT_MAX_SCOPE_ATTEMPTS,
    park_cooldown_hours: int = DEFAULT_PARK_COOLDOWN_HOURS,
    moment: datetime | None = None,
    release: str | None = None,
    denominator: Denominator | None = None,
    history_inventory: Mapping[str, Any] | None = None,
    controller_path: str | Path | None = None,
    history_slots: int | None = None,
    history_deadline: str | None = None,
) -> list[dict[str, str]]:
    """Select a bounded batch: every tournament's newest season, then deeper.

    ``denominator`` (default: ``load_denominator()``, #1353) filters and
    orders the snapshot: a tournament with ``queue_priority 0`` (esoccer,
    student) is never planned, and every core (``1``) scope of every depth
    ranks before any disputed (``9``) one.

    Candidates inside the allowed waves (``start_year <= first_start_year``)
    are ranked by ``(queue_priority, depth, -start_year, tournament_id)``
    where ``depth`` is
    the season's position in the tournament's newest-first season list. A
    pending season is skipped (it still blocks the deeper seasons of its
    tournament); its metadata is enriched by the refresh DAG's
    ``enrich_season_metadata`` task (#1354), never by this plan. A
    season whose shape is not declared in the static workload policy is
    deferred and holds the deeper seasons of its tournament until the policy
    declares that shape.

    ``failures`` is the campaign's failure memory (see ``read_failures``): a
    scope with ``count >= max_scope_attempts`` is parked like a deferred one
    instead of retrying at the head of the queue forever.  The park expires
    after ``park_cooldown_hours`` and the scope gets ONE more attempt — see
    ``DEFAULT_PARK_COOLDOWN_HOURS`` for why a park may not be permanent.

    A scope whose ``streak_no_traffic`` reached ``max_scope_attempts`` is
    quarantined instead (see ``QUARANTINE_REASON_CHARS``): not planned while
    its relevant season mapping/validation contract is unchanged for
    ``season_mismatch``, or its release is unchanged for other failures.
    Its tournament's deeper seasons are planned past it.

    ``task_env`` is the lane's own environment (gateway URL, rate limit) and
    is forwarded verbatim to every planned task; campaign keys win over it.
    """

    if history_inventory is not None:
        if controller_path is None:
            raise CampaignPlanningError("history controller_path is required")
        from scrapers.sofascore.history_controller import plan
        return plan(
            snapshot, inventory=history_inventory, checkpoint_path=controller_path,
            completed=completed, batch_size=batch_size, snapshot_path=snapshot_path,
            policy_path=policy_path, result_dir=result_dir, workload_artifact=workload_artifact,
            dag_run_id=dag_run_id, authorized_season_classes=authorized_season_classes,
            task_env=task_env, failures=failures, max_scope_attempts=max_scope_attempts,
            moment=moment, release=release, denominator=denominator, slot_count=history_slots, run_deadline=history_deadline,
        )

    moment = moment or datetime.now(timezone.utc)
    release = current_release() if release is None else str(release)
    lane_env = {str(key): str(value) for key, value in (task_env or {}).items()}
    if isinstance(batch_size, bool) or not isinstance(batch_size, int) or batch_size < 1:
        raise CampaignPlanningError("batch_size must be a positive integer")
    if (
        isinstance(max_scope_attempts, bool)
        or not isinstance(max_scope_attempts, int)
        or max_scope_attempts < 1
    ):
        raise CampaignPlanningError("max_scope_attempts must be a positive integer")
    snapshot_id = str(snapshot.get("snapshot_id") or "")
    if not snapshot_id or snapshot_id != _snapshot_digest(snapshot):
        raise CampaignPlanningError("campaign snapshot digest mismatch")
    campaign_id = str(snapshot.get("campaign_id") or "")
    if not campaign_id:
        raise CampaignPlanningError("campaign_id is missing")
    tournaments = snapshot.get("tournaments")
    if not isinstance(tournaments, list):
        raise CampaignPlanningError("campaign tournaments must be a list")
    completed_keys = {str(value) for value in completed}
    denominator = load_denominator() if denominator is None else denominator
    authorized: frozenset[str] | None = None
    if authorized_season_classes is not None:
        if isinstance(authorized_season_classes, Mapping):
            # #1245: this used to be a mapping of class -> measured tournament
            # ids, and a static policy carries none, so every ready scope was
            # deferred and the lane planned nothing.  A mapping still iterates
            # as its keys, which would make that regression silent; refuse it.
            raise CampaignPlanningError(
                "authorized_season_classes must be workload class names, "
                "not a mapping of measurement evidence"
            )
        authorized = frozenset(str(name) for name in authorized_season_classes)
    # (rank, kind, tournament, season); kind in ready/completed/pending/deferred
    ranked: list[
        tuple[tuple[int, int, int, int], str, Mapping[str, Any], Mapping[str, Any]]
    ] = []
    for tournament in tournaments:
        if not isinstance(tournament, Mapping):
            raise CampaignPlanningError("campaign tournament must be an object")
        tournament_status = str(tournament.get("metadata_status") or "pending")
        if tournament_status == "excluded":
            continue
        priority = denominator.queue_priority(int(tournament["unique_tournament_id"]))
        if priority == 0:
            continue
        seasons = tournament.get("seasons")
        if not isinstance(seasons, list):
            raise CampaignPlanningError("campaign seasons must be a list")
        chain: list[tuple[int, Mapping[str, Any]]] = []
        for season in seasons:
            if not isinstance(season, Mapping):
                raise CampaignPlanningError("campaign season must be an object")
            try:
                wave = int(season.get("start_year"))
            except (TypeError, ValueError) as exc:
                raise CampaignPlanningError("season start_year must be an integer") from exc
            if wave < 0 or wave > int(first_start_year):
                continue
            if str(season.get("metadata_status") or "pending") == "excluded":
                continue
            chain.append((wave, season))
        chain.sort(key=lambda item: -item[0])
        for depth, (wave, season) in enumerate(chain):
            status = str(season.get("metadata_status") or "pending")
            kind = "ready"
            if tournament_status != "ready" or status != "ready":
                kind = "pending"
            else:
                key = campaign_scope_key(
                    campaign_id,
                    int(tournament["unique_tournament_id"]),
                    int(season["source_season_id"]),
                )
                attempts = (failures or {}).get(key) or {}
                quarantine_record = is_quarantined_record(
                    attempts, max_scope_attempts
                )
                replay_rejects = key in completed_keys and rejects_await_release(
                    attempts, release
                )
                if key in completed_keys and not replay_rejects:
                    kind = "completed"
                elif quarantine_record and _quarantine_applies(
                    attempts, release,
                    season_alignment_identity(int(tournament["unique_tournament_id"]), season),
                ):
                    kind = "quarantined"
                    logger.warning(
                        "campaign scope %s quarantined after %s free identical "
                        "failures on release %s: %s",
                        key, attempts.get("streak_no_traffic"), release,
                        attempts.get("last_reason"),
                    )
                elif (
                    # Changed relevant inputs (or release for other errors)
                    # grant ONE attempt past the park; the same free outcome
                    # quarantines it again.
                    not quarantine_record
                    and int(attempts.get("count", 0)) >= max_scope_attempts
                    and not park_has_cooled(attempts, moment, park_cooldown_hours)
                ):
                    kind = "parked"
                    logger.warning(
                        "campaign scope %s parked after %s failed attempts "
                        "(last run %s)",
                        key, attempts.get("count"), attempts.get("last_run_id"),
                    )
                elif authorized is not None:
                    source_format = str(season.get("season_format") or "")
                    capture_format = {
                        "split_year": "split_year",
                        "single_year": "calendar_year",
                    }.get(source_format, source_format)
                    try:
                        shape = production_season_shape(
                            season_format=capture_format,
                            team_count_band=team_count_band(
                                season.get("team_count")
                            ),
                            max_pages_per_direction=50,
                        )
                        class_name = season_workload_class(shape)
                    except WorkloadPlanError:
                        class_name = ""
                    # The static policy authorizes every tournament of a
                    # declared shape; only an undeclared shape is deferred.
                    if class_name not in authorized:
                        kind = "deferred"
                if replay_rejects:
                    if kind == "ready":
                        logger.warning(
                            "campaign scope %s replays %s journaled rejected "
                            "endpoints from raw on release %s (last %s)",
                            key, attempts.get("completed_rejected_endpoints"),
                            release, attempts.get("last_release"),
                        )
                    else:
                        # Already published: a replay that cannot run now
                        # never blocks the tournament's deeper seasons.
                        kind = "completed"
            rank = (priority, depth, -wave, int(tournament["unique_tournament_id"]))
            ranked.append((rank, kind, tournament, season))
            if kind not in ("ready", "completed", "quarantined"):
                # Deeper seasons of this tournament wait behind the blocker.
                # A quarantined season is terminal and blocks nothing: one
                # dead season must not freeze a tournament's history (#1351).
                break
    ranked.sort(key=lambda item: item[0])
    planned: list[dict[str, str]] = []
    for _rank, kind, tournament, season in ranked:
        if kind in ("completed", "deferred", "parked", "quarantined", "pending"):
            # A pending season waits for the refresh lane's metadata
            # enrichment (#1354); it never serializes the history lane.
            continue
        planned.append(_scope_task_env(
            "capture",
            snapshot_id=snapshot_id,
            campaign_id=campaign_id,
            tournament_id=int(tournament["unique_tournament_id"]),
            season=season,
            lane_env=lane_env,
            snapshot_path=snapshot_path,
            policy_path=policy_path,
            result_dir=result_dir,
            workload_artifact=workload_artifact,
            dag_run_id=dag_run_id,
        ))
        if len(planned) == batch_size:
            break
    return planned


def _scope_task_env(
    action: str,
    *,
    snapshot_id: str,
    campaign_id: str,
    tournament_id: int,
    season: Mapping[str, Any],
    lane_env: Mapping[str, str],
    snapshot_path: str,
    policy_path: str,
    result_dir: str,
    workload_artifact: str,
    dag_run_id: str,
    part: str = "",
) -> dict[str, str]:
    """Environment of one scope-cycle task (history capture or refresh).

    ``part`` (#1359) tells apart a second task of the same scope in one
    DagRun (the refresh lane's ``debt`` scope): its own plan, run id and
    result files.
    """

    season_id = int(season["source_season_id"])
    scope_key = campaign_scope_key(campaign_id, tournament_id, season_id)
    suffix = f"--{part}" if part else ""
    safe_run = hashlib.sha256(
        f"{dag_run_id}:{scope_key}{':' + part if part else ''}".encode("utf-8")
    ).hexdigest()[:20]
    return {
        **lane_env,
        "PYTHONPATH": "/opt/airflow:/opt/airflow/dags",
        "SOFASCORE_CAMPAIGN_ACTION": action,
        "SOFASCORE_CAMPAIGN_SNAPSHOT": snapshot_path,
        "SOFASCORE_ALL_MENS_POLICY": policy_path,
        "SOFASCORE_EXPECTED_SNAPSHOT_ID": snapshot_id,
        "SOFASCORE_EXPECTED_CAMPAIGN_ID": campaign_id,
        "SOFASCORE_TOURNAMENT_ID": str(tournament_id),
        "SOFASCORE_SOURCE_SEASON_ID": str(season_id),
        "SOFASCORE_SEASON_ALIGNMENT_IDENTITY": season_alignment_identity(tournament_id, season),
        "SOFASCORE_CANONICAL_SEASON": str(season["canonical_season"]),
        "SOFASCORE_SCOPE_KEY": scope_key,
        "SOFASCORE_SCOPE_RESULT_PATH": str(Path(result_dir) / f"{safe_run}.json"),
        "SOFASCORE_SCOPE_OUTPUT_DIR": str(Path(result_dir) / safe_run),
        "SOFASCORE_WORKLOAD_ARTIFACT": workload_artifact,
        # The gateway ledger holds one immutable plan per run_id,
        # so scopes of one DagRun must not share it (batch > 1).
        # An Airflow retry keeps the same id and reuses the plan.
        "SOFASCORE_SCOPE_RUN_ID": (
            f"{dag_run_id}--{tournament_id}-{season_id}{suffix}"
        ),
    }


def plan_refresh_batch(
    snapshot: Mapping[str, Any],
    pending_partitions: Iterable[tuple[str, str, int, int | None]],
    *,
    queue_mode: str,
    batch_size: int = DEFAULT_REFRESH_BATCH_SIZE,
    exclude_tournament_ids: Iterable[int | str] = (),
    snapshot_path: str = "/opt/airflow/runtime/sofascore/all-men/snapshot.json",
    policy_path: str = "/opt/airflow/configs/sofascore/all_mens_campaign.json",
    result_dir: str = DEFAULT_REFRESH_RESULT_DIR,
    workload_artifact: str = (
        "/opt/airflow/runtime/sofascore/proxy_budget_canary.json"
    ),
    dag_run_id: str = "manual",
    task_env: Mapping[str, str] | None = None,
    denominator: Denominator | None = None,
    scope_budget_s: int | None = None,
    seconds_per_match: int = DEFAULT_REFRESH_SECONDS_PER_MATCH,
    debt_reserve_s: int = 0,
    now: float | None = None,
) -> list[dict[str, str]]:
    """Select a deadline-ordered refresh batch (#1359).

    ``pending_partitions`` are ``(league, season, pending_matches,
    min_open_deadline_ts[, open_deadline_matches, source_season_id,
    max_overdue_deadline_ts])`` rows from Bronze:
    ``SS-<id>`` partitions holding finished games that have no complete
    capture yet, with the nearest deadline (match end + 24 h,
    ``scrapers.sofascore.match_deadline``) that has not passed.  Each row is
    resolved against the snapshot (``capture_key`` -> tournament,
    ``canonical_season`` -> season); the
    configured leagues in ``exclude_tournament_ids`` belong to the daily
    ingest, an unknown partition or an excluded season is skipped with a log
    line (the scope cycle would refuse it anyway).  A pending season is
    accepted: the refresh lane runs the matches phase from Bronze evidence
    without season pages.  ``deadline`` plans the open-deadline matches first,
    nearest deadline first, then the debt (matches whose deadline has passed)
    with the most recently missed deadline first, then the smallest (#1751),
    in what is left of the window — a season with both runs its
    debt as a second scope (``--debt``, ``SOFASCORE_SCOPE_DEBT_ONLY``) after
    every urgent scope; ``backlog`` plans the debt of the seasons without an open
    deadline alone.  Inside each tier the
    denominator's ``queue_priority`` (#1353) ranks first: core before disputed
    buckets, and a ``0`` tournament (esoccer, student) is never planned.

    #1358: the batch holds as many scopes as their estimates fit into
    ``scope_budget_s`` (``None`` = no window, ``batch_size`` only).  A scope's
    estimate is its pending matches x ``seconds_per_match`` plus a fixed
    warm-up; the first scope that does not fit whole is sliced to what is
    left of the window, and a slice under ``REFRESH_MIN_SLICE_MATCHES``
    closes the batch.  Every scope carries its own ceilings in its env:
    ``SOFASCORE_SCOPE_MAX_MATCHES``, ``SOFASCORE_SCOPE_BYTE_CAP``,
    ``SOFASCORE_SCOPE_TIMEOUT_S`` (the task's execution timeout) and
    ``SOFASCORE_SCOPE_ESTIMATE_S``; a plan with a debt reserve (below) also
    ``SOFASCORE_REFRESH_DEBT_RESERVE_S``.

    #2117: while a ``deadline`` plan with a window has fresh core debt (a
    deadline missed less than ``REFRESH_FRESH_DEBT_SECONDS`` before ``now``)
    that its open scopes do not absorb, the open tier plans into the window
    minus a reserve: ``debt_reserve_s`` or that fresh debt's estimate, the
    smaller.  Its closing slice then closes only the open tier; the fresh debt
    runs first on what is left plus the reserve, the older debt only when no
    tier was cut (its scopes of seasons with open deadlines take only the
    passed ones).  Without a reserve the closing slice closes the batch.  An
    open scope also takes its own season's debt when that is at most one
    allocation (``REFRESH_ALLOCATION_MATCHES``); a bigger debt stays the
    season's ``--debt`` scope.
    """

    lane_env = {str(key): str(value) for key, value in (task_env or {}).items()}
    if (
        isinstance(seconds_per_match, bool)
        or not isinstance(seconds_per_match, int)
        or seconds_per_match < 1
    ):
        raise CampaignPlanningError("seconds_per_match must be a positive integer")
    if scope_budget_s is not None and (
        isinstance(scope_budget_s, bool)
        or not isinstance(scope_budget_s, int)
        or scope_budget_s < 1
    ):
        raise CampaignPlanningError("scope_budget_s must be a positive integer")
    if (
        isinstance(debt_reserve_s, bool)
        or not isinstance(debt_reserve_s, int)
        or debt_reserve_s < 0
        or (scope_budget_s is not None and debt_reserve_s >= scope_budget_s)
    ):
        raise CampaignPlanningError(
            "debt_reserve_s must be a non-negative integer under scope_budget_s"
        )
    if (
        isinstance(batch_size, bool)
        or not isinstance(batch_size, int)
        or batch_size < 1
    ):
        raise CampaignPlanningError("batch_size must be a positive integer")
    if queue_mode not in REFRESH_QUEUE_MODES:
        raise CampaignPlanningError(
            "queue_mode must be one of " + ", ".join(sorted(REFRESH_QUEUE_MODES))
        )
    snapshot_id = str(snapshot.get("snapshot_id") or "")
    if not snapshot_id or snapshot_id != _snapshot_digest(snapshot):
        raise CampaignPlanningError("campaign snapshot digest mismatch")
    campaign_id = str(snapshot.get("campaign_id") or "")
    if not campaign_id:
        raise CampaignPlanningError("campaign_id is missing")
    tournaments = snapshot.get("tournaments")
    if not isinstance(tournaments, list):
        raise CampaignPlanningError("campaign tournaments must be a list")
    denominator = load_denominator() if denominator is None else denominator
    # Campaign partitions are keyed ``SS-<unique_tournament_id>``.
    excluded_tournament_ids = frozenset(int(value) for value in exclude_tournament_ids)
    configured_keys = {f"SS-{value}" for value in excluded_tournament_ids}
    index: dict[tuple[str, str, int], tuple[int, Mapping[str, Any]]] = {}
    for tournament_id, capture_key, seasons in _refresh_snapshot_tournaments(snapshot):
        for season, _season_id, _start_year, canonical in _refresh_snapshot_seasons(
            tournament_id, seasons, require_start_year=False
        ):
            index[(capture_key, canonical, _season_id)] = (tournament_id, season)
    candidates: list[
        tuple[str, str, int, int | None, int, Mapping[str, Any], int, int, int | None]
    ] = []
    for row in pending_partitions:
        league, canonical, count, timestamp = row[:4]
        # ``open_deadline_matches``; a 4-column row counts every pending match
        # as open when it has a deadline.
        open_count = row[4] if len(row) > 4 else None
        league = str(league)
        canonical = str(canonical)
        if league in configured_keys:
            continue
        native_season = row[5] if len(row) > 5 else None
        overdue_ts = row[6] if len(row) > 6 else None
        if native_season is not None:
            entry = index.get((league, canonical, int(native_season)))
        else:
            # Old callers lack native identity: accept only an unambiguous map.
            matches = [value for key, value in index.items()
                       if key[:2] == (league, canonical)]
            entry = matches[0] if len(matches) == 1 else None
        if entry is None:
            logger.warning(
                "refresh partition %s/%s (%s pending) is not a ready snapshot "
                "season; skipped",
                league,
                canonical,
                count,
            )
            continue
        # Filtering is deliberately complete before timestamp normalization:
        # malformed data in a configured, unknown, or excluded partition cannot
        # poison an otherwise safe batch.
        normalized_timestamp = (
            timestamp
            if isinstance(timestamp, int) and not isinstance(timestamp, bool)
            else None
        )
        tournament_id, season = entry
        priority = denominator.queue_priority(tournament_id)
        if priority == 0:
            continue
        pending = max(1, int(count))
        if normalized_timestamp is None:
            open_matches = 0
        elif isinstance(open_count, int) and not isinstance(open_count, bool):
            open_matches = min(pending, max(1, open_count))
        else:
            open_matches = pending
        candidates.append(
            (
                league,
                canonical,
                pending,
                normalized_timestamp,
                tournament_id,
                season,
                priority,
                open_matches,
                overdue_ts
                if isinstance(overdue_ts, int) and not isinstance(overdue_ts, bool)
                else None,
            )
        )
    # #1359: tier 1 — the open-deadline matches of every season that has one,
    # the nearest deadline first; tier 2 — the debt (matches whose deadline has
    # passed), the most recently missed deadline first and then the smallest
    # (#1751: a biggest-first order let old seasons eat every window while
    # fresh misses were never re-collected), in what the window has left.
    # ``backlog`` keeps the biggest first.  A season's debt
    # never overtakes another season's open deadline — otherwise the
    # esoccer-sized debt would eat every window again (Astra #1359, finding 3).
    # The debt of a season that also has open deadlines is its own ``debt``
    # scope in tier 2: the urgent part keeps its place, the debt still fills
    # the window, and the debt of an always-active league cannot starve
    # (Astra #1358/#1359 r3).
    open_tier = sorted(
        (item for item in candidates if item[3] is not None),
        key=lambda item: (item[6], item[3], item[0], item[1], int(item[5]["source_season_id"])),
    )
    debt_tier = sorted(
        (
            item for item in candidates
            if item[2] > item[7] and (queue_mode == "deadline" or item[3] is None)
        ),
        key=lambda item: (
            (item[6], -(item[8] or 0), item[2] - item[7])
            if queue_mode == "deadline"
            else (item[6], -(item[2] - item[7]))
        ) + (item[0], item[1], int(item[5]["source_season_id"])),
    )
    headroom = refresh_timeout_headroom(seconds_per_match)
    # A scope whose estimate plus that headroom passes the 2 h task ceiling
    # would have its last allocations refused by its own runner.
    scope_capacity = max(
        1,
        (
            REFRESH_MAX_SCOPE_TIMEOUT_SECONDS
            - REFRESH_SCOPE_OVERHEAD_SECONDS
            - headroom
        ) // seconds_per_match,
    )

    def _absorbs(item: tuple) -> bool:
        # #2117: a season's small debt rides in its open scope (the runner
        # takes the open deadlines first, then the debt, up to the scope's
        # MAX_MATCHES) instead of waiting for a debt tier the open flood
        # never left room for; it costs at most one allocation's time.
        # A bigger debt keeps its own ``--debt`` scope (Astra #1359 r3).
        return item[3] is not None and 0 < item[2] - item[7] <= REFRESH_ALLOCATION_MATCHES

    now = time.time() if now is None else now
    fresh_debt, stale_debt = [], []
    for item in debt_tier:
        # Only core debt (queue priority 1) is fresh for the reserve: a
        # disputed debt never goes ahead of a core one (review #2117 r2).
        fresh = (
            item[6] == 1
            and item[8] is not None
            and item[8] >= now - REFRESH_FRESH_DEBT_SECONDS
        )
        (fresh_debt if fresh else stale_debt).append(item)
    # The reserve is no bigger than the fresh debt the debt tier will run
    # (an absorbed debt goes with its open scope), and only that debt spends
    # it: the older debt keeps what the open tier leaves, as without a reserve.
    reserve = 0
    if queue_mode == "deadline" and scope_budget_s is not None:
        reserve = min(debt_reserve_s, sum(
            min(item[2] - item[7], scope_capacity) * seconds_per_match
            + REFRESH_SCOPE_OVERHEAD_SECONDS
            for item in fresh_debt if not _absorbs(item)
        ))
    if reserve:
        logger.info(
            "refresh window reserves %s s for fresh debt: %s partitions, "
            "newest miss %.1f h ago",
            reserve, len(fresh_debt),
            (now - max(item[8] for item in fresh_debt)) / 3600,
        )
    entries: list[tuple[tuple, str, int]] = []
    absorbed: set[tuple[str, str, int]] = set()
    left = None if scope_budget_s is None else scope_budget_s - reserve
    closed = cut = False

    def _fit(item: tuple, wanted: int) -> int | None:
        """Matches of ``wanted`` that fit; ``None`` closes the tier."""

        nonlocal left
        overhead = REFRESH_SCOPE_OVERHEAD_SECONDS
        if left is None:
            return wanted
        if wanted * seconds_per_match + overhead <= left:
            left -= wanted * seconds_per_match + overhead
            return wanted
        fits = (left - overhead) // seconds_per_match
        if fits < REFRESH_MIN_SLICE_MATCHES:
            logger.info(
                "refresh window closed at %s/%s: %s s left hold %s of its "
                "%s wanted matches (< %s)",
                item[0], item[1], left, max(fits, 0), wanted,
                REFRESH_MIN_SLICE_MATCHES,
            )
            return None
        logger.info(
            "refresh scope %s/%s sliced to %s of %s wanted matches",
            item[0], item[1], fits, wanted,
        )
        left -= fits * seconds_per_match + overhead
        return fits

    tiers = [("debt", debt_tier)] if queue_mode == "backlog" else [
        ("open", open_tier), ("debt", debt_tier),
    ]
    if reserve:
        tiers = [("open", open_tier), ("debt", fresh_debt), ("stale debt", stale_debt)]
    for tier, items in tiers:
        if tier == "debt" and reserve:
            left += reserve
        if tier == "stale debt" and cut:
            break
        for position, item in enumerate(items):
            if len(entries) == batch_size:
                logger.warning(
                    "refresh batch cut at SOFASCORE_REFRESH_BATCH_SIZE=%s "
                    "scopes; %s more %s candidates wait for the next run "
                    "(window left: %s s)",
                    batch_size, len(items) - position, tier, left,
                )
                closed = True
                break
            key = (item[0], item[1], int(item[5]["source_season_id"]))
            if key in absorbed:
                continue
            wanted = item[7] if tier == "open" else item[2] - item[7]
            absorb = tier == "open" and _absorbs(item)
            if absorb:
                wanted = item[2]
            fits = _fit(item, min(wanted, scope_capacity))
            if fits is None:
                # A plan without a reserve keeps every open deadline ahead of
                # the debt: the refill and the evidence contract rely on it.
                # With one, a cut leaves only the fresh debt its reserve.
                cut = True
                closed = not reserve
                break
            # A season whose open part the closed open tier did not reach
            # still runs only its passed deadlines here (#2117).
            part = "debt" if tier != "open" and item[3] is not None else ""
            if absorb:
                absorbed.add(key)
            entries.append((item, part, fits))
        if closed:
            break

    planned: list[dict[str, str]] = []
    for item, part, matches in entries:
        _league, _canonical, _count, _ts, tournament_id, season, _p, _open, _overdue = item
        estimate = matches * seconds_per_match + REFRESH_SCOPE_OVERHEAD_SECONDS
        timeout = min(
            REFRESH_MAX_SCOPE_TIMEOUT_SECONDS,
            max((estimate * 3 + 1) // 2, estimate + headroom),
        )
        env = _scope_task_env(
            "refresh",
            snapshot_id=snapshot_id,
            campaign_id=campaign_id,
            tournament_id=tournament_id,
            season=season,
            lane_env=lane_env,
            snapshot_path=snapshot_path,
            policy_path=policy_path,
            result_dir=result_dir,
            workload_artifact=workload_artifact,
            dag_run_id=dag_run_id,
            part=part,
        )
        env.update({
            "SOFASCORE_SCOPE_MAX_MATCHES": str(matches),
            "SOFASCORE_SCOPE_BYTE_CAP": str(matches * REFRESH_BYTES_PER_MATCH),
            "SOFASCORE_SCOPE_ESTIMATE_S": str(estimate),
            "SOFASCORE_SCOPE_TIMEOUT_S": str(timeout),
            "SOFASCORE_REFRESH_SECONDS_PER_MATCH": str(seconds_per_match),
        })
        if part == "debt":
            # Its open-deadline matches belong to the season's urgent scope
            # of this batch; this one takes only the passed deadlines.
            env["SOFASCORE_SCOPE_DEBT_ONLY"] = "1"
        if reserve:
            # The reserve this plan applied, for its evidence (#2117).
            env["SOFASCORE_REFRESH_DEBT_RESERVE_S"] = str(reserve)
        planned.append(env)
    return planned


def plan_season_fields_batch(
    snapshot: Mapping[str, Any],
    pairs: Sequence[tuple[str, str]],
    *,
    scope_timeout_s: int,
    snapshot_path: str = "/opt/airflow/runtime/sofascore/all-men/snapshot.json",
    policy_path: str = "/opt/airflow/configs/sofascore/all_mens_campaign.json",
    result_dir: str = DEFAULT_REFRESH_RESULT_DIR,
    workload_artifact: str = (
        "/opt/airflow/runtime/sofascore/proxy_budget_canary.json"
    ),
    dag_run_id: str = "manual",
    task_env: Mapping[str, str] | None = None,
) -> tuple[list[dict[str, str]], list[tuple[str, str]]]:
    """#1368: scope-task envs for the seasonal fields renewal.

    ``pairs`` are the census-selected ``(capture_key, canonical_season)``
    partitions, already ordered by the caller (missing tables first, then
    oldest). Each pair resolves against the snapshot exactly like a match
    scope; an unresolvable pair is returned unresolved instead of poisoning
    the batch, and the digest/campaign identity checks match
    ``plan_refresh_batch``.
    """

    if (
        isinstance(scope_timeout_s, bool)
        or not isinstance(scope_timeout_s, int)
        or scope_timeout_s <= 0
    ):
        raise CampaignPlanningError("scope_timeout_s must be a positive integer")
    snapshot_id = str(snapshot.get("snapshot_id") or "")
    if not snapshot_id or snapshot_id != _snapshot_digest(snapshot):
        raise CampaignPlanningError("campaign snapshot digest mismatch")
    campaign_id = str(snapshot.get("campaign_id") or "")
    if not campaign_id:
        raise CampaignPlanningError("campaign_id is missing")
    index: dict[tuple[str, str], tuple[int, Mapping[str, Any]]] = {}
    for tournament_id, capture_key, seasons in _refresh_snapshot_tournaments(snapshot):
        for season, _season_id, _start_year, canonical in _refresh_snapshot_seasons(
            tournament_id, seasons, require_start_year=False
        ):
            index.setdefault((capture_key, canonical), (tournament_id, season))
    lane_env = dict(task_env or {})
    planned: list[dict[str, str]] = []
    unresolved: list[tuple[str, str]] = []
    for league, canonical in pairs:
        entry = index.get((str(league), str(canonical)))
        if entry is None:
            logger.warning(
                "season fields partition %s/%s is not a ready snapshot season; "
                "skipped",
                league,
                canonical,
            )
            unresolved.append((str(league), str(canonical)))
            continue
        tournament_id, season = entry
        env = _scope_task_env(
            "refresh",
            snapshot_id=snapshot_id,
            campaign_id=campaign_id,
            tournament_id=tournament_id,
            season=season,
            lane_env=lane_env,
            snapshot_path=snapshot_path,
            policy_path=policy_path,
            result_dir=result_dir,
            workload_artifact=workload_artifact,
            dag_run_id=dag_run_id,
            part="fields",
        )
        env["SOFASCORE_SCOPE_TIMEOUT_S"] = str(scope_timeout_s)
        # The census league itself, so the caller's backoff keys are built
        # from the exact identity the selection used — never reassembled
        # from the snapshot's tournament id (#1368).
        env["SOFASCORE_CAPTURE_KEY"] = str(league)
        planned.append(env)
    return planned, unresolved


def plan_late_recheck_batch(
    snapshot: Mapping[str, Any],
    candidates: Sequence[Any],
    *,
    scope_timeout_s: int,
    snapshot_path: str = "/opt/airflow/runtime/sofascore/all-men/snapshot.json",
    policy_path: str = "/opt/airflow/configs/sofascore/all_mens_campaign.json",
    result_dir: str = DEFAULT_REFRESH_RESULT_DIR,
    workload_artifact: str = (
        "/opt/airflow/runtime/sofascore/proxy_budget_canary.json"
    ),
    dag_run_id: str = "manual",
    task_env: Mapping[str, str] | None = None,
) -> tuple[list[dict[str, str]], list[tuple[str, str, int]]]:
    """#2768: scope-task envs for bounded post-maturity late-Opta rechecks."""

    if (
        isinstance(scope_timeout_s, bool)
        or not isinstance(scope_timeout_s, int)
        or scope_timeout_s <= 0
    ):
        raise CampaignPlanningError("scope_timeout_s must be a positive integer")
    snapshot_id = str(snapshot.get("snapshot_id") or "")
    if not snapshot_id or snapshot_id != _snapshot_digest(snapshot):
        raise CampaignPlanningError("campaign snapshot digest mismatch")
    campaign_id = str(snapshot.get("campaign_id") or "")
    if not campaign_id:
        raise CampaignPlanningError("campaign_id is missing")
    by_sid: dict[tuple[str, int], tuple[int, Mapping[str, Any]]] = {}
    for tournament_id, capture_key, seasons in _refresh_snapshot_tournaments(snapshot):
        for season, season_id, _start_year, _canonical in _refresh_snapshot_seasons(
            tournament_id, seasons, require_start_year=False
        ):
            by_sid.setdefault((capture_key, int(season_id)), (tournament_id, season))
    lane_env = dict(task_env or {})
    planned: list[dict[str, str]] = []
    unresolved: list[tuple[str, str, int]] = []
    for candidate in candidates:
        league = str(candidate.league)
        canonical = str(candidate.season)
        sid = int(candidate.source_season_id)
        match_ids = tuple(str(mid) for mid in candidate.match_ids)
        if not match_ids:
            continue
        entry = by_sid.get((league, sid))
        if entry is None:
            logger.warning(
                "late recheck scope %s/%s (season_id=%s) is not in snapshot; skipped",
                league,
                canonical,
                sid,
            )
            unresolved.append((league, canonical, sid))
            continue
        tournament_id, season = entry
        env = _scope_task_env(
            "refresh",
            snapshot_id=snapshot_id,
            campaign_id=campaign_id,
            tournament_id=tournament_id,
            season=season,
            lane_env=lane_env,
            snapshot_path=snapshot_path,
            policy_path=policy_path,
            result_dir=result_dir,
            workload_artifact=workload_artifact,
            dag_run_id=dag_run_id,
            part="recheck",
        )
        env["SOFASCORE_SCOPE_TIMEOUT_S"] = str(scope_timeout_s)
        env["SOFASCORE_CAPTURE_KEY"] = league
        env["SOFASCORE_RECHECK_MATCH_IDS_JSON"] = json.dumps(list(match_ids))
        planned.append(env)
    return planned, unresolved


def plan_players_batch(
    snapshot: Mapping[str, Any],
    *,
    completed: Iterable[str],
    batch_size: int = DEFAULT_PLAYERS_BATCH_SIZE,
    snapshot_path: str = "/opt/airflow/runtime/sofascore/all-men/snapshot.json",
    policy_path: str = "/opt/airflow/configs/sofascore/all_mens_campaign.json",
    result_dir: str = DEFAULT_PLAYERS_RESULT_DIR,
    workload_artifact: str = (
        "/opt/airflow/runtime/sofascore/proxy_budget_canary.json"
    ),
    dag_run_id: str = "manual",
    task_env: Mapping[str, str] | None = None,
    players_completed: Iterable[str] = (),
    failures: Mapping[str, Mapping[str, Any]] | None = None,
    max_scope_attempts: int = DEFAULT_MAX_SCOPE_ATTEMPTS,
    park_cooldown_hours: int = DEFAULT_PARK_COOLDOWN_HOURS,
    moment: datetime | None = None,
    release: str | None = None,
    denominator: Denominator | None = None,
    controller_path: str | Path | None = None,
    players_slots: int | None = None,
    players_deadline: str | None = None,
    slot_queue_size: int | None = None,
) -> list[dict[str, str]]:
    """Plan player profiles for the history lane's closed scopes (#1374).

    Candidates are the campaign's ``completed`` history keys — a scope whose
    matches never closed never gets profiles — minus ``players_completed``,
    the profiles this lane already captured.  A key the snapshot no longer
    knows (rotated-out tournament, foreign campaign, malformed) is logged and
    skipped, never fatal to the phase.

    ``failures`` is this lane's own memory (see ``read_failures``), separate
    from the history lane's: a scope parked for capture must not park its
    profiles.  Quarantine, its release/season-identity grants and the park
    cooldown behave exactly like in ``plan_historical_batch``.

    The denominator (#1353) is the ranking tier, not a tie-breaker: every
    core scope of every year comes before any disputed one, and a
    ``queue_priority 0`` tournament (esoccer, student) is never planned.
    Inside a tier scopes are ranked newest season first, and a season
    without a ``start_year`` runs behind every dated one.  There is
    deliberately no ``exclude_tournament_ids``: the registry leagues are
    excluded by the denominator, not by a knob.
    """

    moment = moment or datetime.now(timezone.utc)
    release = current_release() if release is None else str(release)
    lane_env = {str(key): str(value) for key, value in (task_env or {}).items()}
    if isinstance(batch_size, bool) or not isinstance(batch_size, int) or batch_size < 1:
        raise CampaignPlanningError("batch_size must be a positive integer")
    if (
        isinstance(max_scope_attempts, bool)
        or not isinstance(max_scope_attempts, int)
        or max_scope_attempts < 1
    ):
        raise CampaignPlanningError("max_scope_attempts must be a positive integer")
    snapshot_id = str(snapshot.get("snapshot_id") or "")
    if not snapshot_id or snapshot_id != _snapshot_digest(snapshot):
        raise CampaignPlanningError("campaign snapshot digest mismatch")
    campaign_id = str(snapshot.get("campaign_id") or "")
    if not campaign_id:
        raise CampaignPlanningError("campaign_id is missing")
    tournaments = snapshot.get("tournaments")
    if not isinstance(tournaments, list):
        raise CampaignPlanningError("campaign tournaments must be a list")
    denominator = load_denominator() if denominator is None else denominator
    captured_keys = {str(value) for value in players_completed}
    # The index reuses the refresh lane's snapshot validators (#1374
    # hardening): a malformed season — missing canonical label, invalid
    # source ID — a non-ready tournament or an excluded entry is logged and
    # skipped exactly as there, so one malformed record can never abort the
    # whole batch with a ``KeyError`` out of ``_scope_task_env``.
    snapshot_scopes: dict[tuple[int, int], tuple[int, Mapping[str, Any]]] = {}
    for tournament_id, _capture_key, seasons in _refresh_snapshot_tournaments(
        snapshot
    ):
        for season, season_id, _start_year, _canonical in _refresh_snapshot_seasons(
            tournament_id, seasons, require_start_year=False
        ):
            snapshot_scopes[(tournament_id, season_id)] = (tournament_id, season)
    candidates: list[
        tuple[tuple[int, bool, int, int, int], int, Mapping[str, Any]]
    ] = []
    for scope_key in sorted({str(value) for value in completed}):
        if scope_key in captured_keys:
            continue
        parts = scope_key.split(":")
        if (
            len(parts) != 3
            or parts[0] != campaign_id
            or not parts[1].isdigit()
            or not parts[2].isdigit()
        ):
            logger.warning(
                "players scope key %r is not a scope key of this campaign; skipped",
                scope_key,
            )
            continue
        entry = snapshot_scopes.get((int(parts[1]), int(parts[2])))
        if entry is None:
            logger.warning(
                "players scope key %r is not a ready snapshot season; skipped",
                scope_key,
            )
            continue
        tournament_id, season = entry
        priority = denominator.queue_priority(tournament_id)
        if priority == 0:
            continue
        attempts = (failures or {}).get(scope_key) or {}
        quarantine_record = is_quarantined_record(attempts, max_scope_attempts)
        if quarantine_record and _quarantine_applies(
            attempts, release,
            season_alignment_identity(tournament_id, season),
        ):
            logger.warning(
                "players scope %s quarantined after %s free identical "
                "failures on release %s: %s",
                scope_key, attempts.get("streak_no_traffic"), release,
                attempts.get("last_reason"),
            )
            continue
        if (
            # Changed relevant inputs (or release for other errors) grant
            # ONE attempt past the park; the same free outcome quarantines
            # it again.
            not quarantine_record
            and int(attempts.get("count", 0)) >= max_scope_attempts
            and not park_has_cooled(attempts, moment, park_cooldown_hours)
        ):
            logger.warning(
                "players scope %s parked after %s failed attempts (last run %s)",
                scope_key, attempts.get("count"), attempts.get("last_run_id"),
            )
            continue
        start_year = season.get("start_year")
        start_year = (
            start_year
            if isinstance(start_year, int) and not isinstance(start_year, bool)
            else None
        )
        candidates.append((
            (
                priority,
                start_year is None,
                -(start_year or 0),
                tournament_id,
                int(parts[2]),
            ),
            tournament_id,
            season,
        ))
    candidates.sort(key=lambda item: item[0])
    queue_limit = batch_size if slot_queue_size is None else int(slot_queue_size)
    if isinstance(slot_queue_size, bool) or queue_limit < 1:
        raise CampaignPlanningError("slot_queue_size must be a positive integer")
    planned: list[dict[str, str]] = []
    for _rank, tournament_id, season in candidates:
        planned.append(_scope_task_env(
            "players",
            snapshot_id=snapshot_id,
            campaign_id=campaign_id,
            tournament_id=tournament_id,
            season=season,
            lane_env=lane_env,
            snapshot_path=snapshot_path,
            policy_path=policy_path,
            result_dir=result_dir,
            workload_artifact=workload_artifact,
            dag_run_id=dag_run_id,
        ))
        if len(planned) == queue_limit:
            break
    if players_slots is not None and controller_path is not None:
        from scrapers.sofascore import players_worker

        slot_env = {
            key: lane_env[key]
            for key in (
                "SOFASCORE_PLAYERS_STATE",
                "SOFASCORE_PLAYERS_FAILURES",
                "SOFASCORE_PLAYERS_POOL",
            )
            if key in lane_env
        }
        return players_worker.write_reservation(
            controller_path,
            campaign_id=campaign_id,
            snapshot_id=snapshot_id,
            run_id=dag_run_id,
            plan=planned,
            slot_count=players_slots,
            deadline=players_deadline,
            task_env=slot_env,
        )
    return planned


def read_snapshot(
    path: str | Path, *, policy_path: str | Path | None = None
) -> Mapping[str, Any]:
    try:
        value = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise CampaignPlanningError(f"cannot read campaign snapshot: {exc}") from exc
    if not isinstance(value, Mapping):
        raise CampaignPlanningError("campaign snapshot root must be an object")
    if policy_path is not None:
        try:
            policy = json.loads(Path(policy_path).read_text(encoding="utf-8"))
            from scrapers.sofascore.all_mens_campaign import (
                validate_campaign_snapshot,
            )
            validate_campaign_snapshot(value, policy)
        except Exception as exc:
            raise CampaignPlanningError(
                f"campaign snapshot does not match policy: {exc}"
            ) from exc
    return value


def read_refresh_snapshot(
    path: str | Path, *, policy_path: str | Path
) -> Mapping[str, Any]:
    """The validated snapshot plus the daily registry leagues (#1370)."""

    from scrapers.sofascore.all_mens_campaign import with_registry_refresh

    return with_registry_refresh(read_snapshot(path, policy_path=policy_path))


def read_completed(path: str | Path, *, campaign_id: str) -> set[str]:
    source = Path(path)
    if not source.exists():
        return set()
    try:
        value = json.loads(source.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise CampaignPlanningError(f"cannot read campaign state: {exc}") from exc
    if (
        not isinstance(value, Mapping)
        or value.get("schema_version") != STATE_SCHEMA_VERSION
        or value.get("campaign_id") != campaign_id
        or not isinstance(value.get("completed"), list)
    ):
        raise CampaignPlanningError("campaign state does not match the snapshot")
    return {str(item) for item in value["completed"]}


@contextmanager
def _state_lock(path: Path):
    lock_path = path.with_suffix(path.suffix + ".lock")
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with lock_path.open("a+") as handle:
        if fcntl is not None:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            if fcntl is not None:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


def _write_document_atomically(destination: Path, document: Mapping[str, Any]) -> None:
    destination.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(
        prefix=f".{destination.name}.", dir=str(destination.parent)
    )
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(json.dumps(
                document, ensure_ascii=False, indent=2
            ).encode() + b"\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, destination)
    except BaseException:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass
        raise


def mark_completed(path: str | Path, *, campaign_id: str, scope_key: str) -> None:
    destination = Path(path)
    with _state_lock(destination):
        completed = read_completed(destination, campaign_id=campaign_id)
        completed.add(str(scope_key))
        _write_document_atomically(destination, {
            "schema_version": STATE_SCHEMA_VERSION,
            "campaign_id": campaign_id,
            "completed": sorted(completed),
        })


def read_failures(path: str | Path, *, campaign_id: str) -> dict[str, dict[str, Any]]:
    """Failure memory: ``{scope_key: {"count", "last_run_id", "last_at", ...}}``.

    Lives in ``failures.json`` next to ``state.json`` (which stays at schema
    v1 untouched); a missing file means no failures.  #1351 added optional
    ``streak_no_traffic``, ``last_reason`` and ``last_release`` (still schema
    v1): a record without them reads as a streak of 0.
    """

    source = Path(path)
    if not source.exists():
        return {}
    try:
        value = json.loads(source.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise CampaignPlanningError(f"cannot read campaign failures: {exc}") from exc
    if (
        not isinstance(value, Mapping)
        or value.get("schema_version") != FAILURES_SCHEMA_VERSION
        or value.get("campaign_id") != campaign_id
        or not isinstance(value.get("attempts"), Mapping)
    ):
        raise CampaignPlanningError("campaign failures do not match the snapshot")
    return {str(key): dict(item) for key, item in value["attempts"].items()}


def _write_failures(
    destination: Path, *, campaign_id: str, attempts: Mapping[str, Mapping[str, Any]]
) -> None:
    _write_document_atomically(destination, {
        "schema_version": FAILURES_SCHEMA_VERSION,
        "campaign_id": campaign_id,
        "attempts": {key: attempts[key] for key in sorted(attempts)},
    })


def mark_failed(
    path: str | Path,
    *,
    campaign_id: str,
    scope_key: str,
    run_id: str,
    reason: str | None = None,
    source_requests: int | None = None,
    release: str = UNKNOWN_RELEASE,
    season_identity: str | None = None,
    quarantine_on_no_traffic: bool = True,
) -> None:
    """Count one failed attempt and its no-progress streak.

    ``reason`` is the class text of the attempt (first ``errors[]`` line of
    the scope result, cut to ``QUARANTINE_REASON_CHARS``); ``source_requests``
    is how many requests reached the source (``None`` = unknown, which never
    extends the streak).  ``streak_no_traffic`` grows only while attempts stay
    at 0 source requests with the same reason; anything else restarts it.
    ``quarantine_on_no_traffic=False`` (the players DAG's deferred branch,
    #1374) still records the free attempt, its reason and its release but
    never grows the streak: an everyday evidence wait rides the
    attempts/park-cooldown cycle instead of being quarantined until a new
    release.
    """

    reason_text = str(reason or "")[:QUARANTINE_REASON_CHARS]
    free = source_requests is not None and int(source_requests) == 0
    destination = Path(path)
    with _state_lock(destination):
        attempts = read_failures(destination, campaign_id=campaign_id)
        previous = attempts.get(str(scope_key)) or {}
        if previous.get("last_run_id") == str(run_id):
            return
        streak = 0
        if free and quarantine_on_no_traffic:
            streak = 1
            if previous.get("last_reason") == reason_text:
                streak += int(previous.get("streak_no_traffic", 0) or 0)
        attempts[str(scope_key)] = {
            "count": int(previous.get("count", 0)) + 1,
            "last_run_id": str(run_id),
            "last_at": datetime.now(timezone.utc).isoformat(),
            "streak_no_traffic": streak,
            "last_reason": reason_text,
            "last_release": str(release),
        }
        if season_identity is not None and "season_mismatch:" in reason_text:
            attempts[str(scope_key)]["season_alignment_identity"] = str(season_identity)
        if previous.get("completed_rejected_endpoints"):
            # A failed replay of a completed scope keeps waiting for the next
            # release instead of losing its journaled rejects (#1352).
            attempts[str(scope_key)]["completed_rejected_endpoints"] = int(
                previous["completed_rejected_endpoints"]
            )
        _write_failures(destination, campaign_id=campaign_id, attempts=attempts)


def mark_completed_rejects(
    path: str | Path,
    *,
    campaign_id: str,
    scope_key: str,
    rejected_endpoints: int,
    run_id: str,
    release: str = UNKNOWN_RELEASE,
) -> None:
    """Remember that a completed scope journaled rejects on ``release`` (#1352).

    Kept in ``failures.json`` (schema v1, optional field) because the planner
    already reads it: ``rejects_await_release`` replans the scope once per new
    release.  0 rejects leaves the memory as the completion left it (cleared).
    """

    if int(rejected_endpoints) <= 0:
        return
    destination = Path(path)
    with _state_lock(destination):
        attempts = read_failures(destination, campaign_id=campaign_id)
        attempts[str(scope_key)] = {
            "count": 0,
            "last_run_id": str(run_id),
            "last_at": datetime.now(timezone.utc).isoformat(),
            "streak_no_traffic": 0,
            "last_reason": "",
            "last_release": str(release),
            "completed_rejected_endpoints": int(rejected_endpoints),
        }
        _write_failures(destination, campaign_id=campaign_id, attempts=attempts)


def clear_failed(path: str | Path, *, campaign_id: str, scope_key: str) -> None:
    destination = Path(path)
    with _state_lock(destination):
        attempts = read_failures(destination, campaign_id=campaign_id)
        if attempts.pop(str(scope_key), None) is None:
            return
        _write_failures(destination, campaign_id=campaign_id, attempts=attempts)


__all__ = [
    "CampaignPlanningError",
    "SeasonTarget",
    "campaign_scope_key",
    "clear_failed",
    "current_release",
    "current_season_targets",
    "env_int",
    "is_quarantined_record",
    "late_recheck_min_timeout_s",
    "late_recheck_recommended_timeout_s",
    "mark_completed",
    "mark_completed_rejects",
    "mark_failed",
    "plan_historical_batch",
    "plan_late_recheck_batch",
    "plan_players_batch",
    "plan_refresh_batch",
    "read_completed",
    "read_failures",
    "read_scope_outcome",
    "read_scope_rejects",
    "rejects_await_release",
    "read_snapshot",
]
