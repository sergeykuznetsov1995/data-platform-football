"""Current-data waves of the ESPN contour: plan, per-tournament run, summary (#1504).

A wave (``dag_espn_current``, 00/06/12/18 UTC) reads the day statuses of
yesterday and today (UTC) from ``all/scoreboard`` (a day with exactly 1000
events is topped up league by league), compares them with bronze and plans
only the tournament-seasons with something new: a final without a captured
Summary, a changed status/score/kickoff, or a known match that left its day.
Each tournament prepares its new finals independently (cache-first Summary,
one download per match). The current DAG publishes ready editions together.
Each tournament retains its own outcome and first error.

A match that left its day is checked through fixed core status and event
metadata endpoints: status 404 -> ``withdrawn``; a known status and validated
event identity/date -> ``moved`` with the current kickoff. Unpublished moved
matches remain eligible outside the scoreboard window; a confirmed future
kickoff waits until due. Metadata failures preserve the row and fail its
tournament. The wave warns above ``ESPN_WITHDRAWN_ALERT`` withdrawals.

Every match in the live-debt window remains eligible too, even after its ESPN
day leaves the two-day scoreboard window. This makes the current lane repair a
late final or retry an unpublished final before history is allowed to resume.

Freshness meter (#1505): every match row carries ``status_checked_at`` (when
its status was read) and ``first_published_at`` (carried from the stored row,
never moved by a republication).  A match that is not a played final and
whose stored status predates kickoff + 2 h is written once more with a day
status read after that moment.  The 00 wave also reads the core event list
of every live tournament for the last three ESPN days: an event core lists
that neither bronze nor the fetched days have is taken from its league day
(``topup_days`` of its tournament) and planned like any other match.

A manual run with a window (``since``/``until``, #1508) plans those days
instead of yesterday and today and compares the core list over them: the
catch-up of a tail, without rechecks and stale checks.

Recheck and "not worse" (#1506, ``recheck.py``): a captured match is written
again only when its status, kickoff, score or shootout changes (a new parser
replays the stored body, 0 bytes).  The 00 wave adds the rechecks (kickoff +
7…10 days, incomplete matches only) and the 5 % sample (+24 h / +72 h); any
repeated Summary is compared, parsed, with the stored one and a poorer answer
never replaces a richer one (``downgrade_rejected`` in the recheck journal).

Pure functions: the client (``EspnHttpClient``), Trino (``TrinoTableManager``)
and the journal connection come in as parameters, the DAG is a thin shell.
"""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, replace
from datetime import datetime, timezone
import json
import logging
from typing import Any, Mapping

from . import recheck, urls
from .bronze_rows import (
    MOVED,
    PENDING,
    WITHDRAWN,
    MatchPayload,
    RawRef,
)
from .bronze_writer import TournamentBatch, write_tournament_batch
from .deep_store import client_state_dir
from .event_metadata import parse_event_metadata
from .journal import flush_journal, journal_rows
from .parser_common import EspnParseError
from .parser_contracts import ScheduleRow, SummaryParseResult
from .raw_store import RawStoreError
from .schedule_parser import STATUS_MAP
from .summary_parser import parse_summary
from .transport_contracts import AllOriginsBlocked
from .wave_bronze import (
    _MATCH,
    _MATCH_COLUMNS,
    _UNKNOWN,
    STALE_AFTER,
    BronzeMatch,
    _aware,
    _match_from_record,
    _naive,
    _naive_opt,
    _select,
    bronze_edition_terminal,
    bronze_live_debt,
    bronze_matches,
    bronze_stale,
    bronze_unresolved_moved,
    bronze_window,
    build_competition,
    is_live_debt_match_row,
    live_debt_bounds,
    live_rows,
    target_competitions,
)
from .wave_plan import (
    _ALL_UID,
    _STATUS_ERRORS,
    ALL_DAY_LIMIT,
    CORE_DAYS,
    MAX_WINDOW_DAYS,
    RECHECK_AFTER,
    SummaryFetchError,
    TournamentWork,
    WavePlan,
    WavePlanError,
    _changed,
    _core_missing,
    _day_rows,
    _error_work,
    _fetch,
    _league_day_rows,
    _needs_recheck,
    _raw_ref,
    check_presence,
    check_window,
    plan_wave,
    split_day,
)

logger = logging.getLogger(__name__)

LIVE_POOL = "espn_live"
ESPN_WITHDRAWN_ALERT = 8
RED_SHARE = 0.20
GREEN = "green"
RED = "red"

# ---------------------------------------------------------------- run


@dataclass(frozen=True, slots=True)
class TournamentOutcome:
    slug: str
    season_year: int
    state: str
    matches: int
    dispositions: Mapping[str, int]
    first_error: str | None = None

    def as_dict(self) -> dict[str, Any]:
        return {
            "slug": self.slug,
            "season_year": self.season_year,
            "state": self.state,
            "matches": self.matches,
            "dispositions": dict(self.dispositions),
            "first_error": self.first_error,
        }


def failed_outcome(work: TournamentWork, exc: BaseException) -> TournamentOutcome:
    return TournamentOutcome(
        work.slug, work.season_year, RED, 0, {}, f"{type(exc).__name__}: {exc}"
    )


def finish_requests(client, conn, *, run_id: str, task_id: str) -> None:
    """Journal of the task's requests, then the queued raw bodies."""

    flush_journal(conn, journal_rows(client.ledger, run_id=run_id, task_id=task_id))
    client.flush()


def _summary_result(client, request: urls.EspnRequest, *, captured: bool):
    if captured:
        # Status changed after capture: the batch carries the full match
        # state, so the stored Summary is read back instead of downloaded.
        try:
            return client.replay_json(request.url, request.endpoint, request.params)
        except RawStoreError:
            pass
    return _fetch(client, request, force_refresh=False)


@dataclass(frozen=True, slots=True)
class _Again:
    """A Summary downloaded (or replayed) again for a captured match (#1506)."""

    summary: SummaryParseResult
    raw: RawRef
    outcome: str
    before: recheck.JournalParts | None
    after: recheck.JournalParts | None
    # False when the body equals the stored one (nothing to journal).
    new_body: bool = True
    # The failed forced download (``failed``): the tournament is red.
    error: str | None = None


def _downloaded_since(client, request: urls.EspnRequest, planned_at: datetime | None):
    """The raw store's body of ``request`` when it was downloaded at or after
    ``planned_at`` (an earlier attempt of this wave), else None."""

    if planned_at is None:
        return None
    try:
        result = client.replay_json(request.url, request.endpoint, request.params)
    except RawStoreError:
        return None
    fetched = datetime.fromisoformat(result.fetched_at)
    if fetched.tzinfo is None:
        fetched = fetched.replace(tzinfo=timezone.utc)
    else:
        fetched = fetched.astimezone(timezone.utc)
    planned_utc = (
        planned_at.replace(tzinfo=timezone.utc)
        if planned_at.tzinfo is None
        else planned_at.astimezone(timezone.utc)
    )
    return result if fetched >= planned_utc else None


def _stored_summary(
    client, known: BronzeMatch, schedule: ScheduleRow, competition: Competition, edition: Edition
) -> SummaryParseResult:
    """The stored Summary of ``known`` parsed again: its exact raw body."""

    body = client.raw_store.load_exact(known.raw_uri, known.raw_sha256)
    return parse_summary(body, competition=competition, edition=edition, event=schedule)


def _summary_again(
    client,
    known: BronzeMatch,
    schedule: ScheduleRow,
    competition: Competition,
    edition: Edition,
    *,
    force: bool,
    planned_at: datetime | None = None,
    stamped: bool = False,
) -> _Again:
    """Summary of a captured match under the "not worse" rule.

    ``force`` (recheck, sample) downloads it once per wave: a body the raw
    store holds from ``planned_at`` on was downloaded by an earlier attempt
    and is replayed instead; a recheck ``stamped`` by an earlier attempt
    without such a body is that attempt's failed download, not repeated.  A
    failed download keeps the stored parse (``failed``, the tournament is
    red).  Otherwise (a status change) the stored body is replayed as before.
    A new body is compared, parsed, with the stored one: a poorer answer
    keeps the stored parse and its raw body.
    """

    def failed(error: str) -> _Again:
        logger.warning("ESPN recheck of %s failed: %s", known.event_id, error)
        old = _stored_summary(client, known, schedule, competition, edition)
        return _Again(
            old, known.raw_ref(), recheck.FAILED, recheck.summary_parts(old), None, error=error
        )

    request = urls.summary(known.competition_slug, known.event_id)
    if force:
        result = _downloaded_since(client, request, planned_at)
        if result is None and stamped:
            return failed("download failed in an earlier attempt of this wave")
        if result is None:
            try:
                result = _fetch(client, request, force_refresh=True)
            except AllOriginsBlocked:
                raise
            except _STATUS_ERRORS as exc:
                return failed(f"{type(exc).__name__}: {exc}")
    else:
        result = _summary_result(client, request, captured=True)
    new = parse_summary(result.body, competition=competition, edition=edition, event=schedule)
    if result.content_hash == known.raw_sha256:
        parts = recheck.summary_parts(new)
        return _Again(new, _raw_ref(result), recheck.SAME, parts, parts, new_body=False)
    old = _stored_summary(client, known, schedule, competition, edition)
    before, after, outcome = recheck.compare_summaries(old, new)
    if outcome == recheck.DOWNGRADE_REJECTED:
        logger.warning(
            "ESPN %s %s: downgrade rejected, stored Summary kept: %s -> %s",
            known.competition_slug,
            known.event_id,
            before,
            after,
        )
        return _Again(old, known.raw_ref(), outcome, before, after)
    return _Again(new, _raw_ref(result), outcome, before, after)


def _header_scores(body: bytes) -> tuple[int, int] | None:
    """Home and away score from a Summary header; None when it has none."""

    try:
        header = json.loads(body)["header"]["competitions"][0]["competitors"]
        sides: dict[str, int] = {}
        for side in header:
            raw_score = side["score"]
            if isinstance(raw_score, bool):
                return None
            parsed = int(raw_score)
            if parsed < 0 or (isinstance(raw_score, float) and not raw_score.is_integer()):
                return None
            sides[side["homeAway"]] = parsed
        return sides["home"], sides["away"]
    except (KeyError, IndexError, TypeError, ValueError):
        return None


def _absent_payload(
    client,
    work: TournamentWork,
    known: BronzeMatch,
    competition: Competition,
    edition: Edition,
    *,
    presence: str | None,
) -> MatchPayload:
    """Payload of a match no fetched day lists, rebuilt from its bronze row.

    A core status that is a played final (a stuck POSTPONED match played on
    another day) is written with its Summary: the score comes from the
    Summary header, since no day lists the match.
    """

    checked = work.checked_at.get(known.event_id)
    status_checked_at = (
        datetime.fromisoformat(checked) if checked is not None else known.status_checked_at
    )
    status = work.statuses.get(known.event_id)
    metadata = work.metadata.get(known.event_id)
    raw = known.raw_ref()
    event_metadata = None
    if metadata is not None:
        body = client.raw_store.load_exact(metadata['uri'], metadata['sha256'])
        event_metadata = parse_event_metadata(body, competition=competition, edition=edition,
                                              event=known.schedule_row(competition, edition))
        raw = RawRef(metadata['uri'], metadata['sha256'], datetime.fromisoformat(metadata['fetched_at']))
    def schedule_row(**changes):
        schedule = known.schedule_row(competition, edition, **changes)
        return event_metadata.apply(schedule) if event_metadata is not None else schedule
    if status is not None and STATUS_MAP[status].played_final:
        result = _fetch(client, urls.summary(work.slug, known.event_id), force_refresh=False)
        scores = _header_scores(result.body)
        if scores is not None:
            schedule = schedule_row(status=status, scores=scores)
            parsed = parse_summary(
                result.body, competition=competition, edition=edition, event=schedule
            )
            return known.carried(
                MatchPayload(
                    schedule, parsed, _raw_ref(result), status_checked_at=status_checked_at
                )
            )
        logger.warning("ESPN %s: final without a header score, kept as moved", known.event_id)
        status, presence = None, MOVED
    schedule = schedule_row(status=status)
    return known.carried(
        MatchPayload(
            schedule, None, raw, presence, status_checked_at=status_checked_at
        )
    )


@dataclass(slots=True)
class PreparedTournament:
    """Bronze rows and decisions that become reportable after publication."""

    batch: TournamentBatch
    journal: list[dict[str, Any]]
    outcome: TournamentOutcome
    error: Exception | None


def run_tournament(
    work: TournamentWork, *, client, trino, conn, run_id: str, task_id: str
) -> TournamentOutcome:
    """Write the planned matches of one tournament-season as one batch.

    Network and write errors raise (the task retries, then the tournament is
    red); Summary shapes never raise — they are dispositions.  A new final
    whose Summary does not download is written without it (pending) before
    ``SummaryFetchError`` is raised, so the match stays in the denominator of
    the freshness meter (#1505).  A repeated Summary of a captured match
    (recheck, sample, status change) goes through the "not worse" rule and
    the recheck journal (#1506); a failed forced download keeps the stored
    parse and makes the tournament red, and a retry or a rerun never
    downloads a journalled recheck or sample again.
    """

    if hasattr(client, "gate"):
        client.run_id, client.task_id = run_id, task_id
    if work.error is not None and not work.event_ids:
        raise WavePlanError(work.error)
    failure: BaseException | None = None
    try:
        prepared = prepare_tournament(work, client=client, trino=trino, run_id=run_id)
        client.flush()
        write_tournament_batch(prepared.batch, trino=trino, state_dir=client_state_dir(client))
        if prepared.journal:
            recheck.flush_rechecks(conn, prepared.journal)
    except BaseException as exc:
        failure = exc
        raise
    finally:
        try:
            finish_requests(client, conn, run_id=run_id, task_id=task_id)
        except Exception:
            if failure is None:
                raise
            logger.exception("ESPN request journal of %s not written", work.slug)
    if prepared.error is not None:
        raise prepared.error
    return prepared.outcome


def prepare_tournament(
    work: TournamentWork, *, client, trino, run_id: str,
    stored: Mapping[int, BronzeMatch] | None = None,
    done: Mapping[int, str] | None = None,
) -> PreparedTournament:
    """Build the edition's replacement rows and the decisions that depend on them."""
    if work.error is not None and not work.event_ids:
        raise WavePlanError(work.error)
    competition, edition = work.context()
    targets = {competition.espn_id: competition}
    rows: dict[int, tuple[ScheduleRow, RawRef]] = {}
    for day in work.days:
        result = _fetch(client, urls.all_scoreboard_day(day), force_refresh=False)
        by_slug, errors = split_day(result.body, targets, day)
        if work.slug in errors:
            raise EspnParseError(errors[work.slug])
        for row in by_slug[work.slug]:
            rows[row.event_id] = (row, _raw_ref(result))
    for day in work.topup_days:
        result = _fetch(
            client, urls.league_scoreboard_day(work.slug, day), force_refresh=False
        )
        for row in _league_day_rows(result.body, competition, day):
            rows[row.event_id] = (row, _raw_ref(result))
    if stored is None:
        stored = bronze_matches(trino, work.slug, work.season_year, work.event_ids)
    if done is None:
        done = recheck.journalled(trino, work.slug, work.season_year, work.rechecks)
    planned_at = datetime.fromisoformat(work.planned_at) if work.planned_at else None

    payloads: list[MatchPayload] = []
    summary_errors: list[str] = []
    journal: list[dict[str, Any]] = []
    now = datetime.now(timezone.utc)

    def note(event_id: int, kind: str, again: _Again) -> None:
        journal.append(
            recheck.recheck_row(
                checked_at=now,
                run_id=run_id,
                slug=work.slug,
                season_year=work.season_year,
                event_id=event_id,
                kind=kind,
                before=again.before,
                after=again.after,
                outcome=again.outcome,
            )
        )

    for event_id in work.event_ids:
        presence = work.presence.get(event_id)
        known = stored.get(event_id)
        found = rows.get(event_id)
        if found is not None and found[0].source_season_year != work.season_year:
            found = None
        kind = work.rechecks.get(event_id)
        if kind is not None and event_id in done:
            if done[event_id] == recheck.FAILED:
                # The failure stays the tournament's on every retry.
                summary_errors.append(
                    f"{kind} of {event_id}: failed in an earlier attempt of this wave"
                )
            if (
                presence is None
                and event_id not in work.statuses
                and (found is None or not _changed(found[0], known, found[1].fetched_at))
            ):
                continue  # The journalled attempt already covered this day state.
            kind = None
        if (
            kind is not None
            and known is not None
            and known.summary_captured
            and (found is None or found[0].played_final)
        ):
            if found is not None:
                schedule, checked = found[0], found[1].fetched_at
            else:
                schedule = known.schedule_row(competition, edition)
                checked = known.status_checked_at
            again = _summary_again(
                client,
                known,
                schedule,
                competition,
                edition,
                force=True,
                planned_at=planned_at,
                stamped=kind == recheck.RECHECK and known.rechecked_at is not None,
            )
            note(event_id, kind, again)
            if again.error is not None:
                summary_errors.append(f"{kind} of {event_id}: {again.error}")
            payloads.append(
                known.carried(
                    MatchPayload(
                        schedule,
                        again.summary,
                        again.raw,
                        status_checked_at=checked,
                        rechecked_at=now if kind == recheck.RECHECK else None,
                    )
                )
            )
            continue
        if found is None:
            if known is None:
                raise LookupError(f"event {event_id}: neither a day nor bronze has it")
            payloads.append(
                _absent_payload(
                    client, work, known, competition, edition, presence=presence
                )
            )
            continue
        schedule, raw = found
        if not schedule.played_final:
            payload = MatchPayload(
                schedule, None, raw, presence, status_checked_at=raw.fetched_at
            )
        else:
            captured = known is not None and known.summary_captured
            if captured:
                # Written without it, the match would lose its children:
                # a failure raises.
                again = _summary_again(
                    client, known, schedule, competition, edition, force=False
                )
                if again.new_body:
                    note(event_id, recheck.REFRESH, again)
                payloads.append(
                    known.carried(
                        MatchPayload(
                            schedule,
                            again.summary,
                            again.raw,
                            status_checked_at=raw.fetched_at,
                        )
                    )
                )
                continue
            try:
                result = _fetch(client, urls.summary(work.slug, event_id), force_refresh=False)
            except AllOriginsBlocked:
                raise
            except _STATUS_ERRORS as exc:
                # The match is the failure unit (#1505): its row lands
                # without Summary (pending), so the meter counts it as a
                # miss instead of losing it from the denominator.
                summary_errors.append(f"summary of {event_id}: {type(exc).__name__}: {exc}")
                payload = MatchPayload(
                    schedule, None, raw, presence, status_checked_at=raw.fetched_at
                )
            else:
                parsed = parse_summary(
                    result.body, competition=competition, edition=edition, event=schedule
                )
                payload = MatchPayload(
                    schedule, parsed, _raw_ref(result), status_checked_at=raw.fetched_at
                )
        payloads.append(known.carried(payload) if known is not None else payload)

    error = None
    if work.error is not None:
        error = WavePlanError(work.error)
    elif summary_errors:
        error = SummaryFetchError(
            f"{len(summary_errors)} Summary download(s) failed, first: {summary_errors[0]}"
        )
    dispositions = Counter(
        payload.summary.disposition.value if payload.summary is not None else payload.presence
        for payload in payloads
        if payload.summary is not None or payload.presence is not None
    )
    outcome = TournamentOutcome(
        work.slug, work.season_year, GREEN if error is None else RED,
        len(payloads), dict(sorted(dispositions.items())),
        None if error is None else f"{type(error).__name__}: {error}",
    )
    return PreparedTournament(
        TournamentBatch(work.slug, work.season_year, payloads), journal, outcome, error
    )


# ---------------------------------------------------------------- summary


@dataclass(frozen=True, slots=True)
class WaveSummary:
    tournaments: int
    red_tournaments: int
    red: bool
    reason: str | None
    withdrawn_count: int
    moved_count: int
    warnings: tuple[str, ...]
    table: tuple[str, ...]
    duration_s: float | None = None

    def as_dict(self) -> dict[str, Any]:
        return {
            "tournaments": self.tournaments,
            "red_tournaments": self.red_tournaments,
            "red": self.red,
            "reason": self.reason,
            "withdrawn_count": self.withdrawn_count,
            "moved_count": self.moved_count,
            "warnings": list(self.warnings),
            "table": list(self.table),
            "duration_s": self.duration_s,
        }


def summarize_wave(
    outcomes: Sequence[Mapping[str, Any]],
    failed: Sequence[str],
    *,
    plan_error: str | None = None,
    duration_s: float | None = None,
) -> WaveSummary:
    """Tournament -> state -> first error; the wave is red only when the plan
    failed or more than ``RED_SHARE`` of its tournaments are red.

    ``failed`` names mapped tasks that ended without an outcome.
    """

    table = [
        f"{item['slug']}:{item['season_year']} -> {item['state']} -> "
        f"{item.get('first_error') or '-'}"
        for item in outcomes
    ] + [f"{name} -> {RED} -> task ended without an outcome" for name in failed]
    total = len(outcomes) + len(failed)
    red_count = sum(item["state"] == RED for item in outcomes) + len(failed)
    withdrawn = sum(int(item.get("dispositions", {}).get(WITHDRAWN, 0)) for item in outcomes)
    moved = sum(int(item.get("dispositions", {}).get(MOVED, 0)) for item in outcomes)
    warnings = []
    if withdrawn > ESPN_WITHDRAWN_ALERT:
        warnings.append(
            f"{withdrawn} withdrawn matches in one wave (alert above {ESPN_WITHDRAWN_ALERT})"
        )
    if plan_error is not None:
        reason: str | None = f"plan_wave: {plan_error}"
    elif total and red_count / total > RED_SHARE:
        reason = f"{red_count} of {total} tournaments red (> {RED_SHARE:.0%})"
    else:
        reason = None
    return WaveSummary(
        tournaments=total,
        red_tournaments=red_count,
        red=reason is not None,
        reason=reason,
        withdrawn_count=withdrawn,
        moved_count=moved,
        warnings=tuple(warnings),
        table=tuple(table),
        duration_s=duration_s,
    )


__all__ = [
    "ALL_DAY_LIMIT",
    "BronzeMatch",
    "ESPN_WITHDRAWN_ALERT",
    "LIVE_POOL",
    "RED_SHARE",
    "SummaryFetchError",
    "TournamentOutcome",
    "TournamentWork",
    "WavePlan",
    "WavePlanError",
    "WaveSummary",
    "build_competition",
    "check_presence",
    "check_window",
    "failed_outcome",
    "finish_requests",
    "live_rows",
    "plan_wave",
    "run_tournament",
    "split_day",
    "summarize_wave",
    "target_competitions",
]
