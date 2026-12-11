"""Single persistent ESPN pace controller. Run via python -m scrapers.espn.measure_pace.

Workers perform measurement HTTP only. Independent SQL lanes observe debt,
check freshness and publish the outbox; no measurement writes target Bronze.
"""
from __future__ import annotations

import argparse
from contextlib import closing
from dataclasses import asdict, replace
from datetime import datetime, timedelta, timezone
import hashlib
import json
import logging
import math
from pathlib import Path
import re
import signal
import sys
import threading
import time
import uuid

from . import urls
from .attempts import attempt_covered
from .criterion import read_day
from .gate import TransportGate, default_state_path
from .history import live_debt
from .pace import PaceWindow, evaluate
from .pace_report import attempt_metrics, format_measurement, load_evidence, sql_unknown, write_metrics
from .pace_store import ControllerBusy, PaceStore
from .parallel import WORKERS, bounded_fetch, interruptible_sleep, protected
from .transport_contracts import AllOriginsBlocked, LaneClosed
from .wave import _STATUS_ERRORS

OBSERVE_SECONDS = 10
MAXIMUM_GAP = 30
FRESHNESS_SECONDS = 60
SCHEMA_VERSION = 1


def now_utc():
    return datetime.now(timezone.utc)


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def accepted_ids(trino):
    rows = trino.execute_query("""SELECT DISTINCT event_id FROM iceberg.bronze.espn_match
WHERE competition_slug='eng.1' AND season_year=2015 AND duplicate_of IS NULL
AND played_final AND lineup_state IN ('captured', 'valid_empty')
AND team_stats_state IN ('captured', 'valid_empty') ORDER BY event_id""")
    ids = [int(r[0]) for r in rows]
    if len(ids) != 380 or len(set(ids)) != 380:
        raise ValueError('measurement requires the accepted 380 eng.1 2015 IDs')
    return ids


def read_freshness(trino, targets, now):
    day = (now.date() - timedelta(days=1)).isoformat()
    result = read_day(trino, day, targets)
    return dict(day=day, due=result.due, ok=result.ok, state=result.state, eligible=result.eligible,
                coverage_gaps=list(result.coverage_gaps), missing_ids=list(result.missing_ids),
                checked_at=now.timestamp())


LOGGER = logging.getLogger(__name__)
_MEASUREMENT_ID_RE = re.compile(r'^[A-Za-z0-9_-]{1,64}$')


def validate_state(state, policy_hash, workload_hash):
    if (not isinstance(state, dict) or state.get('version') != SCHEMA_VERSION
            or state.get('policy_hash') != policy_hash or state.get('workload_hash') != workload_hash):
        raise ValueError('incompatible controller state/policy/workload; preserve evidence and use a new run')
    mid = state.get('measurement_id')
    if not isinstance(mid, str) or _MEASUREMENT_ID_RE.fullmatch(mid) is None:
        raise ValueError('invalid persisted measurement_id')
    for key in ('step', 'accepted_step'):
        if type(state.get(key)) is not int or state[key] not in range(4):
            raise ValueError('invalid persisted controller step')
    for key in ('start', 'heartbeat', 'epoch'):
        if type(state.get(key)) not in (int, float) or not math.isfinite(state[key]) or state[key] < 0:
            raise ValueError('invalid persisted controller timestamp')
    if type(state.get('cursor')) is not int or state['cursor'] < 0:
        raise ValueError('invalid persisted workload cursor')
    baseline = state.get('baseline_p95_ms')
    if baseline is not None and (type(baseline) not in (int, float) or not math.isfinite(baseline) or baseline <= 0):
        raise ValueError('invalid persisted baseline')


def recover_completed_drain(store, state, journal, now):
    """A crash during final publication cannot revoke durable S2 acceptance."""
    if state and state.get('status') == 'draining' and state.get('terminal_status') == 'complete':
        pending = journal.pending()
        publication = dict(at=now.timestamp(), final=True, total_pending=pending,
                           error='final_publication_interrupted' if pending else None)
        # Record the interrupted publication before restoring the terminal state.
        # If either write fails, the persisted terminal intent still forbids HTTP.
        store.record('publication', **publication)
        state.update(status='complete', publication=publication, publication_pending=pending)
        state.pop('terminal_status', None)
        store.save(state)
    return state


class MeasurementStopped(RuntimeError):
    pass


class Controller:
    def __init__(self, *, gate, journal, store, ids, trino, targets, client_factory,
                 stop_file, history_stop=None, now=now_utc, monotonic=time.monotonic,
                 max_step=2, benchmark_fn=None, io_factory=None, freshness_targets=None):
        if max_step not in (2, 3):
            raise ValueError('acceptance maximum must be S2; S3 only with explicit opt-in')
        self.gate, self.journal, self.store = gate, journal, store
        self.ids, self.trino, self.targets = tuple(ids), trino, tuple(targets)
        self.freshness_targets = self.targets if freshness_targets is None else tuple(freshness_targets)
        self.client_factory = client_factory
        self.stop_file = Path(stop_file)
        self.history_stop = Path(history_stop) if history_stop is not None else None
        self.now, self.monotonic, self.max_step = now, monotonic, max_step
        self.cancel = threading.Event()
        self.clients = []
        self.client_slots = {}
        self.state = None
        self.freshness = {}
        self.observation = None
        self.last_publish = 0
        self.last_decision = 0
        self.decision_due = False
        self.decision_requested_at = None
        self.owner = threading.get_ident()
        self.benchmark_fn = benchmark_fn
        self.io = None
        if io_factory is not None:
            from .pace_io import PaceIO
            self.io = PaceIO(factory=io_factory, gate=gate, journal=journal, store=store,
                             targets=self.targets, freshness_targets=self.freshness_targets,
                             now=now, read_freshness=read_freshness)
        self.io_started = False

    def _main_thread(self):
        if threading.get_ident() != self.owner:
            raise RuntimeError('controller Trino access must remain in the owning thread')

    def initialize(self):
        self._main_thread()
        if not self.ids or tuple(sorted(set(self.ids))) != self.ids:
            raise ValueError('measurement IDs must be a nonempty sorted unique set')
        now = self.now().timestamp()
        snapshot = self.gate.snapshot()
        policy_hash = digest(asdict(self.gate.policy))
        workload_hash = digest(dict(slug='eng.1', year=2015, ids=self.ids, endpoints=['summary']))
        state = recover_completed_drain(self.store, self.store.get(), self.journal, self.now())
        if state is None:
            if snapshot['confirmed_ceiling'] != 0:
                raise ValueError('a new measurement must start at confirmed S0')
            state = dict(version=SCHEMA_VERSION, policy_hash=policy_hash,
                         workload_hash=workload_hash, measurement_id=uuid.uuid4().hex,
                         ids=list(self.ids), cursor=0, accepted_step=0,
                         baseline_p95_ms=None, completed=[], status='starting',
                         step=snapshot['step'], revision=snapshot['revision'],
                         epoch=snapshot['measurement_started_at'], start=now, heartbeat=now)
        else:
            validate_state(state, policy_hash, workload_hash)
            if state.get('status') == 'complete':
                raise ValueError('measurement already complete; use status, not resume')
            # A process interruption is an explicit observation gap, even if brief.
            state['start'] = now
            state['revision'] = snapshot['revision']
            state['epoch'] = snapshot['measurement_started_at']
            state['step'] = snapshot['step']
        state.update(status='running', heartbeat=now)
        self.state = state
        self.store.record('lifecycle', now, event='start', measurement_id=state['measurement_id'])
        self.store.save(state)
        if self.io is not None and not self.io_started:
            self.io.start()
            self.io_started = True
        self.observe(force=True)

    def check(self):
        if self.cancel.is_set() or self.stop_file.exists():
            raise MeasurementStopped('measurement stop requested')
        if (self.decision_due or self.state.get('restart_pending') is not None
                or self.state.get('sql_restart_pending') is not None):
            raise LaneClosed('controller evidence boundary; drain workers')
        if self.history_stop is not None and self.history_stop.exists():
            raise LaneClosed('history stop file present')
        now = self.now().timestamp()
        observation = self.io.snapshot('debt') if self.io is not None else self.observation
        if (not observation or not observation['known']
                or now - observation.get('observed_at', observation['at']) > MAXIMUM_GAP):
            raise LaneClosed('live-debt observation unknown or stale')
        if observation['debt']:
            raise LaneClosed('live debt pauses measurement')
        snapshot = self.gate.snapshot()
        if observation['revision'] != snapshot['revision']:
            raise LaneClosed('live-debt observation belongs to a previous gate revision')
        if protected(snapshot, now):
            raise LaneClosed('gate protection pauses measurement')

    def observe(self, *, force=False):
        self._main_thread()
        if self.io is not None:
            self.freshness = self.io.snapshot('freshness') or {}
            observation = self.io.snapshot('debt')
            if self.state['step'] == 2 and observation is not None:
                pending = self.state.get('sql_restart_pending')
                if (pending is not None and observation['known']
                        and observation.get('observed_at', observation['at']) >= pending
                        and self.now().timestamp() - observation.get('observed_at', observation['at']) <= MAXIMUM_GAP):
                    self.state['start'] = observation['at']
                    self.state.pop('sql_restart_pending')
                sql = self._sql_unknown(observation)
                self.state['sql_unknown'] = sql
                self.state['sql_unknown_checked_at'] = self.now().timestamp()
                if not sql['allowed'] and 'sql_restart_pending' not in self.state:
                    at = self.now().timestamp()
                    self.state['start'] = at
                    self.state['sql_restart_pending'] = at
                    self.store.record('lifecycle', at, event='window_restarted', reason='sql_unknown_limit_or_unexplained_gap')
                self.store.save(self.state)
            if observation is None or observation == self.observation:
                return
            snapshot = self.gate.snapshot()
            if observation.get('revision') != snapshot['revision']:
                self.io.request('debt')
                return
            self._apply_observation(observation, snapshot)
            return
        now = self.now()
        if not force and self.observation and now.timestamp() - self.observation['at'] < OBSERVE_SECONDS:
            return
        snapshot = self.gate.snapshot()
        known, debt, error = True, 0, None
        try:
            debt = live_debt(self.trino, self.targets, now)
            if force or now.timestamp() - self.freshness.get('checked_at', 0) >= FRESHNESS_SECONDS:
                self.freshness = read_freshness(self.trino, self.freshness_targets, now)
        except Exception as exc:
            known, error = False, type(exc).__name__
            self.freshness = {}
        at = self.now().timestamp()
        if at - now.timestamp() > MAXIMUM_GAP:
            known, error = False, 'debt_query_stale'
        observation = dict(at=at, observed_at=now.timestamp(), known=known, debt=debt, protected=protected(snapshot, at),
                           step=snapshot['step'], revision=snapshot['revision'], error=error)
        self.store.record('observation', **observation)
        self._apply_observation(observation, snapshot)

    def _apply_observation(self, observation, snapshot):
        previous = self.observation
        self.observation = observation
        at, known = observation['at'], observation['known']
        state = self.state
        if snapshot['step'] != 2:
            state.pop('sql_restart_pending', None)
        if (self.max_step == 3 and state['step'] == 3 and snapshot['confirmed_ceiling'] == 2
                and any(e['reason'] == 's3_expired' and e['at'] >= state['epoch']
                        for e in snapshot['events'])):
            state.update(status='complete', accepted_step=2)
            state.setdefault('report', {})['reason'] = 's3_expired_return_s2'
            self.cancel.set()
        gap = self.io is None and previous is not None and at - previous['at'] > MAXIMUM_GAP
        recovered = known and previous is not None and not previous['known']
        sql_safe = (self.io is not None and state['step'] == 2
                    and observation.get('mandatory_restart_at', observation.get('restart_at', at)) <= state['start']
                    and self._sql_unknown(observation)['allowed'])
        if (snapshot['revision'] != state['revision'] or snapshot['measurement_started_at'] != state['epoch']
                or (not sql_safe and (not known or gap or recovered
                    or observation.get('restart_at', 0) > state['start']))):
            state.update(start=max(at if self.io is None else observation.get('restart_at', at), state['start']), revision=snapshot['revision'],
                         epoch=snapshot['measurement_started_at'], step=snapshot['step'])
            self.store.record('lifecycle', at, event='window_restarted', reason=observation.get('error') or 'epoch_or_observation_gap')
        # The first observation defines a covered boundary after its query completed.
        if previous is None:
            state['start'] = at
        pending = state.get('restart_pending')
        if pending is not None and known and observation.get('observed_at', at) >= pending:
            # A real post-drain observation brackets the new loaded window.
            state['start'] = max(at, state['start'])
            state.pop('restart_pending')
        state['heartbeat'] = at
        if self.io is not None:
            state['publication'] = self.io.snapshot('publication')
            state['freshness'] = self.io.snapshot('freshness')
        self.store.save(state)

    def evidence(self):
        self._main_thread()
        snapshot = self.gate.snapshot()  # revision captured before evidence collection
        if self.observation is None:
            raise LaneClosed('awaiting first live-debt observation')
        end = self.observation['at']
        start = self.state['start']
        begin, finish = (datetime.fromtimestamp(t, timezone.utc) for t in (start, end))
        rows = self.journal.rows(begin, finish)
        metrics = attempt_metrics(rows)
        profile = [r for r in rows if r.get('measurement_id') == self.state['measurement_id']]
        profile_metrics = attempt_metrics(profile)
        observations = self.store.rows('observation', start, end)
        load = load_evidence(rows, observations, begin, finish, step=self.state['step'],
                             policy=self.gate.policy, maximum_gap=MAXIMUM_GAP)
        resets = sum(e['kind'] == 'reset' and start <= e['at'] <= end for e in snapshot['events'])
        baseline = self.state['baseline_p95_ms']
        if self.state['step'] == 0:
            baseline = profile_metrics['http_p95_ms']
        fresh = dict(self.freshness)
        current = self.now().timestamp()
        fresh_ok = (fresh.get('eligible') is True and
                    current - fresh.get('checked_at', 0) <= FRESHNESS_SECONDS + MAXIMUM_GAP)
        complete = (start < end and self.journal.coverage(begin, finish)
                    and (load['continuous'] or load['sql_gap_allowed'])
                    and bool(profile) and snapshot['revision'] == self.state['revision']
                    and snapshot['measurement_started_at'] == self.state['epoch'])
        # All traffic must meet the absolute latency bound; relative comparison
        # uses the fixed measurement profile across S0/S1/S2.
        complete = complete and metrics['http_p95_ms'] is not None
        p95 = profile_metrics['http_p95_ms']
        if metrics['http_p95_ms'] is not None and metrics['http_p95_ms'] >= self.gate.policy.pace.http_p95_limit_ms:
            p95 = metrics['http_p95_ms']
        window = PaceWindow(self.state['step'], begin, finish, metrics['attempts'],
                            metrics['count_429'], metrics['error_attempts'], p95, resets,
                            bool(fresh_ok), bool(complete), load['eligible_intervals'],
                            load['loaded_intervals'], current < snapshot['hold_until'],
                            current < max(snapshot['cooldown_until'], snapshot['history_frozen_until']),
                            load['sql_unknown']['pause_seconds'] if self.state['step'] == 2 else 0)
        decision = evaluate(window, baseline, self.gate.policy)
        writes = self.store.rows('write', start, end)
        report = dict(step=window.step, start=begin.isoformat(), end=finish.isoformat(),
                      metrics=metrics, profile_p95_ms=profile_metrics['http_p95_ms'],
                      baseline_p95_ms=baseline, resets=resets,
                      load={k: v for k, v in load.items() if k != 'bins'},
                      freshness=fresh, write=write_metrics(writes), reason=decision.reason,
                      history_quota_per_minute=self.gate.policy.steps[window.step] * (1 - self.gate.policy.live_share),
                      measurement_id=self.state['measurement_id'], heartbeat=self.state['heartbeat'])
        return snapshot, window, baseline, decision, report

    def _benchmark(self, report):
        if self.benchmark_fn is not None:
            key = str(report['step'])
            cached = self.state.setdefault('benchmarks', {}).get(key)
            if cached is not None:
                report['isolated_benchmark'] = dict(cached)
                return
            if self.cancel.is_set() or self.stop_file.exists():
                raise MeasurementStopped('stop before isolated benchmark')
            timer = self.monotonic()
            try:
                result = self.benchmark_fn(report['step'])
            except Exception as exc:
                report['reason'] = 'isolated_benchmark_failed'
                self.state['report'] = report
                self.store.record('lifecycle', self.now().timestamp(), event='benchmark_failed',
                                  step=report['step'], error=type(exc).__name__)
                self.store.save(self.state)
                raise
            if self.cancel.is_set() or self.stop_file.exists():
                raise MeasurementStopped('stop after isolated benchmark')
            self.store.record('phase', self.now().timestamp(), phase='benchmark',
                              seconds=self.monotonic() - timer)
            result = dict(result, measured_at=self.now().isoformat())
            self.state['benchmarks'][key] = result
            report['isolated_benchmark'] = result
            self.store.save(self.state)
            self.store.record('lifecycle', self.now().timestamp(), event='benchmark_complete',
                              step=report['step'], result=result)

    def decide(self):
        timer = self.monotonic()
        snapshot, window, baseline, decision, report = self.evidence()
        report['aggregation_seconds'] = self.monotonic() - timer
        self.store.record('phase', self.now().timestamp(), phase='aggregation',
                          seconds=report['aggregation_seconds'])
        state = self.state
        if not self._debt_valid(state['start']):
            report['reason'] = 'observer_changed_during_evidence'
            state['report'] = report
            self.store.save(state)
            return report
        if decision.eligible:
            if self.cancel.is_set() or self.stop_file.exists():
                raise MeasurementStopped('stop before acceptance')
            # S3 is a bounded probe, completed only by the gate-expiry path
            # in observe(); there is no S3 promotion/acceptance window.
            final = window.step == 2 and self.max_step == 2
            if final:
                # Require a fully closed UTC freshness day overlapping S2 load.
                day = datetime.fromisoformat(self.freshness['day']).replace(tzinfo=timezone.utc)
                if not (day.timestamp() < window.ended_at.timestamp() and
                        (day + timedelta(days=1)).timestamp() > window.started_at.timestamp()):
                    report['reason'] = 'awaiting_overlapping_closed_utc_day'
                else:
                    self._benchmark(report)
                    final_snapshot = self.gate.snapshot()
                    if (final_snapshot['revision'] != snapshot['revision']
                            or protected(final_snapshot, self.now().timestamp())):
                        report['reason'] = 'gate_changed_during_benchmark'
                        state['report'] = report
                        self.store.save(state)
                        return report
                    self.freshness = self._final_freshness()
                    report['freshness'] = dict(self.freshness)
                    if not self.freshness.get('eligible'):
                        report['reason'] = 'freshness_changed_during_benchmark'
                        state['report'] = report
                        self.store.save(state)
                        return report
                    if not self._debt_valid(window.started_at.timestamp()):
                        report['reason'] = 'observer_changed_during_benchmark'
                        state['report'] = report
                        self.store.save(state)
                        return report
                    accepted = self.gate.accept_s2(
                        replace(window, freshness_ok=self.freshness['eligible']), baseline,
                        expected_revision=snapshot['revision'],
                    )
                    if not accepted.eligible:
                        report['reason'] = accepted.reason
                        state['report'] = report
                        self.store.save(state)
                        return report
                    state['accepted_step'] = window.step
                    state['status'] = 'complete'
                    report['reason'] = 'accepted_s2' if window.step == 2 else 'accepted_s3'
                    state['completed'].append(report)
                    self.cancel.set()
            else:
                confirmed = self.gate.confirm(window, baseline, expected_revision=snapshot['revision'])
                report['reason'] = confirmed.reason
                if confirmed.eligible:
                    state['accepted_step'] = window.step
                    if window.step == 0:
                        state['baseline_p95_ms'] = baseline
                    state['completed'].append(report)
                    next_snapshot = self.gate.snapshot()
                    state.update(start=self.now().timestamp(), step=next_snapshot['step'],
                                 revision=next_snapshot['revision'], epoch=next_snapshot['measurement_started_at'])
                    # Persist promotion before optional isolated writes. No HTTP
                    # runs during this boundary; fresh observations start afterwards.
                    self.store.save(state)
                    self._benchmark(report)
                    # Bracket the next window with a fresh observation.
                    self.observe(force=True)
                    state['start'] = max(state['start'], self.observation['at'])
        state['report'] = report
        self.store.save(state)
        return report

    def _debt_valid(self, start):
        if self.io is None:
            return True
        debt = self.io.snapshot('debt')
        boundary = 'mandatory_restart_at' if self.state['step'] == 2 else 'restart_at'
        return bool(self.state.get('sql_restart_pending') is None
                    and debt and debt['known'] and not debt['debt']
                    and debt.get(boundary, debt['restart_at']) <= start
                    and (self.state['step'] != 2 or self._sql_unknown(debt)['allowed'])
                    and self.now().timestamp() - debt['observed_at'] <= MAXIMUM_GAP)

    def _sql_unknown(self, debt):
        start, end = self.state['start'], self.now().timestamp()
        rows = self.store.rows('observation', start, end)
        return sql_unknown(rows, start, end, query_started_at=debt.get('query_started_at'))

    def _final_freshness(self):
        if self.io is None:
            return read_freshness(self.trino, self.freshness_targets, self.now())
        requested = self.now().timestamp()
        previous = self.io.snapshot('freshness') or {}
        sequence = previous.get('sequence', 0)
        self.io.request('freshness')
        while not self.cancel.is_set() and not self.stop_file.exists():
            fresh = self.io.snapshot('freshness')
            if fresh and fresh['observed_at'] >= requested and fresh['sequence'] > sequence:
                self.observe()
                valid = (fresh.get('eligible') and self._debt_valid(self.state['start'])
                         and self.now().timestamp() - fresh['observed_at'] <= FRESHNESS_SECONDS + MAXIMUM_GAP)
                return dict(fresh, eligible=bool(valid))
            self.cancel.wait(0.05)
        raise MeasurementStopped('stop during final freshness')

    def tick(self):
        self.observe()
        if self.state['status'] != 'complete' and self.now().timestamp() - self.last_decision >= 60:
            # Stop submission and retry admission; bounded_fetch drains existing
            # HTTP before the owner evaluates, publishes or benchmarks.
            if not self.decision_due:
                self.decision_requested_at = self.monotonic()
            self.decision_due = True

    def finish_boundary(self):
        if self.decision_requested_at is not None:
            self.store.record('phase', self.now().timestamp(), phase='http_drain',
                              seconds=self.monotonic() - self.decision_requested_at)
            self.decision_requested_at = None
        self.observe(force=True)
        self.decision_due = False
        if self.state['status'] != 'complete' and self.observation is not None:
            report = self.decide()
            self._restart_incomplete_window(report)
        self.last_decision = self.now().timestamp()
        if self.io is not None:
            self.io.request('publication')
        else:
            self.journal.flush(self.trino.connection)
        self.last_publish = self.now().timestamp()

    def _restart_incomplete_window(self, report):
        """Only the drained owner may retire a durably incomplete window.

        begin() has no HTTP duration; finish() records one even for an abort.
        A live/current in-flight start must be allowed to finish, not mistaken
        for permanent evidence loss. Ordinary complete HTTP errors and recorded
        transport errors (#2090) never reset.
        """
        self._main_thread()
        state = self.state
        if (report['reason'] != 'incomplete_coverage' or state['status'] != 'running'
                or self.cancel.is_set() or self.stop_file.exists()
                or state.get('restart_pending') is not None):
            return
        snapshot = self.gate.snapshot()
        if (snapshot['revision'] != state['revision'] or snapshot['step'] != state['step']
                or snapshot['measurement_started_at'] != state['epoch']
                or datetime.fromisoformat(report['start']).timestamp() != state['start']):
            return
        rows = self.journal.rows(datetime.fromisoformat(report['start']),
                                 datetime.fromisoformat(report['end']))
        incomplete = [r for r in rows if not attempt_covered(r)]
        if not incomplete or any(r['http_ms'] is None for r in incomplete):
            return
        at = self.now().timestamp()
        updated = dict(state, restart_pending=at)
        self.store.save_with_evidence(updated, 'rejected_window', at,
            reason='durable_incomplete_attempts', report=report,
            attempt_ids=sorted(r['attempt_id'] for r in incomplete),
            measurement_id=state['measurement_id'], step=state['step'],
            revision=state['revision'], epoch=state['epoch'])
        self.state = updated
        if self.io is not None:
            self.io.request('debt')

    def _items(self):
        while not self.cancel.is_set():
            cursor = self.state['cursor']
            self.state['cursor'] += 1
            yield self.ids[cursor % len(self.ids)]

    def _worker(self, slot):
        if slot in self.client_slots:
            return self.client_slots[slot]
        client = self.client_factory(self.state['measurement_id'], self.check)
        self.clients.append(client)
        self.client_slots[slot] = client
        return client

    def run_locked(self):
        try:
            self.initialize()
        except BaseException:
            if self.io_started:
                self.io.close()
            self.gate.lower_ceiling(0, reason='controller_initialization_failed')
            raise
        error = None
        try:
            while self.state['status'] != 'complete' and not self.cancel.is_set():
                try:
                    with closing(
                        bounded_fetch(
                            self._items(), lambda client, event_id: client.fetch_json(
                                urls.summary('eng.1', event_id).url, 'summary',
                                urls.summary('eng.1', event_id).params, force_refresh=True),
                            limit=lambda: WORKERS[self.gate.snapshot()['step']], check=self.check,
                            client_factory=self._worker, tick=self.tick,
                        )
                    ) as fetched:
                        for _, _, failure in fetched:
                            if isinstance(failure, MeasurementStopped):
                                raise failure
                            # Actual transport failures remain recorded in the attempt spool.
                            if failure is not None and not isinstance(failure, (LaneClosed, AllOriginsBlocked)):
                                if not isinstance(failure, _STATUS_ERRORS):
                                    raise failure
                                diagnostics = {name: getattr(failure, name, None) for name in (
                                    'attempt_id', 'error_type', 'error_phase',
                                )}
                                self.store.record('request_error', self.now().timestamp(),
                                    error=type(failure).__name__,
                                    **{name: value for name, value in diagnostics.items() if value is not None})
                except (LaneClosed, AllOriginsBlocked):
                    if self.stop_file.exists() or self.cancel.is_set():
                        break
                    # Existing HTTP futures have drained before evaluation and
                    # isolated benchmarking. Independent observation continues.
                    if self.decision_due:
                        self.finish_boundary()
                    else:
                        self.observe()
                    time.sleep(0.25)
        except MeasurementStopped:
            pass
        except BaseException as exc:
            error = exc
            raise
        finally:
            self.cancel.set()
            terminal_status = 'complete' if self.state['status'] == 'complete' else ('failed' if error else 'stopped')
            try:
                if self.state['status'] != 'complete':
                    self.state['status'] = 'failed' if error else 'stopped'
                    self.gate.lower_ceiling(self.state['accepted_step'])
                terminal_status = self.state['status']
                self.state['terminal_status'] = terminal_status
                self.state['status'] = 'draining'
                self.state['heartbeat'] = self.now().timestamp()
                self.store.record('lifecycle', self.state['heartbeat'], event=self.state['status'])
                self.store.save(self.state)
            finally:
                active_exc = sys.exc_info()[0] is not None
                first_close_exc = None
                try:
                    for client in self.clients:
                        try:
                            client.close()
                        except Exception as close_exc:
                            LOGGER.warning('measure_pace client close failed: %s', close_exc, exc_info=True)
                            if first_close_exc is None:
                                first_close_exc = close_exc
                        finally:
                            sess_close = getattr(getattr(client, 'session', None), 'close', None)
                            if callable(sess_close):
                                try:
                                    sess_close()
                                except Exception as sess_exc:
                                    LOGGER.debug('measure_pace session close failed: %s', sess_exc, exc_info=True)
                                    if first_close_exc is None:
                                        first_close_exc = sess_exc
                    if first_close_exc is not None and not active_exc:
                        raise first_close_exc
                finally:
                    if self.io is not None:
                        timer = self.monotonic()
                        self.io.close(publish_before=self.now())
                        self.store.record('phase', self.now().timestamp(), phase='sql_drain',
                                          seconds=self.monotonic() - timer)
                        self.state['publication'] = self.io.snapshot('publication')
                        self.state['publication_pending'] = self.journal.pending()
                    else:
                        self.journal.flush(self.trino.connection)
                    self.state['status'] = terminal_status
                    self.state.pop('terminal_status', None)
                    self.store.record('lifecycle', self.now().timestamp(), event=terminal_status)
                    self.store.save(self.state)
        return self.state


def state_path(gate):
    return gate.state_path.with_name('pace.sqlite3')


def read_status(path, *, now=None):
    if not Path(path).exists():
        return {'stale': True, 'reason': 'no_controller_state'}
    store = PaceStore(path)
    state = store.get()
    if not state:
        return {'stale': True, 'reason': 'no_controller_state'}
    report = dict(state.get('report') or {})
    now = now or now_utc()
    report.update(status=state.get('status'), accepted_step=state.get('accepted_step'),
                  completed=state.get('completed', []), heartbeat=state.get('heartbeat'),
                  publication=state.get('publication'), publication_pending=state.get('publication_pending'))
    if state.get('sql_unknown') is not None:
        report['load'] = dict(report.get('load') or {}, sql_unknown=state['sql_unknown'])
        report['sql_unknown_checked_at'] = state.get('sql_unknown_checked_at')
    report['stale'] = state.get('status') != 'complete' and (
        state.get('status') != 'running' or now.timestamp() - state.get('heartbeat', 0) > MAXIMUM_GAP)
    durable_publication = store.latest('publication')
    if durable_publication and durable_publication['at'] > (report['publication'] or {}).get('at', 0):
        report['publication'] = durable_publication
    publication = report['publication'] or {}
    report['publication_pending'] = publication.get('total_pending', report['publication_pending'])
    report['observation'] = store.latest('observation')
    report['freshness_observation'] = store.latest('freshness')
    observation = report['observation']
    if state.get('status') == 'running' and observation is not None:
        report['stale'] = report['stale'] or not observation['known'] or (
            now.timestamp() - observation.get('observed_at', observation['at']) > MAXIMUM_GAP)
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=('run', 'start', 'resume', 'status', 'stop', 'benchmark', 'publish'))
    parser.add_argument('--state-dir', type=Path, default=default_state_path().parent)
    parser.add_argument('--format', choices=('json', 'text'), default='text')
    parser.add_argument('--expected-ids-sha256')
    parser.add_argument('--allow-s3', action='store_true', help='not used in #1510 acceptance')
    parser.add_argument('--benchmark-count', type=int, default=20)
    parser.add_argument('--benchmark-at-boundaries', action='store_true',
                        help='run the isolated write benchmark after each qualified step')
    args = parser.parse_args(argv)
    args.state_dir = args.state_dir.resolve()
    store_path = args.state_dir / 'pace.sqlite3'
    stop_file = args.state_dir / 'measurement.off'
    if args.command == 'status':
        result = read_status(store_path)
        print(json.dumps(result, sort_keys=True) if args.format == 'json' else '\n'.join(format_measurement(result)))
        return 0
    if args.command == 'stop':
        args.state_dir.mkdir(parents=True, exist_ok=True)
        stop_file.touch()
        print('stop requested; check status for drained workers and safe ceiling')
        return 0
    store = PaceStore(store_path)
    try:
        with store.lock():
            return _run_owned(args, store, stop_file, parser)
    except ControllerBusy as exc:
        parser.exit(2, str(exc) + '\n')
    return 0


def _run_owned(args, store, stop_file, parser):
    from .denominator import load_denominator
    from .transport import EspnHttpClient
    from .trino_manager import EspnTrinoTableManager
    from .attempts import AttemptJournal
    gate = None
    trino = None
    try:
        previous = store.get()
        if previous and previous.get('status') == 'draining' and previous.get('terminal_status') == 'complete':
            previous = recover_completed_drain(
                store, previous, AttemptJournal(args.state_dir / 'http-attempts.sqlite3'), now_utc())
        if args.command == 'publish':
            from .pace_io import drain_publication
            trino = EspnTrinoTableManager()
            result = drain_publication(AttemptJournal(args.state_dir / 'http-attempts.sqlite3'),
                                       trino, store, now_utc, now_utc())
            print(json.dumps(result, sort_keys=True))
            return 1 if result['error'] else 0
        if args.command == 'run' and (stop_file.exists() or (previous and previous.get('status') == 'complete')):
            print('controller complete or explicitly stopped; no measurement started')
            return 0
        if args.command in ('start', 'resume') and previous and previous.get('status') == 'complete':
            raise ValueError('measurement already complete; use status or publish')
        gate = TransportGate(lane='history', state_path=args.state_dir / 'gate.json')
        trino = EspnTrinoTableManager()
        ids = accepted_ids(trino)
        if args.expected_ids_sha256 and digest(ids) != args.expected_ids_sha256:
            raise ValueError('accepted ID fingerprint differs from pinned baseline')
        if args.command == 'benchmark':
            from .pace_benchmark import benchmark
            result = benchmark(trino, store, args.state_dir, ids, count=args.benchmark_count)
            print(json.dumps(result, sort_keys=True))
            return 0
        if args.command == 'start' and store.get() is not None:
            raise ValueError('state exists; use resume')
        if args.command == 'resume' and store.get() is None:
            raise ValueError('no state to resume')
        # Explicit start/resume is the authorized removal of this runner's stop flag.
        if args.command in ('start', 'resume'):
            stop_file.unlink(missing_ok=True)
        journal = AttemptJournal(args.state_dir / 'http-attempts.sqlite3')
        def factory(measurement_id, check):
            def sleep(seconds):
                return interruptible_sleep(seconds, check)

            return EspnHttpClient(
                gate=TransportGate(lane='history', state_path=gate.state_path, sleep_fn=sleep),
                raw_store_uri=(args.state_dir / 'measurement-raw' / measurement_id).as_uri(),
                run_id=measurement_id, task_id='measure_pace', measurement_id=measurement_id,
                before_attempt=check, sleep_fn=sleep,
            )
        def boundary_benchmark(step):
            from .pace_benchmark import benchmark
            return benchmark(trino, store, args.state_dir, ids,
                             count=args.benchmark_count, step=step)
        denominator = load_denominator()
        controller = Controller(gate=gate, journal=journal, store=store, ids=ids,
                                trino=trino, targets=sorted(denominator.live_targets()),
                                freshness_targets=sorted(denominator.targets()),
                                client_factory=factory, stop_file=stop_file,
                                history_stop=args.state_dir / 'history.off', max_step=3 if args.allow_s3 else 2,
                                benchmark_fn=boundary_benchmark if args.benchmark_at_boundaries else None,
                                io_factory=EspnTrinoTableManager)
        old = {sig: signal.signal(sig, lambda *_: controller.cancel.set())
               for sig in (signal.SIGINT, signal.SIGTERM)}
        try:
            controller.run_locked()
        finally:
            for sig, handler in old.items():
                signal.signal(sig, handler)

    except BaseException:
        if gate is not None:
            try:
                state = store.get()
            except Exception:
                state = None
            safe = state.get('accepted_step', 0) if isinstance(state, dict) else 0
            if type(safe) is not int or safe not in range(3):
                safe = 0
            gate.lower_ceiling(safe, reason='controller_exit')
        raise
    finally:
        closer = getattr(trino, 'close', None)
        if callable(closer):
            active_exc = sys.exc_info()[0] is not None
            try:
                closer()
            except Exception:
                if not active_exc:
                    raise
                LOGGER.debug('measure_pace trino close failed', exc_info=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
