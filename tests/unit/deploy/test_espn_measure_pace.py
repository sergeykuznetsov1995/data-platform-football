"""Controller, workload, isolation and runtime CLI tests; no origin or live Trino."""
from dataclasses import replace
from datetime import datetime, timedelta, timezone
import json
import math
from pathlib import Path
import threading
from types import SimpleNamespace

import pytest

from scrapers.espn.attempts import AttemptJournal
from scrapers.espn.gate import TransportGate, load_transport_policy
from scrapers.espn.measure_pace import (Controller, MeasurementStopped, accepted_ids, digest,
                                      main, read_status, validate_state)
from scrapers.espn.pace_report import SQL_UNKNOWN_TOTAL, format_measurement, load_evidence, sql_unknown
from scrapers.espn.pace_store import ControllerBusy, PaceStore
from scrapers.espn.transport_contracts import LaneClosed

pytestmark = pytest.mark.unit
START = datetime(2026, 10, 1, 23, 45, tzinfo=timezone.utc)


class Clock:
    def __init__(self):
        self.now = START
    def __call__(self):
        return self.now


class _StubCursor:
    def execute(self, _sql):
        return None
    def fetchall(self):
        return []
    def close(self):
        return None


class _StubConnection:
    def cursor(self):
        return _StubCursor()


class Trino:
    def __init__(self):
        self.debt = 0
        self.owner = threading.get_ident()
        self.connection = _StubConnection()
        self.unknown = False
    def execute_query(self, sql, *args):
        assert threading.get_ident() == self.owner
        if self.unknown:
            raise RuntimeError('offline')
        if 'AS debt' in sql:
            return [[self.debt]]
        return [['eng.1', 100, 100, 0, 0, 0, None, 0]]


class Journal:
    def __init__(self):
        self.data = []
        self.complete = True
    def rows(self, start, end):
        return [r for r in self.data if start <= datetime.fromisoformat(r['requested_at']) < end]
    def coverage(self, start, end):
        return self.complete and bool(self.rows(start, end))
    def flush(self, conn, **kwargs):
        return 0
    def pending(self, **kwargs):
        return 0


@pytest.fixture
def controller(tmp_path, monkeypatch):
    # The pace tests supply a certified schedule. Archive and SQL integration
    # run together in test_espn_freshness_source.
    from scrapers.espn.freshness_source import SourceDay
    monkeypatch.setattr("scrapers.espn.criterion.read_source_day", lambda *_: SourceDay())
    clock = Clock()
    policy = load_transport_policy()
    policy = replace(policy, pace=replace(policy.pace, minimum_window_seconds=(300, 300, 86400)))
    gate = TransportGate(policy, tmp_path / 'gate.json', lane='history', step_ceiling=3,
                         utcnow_fn=clock, sleep_fn=lambda _: None)
    result = Controller(gate=gate, journal=Journal(), store=PaceStore(tmp_path / 'pace.sqlite3'),
                        ids=(1, 2, 3), trino=Trino(), targets=('eng.1',),
                        client_factory=lambda *_: None, stop_file=tmp_path / 'measurement.off', now=clock)
    result.initialize()
    result.clock = clock
    return result


def fill_window(c, seconds=300, *, load=True, observation_gap=False, latency=100):
    start = c.state['start']
    step = c.state['step']
    count_per_bin = int(c.gate.policy.steps[step] * 0.5 * 5 * 0.8)
    count = int(count_per_bin * seconds / 300) if load else 1
    for index in range(count):
        requested = datetime.fromtimestamp(start + index * seconds / count, timezone.utc)
        c.journal.data.append(dict(attempt_id=f'{step}-{start}-{index}',
            requested_at=requested.isoformat(), origin='https://site.web.api.espn.com',
            endpoint='summary', lane='history', step=step, status=200, timeout=False,
            http_ms=latency, complete=True, measurement_id=c.state['measurement_id']))
    observations = []
    for offset in range(10, seconds + 1, 10):
        if observation_gap and offset == 20:
            continue
        if observation_gap and offset == 30:
            continue
        if observation_gap and offset == 40:
            continue
        observations.append(dict(at=start + offset, known=True, debt=0, protected=False,
                                 step=step, revision=c.state['revision'], error=None))
    with c.store.db() as db:
        db.executemany('INSERT INTO evidence(kind, at, payload) VALUES (?, ?, ?)',
            [('observation', o['at'], json.dumps({k: v for k, v in o.items() if k != 'at'}))
             for o in observations])
    c.clock.now = datetime.fromtimestamp(start + seconds, timezone.utc)
    c.observation = observations[-1]
    c.state['heartbeat'] = start + seconds
    c.freshness = dict(day=(c.clock().date() - timedelta(days=1)).isoformat(),
                       due=100, ok=100, eligible=True, checked_at=start + seconds)


def test_steps_require_loaded_complete_windows_and_stop_at_s2(controller):
    c = controller
    fill_window(c)
    assert c.decide()['reason'] == 'eligible'
    assert c.gate.snapshot()['confirmed_ceiling'] == 1
    assert c.state['baseline_p95_ms'] == 100
    fill_window(c)
    assert c.decide()['reason'] == 'eligible'
    assert c.gate.snapshot()['confirmed_ceiling'] == 2
    fill_window(c, 86400)
    report = c.decide()
    assert report['reason'] == 'accepted_s2'
    assert c.state['status'] == 'complete'
    assert c.gate.snapshot()['confirmed_ceiling'] == 2
    assert c.state['accepted_step'] == 2
    assert len(c.state['completed']) == 3


@pytest.mark.parametrize('mode,reason', [('underload', 'insufficient_load'),
                                        ('gap', 'incomplete_coverage'),
                                        ('spool', 'incomplete_coverage'),
                                        ('freshness', 'freshness_unknown_or_low')])
def test_missing_or_bad_evidence_never_promotes(controller, mode, reason):
    c = controller
    fill_window(c, load=mode != 'underload', observation_gap=mode == 'gap')
    if mode == 'spool':
        c.journal.complete = False
    if mode == 'freshness':
        c.freshness['eligible'] = False
    assert c.decide()['reason'] == reason
    assert c.gate.snapshot()['confirmed_ceiling'] == 0


def test_known_pause_is_not_unknown_evidence(controller):
    c = controller
    fill_window(c)
    observations = c.store.rows('observation', c.state['start'], c.observation['at'])
    for o in observations:
        o['debt'] = 1
    result = load_evidence(c.journal.data, observations, START, c.clock(), step=0, policy=c.gate.policy)
    assert result['continuous']
    assert result['paused_intervals'] == 1
    assert result['eligible_intervals'] == 0
    observations[2]['known'] = False
    result = load_evidence(c.journal.data, observations, START, c.clock(), step=0, policy=c.gate.policy)
    assert not result['continuous']
    assert result['unknown_intervals'] == 1


def test_restart_retains_identity_baseline_but_records_gap_and_restarts_window(controller):
    c = controller
    fill_window(c)
    c.decide()
    previous = c.store.get()
    c.clock.now += timedelta(seconds=61)
    c.observation = None
    c.initialize()
    assert c.state['measurement_id'] == previous['measurement_id']
    assert c.state['baseline_p95_ms'] == 100
    assert c.state['step'] == 1
    assert c.state['start'] == c.clock().timestamp()
    assert c.state['start'] > previous['start']
    assert len(c.store.rows('lifecycle', 0, c.clock().timestamp())) >= 2


def test_restart_after_eight_days_preserves_s1_and_requires_new_full_s2_window(controller):
    c = controller
    for _ in range(2):
        fill_window(c)
        c.decide()
    fill_window(c, 86400)
    c.state['cursor'] = 2
    c.state['benchmarks'] = {'1': {'isolated': True, 'p95_seconds': 1}}
    c.store.save(c.state)
    previous = c.store.get()
    c.clock.now += timedelta(days=8)
    c.observation = None
    c.initialize()
    for key in ('measurement_id', 'accepted_step', 'baseline_p95_ms',
                'completed', 'cursor', 'benchmarks'):
        assert c.state[key] == previous[key]
    assert c.state['accepted_step'] == 1
    assert c.state['step'] == 2
    assert c.state['start'] == c.clock().timestamp()
    assert c.evidence()[-1]['metrics']['attempts'] == 0
    fill_window(c, 300)
    assert c.decide()['reason'] == 'window_too_short'
    assert c.state['status'] == 'running'
    assert c.state['accepted_step'] == 1
    # Start another covered window so the helper supplies unique attempts.
    c.clock.now += timedelta(seconds=31)
    c.observe(force=True)
    fill_window(c, 86400)
    assert c.decide()['reason'] == 'accepted_s2'
    assert c.state['accepted_step'] == 2


def test_second_process_lock_cannot_touch_first_controller(tmp_path):
    import subprocess
    import sys
    store = PaceStore(tmp_path / 'pace.sqlite3')
    store.save({'sentinel': True})
    with store.lock():
        code = "from scrapers.espn.pace_store import PaceStore; s=PaceStore(%r); s.lock().__enter__()" % str(store.path)
        result = subprocess.run([sys.executable, '-c', code], capture_output=True, text=True)
        assert result.returncode != 0
        assert 'another ESPN pace controller' in result.stderr
    assert store.get() == {'sentinel': True}


def test_stop_and_unknown_live_debt_pause_before_http(controller):
    c = controller
    c.stop_file.touch()
    with pytest.raises(MeasurementStopped):
        c.check()
    c.stop_file.unlink()
    c.trino.unknown = True
    c.clock.now += timedelta(seconds=10)
    c.observe(force=True)
    with pytest.raises(LaneClosed, match='unknown'):
        c.check()
    assert not c.observation['known']


def test_reset_restarts_window_and_lowering_keeps_hold(controller):
    c = controller
    fill_window(c)
    c.decide()
    permit = c.gate.acquire('core')
    c.gate.report(permit, status=429)
    c.clock.now += timedelta(seconds=10)
    c.observe(force=True)
    assert c.state['start'] == c.clock().timestamp()
    before = c.gate.snapshot()
    after = c.gate.lower_ceiling(0)
    assert after['confirmed_ceiling'] == 0
    assert after['cooldown_until'] == before['cooldown_until']
    assert after['history_frozen_until'] == before['history_frozen_until']
    assert not c.gate.lower_ceiling(3)['confirmed_ceiling']


def test_real_attempt_spool_missing_completion_blocks_coverage(tmp_path):
    clock = Clock()
    journal = AttemptJournal(tmp_path / 'attempts.sqlite3', utcnow_fn=clock)
    attempt = journal.begin(run_id='r', task_id='m', requested_at=clock(),
                            origin='https://site.web.api.espn.com', endpoint='summary',
                            lane='history', step=0, measurement_id='m')
    assert not journal.coverage(clock(), clock() + timedelta(seconds=1))
    journal.finish(attempt, status=200, timeout=False, http_ms=10, direct_bytes=10)
    assert journal.coverage(clock(), clock() + timedelta(seconds=1))
    assert len(journal.rows(clock(), clock() + timedelta(seconds=1))) == 1
    assert journal.rows(clock() + timedelta(seconds=1), clock() + timedelta(seconds=2)) == []


def test_status_missing_and_dead_heartbeat_warns_without_network(controller, capsys):
    c = controller
    assert read_status(c.store.path, now=c.clock())['stale'] is False
    c.clock.now += timedelta(seconds=31)
    assert read_status(c.store.path, now=c.clock())['stale']
    assert '⚠️' in format_measurement(read_status(c.store.path, now=c.clock()))[0]
    main(['status', '--state-dir', str(c.store.path.parent / 'missing'), '--format', 'json'])
    assert json.loads(capsys.readouterr().out)['stale']


def test_workload_hash_and_persisted_state_validation(controller):
    c = controller
    with pytest.raises(ValueError, match='incompatible'):
        validate_state(c.state, c.state['policy_hash'], digest([99]))
    state = dict(c.state, start=float('nan'))
    with pytest.raises(ValueError, match='timestamp'):
        validate_state(state, state['policy_hash'], state['workload_hash'])


def test_p95_uses_raw_profile_rows_and_keeps_global_errors(controller):
    c = controller
    fill_window(c)
    c.journal.data[0]['status'] = 403
    c.journal.data[0]['origin'] = 'https://site.api.espn.com'
    c.journal.data[0]['measurement_id'] = None
    report = c.decide()
    assert report['reason'] == 'error_share'
    assert report['metrics']['attempts_b'] == 1
    assert report['metrics']['count_403'] == 1
    assert report['profile_p95_ms'] == 100


def test_run_stop_drains_and_returns_to_accepted_step(controller, monkeypatch):
    c = controller
    fill_window(c)
    c.decide()
    assert c.gate.snapshot()['confirmed_ceiling'] == 1
    c.observation = None
    c.stop_file.touch()
    c.run_locked()
    assert c.state['status'] == 'stopped'
    assert c.gate.snapshot()['confirmed_ceiling'] == 0


def test_request_error_correlates_with_durable_http_attempt(controller, monkeypatch):
    import requests
    from scrapers.espn import measure_pace
    from scrapers.espn.transport import EspnHttpClient, DirectTransportError
    from scrapers.espn.raw_store import EspnRawStore
    from tests.unit.scrapers.test_espn_transport import FakeSession
    from tests.unit.scrapers.test_espn_pace_report import Connection

    c = controller
    c.journal = AttemptJournal(c.store.path.parent/'attempts.sqlite3', utcnow_fn=c.clock)
    c.trino.connection = Connection()
    session = FakeSession([requests.ConnectionError('private URL token=secret')])
    session.close = lambda: None
    c.client_factory = lambda identity, check: EspnHttpClient(
        EspnRawStore.from_uri((c.store.path.parent/'raw').as_uri()), gate=c.gate,
        session=session, attempt_journal=c.journal, measurement_id=identity,
        utcnow_fn=c.clock, environ={}, before_attempt=check)

    def one_failure(items, fetch, *, client_factory, **_kwargs):
        client = client_factory(0)
        try:
            fetch(client, next(items))
        except DirectTransportError as exc:
            yield 1, None, exc
        else:
            pytest.fail('transport failure expected')
        c.cancel.set()
    monkeypatch.setattr(measure_pace, 'bounded_fetch', one_failure)
    c.run_locked()
    row, = c.journal.rows()
    error = PaceStore(c.store.path).latest('request_error')
    assert {k: error[k] for k in ('error', 'attempt_id', 'error_type', 'error_phase')} == {
        'error': 'DirectTransportError', 'attempt_id': row['attempt_id'],
        'error_type': 'ConnectionError', 'error_phase': 'request'}
    assert row['complete'] is False and c.journal.pending() == 0
    assert 'private' not in json.dumps(error)


def test_request_error_without_http_diagnostics_keeps_legacy_shape(controller, monkeypatch):
    from scrapers.espn import measure_pace
    from scrapers.espn.transport import DirectTransportError
    c = controller
    def one_failure(*_args, **_kwargs):
        yield 1, None, DirectTransportError('raw store failure')
        c.cancel.set()
    monkeypatch.setattr(measure_pace, 'bounded_fetch', one_failure)
    c.run_locked()
    assert c.store.latest('request_error') == {
        'at': c.now().timestamp(), 'error': 'DirectTransportError'}


def test_accepted_ids_exact_season_and_cardinality():
    queries = []
    trino = SimpleNamespace(execute_query=lambda sql: queries.append(sql) or [[i] for i in range(380)])
    assert accepted_ids(trino) == list(range(380))
    assert "competition_slug='eng.1' AND season_year=2015" in queries[0]
    trino.execute_query = lambda _: [[1]]
    with pytest.raises(ValueError, match='380'):
        accepted_ids(trino)


def test_supervisor_run_does_not_clear_explicit_stop(tmp_path, capsys):
    stop = tmp_path / 'measurement.off'
    stop.touch()
    assert main(['run', '--state-dir', str(tmp_path)]) == 0
    assert stop.exists()
    assert not (tmp_path / 'gate.json').exists()
    assert 'explicitly stopped' in capsys.readouterr().out


def test_supervisor_run_completed_is_idle_without_network(tmp_path):
    store = PaceStore(tmp_path / 'pace.sqlite3')
    store.save({'status': 'complete'})
    assert main(['run', '--state-dir', str(tmp_path)]) == 0
    assert not (tmp_path / 'gate.json').exists()


def test_boundary_benchmark_runs_once_and_new_window_starts_afterwards(controller):
    c = controller
    calls = []
    def benchmark(step):
        calls.append(step)
        assert c.store.get()['step'] == 1
        c.clock.now += timedelta(seconds=40)
        return {'p95_seconds': 1.2, 'isolated': True}
    c.benchmark_fn = benchmark
    fill_window(c)
    report = c.decide()
    assert calls == [0]
    assert report['isolated_benchmark']['isolated']
    assert c.state['start'] == c.clock().timestamp()
    assert c.state['step'] == 1
    assert c.state['accepted_step'] == 0


def test_s3_expiry_finishes_on_s2_under_virtual_clock(controller):
    c = controller
    c.max_step = 3
    with c.gate._state() as state:
        state['confirmed_ceiling'] = state['step'] = 3
        state['s3_expires_at'] = c.clock().timestamp() + 21600
        c.gate._event(state, c.clock().timestamp(), 'step', 'confirmed', 3)
    snap = c.gate.snapshot()
    c.state.update(step=3, revision=snap['revision'], epoch=snap['measurement_started_at'], accepted_step=2)
    c.clock.now += timedelta(seconds=21600)
    c.observe(force=True)
    assert c.gate.snapshot()['confirmed_ceiling'] == 2
    assert c.state['status'] == 'complete'
    assert c.state['accepted_step'] == 2


def test_benchmarks_record_all_completed_steps_and_failures_are_visible(controller):
    c = controller
    called = []
    c.benchmark_fn = lambda step: called.append(step) or {'isolated': True, 'p95_seconds': step + 1}
    for seconds in (300, 300, 86400):
        fill_window(c, seconds)
        c.decide()
    assert called == [0, 1, 2]
    assert [r['step'] for r in c.state['completed']] == [0, 1, 2]
    assert all(r['isolated_benchmark']['isolated'] for r in c.state['completed'])


def test_failed_boundary_benchmark_does_not_claim_write_measurement(controller):
    c = controller
    def fail(step):
        raise RuntimeError('isolated write failed')
    c.benchmark_fn = fail
    fill_window(c)
    with pytest.raises(RuntimeError, match='isolated write failed'):
        c.decide()
    assert 'isolated_benchmark' not in c.state['completed'][-1]
    assert c.state['status'] != 'complete'


def test_tick_requests_drain_instead_of_running_benchmark_with_workers(controller):
    c = controller
    called = []
    c.benchmark_fn = lambda step: called.append(step) or {'isolated': True, 'p95_seconds': 1}
    fill_window(c)
    c.tick()
    assert c.decision_due
    assert not called
    with pytest.raises(LaneClosed, match='drain'):
        c.check()
    c.finish_boundary()
    assert called == [0]


def test_final_benchmark_cannot_accept_new_protection_without_revision_change(controller):
    c = controller
    for _ in range(2):
        fill_window(c)
        c.decide()
    fill_window(c, 86400)
    def protect(step):
        assert step == 2
        with c.gate._state() as state:
            state['history_frozen_until'] = c.clock().timestamp() + 1800
        return {'isolated': True, 'p95_seconds': 1}
    c.benchmark_fn = protect
    report = c.decide()
    assert report['reason'] == 'gate_changed_during_benchmark'
    assert c.state['status'] != 'complete'
    assert c.state['accepted_step'] == 1


def test_first_known_observation_after_unknown_starts_fresh_qualifying_window(controller):
    c = controller
    c.trino.unknown = True
    c.clock.now += timedelta(seconds=10)
    c.observe(force=True)
    unknown_start = c.state['start']
    assert not c.observation['known']
    c.trino.unknown = False
    c.clock.now += timedelta(seconds=10)
    c.observe(force=True)
    assert c.state['start'] > unknown_start
    assert c.state['start'] == c.clock().timestamp()
    fill_window(c, 600)
    assert c.decide()['reason'] == 'eligible'
    assert c.gate.snapshot()['confirmed_ceiling'] == 1


def test_checkout_wrapper_help_from_arbitrary_directory(tmp_path):
    import os
    from pathlib import Path
    import subprocess
    import sys
    wrapper = Path(__file__).resolve().parents[3] / 'deploy' / 'espn' / 'measure_pace.py'
    environment = dict(os.environ)
    environment.pop('PYTHONPATH', None)
    result = subprocess.run([sys.executable, str(wrapper), '--help'], cwd=tmp_path,
                            env=environment, capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, result.stderr
    assert 'benchmark-at-boundaries' in result.stdout
    assert 'run,start,resume,status,stop,benchmark' in result.stdout


@pytest.mark.parametrize('protection', ['reset', 'history_freeze'])
def test_final_acceptance_rechecks_gate_atomically_after_freshness_sql(controller, protection, monkeypatch):
    c = controller
    for _ in range(2):
        fill_window(c)
        c.decide()
    fill_window(c, 86400)
    from scrapers.espn import measure_pace
    read_day = measure_pace.read_day
    def freshness_with_concurrent_protection(*args):
        result = read_day(*args)
        if protection == 'reset':
            c.gate.report(c.gate.acquire('core'), status=429)
        else:
            with c.gate._state() as state:
                state['history_frozen_until'] = c.clock().timestamp() + 1800
        return result
    monkeypatch.setattr(measure_pace, "read_day", freshness_with_concurrent_protection)
    report = c.decide()
    assert report['reason'] in ('stale_revision', 'protection_active')
    assert c.state['status'] != 'complete'
    assert c.state['accepted_step'] == 1
    assert not any(e['kind'] == 'accepted' for e in c.gate.snapshot()['events'])


def test_supervisor_failure_restart_runs_without_creating_operator_stop(tmp_path, monkeypatch):
    from scrapers.espn import measure_pace, trino_manager
    store = PaceStore(tmp_path / 'pace.sqlite3')
    store.save({'status': 'failed', 'accepted_step': 0})
    calls = []
    monkeypatch.setattr(trino_manager, 'EspnTrinoTableManager', lambda: Trino())
    monkeypatch.setattr(measure_pace, 'accepted_ids', lambda _: list(range(380)))
    monkeypatch.setattr(Controller, 'run_locked', lambda self: calls.append(self))
    assert main(['run', '--state-dir', str(tmp_path), '--benchmark-at-boundaries']) == 0
    assert len(calls) == 1
    assert not (tmp_path / 'measurement.off').exists()


def test_documented_supervisor_survives_reboot_without_clearing_operator_stop():
    from configparser import ConfigParser
    from pathlib import Path
    import shlex
    root = Path(__file__).resolve().parents[3]
    unit = ConfigParser(interpolation=None)
    unit.read_string((root / 'deploy/espn/systemd/espn-1510-measure.service').read_text())
    assert 'docker.service' in unit['Unit']['Requires'].split()
    assert 'docker.service' in unit['Unit']['After'].split()
    assert unit['Unit']['StartLimitIntervalSec'] == '0'
    assert unit['Install']['WantedBy'] == 'multi-user.target'
    service = unit['Service']
    assert service['Type'] == 'simple'
    assert service['Restart'] == 'on-failure'
    assert service['RestartSec'] == '15s'
    assert service['TimeoutStopSec'] == 'infinity'
    assert 'ExecStop' not in service
    assert shlex.split(service['ExecStart']) == [
        '/usr/bin/docker', 'exec', 'espn-live-airflow-scheduler-1', 'python', '-m',
        'scrapers.espn.measure_pace', 'run', '--benchmark-at-boundaries',
        '--expected-ids-sha256',
        'eedc73cf4e3748fd589cd8a9aae0209c87bf5f0a0299628dd69ac40e0e864133',
    ]
    text = (root / 'deploy/espn/README.md').read_text()
    assert 'install -m 0644 deploy/espn/systemd/espn-1510-measure.service /etc/systemd/system/espn-1510-measure.service' in text
    assert 'systemctl daemon-reload' in text
    assert 'systemctl enable --now espn-1510-measure.service' in text
    assert 'systemd-run --unit=espn-1510-measure' not in text


def test_documented_service_replacement_resumes_after_operator_stop(tmp_path, monkeypatch):
    from pathlib import Path
    import shlex
    from scrapers.espn import trino_manager
    root = Path(__file__).resolve().parents[3]
    text = (root / 'deploy/espn/README.md').read_text()
    override = '/run/systemd/system/espn-1510-measure.service.d/resume.conf'
    setup = text.index(f'sudo tee {override}')
    enable = text.index('sudo systemctl enable --now espn-1510-measure.service', setup)
    cleanup = text.index(f'sudo rm {override}', enable)
    block = text[setup:enable]
    assert 'Restart=no\nExecStart=\nExecStart=' in block
    command = shlex.split(block.split('ExecStart=\nExecStart=', 1)[1].splitlines()[0])
    permanent = (root / 'deploy/espn/systemd/espn-1510-measure.service').read_text()
    expected = shlex.split(permanent.split('ExecStart=', 1)[1].splitlines()[0])
    expected[6] = 'resume'
    assert command == expected
    verification = text[enable:cleanup]
    assert 'measure_pace status --format json' in verification
    assert all(field in verification for field in ('status=running', 'heartbeat', 'stale=false'))
    assert 'sudo systemctl daemon-reload' in text[cleanup:]

    store = PaceStore(tmp_path / 'pace.sqlite3')
    store.save({'status': 'stopped', 'accepted_step': 1})
    assert main(['stop', '--state-dir', str(tmp_path)]) == 0
    stop_file = tmp_path / 'measurement.off'
    assert stop_file.exists()
    calls = []
    monkeypatch.setattr(trino_manager, 'EspnTrinoTableManager', lambda: Trino())
    monkeypatch.setattr('scrapers.espn.measure_pace.accepted_ids', lambda _: list(range(380)))
    monkeypatch.setattr('scrapers.espn.measure_pace.digest', lambda _: command[-1])
    monkeypatch.setattr(Controller, 'run_locked', lambda self: calls.append(stop_file.exists()))
    assert main(command[6:] + ['--state-dir', str(tmp_path)]) == 0
    assert calls == [False]
    assert store.get()['accepted_step'] == 1


def test_full_s3_opt_in_progression_expires_to_previously_accepted_s2(controller):
    c = controller
    c.max_step = 3
    for seconds in (300, 300, 86400):
        fill_window(c, seconds)
        assert c.decide()['reason'] == 'eligible'
    assert c.gate.snapshot()['confirmed_ceiling'] == 3
    assert c.state['accepted_step'] == 2
    assert c.state['status'] == 'running'
    c.clock.now += timedelta(seconds=21600)
    c.observe(force=True)
    assert c.gate.snapshot()['confirmed_ceiling'] == 2
    assert c.state['status'] == 'complete'
    assert c.state['report']['reason'] == 's3_expired_return_s2'


def test_slow_final_benchmark_is_reused_without_relaxing_evidence_age(controller):
    c = controller
    for _ in range(2):
        fill_window(c)
        c.decide()
    fill_window(c, 86400)
    calls = []
    def slow(step):
        calls.append(step)
        c.clock.now += timedelta(seconds=301)
        return {'isolated': True, 'p95_seconds': 100}
    c.benchmark_fn = slow
    report = c.decide()
    assert report['reason'] == 'stale_window'
    assert c.state['status'] == 'running'
    measured_at = report['isolated_benchmark']['measured_at']
    assert c.store.get()['benchmarks']['2']['measured_at'] == measured_at
    # Fresh evidence needs a new uninterrupted window after the observation gap.
    c.observe(force=True)
    fill_window(c, 86400)
    report = c.decide()
    assert report['reason'] == 'accepted_s2'
    assert report['isolated_benchmark']['measured_at'] == measured_at
    assert calls == [2]


def test_slow_debt_result_never_renews_http_admission(controller):
    c = controller
    original = c.trino.execute_query
    def slow(sql, *args):
        result = original(sql, *args)
        if 'AS debt' in sql:
            c.clock.now += timedelta(seconds=31)
        return result
    c.trino.execute_query = slow
    c.observe(force=True)
    with pytest.raises(LaneClosed, match='unknown or stale'):
        c.check()
    assert not c.observation['known']


class AsyncSQL:
    """Production lane fixture: one manager/connection per constructing thread."""
    def __init__(self):
        self.owner = threading.get_ident()
        self.name = threading.current_thread().name.rsplit('-', 1)[-1]
        self.connection = self
        self.closed = False
    def execute_query(self, sql):
        assert threading.get_ident() == self.owner
        return [[0]] if 'AS debt' in sql else [['eng.1', 100, 100, 0, 0, 0, None, 0]]
    def cursor(self):
        assert threading.get_ident() == self.owner
        return _StubCursor()
    def close(self):
        assert threading.get_ident() == self.owner
        self.closed = True


def eventually(predicate, timeout=3):
    import time
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() >= deadline:
            pytest.fail('condition did not become true')
        time.sleep(0.005)


def async_io(c, *, factory=AsyncSQL, read=None, publish=None, publish_seconds=60,
             observe_seconds=0.01):
    from scrapers.espn.measure_pace import read_freshness
    from scrapers.espn.pace_io import PaceIO
    if publish is not None:
        c.journal.flush = publish
    c.io = PaceIO(factory=factory, gate=c.gate, journal=c.journal, store=c.store,
                  targets=c.targets, now=c.now, read_freshness=read or read_freshness,
                  observe_seconds=observe_seconds, freshness_seconds=60, publish_seconds=publish_seconds)
    c.io.start()
    c.io_started = True
    return c.io


def test_async_observer_survives_blocked_publication_freshness_and_aggregation(controller):
    c = controller
    release = threading.Event()
    publishing, freshness = threading.Event(), threading.Event()
    managers = []
    def factory():
        manager = AsyncSQL()
        managers.append(manager)
        return manager
    def publish(connection, **kwargs):
        assert connection.owner == threading.get_ident()
        assert kwargs == dict(max_batches=1, blocking=False, batch_size=2000)
        publishing.set()
        assert release.wait(5)
        return 0
    def fresh(manager, targets, now):
        assert manager.owner == threading.get_ident()
        freshness.set()
        assert release.wait(5)
        return dict(eligible=True, checked_at=now.timestamp(), day='2026-09-30')
    io = async_io(c, factory=factory, read=fresh, publish=publish)
    try:
        assert publishing.wait(2) and freshness.wait(2)
        eventually(lambda: io.snapshot('debt'))
        c.observe()
        initial = len(c.store.rows('observation', 0, c.now().timestamp()))
        # Deliberately block owner aggregation until independent observations land.
        original = c.evidence
        def slow_evidence():
            eventually(lambda: len(c.store.rows('observation', 0, c.now().timestamp())) >= initial + 3)
            return original()
        c.evidence = slow_evidence
        assert c.decide()['reason'] != 'eligible'
        c.check()  # Fresh debt allows HTTP despite blocked unrelated SQL.
        assert len({manager.owner for manager in managers}) == 3
        assert all(manager.owner != c.owner for manager in managers)
        assert not release.is_set()
    finally:
        release.set()
        io.close()
    assert all(manager.closed for manager in managers)
    assert not any(thread.is_alive() for thread in io.threads)


def test_async_slow_debt_stays_stale_until_real_recovery(controller):
    c = controller
    entered, release = threading.Event(), threading.Event()
    class Slow(AsyncSQL):
        def execute_query(self, sql):
            if self.name == 'debt':
                entered.set()
                assert release.wait(5)
            return super().execute_query(sql)
    io = async_io(c, factory=Slow, publish=lambda *_args, **_kwargs: 0)
    try:
        assert entered.wait(2)
        with pytest.raises(LaneClosed, match='unknown or stale'):
            c.check()
        c.clock.now += timedelta(seconds=31)
        release.set()
        eventually(lambda: io.snapshot('debt'))
        # The first slow result is recorded as unknown, not a completion heartbeat.
        eventually(lambda: any(row.get('error') == 'debt_query_stale'
            for row in c.store.rows('observation', 0, c.now().timestamp())))
        eventually(lambda: io.snapshot('debt')['known'])
        c.observe()
        assert c.state['start'] == c.now().timestamp()
        c.check()
        c.clock.now += timedelta(seconds=31)
        with pytest.raises(LaneClosed, match='unknown or stale'):
            c.check()
    finally:
        release.set()
        io.close()


def test_async_publication_failure_is_durable_and_retry_is_coalesced(controller):
    c = controller
    calls = []
    def publish(conn, **kwargs):
        calls.append(conn)
        if len(calls) == 1:
            raise RuntimeError('write failed')
        return 200
    io = async_io(c, publish=publish, publish_seconds=0.05)
    try:
        eventually(lambda: io.snapshot('publication'))
        assert io.snapshot('publication')['error'] == 'RuntimeError'
        c.observe()
        assert c.store.rows('publication', 0, c.now().timestamp())[-1]['error'] == 'RuntimeError'
        assert len(calls) == 1
        io.request('publication')
        eventually(lambda: len(calls) == 2 and io.snapshot('publication')['error'] is None)
        assert calls[0] is calls[1]
        assert io.snapshot('publication')['published'] == 200
    finally:
        io.close()


def test_async_stop_waits_for_inflight_sql_and_closes_owned_connections(controller):
    c = controller
    entered, release, closed = threading.Event(), threading.Event(), threading.Event()
    def publish(*args, **kwargs):
        entered.set()
        assert release.wait(5)
        return 0
    io = async_io(c, publish=publish)
    assert entered.wait(2)
    closer = threading.Thread(target=lambda: (io.close(), closed.set()))
    closer.start()
    try:
        assert not closed.wait(0.05)
        assert any(thread.is_alive() for thread in io.threads)
    finally:
        release.set()
        closer.join(3)
    assert closed.is_set()
    assert not any(thread.is_alive() for thread in io.threads)


def test_async_owner_polling_does_not_fabricate_observations_or_reset_covered_window(controller):
    c = controller
    io = async_io(c, publish=lambda *_args, **_kwargs: 0)
    try:
        eventually(lambda: io.snapshot('debt'))
        c.observe()
        initial = c.state['start']
        for _ in range(4):
            c.clock.now += timedelta(seconds=10)
            io.request('debt')
            eventually(lambda: io.snapshot('debt')['at'] == c.now().timestamp())
        # Owner was busy for >30s, but actual observation had no gap.
        c.observe()
        assert c.state['start'] == initial
        io.close()
        before = c.store.rows('observation', 0, c.now().timestamp())
        c.clock.now += timedelta(seconds=31)
        c.observe(force=True)
        assert c.store.rows('observation', 0, c.now().timestamp()) == before
        with pytest.raises(LaneClosed, match='unknown or stale'):
            c.check()
    finally:
        io.close()


@pytest.mark.parametrize('protection', [None, 'history_freeze', 'reset'])
def test_async_final_acceptance_uses_new_freshness_and_atomic_gate(controller, protection):
    from scrapers.espn.measure_pace import read_freshness
    c = controller
    c.gate.policy = replace(c.gate.policy, pace=replace(c.gate.policy.pace,
                           minimum_window_seconds=(300, 300, 300)))
    armed = threading.Event()
    calls = []
    def fresh(manager, targets, now):
        calls.append(now)
        result = read_freshness(manager, targets, now)
        if armed.is_set():
            if protection == 'reset':
                c.gate.report(c.gate.acquire('core'), status=429)
            elif protection == 'history_freeze':
                with c.gate._state() as state:
                    state['history_frozen_until'] = now.timestamp() + 1800
        return result
    # Drive debt reads explicitly while advancing the fake clock. A periodic
    # read spanning promotion correctly records gate_changed_during_debt, which
    # would reject this fixture's window before final freshness is exercised.
    # Requests wake the lane immediately; keep its timer beyond all bounded waits.
    io = async_io(c, read=fresh, publish=lambda *_args, **_kwargs: 0,
                  observe_seconds=3600)
    try:
        eventually(lambda: io.snapshot('debt') and io.snapshot('freshness'))
        c.observe()
        for step in range(3):
            previous_sequence = io.snapshot('debt')['sequence']
            io.request('debt')
            eventually(lambda: io.snapshot('debt')['known']
                       and io.snapshot('debt')['sequence'] > previous_sequence
                       and io.snapshot('debt')['revision'] == c.gate.snapshot()['revision'])
            c.observe()
            for _ in range(30):
                c.clock.now += timedelta(seconds=10)
                io.request('debt')
                eventually(lambda: io.snapshot('debt')['observed_at'] == c.now().timestamp())
            fill_window(c, 300)
            if step == 2:
                armed.set()
                before = len(calls)
            report = c.decide()
            if step < 2:
                assert report['reason'] == 'eligible'
        assert len(calls) > before
        if protection:
            assert report['reason'] in ('stale_revision', 'protection_active',
                                        'freshness_changed_during_benchmark',
                                        'observer_changed_during_benchmark')
            assert c.state['status'] != 'complete'
            assert c.state['accepted_step'] == 1
        else:
            assert report['reason'] == 'accepted_s2'
            assert c.state['status'] == 'complete'
    finally:
        io.close()


def test_async_run_stop_drains_and_restart_preserves_completed_baseline(controller):
    c = controller
    fill_window(c)
    c.decide()
    saved = c.store.get()
    c.journal.flush = lambda *_args, **_kwargs: 0
    c.journal.pending = lambda **_kwargs: 0
    def make():
        return Controller(gate=c.gate, journal=c.journal, store=c.store, ids=c.ids,
                          trino=Trino(), targets=c.targets, client_factory=lambda *_: None,
                          stop_file=c.stop_file, now=c.clock, io_factory=AsyncSQL)
    c.clock.now += timedelta(seconds=40)
    stopped = make()
    c.stop_file.touch()
    stopped.run_locked()
    assert stopped.state['status'] == 'stopped'
    assert stopped.state['publication']['final']
    assert stopped.state['publication']['pending'] == 0
    assert all(not thread.is_alive() for thread in stopped.io.threads)
    c.stop_file.unlink()
    resumed = make()
    try:
        resumed.initialize()
        eventually(lambda: resumed.io.snapshot('debt'))
        resumed.observe()
        assert resumed.state['measurement_id'] == saved['measurement_id']
        assert resumed.state['baseline_p95_ms'] == saved['baseline_p95_ms']
        assert resumed.state['completed'] == saved['completed']
        assert resumed.state['start'] > saved['start']
    finally:
        resumed.io.close()


@pytest.mark.parametrize('step,proven', [(0, False), (0, True), (2, False), (2, True)])
def test_query_start_age_gap_is_not_continuous_evidence(controller, step, proven):
    c = controller
    start = c.state['start']
    rows = [dict(at=start + 14, observed_at=start, known=True, debt=0, protected=False, step=0),
            dict(at=start + 38, observed_at=start + 24, known=True, debt=0, protected=False, step=0)]
    rows[-1]['sql_lag_safe'] = proven
    result = load_evidence([], rows, datetime.fromtimestamp(start + 14, timezone.utc),
                           datetime.fromtimestamp(start + 38, timezone.utc), step=step, policy=c.gate.policy)
    assert not result['continuous']
    assert result['sql_gap_allowed'] is (step == 2 and proven)


def test_async_evidence_write_failure_is_visible_and_fail_closed(controller):
    c = controller
    original = c.store.record
    def fail(kind, *args, **kwargs):
        if kind == 'observation':
            raise OSError('local disk failure')
        return original(kind, *args, **kwargs)
    c.store.record = fail
    io = async_io(c, publish=lambda *_args, **_kwargs: 0)
    try:
        eventually(lambda: io.snapshot('debt'))
        assert io.snapshot('debt')['error'] == 'evidence_write_OSError'
        with pytest.raises(LaneClosed, match='unknown or stale'):
            c.check()
    finally:
        io.close()


def test_bounded_outbox_retries_exact_versions_and_final_cutoff(tmp_path, monkeypatch):
    from scrapers.espn import attempts
    from scrapers.espn.pace_io import drain_publication
    journal = AttemptJournal(tmp_path / 'outbox.sqlite3', utcnow_fn=lambda: START)
    for index in range(202):
        at = START + timedelta(seconds=1 if index < 201 else 100)
        identity = journal.begin(run_id='r', task_id='t', requested_at=at,
                                 origin='https://site.web.api.espn.com', endpoint='summary',
                                 lane='history', step=0)
        journal.finish(identity, status=200, timeout=False, http_ms=1, direct_bytes=1)
    queries = []
    fail = [True]
    def execute(conn, sql):
        if sql.startswith('MERGE'):
            queries.append(sql)
            if fail[0]:
                fail[0] = False
                raise RuntimeError('commit acknowledgement lost')
    monkeypatch.setattr(attempts, '_execute', execute)
    conn = _StubConnection()
    with pytest.raises(RuntimeError):
        journal.flush(conn, max_batches=1, batch_size=200)
    assert journal.pending() == 202
    assert journal.flush(conn, max_batches=1, batch_size=200) == 200
    assert queries[0] == queries[1]  # same attempt IDs and values on replay
    assert journal.pending() == 2
    result = drain_publication(journal, SimpleNamespace(connection=conn),
                               PaceStore(tmp_path / 'pace.sqlite3'), lambda: START + timedelta(seconds=10),
                               START + timedelta(seconds=10))
    assert result['pending'] == 0 and result['published'] == 1 and result['error'] is None
    assert journal.pending() == 1  # concurrent newer traffic cannot extend final drain


def test_publication_nonblocking_lock_preserves_dirty_outbox(tmp_path):
    import fcntl
    import os
    journal = AttemptJournal(tmp_path / 'outbox.sqlite3', utcnow_fn=lambda: START)
    descriptor = os.open(str(journal.path) + '.publish.lock', os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX)
        assert journal.flush(object(), max_batches=1, blocking=False) == 0
    finally:
        os.close(descriptor)


def test_publish_recovery_reconciles_status_without_resuming_http(controller, monkeypatch, capsys):
    from scrapers.espn import attempts, trino_manager
    c = controller
    c.state.update(status='complete', publication_pending=30)
    c.store.save(c.state)
    c.stop_file.touch()
    before = c.gate.snapshot()
    journal = AttemptJournal(c.store.path.parent / 'http-attempts.sqlite3', utcnow_fn=lambda: START)
    journal.begin(run_id='r', task_id='t', requested_at=START,
                  origin='https://site.web.api.espn.com', endpoint='summary', lane='history', step=0)
    monkeypatch.setattr(trino_manager, 'EspnTrinoTableManager', AsyncSQL)
    monkeypatch.setattr(attempts, '_execute', lambda *_: None)
    assert main(['publish', '--state-dir', str(c.store.path.parent)]) == 0
    assert json.loads(capsys.readouterr().out)['pending'] == 0
    report = read_status(c.store.path, now=c.clock())
    assert report['publication_pending'] == 0
    assert report['publication']['pending'] == 0
    assert c.stop_file.exists()
    assert c.store.get()['status'] == 'complete'
    assert c.gate.snapshot() == before


def test_restart_after_crash_during_final_drain_never_restarts_accepted_s2(controller, monkeypatch):
    from scrapers.espn import trino_manager
    c = controller
    c.state.update(status='complete', accepted_step=2, baseline_p95_ms=100,
                   completed=[dict(step=2, reason='accepted_s2')])
    c.store.save(c.state)
    journal = AttemptJournal(c.store.path.parent / 'http-attempts.sqlite3', utcnow_fn=lambda: START)
    journal.begin(run_id='r', task_id='t', requested_at=START,
                  origin='https://site.web.api.espn.com', endpoint='summary', lane='history', step=2)
    def crash(**kwargs):
        raise SystemExit('process interrupted while publisher drains')
    c.io = SimpleNamespace(close=crash)
    c.initialize = lambda: None
    with pytest.raises(SystemExit):
        c.run_locked()
    assert c.store.get()['status'] == 'draining'
    def forbidden():
        pytest.fail('completed recovery must not create a SQL manager or restart HTTP')
    monkeypatch.setattr(trino_manager, 'EspnTrinoTableManager', forbidden)
    assert main(['run', '--state-dir', str(c.store.path.parent)]) == 0
    recovered = c.store.get()
    assert recovered['status'] == 'complete'
    assert recovered['accepted_step'] == 2
    assert recovered['baseline_p95_ms'] == 100
    assert recovered['completed'] == c.state['completed']
    assert recovered['publication']['error'] == 'final_publication_interrupted'
    assert recovered['publication']['total_pending'] == 1
    assert journal.pending() == 1
    with pytest.raises(ValueError, match='already complete'):
        main(['resume', '--state-dir', str(c.store.path.parent)])
    assert c.store.get()['accepted_step'] == 2


def durable_window(c):
    """Use the production begin/finish outbox contract, not fake coverage."""
    fill_window(c)
    journal = AttemptJournal(c.store.path.parent / 'real-attempts.sqlite3', utcnow_fn=lambda: START)
    for row in c.journal.data:
        identity = journal.begin(run_id='r', task_id='measure_pace',
            requested_at=datetime.fromisoformat(row['requested_at']), origin=row['origin'],
            endpoint='summary', lane='history', step=row['step'], measurement_id=row['measurement_id'])
        journal.finish(identity, status=200, timeout=False, http_ms=100, direct_bytes=1)
    journal.flush = lambda *_args, **_kwargs: 0
    c.journal = journal
    return journal.rows(datetime.fromtimestamp(c.state['start'], timezone.utc))[0]['attempt_id']


def test_drained_incomplete_window_restarts_then_healthy_traffic_promotes(controller):
    c = controller
    bad = durable_window(c)
    c.journal.finish(bad, status=None, timeout=False, http_ms=5, direct_bytes=0, complete=False)
    original = dict(c.state)
    # Merely inspecting/evaluating a live snapshot must not restart anything.
    assert c.decide()['reason'] == 'incomplete_coverage'
    assert c.state['start'] == original['start']
    c.tick()
    c.finish_boundary()  # same owner path called after bounded_fetch drains
    rejected = c.store.latest('rejected_window')
    assert rejected['attempt_ids'] == [bad]
    assert rejected['report']['reason'] == 'incomplete_coverage'
    assert c.state['restart_pending'] == c.clock().timestamp()
    with pytest.raises(LaneClosed, match='boundary'):
        c.check()
    c.clock.now += timedelta(seconds=10)
    c.observe(force=True)
    assert c.state['start'] == c.clock().timestamp()
    assert 'restart_pending' not in c.state
    assert c.state['measurement_id'] == original['measurement_id']
    assert c.state['baseline_p95_ms'] == original['baseline_p95_ms']
    assert c.journal.rows()[0]['complete'] is False
    # New complete traffic qualifies independently; old audit/attempt persists.
    real = c.journal
    c.journal = Journal()
    fill_window(c, seconds=600)
    new_rows = c.journal.data
    c.journal = real
    for row in new_rows:
        identity = real.begin(run_id='r', task_id='measure_pace',
            requested_at=datetime.fromisoformat(row['requested_at']), origin=row['origin'],
            endpoint='summary', lane='history', step=0, measurement_id=c.state['measurement_id'])
        real.finish(identity, status=200, timeout=False, http_ms=100, direct_bytes=1)
    c.tick()
    c.finish_boundary()
    assert c.gate.snapshot()['confirmed_ceiling'] == 1
    assert len(c.store.rows('rejected_window', 0, c.clock().timestamp())) == 1
    assert c.journal.rows()[0]['attempt_id'] == bad


def test_recorded_connection_breaks_do_not_reject_window(controller):
    """#2090: the two ConnectionError rows that rejected the 2026-11-02 S2 window."""
    from tests.unit.scrapers.test_espn_pace_report import CONNECTION_BREAKS_2026_11_02, CONNECTION_BREAK_CHAIN
    c = controller
    durable_window(c)
    rows = c.journal.rows()
    for attempt, good in zip(CONNECTION_BREAKS_2026_11_02, rows[1:]):
        identity = c.journal.begin(run_id='r', task_id='measure_pace',
            requested_at=datetime.fromisoformat(good['requested_at']), origin=good['origin'],
            endpoint='summary', lane='history', step=good['step'], measurement_id=good['measurement_id'])
        c.journal.finish(identity, status=None, timeout=False, http_ms=attempt['http_ms'],
                         direct_bytes=0, complete=False, error_type='ConnectionError',
                         error_phase='request', error_chain=CONNECTION_BREAK_CHAIN)
    original = dict(c.state)
    report = c.decide()
    assert report['reason'] != 'incomplete_coverage'
    assert report['metrics']['error_attempts'] == 2
    c.tick()
    c.finish_boundary()
    assert c.store.latest('rejected_window') is None
    assert c.state['start'] == original['start'] and 'restart_pending' not in c.state


def test_unfinished_attempt_still_blocks_window_without_retiring_it(controller):
    """A start without finish (no http_ms) is lost evidence, never a covered error."""
    c = controller
    durable_window(c)
    good = c.journal.rows()[1]
    c.journal.begin(run_id='r', task_id='measure_pace',
        requested_at=datetime.fromisoformat(good['requested_at']), origin=good['origin'],
        endpoint='summary', lane='history', step=good['step'], measurement_id=good['measurement_id'])
    assert c.decide()['reason'] == 'incomplete_coverage'
    c.tick()
    c.finish_boundary()
    assert c.store.latest('rejected_window') is None  # in-flight start is awaited, not retired
    assert c.gate.snapshot()['confirmed_ceiling'] == 0


@pytest.mark.parametrize('mode', ['live_inflight', '500', 'timeout', 'stop', 'complete'])
def test_boundary_does_not_retire_inflight_errors_or_terminal_state(controller, mode):
    c = controller
    bad = durable_window(c)
    c.journal.finish(bad, status=None, timeout=False, http_ms=5, direct_bytes=0, complete=False)
    original = dict(c.state)
    if mode == 'live_inflight':
        c.journal.begin(run_id='current', task_id='current', requested_at=START + timedelta(seconds=1),
            origin='https://sports.core.api.espn.com', endpoint='scoreboard', lane='live', step=0)
    elif mode in ('500', 'timeout'):
        c.journal.finish(bad, status=500 if mode == '500' else None,
                         timeout=mode == 'timeout', http_ms=5, direct_bytes=0)
    elif mode == 'stop':
        c.stop_file.touch()
    else:
        c.state.update(status='complete', accepted_step=2)
    c.tick()
    c.finish_boundary()
    assert c.state['start'] == original['start']
    assert 'restart_pending' not in c.state
    assert c.store.latest('rejected_window') is None


def test_rejected_window_and_pending_restart_survive_crash_without_rebaseline(controller):
    c = controller
    fill_window(c)
    c.decide()  # accepted S0 baseline must survive rejection of S1
    bad = durable_window(c)
    c.journal.finish(bad, status=None, timeout=False, http_ms=5, direct_bytes=0, complete=False)
    c.tick()
    c.finish_boundary()
    saved = c.store.get()
    assert saved['restart_pending'] == c.clock().timestamp()
    assert saved['step'] == 1
    c.clock.now += timedelta(seconds=5)
    c.observation = None
    c.initialize()
    assert c.state['step'] == 1
    assert c.state['baseline_p95_ms'] == saved['baseline_p95_ms'] == 100
    assert c.state['completed'] == saved['completed']
    assert c.state['measurement_id'] == saved['measurement_id']
    assert 'restart_pending' not in c.state
    c.tick()
    c.finish_boundary()
    assert len(c.store.rows('rejected_window', 0, c.clock().timestamp())) == 1


def test_async_restart_waits_for_post_drain_query_and_cannot_repeat(controller):
    c = controller
    bad = durable_window(c)
    c.journal.finish(bad, status=None, timeout=False, http_ms=5, direct_bytes=0, complete=False)
    io = async_io(c, publish=lambda *_args, **_kwargs: 0)
    try:
        eventually(lambda: io.snapshot('debt') is not None)
        # Seed the already-continuous observer lineage; real IO owns subsequent polls.
        with io.lock:
            io.values['debt']['restart_at'] = c.state['start']
        c.observe()
        old = c.state['start']
        c.tick()
        c.finish_boundary()
        pending = c.state['restart_pending']
        # Polling an earlier query cannot open the new window.
        previous = dict(c.observation)
        c._apply_observation(dict(previous, at=pending + 1, observed_at=pending - 1), c.gate.snapshot())
        assert c.state['restart_pending'] == pending
        assert c.state['start'] == old
        c.clock.now += timedelta(seconds=10)
        eventually(lambda: io.snapshot('debt')['observed_at'] >= c.clock().timestamp())
        c.observe()
        assert c.state['start'] == c.clock().timestamp()
        assert 'restart_pending' not in c.state
        c.finish_boundary()
        assert len(c.store.rows('rejected_window', 0, c.clock().timestamp())) == 1
    finally:
        io.close()


def test_real_fetch_boundary_drains_before_retiring_incomplete_attempt(controller):
    from scrapers.espn.parallel import bounded_fetch
    c = controller
    durable_window(c)
    begun, release, finished = threading.Event(), threading.Event(), threading.Event()
    c.last_decision = c.clock().timestamp()
    identity = []
    def fetch(client, item):
        identity.append(c.journal.begin(run_id='r', task_id='measure_pace',
            requested_at=c.clock(), origin='https://site.web.api.espn.com',
            endpoint='summary', lane='history', step=0, measurement_id=c.state['measurement_id']))
        begun.set()
        assert release.wait(3)
        c.journal.finish(identity[0], status=None, timeout=False, http_ms=5,
                         direct_bytes=0, complete=False)
        finished.set()
    def tick():
        if begun.is_set() and not release.is_set():
            c.clock.now += timedelta(seconds=10)
            c.observe(force=True)
            assert c.decide()['reason'] == 'incomplete_coverage'
            assert 'restart_pending' not in c.state
            assert c.store.latest('rejected_window') is None
            c.last_decision = 0
            release.set()
        c.tick()
    try:
        with pytest.raises(LaneClosed, match='drain'):
            list(bounded_fetch([1, 2], fetch, limit=lambda: 1, check=c.check,
                 client_factory=lambda _: SimpleNamespace(flush=lambda: None), tick=tick))
        assert finished.is_set()
        c.finish_boundary()
        assert c.store.latest('rejected_window')['attempt_ids'] == identity
        assert c.state['restart_pending'] == c.clock().timestamp()
    finally:
        release.set()


def test_rejected_window_audit_and_state_are_atomic(controller):
    import sqlite3
    c = controller
    bad = durable_window(c)
    c.journal.finish(bad, status=None, timeout=False, http_ms=5, direct_bytes=0, complete=False)
    with c.store.db() as db:
        db.execute("""CREATE TRIGGER reject_restart BEFORE INSERT ON state
            WHEN NEW.value LIKE '%restart_pending%'
            BEGIN SELECT RAISE(ABORT, 'disk rejected restart'); END""")
    c.tick()
    with pytest.raises(sqlite3.IntegrityError, match='disk rejected restart'):
        c.finish_boundary()
    assert c.store.latest('rejected_window') is None
    assert 'restart_pending' not in c.store.get()
    assert 'restart_pending' not in c.state


def s2_sql_lane(c):
    """Run the real debt lane one query at a time with controlled wall time."""
    from scrapers.espn.pace_io import PaceIO
    for _ in range(2):
        fill_window(c)
        c.decide()
    io = PaceIO(factory=lambda: None, gate=c.gate, journal=c.journal, store=c.store,
                targets=c.targets, now=c.now, read_freshness=lambda *_: {})
    c.io = io
    io.values['debt'] = dict(c.observation, epoch=c.state['epoch'],
                            observed_at=c.observation['at'], restart_at=c.state['start'],
                            mandatory_restart_at=c.state['start'], sequence=1)
    class OneQuery:
        def set(self):
            pass
        def is_set(self):
            return False
        def clear(self):
            pass
        def wait(self, _):
            io.stop.set()
    io.wakes['debt'] = OneQuery()
    def query(seconds, *, debt=0, error=None, change=None, factory_error=False, evidence_error=False):
        class SQL:
            def execute_query(self, _sql):
                c.clock.now += timedelta(seconds=seconds)
                if change:
                    change()
                if error:
                    raise error('offline')
                return [[debt]]
            def close(self):
                pass
        io.factory = SQL
        if factory_error:
            def factory():
                c.clock.now += timedelta(seconds=seconds)
                raise error('offline')
            io.factory = factory
        io.stop.clear()
        # Error retries use stop.wait; terminate after recording instead.
        original = c.store.record
        def record(kind, *args, **kwargs):
            if evidence_error:
                io.stop.set()
                raise OSError('disk full')
            original(kind, *args, **kwargs)
            if kind == 'observation':
                io.stop.set()
        c.store.record = record
        try:
            io._run('debt')
        finally:
            c.store.record = original
        c.observe()
        return io.snapshot('debt')
    return query


@pytest.mark.parametrize('extra', [0, 240])
def test_s2_slow_trino_preserves_window_and_accepts_durable_sql_gaps(controller, extra):
    c = controller
    query = s2_sql_lane(c)
    start = c.state['start']
    query(97)
    assert c.state['start'] == start
    with pytest.raises(LaneClosed, match='unknown'):
        c.check()
    c.clock.now += timedelta(seconds=1)
    query(147)
    c.clock.now += timedelta(seconds=1)
    query(14)
    c.clock.now += timedelta(seconds=10)
    query(14)  # Each query <30s, but previous query-start age is 38s.
    c.check()
    assert c.state['start'] == start
    sql = c.state['sql_unknown']
    # Explained by SQL lag between known zero-debt observations: pauses (#2049).
    assert (sql['count'], sql['seconds']) == (0, 0)
    assert sql['pause_count'] == 2
    assert sql['pause_seconds'] == 230 + 8
    assert sql['longest_seconds'] == 230
    assert sql['open_since'] is None
    recovered_at = c.now().timestamp()
    with c.store.db() as db:
        last_id = db.execute('SELECT MAX(id) FROM evidence').fetchone()[0]
    fill_window(c, 86400 + extra)  # Pauses extend the required 24 h of covered time.
    with c.store.db() as db:
        db.execute("DELETE FROM evidence WHERE id > ? AND kind='observation' AND at <= ?",
                   (last_id, recovered_at))
    # Keep actual SQL evidence; fill_window adds normal observations after it.
    c.io.values['debt'] = dict(c.observation, observed_at=c.observation['at'],
                              restart_at=recovered_at, mandatory_restart_at=start,
                              epoch=c.state['epoch'], sequence=99)
    c.io.values['freshness'] = dict(c.freshness, observed_at=c.now().timestamp(), sequence=1)
    def fresh():
        c.io.values['freshness'].update(sequence=2, observed_at=c.now().timestamp())
    c.io.wakes['freshness'] = SimpleNamespace(set=fresh)
    report = c.decide()
    assert report['reason'] == ('accepted_s2' if extra else 'window_too_short')
    assert not report['load']['continuous']
    assert report['load']['sql_gap_allowed']
    assert report['load']['unknown_intervals'] == 0
    # Partially paused bins stay in the denominator with a prorated quota.
    assert report['load']['paused_intervals'] == 0
    assert report['load']['eligible_intervals'] == 288


@pytest.mark.parametrize('seconds', [1500, 1501])
def test_s2_open_sql_unknown_limit_checked_without_query_completion(controller, seconds):
    c = controller
    s2_sql_lane(c)
    start = c.state['start']
    c.io.debt_query = start
    c.clock.now += timedelta(seconds=30 + seconds)
    c.observe()
    assert (c.state['start'] == start) is (seconds == 1500)
    with pytest.raises(LaneClosed, match='stale|evidence boundary'):
        c.check()


@pytest.mark.parametrize('debt', [0, 1])
def test_s2_total_sql_unknown_limit(controller, debt):
    c = controller
    query = s2_sql_lane(c)
    start = c.state['start']
    for _ in range(4):
        query(1200)
        c.clock.now += timedelta(seconds=1)
        query(0, debt=debt)
    # 4 * (1201 - 30) > 72 minutes; only zero-debt brackets make them pauses (#2049).
    assert (c.state['start'] > start) is bool(debt)
    assert c.state['sql_unknown']['pause_count'] == (0 if debt else 4)


SLOW_SQL = Path(__file__).parents[2] / 'fixtures' / 'espn' / 'pace_window_20261031_slow_sql.json'


def recorded_slow_sql(c, tiles):
    """Real 20-minute excerpt of the 31.10 window (#2049), repeated after the current start."""
    rows = json.loads(SLOW_SQL.read_text())['observations']
    base, period = rows[0]['at'], rows[-1]['at'] - rows[0]['at'] + 10
    result = []
    for tile in range(tiles):
        shift = c.state['start'] + 10 + tile * period - base
        result.extend(dict(r, at=r['at'] + shift, observed_at=r['observed_at'] + shift,
                           revision=c.state['revision']) for r in rows)
    return result


def test_recorded_slow_sql_excerpt_is_only_pauses():
    rows = json.loads(SLOW_SQL.read_text())['observations']
    sql = sql_unknown(rows, rows[0]['at'], rows[-1]['at'])
    assert sql['allowed']
    assert (sql['count'], sql['seconds']) == (0, 0)
    assert sql['pause_count'] == 5 and 0 < sql['longest_seconds'] < 60
    rows[-1]['debt'] = 1  # Real debt after the lag is the existing debt pause, not a slow-SQL pause.
    stale = sql_unknown(rows, rows[0]['at'], rows[-1]['at'])
    assert stale['count'] == 1 and stale['pause_count'] == 4


def slow_sql_bins(count, attempts, *, full_pause=False):
    """Bins with a short slow-SQL pause each; attempts(k, covered) history attempts per bin."""
    t0 = 1793400000
    observations, rows = [], []
    def observe(at, observed_at):
        observations.append(dict(at=at, observed_at=observed_at, known=True, debt=0,
                                 sql_lag_safe=True, protected=False, step=2))
    if full_pause:  # Pause [t0 + 294, t0 + 610] covers the whole second bin.
        for t in [*range(t0, t0 + 261, 10), t0 + 265, t0 + 610, *range(t0 + 620, t0 + count * 300 + 1, 10)]:
            observe(t, t - 1)
    for k in range(0 if full_pause else count):
        b = t0 + k * 300
        for t in [*range(b, b + 91, 10), b + 140, *range(b + 150, b + 291, 10)]:
            observe(t, b + 90 if t == b + 140 else t - 1)  # Query started at b + 90, took 50 s.
    sql = sql_unknown(observations, t0, t0 + count * 300)
    for k in range(count):
        b = t0 + k * 300
        covered = sum(max(0, min(y, b + 300) - max(x, b)) for x, y in sql['pause_intervals'])
        rows.extend(dict(lane='history', step=2, requested_at=datetime.fromtimestamp(
            b + j * 0.01, timezone.utc).isoformat()) for j in range(attempts(k, covered)))
    return load_evidence(rows, observations, datetime.fromtimestamp(t0, timezone.utc),
                         datetime.fromtimestamp(t0 + count * 300, timezone.utc), step=2,
                         policy=load_transport_policy())


def test_partially_paused_bins_need_prorated_load():
    policy = load_transport_policy()
    threshold = policy.steps[2] * (1 - policy.live_share) * 5 * policy.pace.history_quota_fraction
    need = lambda covered: math.ceil(threshold * (1 - covered / 300))
    # Review #2049: 9 of 10 bins idle around a ~20 s pause must not prove load.
    idle = slow_sql_bins(30, lambda k, covered: need(0) if k % 10 == 0 else 0)
    assert idle['sql_gap_allowed'] and idle['sql_unknown']['pause_count'] == 30
    assert idle['paused_intervals'] == 0
    assert idle['loaded_intervals'] == 3 and idle['eligible_intervals'] >= 30
    assert idle['load_fraction'] < policy.pace.loaded_interval_fraction
    prorated = slow_sql_bins(30, lambda k, covered: need(covered))
    assert prorated['loaded_intervals'] == prorated['eligible_intervals'] - prorated['unknown_intervals']
    short = slow_sql_bins(30, lambda k, covered: need(covered) - 1 if covered else need(0))
    assert short['loaded_intervals'] == 0
    full = slow_sql_bins(4, lambda k, covered: need(covered), full_pause=True)
    assert [b['status'] for b in full['bins']][:3] == ['loaded', 'paused', 'loaded']


@pytest.mark.parametrize('unexplained', [False, True])
def test_s2_recorded_slow_sql_window_pauses_instead_of_restarting(controller, unexplained):
    c = controller
    s2_sql_lane(c)
    start = c.state['start']
    rows = recorded_slow_sql(c, 31)
    if unexplained:
        next(r for r in rows if not r['known'])['sql_lag_safe'] = False
    with c.store.db() as db:
        db.executemany('INSERT INTO evidence(kind, at, payload) VALUES (?, ?, ?)',
            [('observation', r['at'], json.dumps({k: v for k, v in r.items() if k != 'at'})) for r in rows])
    c.clock.now = datetime.fromtimestamp(rows[-1]['at'], timezone.utc) + timedelta(seconds=1)
    c.io.values['debt'] = dict(rows[-1], epoch=c.state['epoch'], restart_at=start,
                              mandatory_restart_at=start, sequence=99)
    c.observe()
    sql = c.state['sql_unknown']
    assert sql['seconds'] + sql['pause_seconds'] > SQL_UNKNOWN_TOTAL  # Restarted before #2049.
    restarted = any(row.get('event') == 'window_restarted'
                    for row in c.store.rows('lifecycle', start, c.now().timestamp()))
    assert restarted is unexplained
    assert (c.state['start'] == start) is not unexplained
    if not unexplained:
        assert sql['allowed'] and sql['seconds'] == 0 and sql['pause_count'] == 155
        text = '\n'.join(format_measurement(dict(step=2, load=dict(sql_unknown=sql))))
        assert f"SQL unknown: 0; всего 0 с; максимум {sql['longest_seconds']} с" in text
        assert f"паузы медленного SQL 155, всего {sql['pause_seconds']:.0f} с" in text


@pytest.mark.parametrize('seconds', [1500, 1501])
def test_s2_closed_slow_sql_pause_keeps_continuous_limit(controller, seconds):
    c = controller
    query = s2_sql_lane(c)
    start = c.state['start']
    query(29 + seconds)
    c.clock.now += timedelta(seconds=1)
    query(0)  # Known zero debt closes a pause of exactly `seconds`.
    assert (c.state['start'] == start) is (seconds == 1500)
    if seconds == 1500:
        assert c.state['sql_unknown']['pause_seconds'] == 1500


class TrinoError(Exception):
    pass


@pytest.mark.parametrize('error', [RuntimeError, TimeoutError, TrinoError])
@pytest.mark.parametrize('factory_error', [False, True])
def test_s2_sql_errors_preserve_window_until_recovery(controller, error, factory_error):
    c = controller
    query = s2_sql_lane(c)
    start = c.state['start']
    result = query(100, error=error, factory_error=factory_error)
    assert result['error'] == error.__name__
    assert result['query_error'] == error.__name__
    assert result['sql_lag_safe']
    assert not result['known']
    assert c.state['sql_unknown']['allowed']
    assert c.state['start'] == start
    with pytest.raises(LaneClosed, match='unknown'):
        c.check()
    c.clock.now += timedelta(seconds=1)
    result = query(0)
    assert result['known']
    assert result['sql_lag_safe']
    assert c.state['sql_unknown']['allowed']
    assert c.state['start'] == start
    assert not any(row.get('event') == 'window_restarted'
                   for row in c.store.rows('lifecycle', start, c.now().timestamp()))


def test_s2_consecutive_sql_errors_exceed_continuous_limit(controller):
    c = controller
    query = s2_sql_lane(c)
    start = c.state['start']
    for _ in range(15):
        query(100, error=TrinoError)
        c.clock.now += timedelta(seconds=1)
    assert c.state['start'] == start
    query(100, error=TrinoError)
    assert c.state['start'] > start


def test_s2_sql_error_with_evidence_failure_restarts_window(controller):
    c = controller
    query = s2_sql_lane(c)
    start = c.state['start']
    result = query(100, error=TrinoError, evidence_error=True)
    assert result['error'] == 'evidence_write_OSError'
    assert not result['sql_lag_safe']
    assert not result['query_failed']
    assert c.state['start'] > start


def test_s2_known_debt_after_lag_remains_a_pause(controller):
    c = controller
    query = s2_sql_lane(c)
    start = c.state['start']
    query(97)
    c.clock.now += timedelta(seconds=1)
    query(0, debt=1)
    assert c.state['start'] == start
    with pytest.raises(LaneClosed, match='debt pauses'):
        c.check()
    assert not c._debt_valid(start)


@pytest.mark.parametrize('error', [None, TrinoError])
def test_s2_gate_change_inside_slow_query_is_mandatory_restart(controller, error):
    c = controller
    query = s2_sql_lane(c)
    start = c.state['start']
    result = query(97, error=error, change=lambda: c.gate.lower_ceiling(0, reason='test'))
    assert result['error'] == 'gate_changed_during_debt'
    assert not result['sql_lag_safe']
    assert c.state['start'] > start


def test_s2_unexplained_observer_stop_restarts_window(controller):
    c = controller
    s2_sql_lane(c)
    start = c.state['start']
    c.clock.now += timedelta(seconds=31)
    c.observe()
    assert c.state['start'] > start


def test_s2_skipped_evidence_failure_cannot_be_hidden_by_recovery(controller):
    c = controller
    query = s2_sql_lane(c)
    start = c.state['start']
    # Emulate a failed durable observation missed by the owner, then recovery.
    c.io.values['debt'].update(error='evidence_write_OSError', known=False,
                              restart_at=start + 1, mandatory_restart_at=start + 1)
    c.clock.now += timedelta(seconds=2)
    query(0)
    assert c.state['start'] > start


def test_s2_stale_status_keeps_open_unknown_metrics(controller):
    c = controller
    s2_sql_lane(c)
    c.io.debt_query = c.state['start']
    c.clock.now += timedelta(seconds=130)
    c.observe()
    report = read_status(c.store.path, now=c.now())
    assert report['stale']
    sql = report['load']['sql_unknown']
    assert sql['seconds'] == 100
    assert sql['open_since'] == c.state['start'] + 30
    text = '\n'.join(format_measurement(report))
    assert 'SQL unknown (stale): 1' in text
    assert '1500/4320' in text


@pytest.mark.parametrize('after_limit', [False, True])
def test_s2_new_covered_boundary_survives_owner_poll_delay(controller, after_limit):
    c = controller
    query = s2_sql_lane(c)
    if after_limit:
        c.io.debt_query = c.state['start']
        c.clock.now += timedelta(seconds=1531)
    else:
        # Promotion can put start between the observer's durable rows.
        c.clock.now += timedelta(seconds=1)
        c.state['start'] = c.now().timestamp()
    c.observe()
    pending = c.state['start']
    c.clock.now += timedelta(seconds=10)
    # Suppress the owner poll until after the real lane has recorded its result.
    observe = c.observe
    c.observe = lambda: None
    try:
        result = query(1)
    finally:
        c.observe = observe
    c.clock.now += timedelta(seconds=0.1)
    c.observe()
    assert c.state['start'] == result['at']
    assert c.state['start'] > pending
    assert 'sql_restart_pending' not in c.state
    c.clock.now += timedelta(seconds=1)
    c.observe()
    assert c.state['start'] == result['at']


def test_s2_pending_sql_boundary_does_not_block_recovery_on_s0(controller):
    c = controller
    query = s2_sql_lane(c)
    c.io.debt_query = c.state['start']
    c.clock.now += timedelta(seconds=1531)
    c.observe()
    assert 'sql_restart_pending' in c.state
    c.gate.lower_ceiling(0, reason='test')
    query(1)
    assert c.state['step'] == 0
    assert 'sql_restart_pending' not in c.state
    c.check()
    assert c._debt_valid(c.state['start'])


def _seed_tail(journal, count, *, lane='history', measurement_id='m1'):
    with journal._db() as db:
        rows = []
        for index in range(count):
            identity = f'{lane}{index:028d}'
            payload = dict(attempt_id=identity, run_id='scheduled__2026-11-02T13:00:00+00:00',
                           task_id='run_tournament[35]', requested_at=START.isoformat(),
                           origin='https://site.web.api.espn.com', endpoint='summary', lane=lane,
                           step=3, status=200, timeout=False, http_ms=12345.678901234,
                           direct_bytes=123456789, complete=True, measurement_id=measurement_id)
            rows.append((identity, payload['requested_at'], json.dumps(payload)))
        db.executemany('INSERT INTO attempts VALUES (?, ?, ?, 1)', rows)


def _publisher(journal, publish_seconds=60):
    from scrapers.espn.pace_io import PaceIO
    return PaceIO(factory=None, gate=None, journal=journal, store=None, targets=(), now=None,
                  read_freshness=None, publish_seconds=publish_seconds)


def test_background_publication_sweeps_large_tail_in_bounded_batches(tmp_path, monkeypatch):
    from scrapers.espn import attempts
    journal = AttemptJournal(tmp_path / 'outbox.sqlite3', utcnow_fn=lambda: START)
    _seed_tail(journal, 4500)
    _seed_tail(journal, 3, lane='live', measurement_id=None)
    merges = []
    def execute(conn, sql):
        if sql.startswith('MERGE'):
            merges.append(sql)
    monkeypatch.setattr(attempts, '_execute', execute)
    assert _publisher(journal)._publish(SimpleNamespace(connection=_StubConnection())) == 4503
    assert [sql.count("'summary'") for sql in merges] == [2000, 2000, 503]
    assert max(len(sql) for sql in merges) < 1_000_000  # Trino default query.max-length
    assert journal.pending() == 0


def test_background_publication_stops_when_interval_is_spent(tmp_path, monkeypatch):
    from scrapers.espn import attempts
    journal = AttemptJournal(tmp_path / 'outbox.sqlite3', utcnow_fn=lambda: START)
    _seed_tail(journal, 4500)
    monkeypatch.setattr(attempts, '_execute', lambda conn, sql: None)
    assert _publisher(journal, publish_seconds=0)._publish(SimpleNamespace(connection=_StubConnection())) == 2000
    assert journal.pending() == 2500


def test_final_drain_uses_large_batches(tmp_path, monkeypatch):
    from scrapers.espn import attempts
    from scrapers.espn.pace_io import drain_publication
    journal = AttemptJournal(tmp_path / 'outbox.sqlite3', utcnow_fn=lambda: START)
    _seed_tail(journal, 2500)
    merges = []
    monkeypatch.setattr(attempts, '_execute',
                        lambda conn, sql: merges.append(sql) if sql.startswith('MERGE') else None)
    result = drain_publication(journal, SimpleNamespace(connection=_StubConnection()),
                               PaceStore(tmp_path / 'pace.sqlite3'), lambda: START + timedelta(seconds=10),
                               START + timedelta(seconds=10))
    assert result['published'] == 2500 and result['pending'] == 0 and len(merges) == 2

def test_measurement_grades_the_report_targets_and_preserves_the_live_debt_scope(controller, monkeypatch):
    from scrapers.espn import criterion, measure_pace

    c = controller
    targets_seen = []
    def recorded_day(trino, day, targets):
        targets_seen.append(set(targets))
        return criterion.DayResult(day, 2, 1)

    c.freshness_targets = ('eng.1', 'ind.2')
    monkeypatch.setattr(measure_pace, "read_day", recorded_day)
    assert c._final_freshness()["state"] == "measured"
    assert targets_seen == [{"eng.1", "ind.2"}]
    assert c.targets == ("eng.1",)
