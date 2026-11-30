from __future__ import annotations

import importlib
import json
import sys
from types import SimpleNamespace

import pytest


def _module():
    from airflow.operators.bash import BashOperator
    from airflow.operators.python import PythonOperator
    BashOperator._instances.clear()
    PythonOperator._instances.clear()
    sys.modules.pop('dags.dag_refresh_sofascore_all_mens', None)
    return importlib.import_module('dags.dag_refresh_sofascore_all_mens')


def test_refill_and_metadata_wait_for_all_mapped_scope_tasks():
    module = _module()
    from airflow.operators.python import PythonOperator
    ops = {op.task_id: op for op in PythonOperator._instances}
    assert {'run_refresh_scope', 'validate_refresh_scope'} <= ops['refill_refresh_window'].upstream_task_ids
    assert {'run_refresh_scope', 'validate_refresh_scope', 'refill_refresh_window'} <= ops['enrich_season_metadata'].upstream_task_ids
    assert 'refill_refresh_window' in module.REFRESH_TASK_IDS


def test_refill_never_retries_a_failed_initial_scope(tmp_path, monkeypatch):
    module = _module()
    monkeypatch.setattr(module, 'RESULT_DIR', str(tmp_path))
    monkeypatch.setattr(module, '_pending_refresh_partitions', lambda: pytest.fail('paid refill after failure'))
    result = module._refill_refresh_window(dag_run=SimpleNamespace(get_task_instances=lambda: [
        SimpleNamespace(task_id='run_refresh_scope', state='failed')]))
    assert result['stop_reason'] == 'upstream_failure'


def test_failed_initial_batch_preserves_all_physical_attempts(tmp_path, monkeypatch):
    module = _module()
    monkeypatch.setattr(module, 'RESULT_DIR', str(tmp_path / 'results'))
    archive = tmp_path / 'evidence' / 'scope-attempts'
    archive.mkdir(parents=True)
    monkeypatch.setenv('SOFASCORE_REFRESH_EVIDENCE_DIR', str(archive.parent))
    monkeypatch.setattr(module, '_pending_refresh_partitions', lambda: pytest.fail('extra census'))
    monkeypatch.setattr(module, '_execute_refill_scope', lambda env: pytest.fail('extra source load'))
    env = {'SOFASCORE_SCOPE_RUN_ID': 'run--19415-66626',
           'SOFASCORE_SCOPE_KEY': 'campaign:19415:66626',
           'SOFASCORE_SCOPE_RESULT_PATH': str(tmp_path / 'latest.json')}
    for number, elapsed in enumerate((36.3, 18.8)):
        (archive / f'{number}.json').write_text(json.dumps({
            'run_id': env['SOFASCORE_SCOPE_RUN_ID'], 'campaign_id': 'campaign',
            'tournament_id': 19415, 'source_season_id': 66626,
            'started_at': f'2026-10-16T02:0{number}:00+00:00',
            'status': 'failed', 'elapsed_s': elapsed,
            'errors': ['event13972308 schema_error']}))
    (archive / 'foreign.json').write_text(json.dumps({'run_id': 'other-run', 'elapsed_s': 999}))
    dag_run = SimpleNamespace(get_task_instances=lambda: [
        SimpleNamespace(task_id='run_refresh_scope', state='failed')])
    result = module._refill_refresh_window(run_id='run', dag_run=dag_run,
        ti=SimpleNamespace(xcom_pull=lambda task_ids: [{'env': env}]))
    persisted = json.loads(module._refill_report_path('run').read_text())
    assert result == persisted
    assert len(persisted['initial_outcomes']) == 2
    assert persisted['final_census_status'] == 'unavailable_upstream_failure'
    values = {'validate_refresh_scope': [], 'refill_refresh_window': result}
    summary = module._window_summary({'run_id': 'run', 'ti': SimpleNamespace(
        xcom_pull=lambda task_ids: values[task_ids])})
    assert summary['window_used_s'] == 55.1
    # #1368: the shared scope budget is 90 minutes now.
    assert summary['window_budget_s'] == 5400
    with pytest.raises(module.AirflowException, match='run_refresh_scope'):
        module._propagate_status(run_id='run', dag_run=dag_run, ti=SimpleNamespace(
            xcom_pull=lambda task_ids: values[task_ids]))


def test_refill_uses_new_plan_ids_and_common_deadline(tmp_path, monkeypatch):
    module = _module()
    initial = tmp_path / 'initial.json'
    initial.write_text(json.dumps({'status':'partial','campaign_id':'c','tournament_id':8,
                                  'source_season_id':825,'elapsed_s':2539.3}))
    env = {'SOFASCORE_CAMPAIGN_ACTION':'refresh','SOFASCORE_SCOPE_KEY':'c:8:825',
           'SOFASCORE_SCOPE_RESULT_PATH':str(initial),
           'SOFASCORE_REFRESH_WINDOW_DEADLINE_EPOCH':'7000'}
    monkeypatch.setattr(module, 'RESULT_DIR', str(tmp_path))
    monkeypatch.setattr(module.time, 'time', lambda: 1000)
    monkeypatch.setattr(module.state, 'read_refresh_snapshot', lambda *a, **k: {'campaign_id':'c'})
    rows = [[('SS-8','2026',593,None,0,825)], []]
    monkeypatch.setattr(module, '_pending_refresh_partitions', lambda: rows.pop(0))
    plans = []
    def plan(snapshot, pending, **kwargs):
        plans.append(kwargs)
        return [{'SOFASCORE_SCOPE_KEY':'c:8:825','SOFASCORE_TOURNAMENT_ID':'8',
                 'SOFASCORE_CANONICAL_SEASON':'2026','SOFASCORE_SOURCE_SEASON_ID':'825',
                 'SOFASCORE_SCOPE_RUN_ID':kwargs['dag_run_id']+'--8-825',
                 'SOFASCORE_SCOPE_TIMEOUT_S':'3000'}]
    monkeypatch.setattr(module.state, 'plan_refresh_batch', plan)
    executed = []
    def execute(environment):
        executed.append(environment)
        return {'status':'refreshed','elapsed_s':1000,'scope_key':'c:8:825'}
    monkeypatch.setattr(module, '_execute_refill_scope', execute)
    result = module._refill_refresh_window(run_id='run',
        dag_run=SimpleNamespace(run_type='scheduled', get_task_instances=lambda: [
            SimpleNamespace(task_id='run_refresh_scope',state='success')]),
        ti=SimpleNamespace(xcom_pull=lambda task_ids: [{'env':env}]))
    assert result['stop_reason'] == 'empty_queue'
    assert plans[0]['scope_budget_s'] == 2860
    assert plans[0]['dag_run_id'] == 'run:refill:1'
    assert 'exclude_tournament_ids' not in plans[0]  # #1370
    # #1368: the shorter 95-minute refill timeout now caps this 7000
    # deadline; the earlier of window and task cap still wins.
    assert executed[0]['SOFASCORE_REFRESH_WINDOW_DEADLINE_EPOCH'] == '5800'
    # The refill's remaining time caps the scope's own timeout (#1368
    # shortened the refill window: 5800 - 1000 - census 900 - 40 margin).
    assert executed[0]['SOFASCORE_SCOPE_TIMEOUT_S'] == '2860'
    assert env['SOFASCORE_SCOPE_RESULT_PATH'] == str(initial)


def _refill_context(tmp_path, monkeypatch, *, execute):
    module = _module()
    initial = tmp_path / 'initial.json'
    initial.write_text(json.dumps({'status':'partial','campaign_id':'c','tournament_id':8,
                                  'source_season_id':825,'elapsed_s':2539.3}))
    env = {'SOFASCORE_CAMPAIGN_ACTION':'refresh','SOFASCORE_SCOPE_KEY':'c:8:825',
           'SOFASCORE_SCOPE_RESULT_PATH':str(initial),
           'SOFASCORE_REFRESH_WINDOW_DEADLINE_EPOCH':'15000'}
    monkeypatch.setattr(module, 'RESULT_DIR', str(tmp_path))
    monkeypatch.setattr(module.time, 'time', lambda: 1000)
    monkeypatch.setattr(module.state, 'read_refresh_snapshot', lambda *a, **k: {'campaign_id':'c'})
    rows = [[('SS-8','2026',593,None,0,825)], []]
    monkeypatch.setattr(module, '_pending_refresh_partitions', lambda: rows.pop(0))
    plans = []
    def plan(snapshot, pending, **kwargs):
        plans.append(kwargs)
        return [{'SOFASCORE_SCOPE_KEY':'c:8:825','SOFASCORE_TOURNAMENT_ID':'8',
                 'SOFASCORE_CANONICAL_SEASON':'2026','SOFASCORE_SOURCE_SEASON_ID':'825',
                 'SOFASCORE_SCOPE_RUN_ID':kwargs['dag_run_id']+'--8-825',
                 'SOFASCORE_SCOPE_TIMEOUT_S':'3000'}]
    monkeypatch.setattr(module.state, 'plan_refresh_batch', plan)
    monkeypatch.setattr(module, '_execute_refill_scope', execute)
    context = dict(run_id='run',
        dag_run=SimpleNamespace(run_type='scheduled', get_task_instances=lambda: [
            SimpleNamespace(task_id='run_refresh_scope',state='success')]),
        ti=SimpleNamespace(xcom_pull=lambda task_ids: [{'env':env}]))
    return module, plans, context


def test_refill_deadline_is_capped_by_its_own_task_timeout(tmp_path, monkeypatch):
    # #2134: a later window deadline must not outlive the refill task itself.
    executed = []
    def execute(environment):
        executed.append(environment)
        return {'status':'refreshed','elapsed_s':1000,'scope_key':'c:8:825'}
    module, plans, context = _refill_context(tmp_path, monkeypatch, execute=execute)
    result = module._refill_refresh_window(**context)
    assert result['stop_reason'] == 'empty_queue'
    assert executed[0]['SOFASCORE_REFRESH_WINDOW_DEADLINE_EPOCH'] == '5800'
    assert plans[0]['scope_budget_s'] == 2860


def test_refill_passes_its_retry_knobs_and_a_real_sleep(tmp_path, monkeypatch):
    # #2160: a transport-only loss is retried once, 10 min later, in real time.
    import utils.sofascore_refresh_window as window
    module, _, context = _refill_context(
        tmp_path, monkeypatch, execute=lambda env: pytest.fail('no scope expected'))
    seen = {}
    def refill_window(**kwargs):
        seen.update(kwargs)
        return {'status': 'success', 'stop_reason': 'empty_queue', 'outcomes': []}
    monkeypatch.setattr(window, 'refill_window', refill_window)
    module._refill_refresh_window(**context)
    assert seen['max_scope_retries'] == module.REFILL_SCOPE_RETRIES == 1
    assert seen['retry_pause_s'] == 600
    assert seen['sleep'] is module.time.sleep
    assert seen['min_scope_s'] == module.REFILL_MIN_SCOPE_BUDGET_S


def test_refill_stops_with_insufficient_headroom_below_min_scope_budget(tmp_path, monkeypatch):
    # 30.11 regression: starting a refill child with 63-67 s left killed it
    # mid-DQ and failed the entire DagRun.
    module = _module()
    initial = tmp_path / 'initial.json'
    budget_s = module.REFRESH_SCOPE_BUDGET.total_seconds()
    initial.write_text(json.dumps({
        'status': 'partial', 'campaign_id': 'c', 'tournament_id': 8,
        'source_season_id': 825, 'elapsed_s': budget_s - 67.0,
    }))
    env = {'SOFASCORE_CAMPAIGN_ACTION': 'refresh', 'SOFASCORE_SCOPE_KEY': 'c:8:825',
           'SOFASCORE_SCOPE_RESULT_PATH': str(initial),
           'SOFASCORE_REFRESH_WINDOW_DEADLINE_EPOCH': '15000'}
    monkeypatch.setattr(module, 'RESULT_DIR', str(tmp_path))
    monkeypatch.setattr(module.time, 'time', lambda: 1000)
    monkeypatch.setattr(module, '_pending_refresh_partitions', lambda: [('SS-36', '2627', 1, None, 0, 96658)])
    monkeypatch.setattr(module.state, 'plan_refresh_batch', lambda *a, **k: pytest.fail('must not plan below min budget'))
    monkeypatch.setattr(module, '_execute_refill_scope', lambda env: pytest.fail('must not execute below min budget'))
    result = module._refill_refresh_window(
        run_id='run',
        dag_run=SimpleNamespace(run_type='scheduled', get_task_instances=lambda: [
            SimpleNamespace(task_id='run_refresh_scope', state='success')]),
        ti=SimpleNamespace(xcom_pull=lambda task_ids: [{'env': env}]),
    )
    assert result['status'] == 'partial'
    assert result['stop_reason'] == 'insufficient_headroom'
    assert result['outcomes'] == []


def test_refill_runs_scope_at_exact_min_scope_budget(tmp_path, monkeypatch):
    module = _module()
    initial = tmp_path / 'initial.json'
    budget_s = module.REFRESH_SCOPE_BUDGET.total_seconds()
    min_budget = module.REFILL_MIN_SCOPE_BUDGET_S
    initial.write_text(json.dumps({
        'status': 'partial', 'campaign_id': 'c', 'tournament_id': 8,
        'source_season_id': 825, 'elapsed_s': budget_s - min_budget,
    }))
    env = {'SOFASCORE_CAMPAIGN_ACTION': 'refresh', 'SOFASCORE_SCOPE_KEY': 'c:8:825',
           'SOFASCORE_SCOPE_RESULT_PATH': str(initial),
           'SOFASCORE_REFRESH_WINDOW_DEADLINE_EPOCH': '15000'}
    monkeypatch.setattr(module, 'RESULT_DIR', str(tmp_path))
    monkeypatch.setattr(module.time, 'time', lambda: 1000)
    monkeypatch.setattr(module.state, 'read_refresh_snapshot', lambda *a, **k: {'campaign_id': 'c'})
    rows = [[('SS-36', '2627', 1, None, 0, 96658)], []]
    monkeypatch.setattr(module, '_pending_refresh_partitions', lambda: rows.pop(0))
    monkeypatch.setattr(module.state, 'plan_refresh_batch', lambda snapshot, pending, **kwargs: [{
        'SOFASCORE_SCOPE_KEY': 'c:36:96658', 'SOFASCORE_TOURNAMENT_ID': '36',
        'SOFASCORE_CANONICAL_SEASON': '2627', 'SOFASCORE_SOURCE_SEASON_ID': '96658',
        'SOFASCORE_SCOPE_RUN_ID': kwargs['dag_run_id'] + '--36-96658',
        'SOFASCORE_SCOPE_TIMEOUT_S': '735',
    }])
    executed = []
    def execute(environment):
        executed.append(environment)
        return {'status': 'refreshed', 'elapsed_s': 80, 'scope_key': 'c:36:96658'}
    monkeypatch.setattr(module, '_execute_refill_scope', execute)
    result = module._refill_refresh_window(
        run_id='run',
        dag_run=SimpleNamespace(run_type='scheduled', get_task_instances=lambda: [
            SimpleNamespace(task_id='run_refresh_scope', state='success')]),
        ti=SimpleNamespace(xcom_pull=lambda task_ids: [{'env': env}]),
    )
    assert result['stop_reason'] == 'empty_queue'
    assert len(executed) == 1
    assert executed[0]['SOFASCORE_SCOPE_TIMEOUT_S'] == str(min_budget)


def test_task_timeout_marks_the_refill_report_failed(tmp_path, monkeypatch):
    # #2134: Airflow's task timeout is not an Exception; the report must not
    # stay at its last intermediate point.
    class _Timeout(BaseException):
        pass
    def execute(environment):
        raise _Timeout('Timeout, PID: 1')
    module, _, context = _refill_context(tmp_path, monkeypatch, execute=execute)
    with pytest.raises(_Timeout):
        module._refill_refresh_window(**context)
    report = json.loads(module._refill_report_path('run').read_text())
    assert report['status'] == 'failed'
    assert report['errors'] == ['Timeout, PID: 1']


def test_refill_child_timeout_terminates_process_group(monkeypatch):
    module = _module()
    class Child:
        pid = 1234
        waits = 0
        def wait(self, timeout=None):
            self.waits += 1
            if self.waits <= 2:
                raise module.subprocess.TimeoutExpired('scope', timeout)
            return -9
    child = Child()
    killed = []
    kwargs_seen = []
    commands = []
    def popen(command, **kwargs):
        kwargs_seen.append(kwargs)
        commands.append(command)
        return child
    monkeypatch.setattr(module.subprocess, 'Popen', popen)
    monkeypatch.setattr(module.os, 'killpg', lambda pid,sig:killed.append((pid,sig)))
    monkeypatch.setattr(module.time, 'time', lambda:1000)
    env = {key:'value' for key in (
        'SOFASCORE_CAMPAIGN_SNAPSHOT','SOFASCORE_TOURNAMENT_ID','SOFASCORE_SOURCE_SEASON_ID',
        'SOFASCORE_EXPECTED_SNAPSHOT_ID','SOFASCORE_EXPECTED_CAMPAIGN_ID',
        'SOFASCORE_SCOPE_OUTPUT_DIR','SOFASCORE_SCOPE_RESULT_PATH',
        'SOFASCORE_WORKLOAD_ARTIFACT','SOFASCORE_SCOPE_RUN_ID','SOFASCORE_SCOPE_KEY')}
    env.update(SOFASCORE_REFRESH_WINDOW_DEADLINE_EPOCH='1100',SOFASCORE_SCOPE_TIMEOUT_S='1000')
    with pytest.raises(module.subprocess.TimeoutExpired):
        module._execute_refill_scope(env)
    assert killed == [(1234,module.signal.SIGTERM),(1234,module.signal.SIGKILL)]
    assert kwargs_seen[0]['start_new_session'] is True
    assert '--registry-overlay' in commands[0]  # #1370: same scope as the mapped task
    assert child.waits == 3


def test_summary_includes_refill_against_the_original_scope_budget(monkeypatch):
    module = _module()
    values = {'validate_refresh_scope':[{'status':'partial','elapsed_s':2539.3}],
              'refill_refresh_window':{'outcomes':[{'status':'refreshed','elapsed_s':3000}],
                                       'stop_reason':'empty_queue'}}
    report = module._window_summary({'ti':SimpleNamespace(xcom_pull=lambda task_ids:values[task_ids])})
    assert report['window_used_s'] == 5539.3
    assert report['window_budget_s'] == 5400
    assert report['window_use'] == round(5539.3 / 5400, 3)
    assert report['refill_stop_reason'] == 'empty_queue'


def test_failed_refill_report_is_counted_without_return_xcom(tmp_path, monkeypatch, capsys):
    module = _module()
    from utils import sofascore_refresh_window

    run_id = 'scheduled__2026-10-02T08:30:00+00:00'
    env = {'SOFASCORE_REFRESH_WINDOW_DEADLINE_EPOCH': '15000'}
    monkeypatch.setattr(module, 'RESULT_DIR', str(tmp_path))
    monkeypatch.setattr(module, '_validate_refresh_scope', lambda env: {
        'status': 'partial', 'elapsed_s': 4098.2})
    failed = {'status': 'failed', 'stop_reason': 'scope_failure',
              'outcomes': [{'status': 'failed', 'elapsed_s': 1653.2}]}

    def refill_window(**kwargs):
        kwargs['persist'](failed)
        return failed

    monkeypatch.setattr(sofascore_refresh_window, 'refill_window', refill_window)
    dag_run = SimpleNamespace(run_type='scheduled', get_task_instances=lambda: [])
    with pytest.raises(module.AirflowException, match='refresh refill failed'):
        module._refill_refresh_window(
            run_id=run_id, dag_run=dag_run,
            ti=SimpleNamespace(xcom_pull=lambda task_ids: [{'env': env}]))
    values = {'validate_refresh_scope': [
        {'status': 'partial', 'elapsed_s': 4098.2 / 25} for _ in range(25)],
        'refill_refresh_window': None}
    context = {'run_id': run_id, 'dag_run': dag_run,
               'ti': SimpleNamespace(xcom_pull=lambda task_ids: values[task_ids])}
    summary = module._window_summary(context)
    assert summary['scopes'] == 26
    assert summary['window_used_s'] == 5751.4
    assert summary['window_use'] == round(5751.4 / 5400, 3)
    assert summary['refill_stop_reason'] == 'scope_failure'
    dag_run.get_task_instances = lambda: [
        SimpleNamespace(task_id='refill_refresh_window', state='failed')]
    with pytest.raises(module.AirflowException, match='attempt failed: refill_refresh_window'):
        module._propagate_status(**context)
    assert '"window_used_s": 5751.4' in capsys.readouterr().out


@pytest.mark.parametrize('contents', [None, '{', '[]', json.dumps({
    'run_id': 'other-run', 'outcomes': [{'elapsed_s': 1000}], 'stop_reason': 'scope_failure'})])
def test_summary_ignores_unavailable_or_wrong_run_refill_report(tmp_path, monkeypatch, contents):
    module = _module()
    monkeypatch.setattr(module, 'RESULT_DIR', str(tmp_path))
    if contents is not None:
        (tmp_path / 'refill-run.json').write_text(contents)
    values = {'validate_refresh_scope': [{'status': 'partial', 'elapsed_s': 100}],
              'refill_refresh_window': None}
    summary = module._window_summary({
        'run_id': 'run', 'ti': SimpleNamespace(xcom_pull=lambda task_ids: values[task_ids])})
    assert summary['window_used_s'] == 100
    assert summary['refill_stop_reason'] is None


def test_summary_does_not_count_refill_report_twice(tmp_path, monkeypatch):
    module = _module()
    monkeypatch.setattr(module, 'RESULT_DIR', str(tmp_path))
    refill = {'run_id': 'run', 'outcomes': [{'status': 'refreshed', 'elapsed_s': 200}],
              'stop_reason': 'empty_queue'}
    (tmp_path / 'refill-run.json').write_text(json.dumps(refill))
    values = {'validate_refresh_scope': [{'status': 'partial', 'elapsed_s': 100}],
              'refill_refresh_window': refill}
    summary = module._window_summary({
        'run_id': 'run', 'ti': SimpleNamespace(xcom_pull=lambda task_ids: values[task_ids])})
    assert summary['scopes'] == 2
    assert summary['window_used_s'] == 300


def test_refill_timeout_kills_group_even_when_parent_exits_on_term(monkeypatch):
    module = _module()
    class Child:
        pid = 1234
        calls = 0
        def wait(self, timeout=None):
            self.calls += 1
            if self.calls == 1:
                raise module.subprocess.TimeoutExpired('scope', timeout)
            return -15
    child = Child()
    killed = []
    monkeypatch.setattr(module.subprocess, 'Popen', lambda *a,**k:child)
    monkeypatch.setattr(module.os, 'killpg', lambda pid,sig:killed.append(sig))
    monkeypatch.setattr(module.time, 'time', lambda:1000)
    env = {key:'value' for key in (
        'SOFASCORE_CAMPAIGN_SNAPSHOT','SOFASCORE_TOURNAMENT_ID','SOFASCORE_SOURCE_SEASON_ID',
        'SOFASCORE_EXPECTED_SNAPSHOT_ID','SOFASCORE_EXPECTED_CAMPAIGN_ID',
        'SOFASCORE_SCOPE_OUTPUT_DIR','SOFASCORE_SCOPE_RESULT_PATH',
        'SOFASCORE_WORKLOAD_ARTIFACT','SOFASCORE_SCOPE_RUN_ID','SOFASCORE_SCOPE_KEY')}
    env.update(SOFASCORE_REFRESH_WINDOW_DEADLINE_EPOCH='1100',SOFASCORE_SCOPE_TIMEOUT_S='1000')
    with pytest.raises(module.subprocess.TimeoutExpired):
        module._execute_refill_scope(env)
    # Parent termination does not prove all browser grandchildren exited.
    assert killed == [module.signal.SIGTERM,module.signal.SIGKILL]
