"""Unit tests for the Charter §8 slotless Silver runner (dags/utils/silver_core_runner.py)."""
from __future__ import annotations

import importlib.util
import os
import re
import sys
from datetime import datetime, time, timedelta, timezone
from pathlib import Path

import pytest

from dags.utils import silver_core_runner as runner

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[3]
_TOKEN = re.compile(r"'(?:[^']|'')*'|NULL|CURRENT_TIMESTAMP|-?\d+")


def _utc(year, month, day, hour, minute=0, second=0):
    return datetime(year, month, day, hour, minute, second, tzinfo=timezone.utc)


def _value(tok: str):
    if tok == 'NULL':
        return None
    if tok.startswith("'"):
        return tok[1:-1].replace("''", "'")
    return tok if tok == 'CURRENT_TIMESTAMP' else int(tok)


class FakeCursor:
    def __init__(self, *, rows_by_prefix=None, hook=None):
        self.rows_by_prefix = rows_by_prefix or {}
        self.hook = hook
        self.sql: list[str] = []
        self.tables: set[str] = set()
        self.state: list[dict] = []
        self._result = None

    def execute(self, sql: str):
        assert self._result is None, 'previous result was not fetched'
        self.sql.append(sql)
        if self.hook:
            self.hook(self, sql)
        self._result = self._answer(sql)

    def fetchall(self):
        res, self._result = self._result, None
        return res

    def fetchone(self):
        rows = self.fetchall()
        return rows[0] if rows else None

    def _answer(self, sql: str):
        for prefix, val in self.rows_by_prefix.items():
            if sql.startswith(prefix):
                return val
        head = sql.split(None, 1)[0].upper()
        if 'information_schema.tables' in sql:
            name = re.search(r"table_name = '([^']+)'", sql).group(1)
            return [(name,)] if name in self.tables else []
        if sql.startswith('DESCRIBE OUTPUT'):
            return []
        if head == 'CREATE' and 'TABLE' in sql:
            m = re.search(r'TABLE (?:IF NOT EXISTS )?([\w.]+)', sql)
            if m and 'silver_build_state' not in m.group(1):
                self.tables.add(m.group(1).rsplit('.', 1)[1])
            return [(0,)]
        if head == 'DROP':
            self.tables.discard(sql.split()[-1].rsplit('.', 1)[1])
            return [(0,)]
        if 'silver_build_state' in sql:
            return self._state(head, sql)
        return [(0,)]

    def _state(self, head: str, sql: str):
        if head == 'SELECT':
            tbl = re.search(r"table_name = '([^']+)'", sql).group(1)
            return [
                (r['partition_key'], r['signal_hash'], r['signal_rows'], r['sql_sha'])
                for r in self.state if r['table_name'] == tbl
            ]
        if head == 'DELETE':
            tbl = re.search(r"table_name = '([^']+)'", sql).group(1)
            pkeys_m = re.search(r'partition_key IN \(([^)]*)\)', sql)
            pkeys = {_value(t) for t in _TOKEN.findall(pkeys_m.group(1))} if pkeys_m else None
            self.state = [
                r for r in self.state
                if not (r['table_name'] == tbl and (pkeys is None or r['partition_key'] in pkeys))
            ]
            return [(0,)]
        if head == 'INSERT':
            cols = re.search(r'\(([^)]*)\)\s*VALUES', sql).group(1).replace(' ', '').split(',')
            for line in sql.split('VALUES', 1)[1].strip().splitlines():
                row = dict(zip(cols, map(_value, _TOKEN.findall(line))))
                self.state.append(row)
            return [(0,)]
        return [(0,)]

    def writes(self, prefix: str | None = None):
        return [s for s in self.sql if prefix is None or s.startswith(prefix)]


# 1. standalone import ---------------------------------------------------------

def test_standalone_path_import():
    path = ROOT / 'dags' / 'utils' / 'silver_core_runner.py'
    spec = importlib.util.spec_from_file_location('standalone_silver_core_runner', path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    try:
        spec.loader.exec_module(mod)
        assert mod.SILVER_COMPUTE_POOL == 'silver_compute'
        assert hasattr(mod, 'SilverAdmissionCursor')
        assert hasattr(mod, 'build_partitioned_table')
    finally:
        sys.modules.pop(spec.name, None)


# 2. admission & blackouts -----------------------------------------------------

def test_admission_allows_24_7_outside_blackouts_and_blocks_maintenance():
    # Saturday 14:00 UTC -> next blackout is Sunday 02:45 UTC (>12h away -> capped at 1800)
    assert runner.remaining_budget_seconds(_utc(2026, 12, 19, 14, 0)) == 1800
    # 02:44:59 UTC allowed (1s), 02:45:00..04:59:59 UTC blocked, 05:00:00 UTC allowed
    assert runner.remaining_budget_seconds(_utc(2026, 12, 19, 2, 44, 59)) == 1
    with pytest.raises(runner.SilverAdmissionClosed, match='daily'):
        runner.remaining_budget_seconds(_utc(2026, 12, 19, 2, 45, 0))
    with pytest.raises(runner.SilverAdmissionClosed, match='daily'):
        runner.remaining_budget_seconds(_utc(2026, 12, 19, 4, 59, 59))
    assert runner.remaining_budget_seconds(_utc(2026, 12, 19, 5, 0, 0)) == 1800

    # Sunday 19:14:59 UTC allowed, 19:15:00..22:29:59 UTC blocked, 22:30:00 UTC allowed
    assert runner.remaining_budget_seconds(_utc(2026, 12, 20, 19, 14, 59)) == 1
    with pytest.raises(runner.SilverAdmissionClosed, match='weekly'):
        runner.remaining_budget_seconds(_utc(2026, 12, 20, 19, 15, 0))
    with pytest.raises(runner.SilverAdmissionClosed, match='weekly'):
        runner.remaining_budget_seconds(_utc(2026, 12, 20, 22, 29, 59))
    assert runner.remaining_budget_seconds(_utc(2026, 12, 20, 22, 30, 0)) == 1800

    # Overnight optional window (21:30–02:45 UTC)
    win = (time(21, 30), time(2, 45))
    assert runner.remaining_budget_seconds(_utc(2026, 12, 19, 22, 0), allowed_window_utc=win) == 1800
    with pytest.raises(runner.SilverAdmissionClosed, match='outside allowed'):
        runner.remaining_budget_seconds(_utc(2026, 12, 19, 12, 0), allowed_window_utc=win)


def test_admission_cursor_caches_probe_tightens_timeout_and_fails_closed():
    clock = [_utc(2026, 12, 19, 2, 14, 55)]
    set_calls = []

    def hook(_cur, sql):
        if sql.startswith('SET SESSION'):
            set_calls.append(sql)
            if len(set_calls) == 2:
                clock[0] = _utc(2026, 12, 19, 2, 14, 59)

    raw = FakeCursor(rows_by_prefix={runner.LOAD_SQL: [(2,)]}, hook=hook)
    cur = runner.SilverAdmissionCursor(raw, now=lambda: clock[0], probe_ttl_seconds=15.0)
    cur.execute('SELECT 1')
    cur.fetchall()
    assert sum(1 for s in raw.sql if s == runner.LOAD_SQL) == 1

    # 10s after probe (02:15:05): inside TTL, skips LOAD_SQL, tightens timeout
    clock[0] = _utc(2026, 12, 19, 2, 15, 5)
    cur.execute('SELECT 2')
    cur.fetchall()
    assert sum(1 for s in raw.sql if s == runner.LOAD_SQL) == 1
    assert raw.sql[-2] == "SET SESSION query_max_run_time = '1790s'"

    # 15s after probe_time (02:14:55 + 15s = 02:15:10): expires -> re-probes
    clock[0] = _utc(2026, 12, 19, 2, 15, 10)
    cur.execute('SELECT 3')
    cur.fetchall()
    assert sum(1 for s in raw.sql if s == runner.LOAD_SQL) == 2

    # Busy probe is never cached
    raw.rows_by_prefix[runner.LOAD_SQL] = [(6,)]
    clock[0] = _utc(2026, 12, 19, 2, 15, 30)
    with pytest.raises(runner.SilverAdmissionClosed, match='busy'):
        cur.execute('SELECT 4')
    raw.rows_by_prefix[runner.LOAD_SQL] = [(0,)]
    clock[0] = _utc(2026, 12, 19, 2, 15, 31)
    cur.execute('SELECT 5')
    cur.fetchall()
    assert sum(1 for s in raw.sql if s == runner.LOAD_SQL) == 4

    for bad in (-1.0, float('nan'), float('inf')):
        with pytest.raises(ValueError, match='probe_ttl_seconds'):
            runner.SilverAdmissionCursor(FakeCursor(), probe_ttl_seconds=bad)


# 3. native auth connection ----------------------------------------------------

def test_silver_trino_cursor_uses_source_credentials_without_mutating_env(monkeypatch):
    import trino

    monkeypatch.setenv('TRINO_SRC_ESPN_PASSWORD', 'secret-espn')
    monkeypatch.setenv('TRINO_USER', 'keep-me')
    monkeypatch.setenv('TRINO_HOST', 'trino.local')
    monkeypatch.setenv('TRINO_PORT', '9443')
    calls = []
    closed = []
    fake_raw = FakeCursor(rows_by_prefix={runner.LOAD_SQL: [(0,)]})

    class FakeConn:
        def cursor(self):
            return fake_raw

        def close(self):
            closed.append(True)

    monkeypatch.setattr(trino.auth, 'BasicAuthentication', lambda u, p: ('basic', u, p))
    monkeypatch.setattr(trino.dbapi, 'connect', lambda **kw: calls.append(kw) or FakeConn())

    with runner.silver_trino_cursor('espn', now=lambda: _utc(2026, 12, 19, 12, 0)) as cur:
        cur.execute('SELECT 1')

    assert os.environ['TRINO_USER'] == 'keep-me'
    assert closed == [True]
    assert calls[0]['user'] == 'src_espn'
    assert calls[0]['auth'] == ('basic', 'src_espn', 'secret-espn')
    assert calls[0]['source'] == 'espn:silver'
    assert calls[0]['session_properties']['query_max_memory'] == '3GB'
    assert calls[0]['session_properties']['query_max_total_memory'] == '5GB'


def test_silver_trino_cursor_fails_closed_without_password(monkeypatch):
    monkeypatch.delenv('TRINO_SRC_FBREF_PASSWORD', raising=False)
    with pytest.raises(RuntimeError, match='TRINO_SRC_FBREF_PASSWORD'):
        with runner.silver_trino_cursor('fbref'):
            pass


# 4. unpartitioned & bucketed builds -------------------------------------------

def test_unpartitioned_ctas_skip_and_bucketed_stage(tmp_path):
    sql_dir = tmp_path / 'sql'
    sql_dir.mkdir()
    (sql_dir / 'ref.sql.j2').write_text('SELECT id FROM b WHERE {{ entity_scope }}')
    (sql_dir / 'big.sql.j2').write_text('SELECT id FROM b WHERE {{ entity_scope }}')

    cfg = runner.SilverSourceConfig(source='espn', sql_dir=sql_dir)
    ref_spec = runner.SilverTableSpec(table_name='espn_ref', sql_file='ref.sql.j2', natural_key=('id',))
    big_spec = runner.SilverTableSpec(
        table_name='espn_big', sql_file='big.sql.j2', natural_key=('id',),
        bucket_column='id', buckets=3,
    )
    render = lambda spec, **kw: (sql_dir / spec.sql_file).read_text().replace('{{ entity_scope }}', kw['entity_scope'])

    cur = FakeCursor()
    assert runner.build_unpartitioned_table(
        cur, cfg, ref_spec, render_sql=render, current_signal=('sig1', 100), run_id='r1',
    ) == 1
    assert any(s.startswith('CREATE OR REPLACE TABLE iceberg.silver.espn_ref') for s in cur.sql)
    # Initial write skips DELETE on empty build_state.
    assert not any(s.startswith('DELETE FROM iceberg.ops.espn_silver_build_state') for s in cur.sql)

    # Second run with identical signal/sha skips completely.
    cur.sql.clear()
    assert runner.build_unpartitioned_table(
        cur, cfg, ref_spec, render_sql=render, current_signal=('sig1', 100), run_id='r2',
    ) == 0
    assert not any(s.startswith('CREATE OR REPLACE') for s in cur.sql)

    # Bucketed build stages 3 buckets (also cleans pre-existing stale stage), replaces target, cleans up.
    cur.tables.add('espn_big_stage')
    cur.sql.clear()
    assert runner.build_unpartitioned_table(
        cur, cfg, big_spec, render_sql=render, current_signal=('sig1', 5000), run_id='r3',
    ) == 1
    drop_idx = [i for i, s in enumerate(cur.sql) if s == 'DROP TABLE IF EXISTS iceberg.silver.espn_big_stage']
    create_stage_idx = next(i for i, s in enumerate(cur.sql) if s.startswith('CREATE TABLE iceberg.silver.espn_big_stage'))
    assert len(drop_idx) == 2 and drop_idx[0] < create_stage_idx < drop_idx[1]
    inserts = [s for s in cur.sql if s.startswith('INSERT INTO iceberg.silver.espn_big_stage')]
    assert len(inserts) == 3
    assert '((COALESCE(id, 0) % 3) + 3) % 3 = 2' in inserts[2]
    assert any(
        s.startswith('CREATE OR REPLACE TABLE iceberg.silver.espn_big\n') and 'FROM iceberg.silver.espn_big_stage' in s
        for s in cur.sql
    )
    assert 'espn_big_stage' not in cur.tables

    # Bucket failure cleans up _stage and leaves build_state untouched.
    def fail_bucket(_cur, sql):
        if 'INSERT INTO iceberg.silver.espn_big_stage' in sql and '= 1' in sql:
            raise RuntimeError('bucket-boom')

    cur.hook = fail_bucket
    cur.sql.clear()
    with pytest.raises(RuntimeError, match='bucket-boom'):
        runner.build_unpartitioned_table(
            cur, cfg, big_spec, render_sql=render, current_signal=('sig2', 5100), run_id='r4',
        )
    assert 'DROP TABLE IF EXISTS iceberg.silver.espn_big_stage' in cur.sql[1:]
    assert 'espn_big_stage' not in cur.tables

    # Pre-build drop must propagate SilverAdmissionClosed instead of swallowing it.
    def close_on_drop(_cur, sql):
        if sql == 'DROP TABLE IF EXISTS iceberg.silver.espn_big_stage':
            raise runner.SilverAdmissionClosed('window closed')

    cur.hook = close_on_drop
    with pytest.raises(runner.SilverAdmissionClosed, match='window closed'):
        runner.build_unpartitioned_table(
            cur, cfg, big_spec, render_sql=render, current_signal=('sig3', 5200), run_id='r5',
        )

    # Varchar bucket predicate parses cleanly in Trino SQL.
    sqlglot = pytest.importorskip('sqlglot')
    v_spec = runner.SilverTableSpec(
        table_name='espn_v', sql_file='big.sql.j2', bucket_column='player_id',
        buckets=4, bucket_type='varchar',
    )
    sqlglot.parse_one(f"SELECT 1 FROM t WHERE {runner._bucket_predicate(v_spec, 0)}", read='trino')


# 5. partitioned cross-partition waves, OOM split, vanished & sha rebuild ------

def test_partitioned_1col_and_2col_waves_oom_split_and_resume(tmp_path):
    sql_dir = tmp_path / 'sql'
    sql_dir.mkdir()
    (sql_dir / 'events.sql.j2').write_text('SELECT * FROM b WHERE {{ partition_scope }}')
    seen_keys = []

    def render(spec, **kw):
        if 'partition_keys' in kw:
            seen_keys.append(kw['partition_keys'])
        return (sql_dir / spec.sql_file).read_text().replace('{{ partition_scope }}', kw['partition_scope'])

    cfg = runner.SilverSourceConfig(source='fbref', sql_dir=sql_dir, max_partitions_per_batch=3)
    spec_1 = runner.SilverTableSpec(
        table_name='fbref_events', sql_file='events.sql.j2',
        partition_columns=('season',), natural_key=('match_id', 'event_id'),
    )
    targets = {('2122',): ('h1', 10), ('2223',): ('h1', 10), ('2324',): ('h1', 10), ('2425',): ('h1', 10)}
    cur = FakeCursor()
    assert runner.build_partitioned_table(
        cur, cfg, spec_1, render_sql=render, target_signals=targets, run_id='r1',
    ) == 4
    assert (('2122',), ('2223',), ('2324',)) in seen_keys
    assert (('2425',),) in seen_keys
    inserts = [s for s in cur.sql if s.startswith('INSERT INTO iceberg.silver.fbref_events')]
    assert len(inserts) == 2
    assert "season IN ('2122', '2223', '2324')" in inserts[0]
    assert "season IN ('2425')" in inserts[1]
    assert not any(s.startswith('DELETE FROM iceberg.ops.fbref_silver_build_state') for s in cur.sql)

    # Vanished ('2122',) dropped in batch, and OOM on ('2324', '2425') splits in half cleanly.
    fired = []

    def oom_hook(_cur, sql):
        if sql.startswith('INSERT INTO iceberg.silver.fbref_events') and not fired:
            fired.append(sql)
            raise RuntimeError('EXCEEDED_LOCAL_MEMORY_LIMIT')

    cur.hook = oom_hook
    cur.sql.clear()
    targets2 = {('2223',): ('h1', 10), ('2324',): ('h2', 11), ('2425',): ('h2', 12)}
    cfg_vanish = runner.SilverSourceConfig(
        source='fbref', sql_dir=sql_dir, max_partitions_per_batch=3, min_completeness_ratio=0.75,
    )
    assert runner.build_partitioned_table(
        cur, cfg_vanish, spec_1, render_sql=render, target_signals=targets2, run_id='r2',
    ) == 3  # 1 vanished + 2 rebuilt
    data_deletes = [s for s in cur.sql if s.startswith('DELETE FROM iceberg.silver.fbref_events')]
    assert any("season IN ('2122')" in s for s in data_deletes)

    # 2-column (bigint, varchar) partition predicates
    spec_2 = runner.SilverTableSpec(
        table_name='espn_match', sql_file='events.sql.j2',
        partition_columns=('competition_id', 'season'),
        partition_types={'competition_id': 'bigint', 'season': 'varchar'},
        natural_key=('match_id',),
    )
    where2 = runner.partitions_where(
        spec_2.partition_columns, [(47, '2026'), (112, '2026')], column_types=spec_2.partition_types,
    )
    assert where2 == "((competition_id = 47 AND season IN ('2026')) OR (competition_id = 112 AND season IN ('2026')))"

    # Completeness guard refuses accidental full/partial wipe unless allow_full_wipe=True.
    with pytest.raises(RuntimeError, match='completeness guard'):
        runner.build_partitioned_table(
            cur, cfg, spec_1, render_sql=render, target_signals={}, run_id='r-wipe',
        )
    assert runner.build_partitioned_table(
        cur, cfg, spec_1, render_sql=render, target_signals={}, run_id='r-wipe-ok',
        allow_full_wipe=True,
    ) == 3

    # Restore targets2, then verify template SHA change clears state BEFORE CREATE OR REPLACE TABLE ... WITH NO DATA,
    # and auto-heals Trino #741 positional schema drift via DROP + retry.
    assert runner.build_partitioned_table(
        cur, cfg, spec_1, render_sql=render, target_signals=targets2, run_id='r-restore',
    ) == 3
    (sql_dir / 'events.sql.j2').write_text('SELECT *, 1 AS v2 FROM b WHERE {{ partition_scope }}')
    drift_fired = []

    def drift_once(_cur, sql):
        if sql.startswith('CREATE OR REPLACE TABLE iceberg.silver.fbref_events') and not drift_fired:
            drift_fired.append(sql)
            raise RuntimeError(
                'ICEBERG_COMMIT_ERROR: The following columns have types incompatible with '
                'the existing columns in their respective positions: col1'
            )

    cur.hook = drift_once
    cur.sql.clear()
    assert runner.build_partitioned_table(
        cur, cfg, spec_1, render_sql=render, target_signals=targets2, run_id='r3',
    ) == 3
    del_state_idx = next(i for i, s in enumerate(cur.sql) if s.startswith('DELETE FROM iceberg.ops.fbref_silver_build_state'))
    drop_idx = cur.sql.index('DROP TABLE IF EXISTS iceberg.silver.fbref_events')
    replace_indices = [
        i for i, s in enumerate(cur.sql)
        if s.startswith('CREATE OR REPLACE TABLE iceberg.silver.fbref_events\n') and s.endswith('WITH NO DATA')
    ]
    assert len(replace_indices) == 2
    assert del_state_idx < replace_indices[0] < drop_idx < replace_indices[1]

    # Non-positional ICEBERG_COMMIT_ERROR must propagate without DROP TABLE.
    def conflict_err(_cur, sql):
        if sql.startswith('CREATE OR REPLACE TABLE iceberg.silver.fbref_events'):
            raise RuntimeError('ICEBERG_COMMIT_ERROR: concurrent commit conflict')

    cur.hook = conflict_err
    (sql_dir / 'events.sql.j2').write_text('SELECT *, 2 AS v3 FROM b WHERE {{ partition_scope }}')
    cur.sql.clear()
    with pytest.raises(RuntimeError, match='concurrent commit conflict'):
        runner.build_partitioned_table(
            cur, cfg, spec_1, render_sql=render, target_signals=targets2, run_id='r4',
        )
    assert 'DROP TABLE IF EXISTS iceberg.silver.fbref_events' not in cur.sql

    # Malformed integer partition key fails upfront before any SQL executes.
    cur.hook = None
    cur.sql.clear()
    with pytest.raises(ValueError, match='invalid literal'):
        runner.build_partitioned_table(
            cur, cfg, spec_2, render_sql=render,
            target_signals={('not-an-int', '2026'): ('h1', 1)}, run_id='r-bad-int',
        )
    assert cur.sql == []

    # 3-column partition predicate.
    where3 = runner.partitions_where(
        ('comp_id', 'season', 'stage'),
        [(10, '2026', 'group'), (2, '2026', 'final')],
        column_types={'comp_id': 'bigint'},
    )
    assert where3 == (
        "((comp_id = 2 AND season = '2026' AND stage = 'final') "
        "OR (comp_id = 10 AND season = '2026' AND stage = 'group'))"
    )


def test_validation_guards_against_bare_strings_nulls_and_bad_specs(tmp_path):
    with pytest.raises(TypeError, match='str'):
        runner.SilverTableSpec(table_name='t', sql_file='t.sql', partition_columns='season')
    with pytest.raises(TypeError, match='bool'):
        runner.SilverTableSpec(table_name='t', sql_file='t.sql', bucket_column='id', buckets=True)
    with pytest.raises(ValueError, match='unknown column'):
        runner.SilverTableSpec(
            table_name='t', sql_file='t.sql', partition_columns=('season',),
            partition_types={'typo': 'bigint'},
        )
    with pytest.raises(ValueError, match='unsupported partition type'):
        runner.SilverTableSpec(
            table_name='t', sql_file='t.sql', partition_columns=('season',),
            partition_types={'season': 'date'},
        )
    with pytest.raises(TypeError, match='str'):
        runner.partitions_where(('season',), '2425')
    with pytest.raises(ValueError, match='None'):
        runner.partitions_where(('season',), [(None,)])
    with pytest.raises(ValueError, match='None'):
        runner.encode_partition_key((None,))

    cfg = runner.SilverSourceConfig(source='espn', sql_dir=tmp_path)
    specs = [runner.SilverTableSpec(table_name='espn_match', sql_file='m.sql', natural_key=('match_id',))]
    with pytest.raises(ValueError, match='unknown table'):
        runner.build_reconciliation_sql(cfg, specs, bronze_count_sqls={'typo': 'SELECT 1'})
    with pytest.raises(ValueError, match='must not be empty'):
        runner.build_reconciliation_sql(cfg, specs, bronze_count_sqls={'espn_match': '  ; '})


# 6. reconciliation SQL --------------------------------------------------------

def test_reconciliation_sql_parses_in_trino_dialect(tmp_path):
    sqlglot = pytest.importorskip('sqlglot')
    cfg = runner.SilverSourceConfig(source='espn', sql_dir=tmp_path)
    specs = [
        runner.SilverTableSpec(table_name='espn_match', sql_file='m.sql', natural_key=('match_id',)),
        runner.SilverTableSpec(
            table_name='espn_events', sql_file='e.sql',
            partition_columns=('season',), natural_key=('match_id', 'event_seq'),
        ),
    ]
    sql = runner.build_reconciliation_sql(
        cfg, specs, bronze_count_sqls={'espn_match': 'SELECT COUNT(*) FROM iceberg.bronze.espn_match'},
    )
    assert 'COUNT(DISTINCT ROW(match_id, event_seq))' in sql
    sqlglot.parse_one(sql, read='trino')


# 7. staged waves, completeness guard, bronze mapping, scoped canary -----------

def test_staged_wave_completeness_guard_oom_split_and_scoped_canary(tmp_path):
    sql_dir = tmp_path / 'sql'
    sql_dir.mkdir()
    (sql_dir / 'matches.sql.j2').write_text('SELECT * FROM b WHERE {{ partition_scope }}')
    (sql_dir / 'ref.sql').write_text('SELECT id FROM b WHERE {{ entity_scope }}')

    seen_scopes: list[str] = []

    def render(spec, **kw):
        if 'partition_scope' in kw:
            seen_scopes.append(kw['partition_scope'])
            return (sql_dir / spec.sql_file).read_text().replace('{{ partition_scope }}', kw['partition_scope'])
        return (sql_dir / spec.sql_file).read_text().replace('{{ entity_scope }}', kw['entity_scope'])

    cfg = runner.SilverSourceConfig(
        source='sofascore', sql_dir=sql_dir, max_partitions_per_batch=2, stage_before_delete=True,
    )
    spec = runner.SilverTableSpec(
        table_name='sofascore_matches',
        sql_file='matches.sql.j2',
        partition_columns=('bronze_season',),
        bronze_partition_columns=('season',),
        natural_key=('bronze_season', 'match_id'),
    )

    stage_counts: list[tuple[str, int]] = []
    live_counts: list[tuple[str, int]] = []

    class StagedCursor(FakeCursor):
        def _answer(self, sql: str):
            if 'FROM iceberg.silver.sofascore_matches_stage' in sql and 'GROUP BY' in sql:
                return list(stage_counts)
            if 'FROM iceberg.silver.sofascore_matches\nWHERE' in sql and 'GROUP BY' in sql:
                return list(live_counts)
            return super()._answer(sql)

    cur = StagedCursor()
    targets = {('2425',): ('h1', 100), ('2526',): ('h1', 120)}
    stage_counts[:] = [('2425', 100), ('2526', 120)]
    live_counts[:] = []

    assert runner.build_partitioned_table(
        cur, cfg, spec, render_sql=render, target_signals=targets, run_id='r1',
    ) == 2
    assert "season IN ('2425', '2526')" in seen_scopes
    stage_idx = next(i for i, s in enumerate(cur.sql) if s.startswith('CREATE TABLE iceberg.silver.sofascore_matches_stage'))
    del_idx = next(i for i, s in enumerate(cur.sql) if s.startswith('DELETE FROM iceberg.silver.sofascore_matches\nWHERE'))
    ins_idx = next(i for i, s in enumerate(cur.sql) if s.startswith('INSERT INTO iceberg.silver.sofascore_matches\nSELECT * FROM iceberg.silver.sofascore_matches_stage'))
    assert stage_idx < del_idx < ins_idx
    assert 'sofascore_matches_stage' not in cur.tables

    # OOM during stage CTAS splits wave in half WITHOUT deleting live rows first.
    oom_fired = []

    def stage_oom_hook(_cur, sql):
        if sql.startswith('CREATE TABLE iceberg.silver.sofascore_matches_stage') and not oom_fired:
            oom_fired.append(sql)
            raise RuntimeError('EXCEEDED_LOCAL_MEMORY_LIMIT')
        if "FROM iceberg.silver.sofascore_matches_stage" in sql and "GROUP BY" in sql:
            prev_ctas = next(s for s in reversed(_cur.sql[:-1]) if s.startswith('CREATE TABLE iceberg.silver.sofascore_matches_stage'))
            if "'2425'" in prev_ctas:
                stage_counts[:] = [('2425', 105)]
            else:
                stage_counts[:] = [('2526', 125)]

    cur.hook = stage_oom_hook
    cur.sql.clear()
    targets2 = {('2425',): ('h2', 105), ('2526',): ('h2', 125)}
    live_counts[:] = [('2425', 100), ('2526', 120)]
    assert runner.build_partitioned_table(
        cur, cfg, spec, render_sql=render, target_signals=targets2, run_id='r2',
    ) == 2
    first_del_idx = next(i for i, s in enumerate(cur.sql) if s.startswith('DELETE FROM iceberg.silver.sofascore_matches\nWHERE'))
    assert first_del_idx > cur.sql.index(oom_fired[0])

    # Completeness guard (<95% of live count) refuses update BEFORE any DELETE on live table.
    cur.hook = None
    cur.sql.clear()
    stage_counts[:] = [('2526', 50)]
    live_counts[:] = [('2526', 125)]
    with pytest.raises(RuntimeError, match='completeness guard'):
        runner.build_partitioned_table(
            cur, cfg, spec, render_sql=render,
            target_signals={('2425',): ('h2', 105), ('2526',): ('h3', 50)},
            run_id='r3',
        )
    assert not any(s.startswith('DELETE FROM iceberg.silver.sofascore_matches') for s in cur.sql)
    assert cur.state and {r['partition_key'] for r in cur.state} == {'["2425"]', '["2526"]'}

    # allow_shrink=True permits intentional shrinkage on staged wave.
    cur.sql.clear()
    assert runner.build_partitioned_table(
        cur, cfg, spec, render_sql=render,
        target_signals={('2425',): ('h2', 105), ('2526',): ('h3', 50)},
        run_id='r4', allow_shrink=True,
    ) == 1

    # Scoped canary (scope_keys=[('2526',)]) with force_rebuild=True leaves ('2425',) untouched.
    cur.sql.clear()
    stage_counts[:] = [('2526', 50)]
    live_counts[:] = [('2526', 50)]
    assert runner.build_partitioned_table(
        cur, cfg, spec, render_sql=render,
        target_signals={('2425',): ('h2', 105), ('2526',): ('h3', 50)},
        run_id='r5', scope_keys=[('2526',)], force_rebuild=True,
    ) == 1
    assert not any("'2425'" in s for s in cur.sql if s.startswith('DELETE FROM iceberg.silver.sofascore_matches'))
    assert {r['partition_key'] for r in cur.state} == {'["2425"]', '["2526"]'}

    # force_rebuild=True on unpartitioned table bypasses skip short-circuit.
    ref_spec = runner.SilverTableSpec(table_name='sofascore_ref', sql_file='ref.sql', natural_key=('id',))
    assert runner.build_unpartitioned_table(
        cur, cfg, ref_spec, render_sql=render, current_signal=('s1', 10), run_id='u1',
    ) == 1
    assert runner.build_unpartitioned_table(
        cur, cfg, ref_spec, render_sql=render, current_signal=('s1', 10), run_id='u2',
    ) == 0
    assert runner.build_unpartitioned_table(
        cur, cfg, ref_spec, render_sql=render, current_signal=('s1', 10), run_id='u3',
        force_rebuild=True,
    ) == 1

    # Scoped canary refuses schema drift without wiping out-of-scope partitions.
    class DriftCursor(StagedCursor):
        def _answer(self, sql: str):
            if 'information_schema.columns' in sql:
                if "table_name = 'sofascore_matches_schema_probe'" in sql:
                    return [('bronze_season', 'varchar'), ('match_id', 'bigint'), ('new_col', 'varchar')]
                return [('bronze_season', 'varchar'), ('match_id', 'bigint')]
            return super()._answer(sql)

    drift_cur = DriftCursor()
    drift_cur.tables.add('sofascore_matches')
    drift_cur.state = [
        {'table_name': 'sofascore_matches', 'partition_key': '["2425"]', 'signal_hash': 'h2', 'signal_rows': 105, 'sql_sha': 'old'},
        {'table_name': 'sofascore_matches', 'partition_key': '["2526"]', 'signal_hash': 'h3', 'signal_rows': 50, 'sql_sha': 'old'},
    ]
    with pytest.raises(RuntimeError, match='schema drift detected during scoped build'):
        runner.build_partitioned_table(
            drift_cur, cfg, spec, render_sql=render,
            target_signals={('2425',): ('h2', 105), ('2526',): ('h3', 50)},
            run_id='r6', scope_keys=[('2526',)],
        )
    assert 'sofascore_matches_schema_probe' not in drift_cur.tables
    assert not any(s.startswith('CREATE OR REPLACE TABLE iceberg.silver.sofascore_matches') for s in drift_cur.sql)
    assert not any(s.startswith('DELETE FROM iceberg.silver.sofascore_matches') for s in drift_cur.sql)
