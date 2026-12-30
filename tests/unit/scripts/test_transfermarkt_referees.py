"""Zero-Trino unit tests for run_transfermarkt_referees."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from dags.scripts.run_transfermarkt_referees import (
    production_referee_client,
    read_promoted_referee_rows,
    run_referee_sweep,
)
from dags.utils import transfermarkt_registry_publish as reg_pub
from scrapers.base.pyiceberg_writer import WriteSpec
from scrapers.transfermarkt.registry import deterministic_scope_id
from scrapers.transfermarkt.referees import (
    RefereeParseError,
    referee_directory_url,
    referee_profile_url,
    referee_scopes,
)
from scrapers.transfermarkt.writer import (
    discovery_competitions_arrow_schema,
    discovery_editions_arrow_schema,
)
from tests.unit.scrapers._tm_pyiceberg_test_harness import make_pyiceberg_writer

pytestmark = pytest.mark.unit
NOW = datetime(2026, 11, 20, 12, 0, tzinfo=timezone.utc)


def _scope(*, competition='XY1', edition='2025', current=True):
    return {
        'scope_id': deterministic_scope_id(competition, edition),
        'competition_id': competition,
        'edition_id': edition,
        'current': current,
        'slug': 'example-league',
        'route': 'wettbewerb',
        'registry_snapshot_id': 'tm-discovery-' + 'a' * 24,
        'canonical_season': '2526' if edition == '2025' else '2425',
    }


def _registry_row(val):
    return {
        'competition_id': val['competition_id'],
        'slug': val['slug'],
        'name': 'Example League',
        'country': 'X',
        'confederation': 'UEFA',
        'competition_type': 'domestic_league',
        'gender': 'men',
        'team_type': 'club',
        'age_category': 'senior',
        'competition_season_format': 'split_year',
        'competition_active': True,
        'classification_status': 'eligible',
        'classification_evidence': json.dumps([{
            'source_field': 'structured_metadata',
            'source_value': 'test fixture',
            'source_url': 'https://www.transfermarkt.com/xy1/startseite/wettbewerb/XY1',
            'origin': 'structured',
            'signals': {
                'competition_type': 'domestic_league',
                'gender': 'men',
                'team_type': 'club',
                'age_category': 'senior',
                'season_format': 'split_year',
            },
        }]),
        'canonical_competition_id': f"TM-{val['competition_id']}",
        'competition_source_url': (
            f"https://www.transfermarkt.com/{val['slug']}/startseite/"
            f"{val['route']}/{val['competition_id']}"
        ),
        'competition_discovered_at': NOW.isoformat(),
        'competition_source_body_hash': 'a' * 64,
        'competition_parser_revision': 'v1',
        'competition_schema_revision': '1',
        'edition_id': val['edition_id'],
        'edition_label': f"{val['edition_id']}/{int(val['edition_id']) + 1}",
        'canonical_season': val['canonical_season'],
        'edition_season_format': 'split_year',
        'edition_active': True,
        'is_current': val['current'],
        'start_date': f"{val['edition_id']}-07-01",
        'end_date': f"{int(val['edition_id']) + 1}-06-30",
        'participant_count': 18,
        'participant_hash': 'b' * 64,
        'edition_source_url': (
            f"https://www.transfermarkt.com/{val['slug']}/startseite/"
            f"{val['route']}/{val['competition_id']}/saison_id/{val['edition_id']}"
        ),
        'edition_discovered_at': NOW.isoformat(),
        'edition_source_body_hash': 'c' * 64,
        'edition_parser_revision': 'v1',
        'edition_schema_revision': '1',
        'registry_snapshot_id': val['registry_snapshot_id'],
    }


class StubWriters:
    def __init__(self, *, fail_dir=False, fail_prof=False, raise_exc=None):
        self.fail_dir = fail_dir
        self.fail_prof = fail_prof
        self.raise_exc = raise_exc
        self.writes = []
        self.clients = []

    def client_factory(self, s):
        c = SimpleNamespace(scope_id=s['scope_id'], closed=False)
        c.close = lambda: setattr(c, 'closed', True)
        self.clients.append(c)
        return c

    def dir_writer(self, client, py_writer, s, *, run_id, universe_version):
        if self.raise_exc is not None:
            raise self.raise_exc
        if self.fail_dir:
            raise RefereeParseError('broken_dir')
        proof = {
            'verified': True, 'receipt_readback': True,
            'row_count': 10, 'raw_capture_ids': ['a' * 64],
            'referee_ids': ['101', '202'],
        }
        self.writes.append(('aggregates', s['scope_id'], proof))
        return proof

    def prof_writer(self, client, py_writer, ref_ids, *, scope, run_id, universe_version):
        if self.fail_prof:
            raise RefereeParseError('broken_prof')
        proof = {
            'verified': True, 'receipt_readback': True,
            'row_count': len(ref_ids), 'raw_capture_ids': ['b' * 64],
        }
        self.writes.append(('profiles', scope['scope_id'], proof))
        return proof


def _run(stub, scopes, state_dir, *, mode='current', now=NOW, selected=(), max_scopes=100):
    rows = [_registry_row(v) for v in scopes]
    return run_referee_sweep(
        rows,
        mode=mode,
        run_id='run-test',
        state_dir=state_dir,
        selected_scope_ids=selected,
        max_scopes=max_scopes,
        client_factory=stub.client_factory,
        py_writer=SimpleNamespace(),
        directory_writer=stub.dir_writer,
        profile_writer=stub.prof_writer,
        now_fn=lambda: now,
    )


def test_url_builders_and_forbidden_match_routes():
    s = _scope()
    assert referee_directory_url(s).endswith('/schiedsrichter/wettbewerb/XY1/saison_id/2025/plus/1')
    assert referee_directory_url(s, page=2).endswith('/plus/1/page/2')
    assert referee_profile_url('101') == 'https://www.transfermarkt.com/-/profil/schiedsrichter/101'
    with pytest.raises(Exception, match='referee_id_invalid'):
        referee_profile_url('0')


def test_current_full_sweep_and_idempotent_noop(tmp_path):
    values = [_scope()]
    stub = StubWriters()
    report = _run(stub, values, tmp_path)
    assert report['status'] == 'complete' and report['coverage_complete'] is True
    assert [k for k, _, _ in stub.writes] == ['aggregates', 'profiles']
    assert all(c.closed for c in stub.clients)
    second = _run(stub, values, tmp_path)
    assert second['status'] == 'no_op'


def test_weekly_and_monthly_clocks_are_independent(tmp_path):
    values = [_scope()]
    stub = StubWriters()
    _run(stub, values, tmp_path)
    _run(stub, values, tmp_path, now=NOW + timedelta(days=6))
    weekly = _run(stub, values, tmp_path, now=NOW + timedelta(days=7))
    assert weekly['fresh_aggregate_scopes'] == 1 and weekly['fresh_profile_scopes'] == 1
    assert [k for k, _, _ in stub.writes].count('aggregates') == 2
    assert [k for k, _, _ in stub.writes].count('profiles') == 1
    monthly = _run(stub, values, tmp_path, now=NOW + timedelta(days=31))
    assert [k for k, _, _ in stub.writes][-2:] == ['aggregates', 'profiles']
    assert monthly['fresh_profile_scopes'] == 1


def test_failed_directory_stays_pending_and_does_not_write_profile(tmp_path):
    values = [_scope()]
    broken = StubWriters(fail_dir=True)
    first = _run(broken, values, tmp_path)
    assert first['status'] == 'error' and first['unresolved_scopes'] == 1
    assert broken.writes == [] and all(c.closed for c in broken.clients)
    fixed = StubWriters()
    second = _run(fixed, values, tmp_path)
    assert second['status'] == 'complete' and [k for k, _, _ in fixed.writes] == ['aggregates', 'profiles']


def test_history_backfill_has_separate_coverage_and_no_profiles(tmp_path):
    values = [_scope(current=True), _scope(current=False, edition='2024')]
    stub = StubWriters()
    report = _run(stub, values, tmp_path / 'history', mode='history')
    assert report['mode'] == 'history' and report['completed_history_scopes'] == 1
    assert [k for k, _, _ in stub.writes] == ['aggregates']


def test_bounded_explicit_scope_and_max_scopes(tmp_path):
    values = [_scope(), _scope(competition='AB2')]
    stub = StubWriters()
    report = _run(stub, values, tmp_path / 'explicit', selected=(values[0]['scope_id'],))
    assert report['explicit_selection'] is True and report['coverage_complete'] is False
    stub2 = StubWriters()
    first = _run(stub2, values, tmp_path / 'paged', max_scopes=1)
    assert first['status'] == 'continuation'
    second = _run(stub2, values, tmp_path / 'paged')
    assert second['status'] == 'complete'


def test_read_promoted_referee_rows_zero_trino(tmp_path):
    py_writer = make_pyiceberg_writer(tmp_path, 'ref_reg')
    snap_id = 'tm-discovery-' + 'a' * 24
    py_writer.ensure_table('ops', 'transfermarkt_registry_state_v2', reg_pub.registry_state_arrow_schema())
    py_writer.commit_batch(
        [{
            'state_key': 'canonical', 'registry_snapshot_id': snap_id,
            'source_hash': '9' * 64, 'competition_count': 1, 'edition_count': 1,
            'unknown_active_count': 0, 'status': 'promoted', 'revision': 1,
            'promoted_at': NOW.replace(tzinfo=None),
        }],
        WriteSpec(
            database='ops', table='transfermarkt_registry_state_v2', mode='append',
            natural_key=('state_key',), scope_filter={}, source='transfermarkt',
        ),
    )
    py_writer.ensure_table('bronze', 'transfermarkt_competitions', discovery_competitions_arrow_schema())
    py_writer.commit_batch(
        [{
            'competition_id': 'XY1', 'slug': 'xy1', 'name': 'XY1', 'country': 'X',
            'confederation': 'UEFA', 'competition_type': 'domestic_league',
            'gender': 'men', 'team_type': 'club', 'age_category': 'senior',
            'season_format': 'split_year', 'active': True,
            'source_url': 'https://www.transfermarkt.com/xy1/startseite/wettbewerb/XY1',
            'discovered_at': NOW.replace(tzinfo=None), 'canonical_competition_id': 'TM-XY1',
            'classification_status': 'eligible', 'classification_evidence': json.dumps([{
                'source_field': 'structured_metadata',
                'source_value': 'test fixture',
                'source_url': 'https://www.transfermarkt.com/xy1/startseite/wettbewerb/XY1',
                'origin': 'structured',
                'signals': {
                    'competition_type': 'domestic_league',
                    'gender': 'men',
                    'team_type': 'club',
                    'age_category': 'senior',
                    'season_format': 'split_year',
                },
            }]),
            'registry_snapshot_id': snap_id, 'source_body_hash': 'a' * 64,
            'parser_revision': 'v1', 'schema_revision': '1',
            'fetched_at': NOW.replace(tzinfo=None), 'cycle_id': 'c1', 'scope_id': 's1',
            '_source': 'transfermarkt', '_entity_type': 'competition',
            '_ingested_at': NOW.replace(tzinfo=None), '_batch_id': 'b1',
        }],
        WriteSpec(
            database='bronze', table='transfermarkt_competitions', mode='append',
            natural_key=('competition_id',), scope_filter={}, source='transfermarkt',
        ),
    )
    py_writer.ensure_table('bronze', 'transfermarkt_competition_editions', discovery_editions_arrow_schema())
    py_writer.commit_batch(
        [{
            'competition_id': 'XY1', 'edition_id': '2025', 'edition_label': '2025/2026',
            'canonical_season': '2526', 'season_format': 'split_year',
            'start_date': datetime(2025, 7, 1).date(), 'end_date': datetime(2026, 6, 30).date(),
            'active': True, 'current': True, 'participant_count': 18,
            'participant_hash': 'b' * 64,
            'source_url': 'https://www.transfermarkt.com/xy1/startseite/wettbewerb/XY1/saison_id/2025',
            'discovered_at': NOW.replace(tzinfo=None), 'registry_snapshot_id': snap_id,
            'source_body_hash': 'c' * 64, 'parser_revision': 'v1', 'schema_revision': '1',
            'fetched_at': NOW.replace(tzinfo=None), 'cycle_id': 'c1', 'scope_id': 's1',
            '_source': 'transfermarkt', '_entity_type': 'edition',
            '_ingested_at': NOW.replace(tzinfo=None), '_batch_id': 'b1',
        }],
        WriteSpec(
            database='bronze', table='transfermarkt_competition_editions', mode='append',
            natural_key=('competition_id', 'edition_id'), scope_filter={}, source='transfermarkt',
        ),
    )
    rows = read_promoted_referee_rows(py_writer)
    assert len(rows) == 1 and rows[0]['is_current'] is True and rows[0]['competition_id'] == 'XY1'
    scopes = referee_scopes(rows, historical=False)
    assert len(scopes) == 1 and scopes[0]['route'] == 'wettbewerb'


@pytest.mark.parametrize('historical', [False, True])
def test_production_client_checks_policy_and_token_routing(monkeypatch, tmp_path, historical):
    value = referee_scopes([
        _registry_row(_scope(current=not historical, edition='2024' if historical else '2025')),
    ], historical=historical)[0]
    monkeypatch.delenv('TM_STANDING_POLICY_ENABLED', raising=False)
    with pytest.raises(Exception, match='standing_policy_gate_required'):
        production_referee_client(value)

    policy_path = tmp_path / 'policy.json'
    policy = json.loads(Path('dags/configs/transfermarkt/standing_approval_policy.json').read_text())
    policy['expires_at'] = '2999-01-01T00:00:00Z'
    policy_path.write_text(json.dumps(policy))
    monkeypatch.setenv('TM_STANDING_POLICY_ENABLED', 'true')
    monkeypatch.setenv('TM_PROXY_CONTROL_URL', 'http://offline.invalid')
    monkeypatch.setenv('TM_BACKFILL_PROXY_CONTROL_URL', 'http://history.offline.invalid')
    monkeypatch.setenv('TM_PROXY_CONTROL_TOKEN', 'c' * 32)
    monkeypatch.setenv('TM_BACKFILL_PROXY_CONTROL_TOKEN', 'h' * 32)
    monkeypatch.setenv('TRANSFERMARKT_REQUIRE_RAW_STORE', 'true')
    monkeypatch.setenv('TRANSFERMARKT_RAW_STORE_URI', (tmp_path / 'raw').as_uri())
    monkeypatch.setenv('TM_STANDING_POLICY_PATH', str(policy_path))
    monkeypatch.setenv(
        'TM_DAG_ID',
        'dag_backfill_transfermarkt_referees' if historical else 'dag_ingest_transfermarkt_referees',
    )
    client = production_referee_client(value)
    assert client._lease_provider.control_base_url == (
        'http://history.offline.invalid' if historical else 'http://offline.invalid'
    )
    client.close()
