"""Zero-Trino PyIceberg tests for Transfermarkt referee writes & physical DQ."""
from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path

import pytest

from dags.utils import transfermarkt_referees as referees
from scrapers.transfermarkt.models import FetchOutcome, FetchStatus
from scrapers.transfermarkt.raw_store import RawResponseStore
from scrapers.transfermarkt.referees import (
    referee_directory_url,
    referee_profile_url,
)
from tests.unit.scrapers._tm_pyiceberg_test_harness import make_pyiceberg_writer

pytestmark = pytest.mark.unit
NOW = datetime(2026, 11, 20, 12, 0, tzinfo=timezone.utc)

FIXTURES = Path(__file__).resolve().parents[2] / 'fixtures' / 'transfermarkt' / 'referees'
DIRECTORY_HTML = (FIXTURES / 'directory_compact.html').read_text(encoding='utf-8')
PROFILE_HTML = (FIXTURES / 'profile.html').read_text(encoding='utf-8')


def _scope(competition='XY1', edition='2025'):
    return {
        'scope_id': f'TM-{competition}-{edition}',
        'competition_id': competition,
        'edition_id': edition,
        'current': True,
        'slug': 'example-league',
        'route': 'wettbewerb',
        'registry_snapshot_id': 'tm-discovery-' + 'a' * 24,
        'canonical_season': '2526',
    }


class _FakeClient:
    def __init__(self, store: RawResponseStore, responses: dict[str, str]):
        self._raw_store = store
        self._responses = responses

    def fetch(self, url, *, label, as_json=False, context=None, validator=None):
        body = self._responses[url].encode('utf-8')
        rec = self._raw_store.store_attempt(
            url=url,
            body=body,
            status_code=200,
            headers={'Content-Type': 'text/html'},
            fetched_at=NOW.isoformat(),
            cycle_id=(context or {}).get('cycle_id', 'c1'),
            scope_id=(context or {}).get('scope_id', 's1'),
            endpoint=label,
            attempt=1,
        )
        return FetchOutcome(
            status=FetchStatus.OK,
            value=self._responses[url],
            status_code=200,
            raw_capture_id=rec.capture_id,
            raw_body_hash=rec.content_hash,
            raw_fetched_at=rec.fetched_at,
        )


@pytest.fixture
def referee_policy(monkeypatch, tmp_path):
    policy = json.loads(Path('dags/configs/transfermarkt/standing_approval_policy.json').read_text())
    policy['expires_at'] = '2999-01-01T00:00:00Z'
    path = tmp_path / 'referee-policy.json'
    path.write_text(json.dumps(policy))
    monkeypatch.setenv('TM_STANDING_POLICY_PATH', str(path))
    return path


def test_canonical_table_constants_and_league_normalization():
    assert referees.REFEREE_AGGREGATE_TABLE == 'iceberg.bronze.transfermarkt_referee_aggregate_observations'
    assert referees.REFEREE_RECEIPTS_TABLE == 'iceberg.ops.transfermarkt_core_receipts_v1'
    assert referees.REFEREE_PAGES_TABLE == 'iceberg.ops.transfermarkt_core_pages_v1'
    assert referees._core_league_token('ofb') == 'OFB'
    assert referees._core_league_token('BRga') == 'BRGA'
    assert referees._core_league_token('A') == 'CA'


def test_directory_and_profiles_write_canonical_pyiceberg_and_dq_green(tmp_path, referee_policy):
    py_writer = make_pyiceberg_writer(tmp_path, 'ref_writer')
    store = RawResponseStore.from_uri((tmp_path / 'raw').as_uri())
    s = _scope()
    dir_url = referee_directory_url(s)
    prof_url = referee_profile_url('101')
    client = _FakeClient(store, {dir_url: DIRECTORY_HTML, prof_url: PROFILE_HTML})

    dir_proof = referees.capture_and_write_referee_directory(
        client,
        py_writer,
        s,
        run_id='run-agg-1',
        universe_version='registry-test',
        extracted_at=NOW.isoformat(),
    )
    assert dir_proof['verified'] is True and dir_proof['receipt_readback'] is True
    assert dir_proof['referee_ids'] == ['101', '202']
    assert dir_proof['row_count'] == 10
    rows = py_writer.scan_table('bronze', 'transfermarkt_referee_aggregate_observations').to_pylist()
    assert len(rows) == 10
    assert all(isinstance(r['value'], (str, type(None))) for r in rows)
    assert all(r['source_capture_id'] for r in rows)

    # Idempotent repeat with same capture
    repeat = referees.capture_and_write_referee_directory(
        client,
        py_writer,
        s,
        run_id='run-agg-1',
        universe_version='registry-test',
        extracted_at=NOW.isoformat(),
    )
    assert repeat['verified'] is True
    assert py_writer.scan_table('bronze', 'transfermarkt_referee_aggregate_observations').num_rows == 10

    prof_proof = referees.capture_and_write_referee_profiles(
        client,
        py_writer,
        ['101'],
        scope=s,
        run_id='run-prof-1',
        universe_version='registry-test',
        extracted_at=NOW.isoformat(),
    )
    assert prof_proof['verified'] is True and prof_proof['row_count'] == 1
    assert py_writer.scan_table('bronze', 'transfermarkt_referee_profiles').num_rows == 1

    dq = referees.run_referee_physical_dq(py_writer, run_id='run-agg-1')
    assert dq['status'] == 'GREEN' and dq['completed'] is True
    assert dq['receipt_count'] == 1
    assert dq['tables'][referees.REFEREE_AGGREGATE_TABLE]['row_count'] == 10
    assert dq['tables'][referees.REFEREE_PROFILE_TABLE]['row_count'] == 1


def test_missing_policy_table_fails_before_write(tmp_path, referee_policy):
    policy = json.loads(referee_policy.read_text())
    policy['allowed_write_tables'].remove(referees.REFEREE_AGGREGATE_TABLE)
    referee_policy.write_text(json.dumps(policy))
    py_writer = make_pyiceberg_writer(tmp_path, 'ref_policy_fail')
    store = RawResponseStore.from_uri((tmp_path / 'raw').as_uri())
    s = _scope()
    client = _FakeClient(store, {referee_directory_url(s): DIRECTORY_HTML})
    with pytest.raises(Exception, match='authorize'):
        referees.capture_and_write_referee_directory(
            client, py_writer, s, run_id='run-deny', universe_version='v1', extracted_at=NOW.isoformat(),
        )
