"""Offline orchestration tests for the stage-B core run (#2404)."""
import gzip
import hashlib
import json
from dataclasses import replace
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pytest

from scrapers.transfermarkt import orchestrator
from scrapers.transfermarkt.core import CoreParseError, SourceCapture
from scrapers.transfermarkt.models import FetchOutcome, FetchStatus
from scrapers.transfermarkt.orchestrator import (
    ClubTarget,
    CoreRun,
    CoreRunError,
    CoreScopePlan,
    coach_history_url,
    coach_profile_url,
    mv_history_url,
    squad_url,
    transfers_url,
)
from tests.unit.scrapers.test_transfermarkt_core import EXTRACTED_AT, UNIVERSE, _load
from tests.unit.scrapers.test_transfermarkt_native_writer import CoreDB, CoreWriter

pytestmark = pytest.mark.unit

FIXTURES = Path('tests/fixtures/transfermarkt/stage_a_rewrite')
YEAR = 2026


@pytest.fixture(autouse=True)
def isolated_paths(monkeypatch, tmp_path):
    monkeypatch.setenv('TM_WRITER_LOCK_PATH', str(tmp_path / 'writer.lock'))
    monkeypatch.setenv('TM_CORE_WRITE_JOURNAL_DIR', str(tmp_path / 'journal'))
    monkeypatch.delenv('TM_WRITER_LOCK_SHARED_FILE_ID', raising=False)


def _plan(**overrides):
    values = dict(
        league='GB1', season='2627', scope_id='tm-scope-test', cycle_id='tm-cycle-test',
        edition_id='2026',
        clubs=(ClubTarget(club_id='11', club_slug='arsenal', club_name='Arsenal',
                          squad_url=squad_url('arsenal', '11', YEAR)),),
        market_value_player_ids=(), transfer_player_ids=(), coach_profile_ids=(),
    )
    values.update(overrides)
    return CoreScopePlan(**values)


class _ReplayFetch:
    """Serve the recorded sample through the client fetch contract."""

    def __init__(self, endpoints):
        self.records = json.loads((FIXTURES / 'manifest.json').read_text())
        self.endpoints = endpoints
        self.calls = []

    def _fixture(self, url):
        for item in self.records['fixtures']:
            if item['endpoint'] not in self.endpoints:
                continue
            record = json.loads((FIXTURES / item['capture_file']).read_text())
            if record['url'] == url:
                return record, FIXTURES / item['blob_file']
        return None

    def fetch(self, url, *, as_json, label, context=None, validator=None, **kwargs):
        self.calls.append((label, url))
        found = self._fixture(url)
        if found is None:
            return FetchOutcome(status=FetchStatus.RETRY_EXHAUSTED, error='fixture_missing')
        record, blob = found
        text = gzip.decompress(blob.read_bytes()).decode('utf-8')
        value = json.loads(text) if as_json else text
        return FetchOutcome(
            status=FetchStatus.OK, value=value,
            raw_capture_id=record['capture_id'], raw_body_hash=record['content_hash'],
            raw_fetched_at=record['fetched_at'], cache_hit=False,
            status_code=record['status_code'],
        )

    def raw_loader(self, capture_id):
        for item in self.records['fixtures']:
            if item['capture_id'] != capture_id:
                continue
            record = json.loads((FIXTURES / item['capture_file']).read_text())
            return gzip.decompress((FIXTURES / item['blob_file']).read_bytes()), _Record(record)
        raise KeyError(capture_id)


class _Record:
    def __init__(self, record):
        self.content_hash = record['content_hash']
        self.url = record['url']
        self.fetched_at = record['fetched_at']


def test_squad_scope_run_produces_outcomes_dq_and_one_bundle_per_capture():
    replay = _ReplayFetch({'squad'})
    capture = _load('squad')
    club_id = capture.url.split('/verein/')[1].split('/')[0]
    plan = _plan(clubs=(ClubTarget(club_id=club_id, club_slug='club',
                                   squad_url=capture.url),))
    run = CoreRun(replay.fetch, raw_loader=replay.raw_loader,
                  universe_version=UNIVERSE, extracted_at=EXTRACTED_AT)
    db = CoreDB()
    report = run.run(plan, writer=CoreWriter(db), connection_factory=lambda: db)
    assert [item['entity'] for item in report.outcomes] == [
        'squad_memberships', 'player_attribute_observations', 'player_contract_observations']
    assert all(item['status'] == 'observed_present' for item in report.outcomes)
    assert report.dq['passed'] is True
    assert len(report.receipts) == 1 and report.receipts[0]['verified'] is True
    for table in ('transfermarkt_squad_memberships',
                  'transfermarkt_player_attribute_observations',
                  'transfermarkt_player_contract_observations'):
        assert db.sql.execute(f'SELECT COUNT(*) FROM {table}').fetchone()[0] == report.outcomes[0]['rows']
    # Idempotent replay of the same unit returns the same verified receipt.
    again = run.run(plan, writer=CoreWriter(db), connection_factory=lambda: db)
    assert again.receipts == report.receipts
    assert db.sql.execute('SELECT COUNT(*) FROM transfermarkt_squad_memberships').fetchone()[0] \
        == report.outcomes[0]['rows']


def test_career_pair_writes_one_bundle_per_capture():
    replay = _ReplayFetch({'market_value_points'})
    capture = _load('market_value_points')
    player_id = capture.url.rsplit('/', 1)[-1]
    plan = _plan(clubs=(), market_value_player_ids=(player_id,))
    run = CoreRun(replay.fetch, raw_loader=replay.raw_loader,
                  universe_version=UNIVERSE, extracted_at=EXTRACTED_AT)
    db = CoreDB()
    report = run.run(plan, writer=CoreWriter(db), connection_factory=lambda: db)
    assert report.outcomes[0]['entity'] == 'market_value_points'
    assert len(report.receipts) == 1
    assert db.sql.execute('SELECT COUNT(*) FROM transfermarkt_market_value_points').fetchone()[0] \
        == report.outcomes[0]['rows']


def test_unavailable_fetch_records_captureless_outcomes_without_bundles():
    def dead_fetch(url, **kwargs):
        return FetchOutcome(status=FetchStatus.RETRY_EXHAUSTED, error='waf challenge')

    plan = _plan()
    run = CoreRun(dead_fetch, universe_version=UNIVERSE, extracted_at=EXTRACTED_AT)
    report = run.run(plan)
    assert [item['status'] for item in report.outcomes] == ['unavailable'] * 3
    assert all(item['source_capture_id'] is None for item in report.outcomes)
    assert report.receipts == () and report.receipt is None
    assert report.dq['passed'] is True  # structural DQ; coverage stays 0


def test_not_applicable_transport_outcome_keeps_its_proof_and_status():
    def fetch(url, *, as_json, label, context=None, validator=None, **kwargs):
        return FetchOutcome(status=FetchStatus.NOT_APPLICABLE, status_code=200)

    run = CoreRun(fetch, universe_version=UNIVERSE, extracted_at=EXTRACTED_AT)
    report = run.run(_plan())
    assert [item['status'] for item in report.outcomes] == ['not_applicable'] * 3
    assert report.dq['outcome_status_counts'] == {'not_applicable': 3}
    assert report.receipts == ()


def test_json_capture_without_raw_loader_fails_closed():
    replay = _ReplayFetch({'market_value_points'})
    capture = _load('market_value_points')
    player_id = capture.url.rsplit('/', 1)[-1]
    plan = _plan(market_value_player_ids=(player_id,))
    run = CoreRun(replay.fetch, universe_version=UNIVERSE, extracted_at=EXTRACTED_AT)
    with pytest.raises(CoreRunError, match='raw body loader'):
        run.run(plan)


@pytest.mark.parametrize('count,packet_sizes', [(0, ()), (100, (100,)), (201, (100, 100, 1))])
def test_representation_packets_keep_player_order_and_the_final_partial_packet(count, packet_sizes):
    players = tuple(str(i) for i in range(1, count + 1))
    plan = _plan(clubs=(), representation_player_ids=players)
    packets = [parse_qs(urlsplit(url).query)['ids[]'] for url in orchestrator.planned_urls(plan)]
    assert tuple(len(packet) for packet in packets) == packet_sizes
    assert tuple(player for packet in packets for player in packet) == players


def test_planned_urls_cover_every_target_kind():
    plan = _plan(
        clubs=(ClubTarget('11', 'arsenal', squad_url=squad_url('arsenal', '11', YEAR),
                          coach_history_url=coach_history_url('arsenal', '11')),),
        market_value_player_ids=('110',),
        transfer_player_ids=('110',),
        coach_profile_ids=(('42', 'mikel-arteta'),),
    )
    assert orchestrator.planned_urls(plan) == (
        squad_url('arsenal', '11', YEAR),
        coach_history_url('arsenal', '11'),
        mv_history_url('110'),
        transfers_url('110'),
        coach_profile_url('mikel-arteta', '42'),
    )


def test_coach_history_writes_the_club_scoped_stint_bundle():
    replay = _ReplayFetch({'coach_history'})
    capture = _load('coach_history')
    club_id = capture.url.split('/verein/')[1].split('/')[0]
    plan = _plan(clubs=(ClubTarget(club_id=club_id, club_slug='club',
                                   coach_history_url=capture.url),))
    run = CoreRun(replay.fetch, raw_loader=replay.raw_loader,
                  universe_version=UNIVERSE, extracted_at=EXTRACTED_AT)
    db = CoreDB()
    report = run.run(plan, writer=CoreWriter(db), connection_factory=lambda: db)
    assert report.outcomes[0]['entity'] == 'coach_stints'
    assert report.dq['verified_write_coverage'] == 1.0
    assert db.sql.execute('SELECT COUNT(*) FROM transfermarkt_coach_stints').fetchone()[0] == \
        report.outcomes[0]['rows']


def test_dq_reports_verified_coverage_only_after_receipts():
    replay = _ReplayFetch({'squad'})
    capture = _load('squad')
    club_id = capture.url.split('/verein/')[1].split('/')[0]
    plan = _plan(clubs=(ClubTarget(club_id=club_id, club_slug='club', squad_url=capture.url),))
    run = CoreRun(replay.fetch, raw_loader=replay.raw_loader,
                  universe_version=UNIVERSE, extracted_at=EXTRACTED_AT)
    unwritten = run.run(plan)
    assert unwritten.dq['receipt_diagnostics'] == ['receipt_absent']


def test_offline_cli_acceptance_over_the_recorded_sample(tmp_path, capsys):
    from dags.scripts import run_transfermarkt_core as cli

    report_path = tmp_path / 'report.json'
    exit_code = cli.main([
        'offline', '--fixtures-root', str(FIXTURES),
        '--league', 'GB1', '--season', '2627', '--report-out', str(report_path),
    ])
    assert exit_code == 0
    report = json.loads(report_path.read_text())
    statuses = {(item['entity'], item['status']) for item in report['outcomes']}
    assert ('squad_memberships', 'observed_present') in statuses
    assert ('squad_memberships', 'observed_empty') in statuses
    assert ('market_value_points', 'observed_present') in statuses
    assert ('transfer_events', 'observed_present') in statuses
    assert ('coach_stints', 'observed_present') in statuses  # full club history now
    assert report['dq']['passed'] is True and report['dq']['errors'] == []
    assert report['receipt'] is None and report['receipts'] == []
    # The sample mixes seasons: this run owns the three 2026 squads plus the
    # season-independent career and coach captures.
    assert report['fetched'] == 19 and report['cache_hits'] == 0

    other_season = tmp_path / 'report-2223.json'
    assert cli.main([
        'offline', '--fixtures-root', str(FIXTURES),
        '--league', 'GB1', '--season', '2223', '--report-out', str(other_season),
    ]) == 0
    second = json.loads(other_season.read_text())
    squad_rows = {item['rows'] for item in second['outcomes']
                  if item['entity'] == 'squad_memberships'}
    assert squad_rows == {55}  # the 2022 Japan squad alone


def test_offline_cli_fails_fast_on_missing_planned_fixture(tmp_path):
    from dags.scripts import run_transfermarkt_core as cli

    root = tmp_path / 'fixtures'
    root.mkdir()
    (root / 'manifest.json').write_text(json.dumps({'fixtures': []}))
    with pytest.raises(SystemExit) as caught:
        cli.main(['offline', '--fixtures-root', str(root), '--league', 'GB1', '--season', '2627'])
    assert caught.value.code == 2


def test_live_cli_refuses_without_explicit_transport_permission(capsys):
    from dags.scripts import run_transfermarkt_core as cli

    with pytest.raises(SystemExit) as caught:
        cli.main(['live', '--league', 'GB1', '--season', '2627',
                  '--scope-id', 's', '--cycle-id', 'c', '--club', '11:arsenal'])
    assert caught.value.code == 2


def test_finding_16_offline_squad_record_cannot_be_relabelled_as_coach_history():
    # Round 7 finding 16: both dispatch and raw loading bind a recorded endpoint to its route.
    from dags.scripts import run_transfermarkt_core as cli

    capture = _load('squad')
    args = cli._parser().parse_args(['offline', '--fixtures-root', str(FIXTURES),
                                     '--league', 'GB1', '--season', '2627'])
    record, blob = cli._load_records(FIXTURES)[capture.url]
    records = {capture.url: ({**record, 'endpoint': 'coach_history'}, blob)}
    with pytest.raises(ValueError) as refused:
        cli._offline_plan(args, records)
    assert str(refused.value) == f"Fixture endpoint 'coach_history' does not match its URL {capture.url!r}"
    with pytest.raises(ValueError, match='^squad raw capture endpoint differs$'):
        cli._fixture_fetch(records)(capture.url, as_json=False, label='squad')

    replay = _ReplayFetch({'squad'})
    request = orchestrator._Request('squad', capture.url)
    result = replay.fetch(capture.url, as_json=False, label=request.label)
    with pytest.raises(CoreRunError, match='^squad raw capture endpoint differs$'):
        orchestrator._capture(request, result, cli._fixture_raw_loader(records))
    loader = cli._fixture_raw_loader({capture.url: (record, blob)})
    assert orchestrator._capture(request, result, loader) == capture
    with pytest.raises(ValueError) as refused:
        loader('0' * 64, capture.url)
    assert str(refused.value) == f'Capture ID mismatch for {capture.url}'


def _write_replay_manifest(root, captures):
    fixtures = []
    for capture in captures:
        folder = root / 'captures' / capture.endpoint
        folder.mkdir(parents=True, exist_ok=True)
        record = {
            'endpoint': capture.endpoint, 'url': capture.url, 'capture_id': capture.capture_id,
            'content_hash': capture.body_hash, 'fetched_at': capture.captured_at,
            'status_code': capture.status_code, 'scope_id': 's', 'cycle_id': 'c',
        }
        (folder / f'{capture.capture_id}.json').write_text(json.dumps(record))
        blob_file = f'{capture.capture_id}.gz'
        (root / blob_file).write_bytes(gzip.compress(capture.body))
        fixtures.append({'capture_id': capture.capture_id, 'endpoint': capture.endpoint, 'blob_file': blob_file})
    (root / 'manifest.json').write_text(json.dumps({'fixtures': fixtures}))


@pytest.mark.parametrize('writing', [False, True], ids=['parse', 'write'])
def test_cli_require_complete_rejects_partial_replay(tmp_path, monkeypatch, writing):
    from dags.scripts import run_transfermarkt_core as cli

    missing = replace(_load('transfer_events'), status_code=503)
    _write_replay_manifest(tmp_path, [_load('squad'), missing])
    output = tmp_path / 'report.json'
    args = ['offline', '--fixtures-root', str(tmp_path), '--league', 'GB1',
            '--season', '2627', '--report-out', str(output)]
    if writing:
        db = CoreDB()
        options = {'writer': CoreWriter(db), 'connection_factory': lambda: db}
        monkeypatch.setattr(cli, '_write_options', lambda args: options)
        args.append('--write')

    assert cli.main(args) == 0
    report = json.loads(output.read_text())
    assert 'completion' not in report
    assert report['dq']['passed'] is True
    assert report['dq']['outcome_status_counts'] == {'observed_present': 3, 'unavailable': 1}
    if writing:
        assert len(report['receipts']) == 1
        assert report['receipts'][0]['verified'] is True
    assert cli.main([*args, '--require-complete']) == 1
    assert json.loads(output.read_text())['completion']['passed'] is False


@pytest.mark.parametrize('damage', ['none', 'missing_member', 'duplicate_member', 'wrong_run',
                                    'missing_physical_proof', 'missing_receipt_readback', 'wrong_capture',
                                    'wrong_bundle', 'reordered_plan_hashes', 'unrelated_receipt',
                                    'legacy_identity', 'alias_identity'])
def test_cli_require_complete_checks_each_written_outcome(tmp_path, monkeypatch, damage):
    from dags.scripts import run_transfermarkt_core as cli

    _write_replay_manifest(tmp_path, [_load('squad')])
    db = CoreDB()
    options = {'writer': CoreWriter(db), 'connection_factory': lambda: db}
    monkeypatch.setattr(cli, '_write_options', lambda args: options)
    write_bundle = orchestrator.native_writer.write_core_bundle

    def write_with_damaged_receipt(*args, **kwargs):
        receipt = write_bundle(*args, **kwargs)
        if damage == 'missing_member':
            receipt['plans'].pop()
        elif damage == 'duplicate_member':
            receipt['plans'][-1] = receipt['plans'][0]
        elif damage == 'wrong_run':
            receipt['run_id'] = 'other-run'
        elif damage == 'missing_physical_proof':
            receipt['plans'][0].pop('physical_hash')
        elif damage == 'missing_receipt_readback':
            receipt['receipt_readback'] = False
        elif damage == 'wrong_capture':
            db.sql.execute("UPDATE transfermarkt_core_receipts_v1 SET source_capture_id = ? "
                           "WHERE entity = 'squad_memberships'", ('a' * 64,))
        elif damage == 'wrong_bundle':
            receipt['identity']['digest'] = 'a' * 64
        elif damage == 'reordered_plan_hashes':
            receipt['identity']['plan_hashes'].reverse()
        elif damage == 'legacy_identity':
            receipt.pop('identity')
        elif damage == 'alias_identity':
            # An alias journal's descriptor digest differs from its original warehouse identity.
            receipt['plan_sha256'] = receipt['descriptor_digest'] = 'a' * 64
        elif damage == 'unrelated_receipt':
            # A pinned extraction clock can produce other packets with the same run ID.
            nw = orchestrator.native_writer
            columns = ', '.join(nw.RECEIPT_COLUMNS)
            record = dict(zip(nw.RECEIPT_COLUMNS, db.sql.execute(
                f"SELECT {columns} FROM transfermarkt_core_receipts_v1 LIMIT 1").fetchone(), strict=True))
            record['receipt_id'] = nw._receipt_id(record['plan_sha256'], receipt['run_id'], 'a' * 64)
            db.sql.execute(f"INSERT INTO transfermarkt_core_receipts_v1 ({columns}) "
                           f"VALUES ({', '.join('?' for _ in record)})", tuple(record.values()))
        return receipt

    monkeypatch.setattr(orchestrator.native_writer, 'write_core_bundle', write_with_damaged_receipt)
    args = ['offline', '--fixtures-root', str(tmp_path), '--league', 'GB1',
            '--season', '2627', '--write', '--require-complete']
    assert cli.main(args) == (0 if damage in {'none', 'unrelated_receipt', 'legacy_identity', 'alias_identity'} else 1)


@pytest.mark.parametrize('legacy', [False, True], ids=['current', 'without_identity'])
def test_final_readback_rejects_swapped_capture_ids_for_two_coach_profiles(legacy):
    from dags.scripts.run_transfermarkt_core import completion_error

    replay = _ReplayFetch({'coach_profile'})
    plan = _plan(clubs=(), coach_profile_ids=(('139997', 'arturo-berroa'), ('7898', 'theodore-whitmore')))
    run = CoreRun(replay.fetch, raw_loader=replay.raw_loader, universe_version=UNIVERSE, extracted_at=EXTRACTED_AT)
    db = CoreDB()
    report = run.run(plan, writer=CoreWriter(db), connection_factory=lambda: db)
    assert len(report.receipts) == 2 and len({r['run_id'] for r in report.receipts}) == 1
    if legacy:
        for receipt in report.receipts:
            receipt.pop('identity')
    assert completion_error(report, lambda: db) is None

    rows = db.sql.execute('SELECT receipt_id, source_capture_id, physical_hash FROM transfermarkt_core_receipts_v1 '
                          'ORDER BY receipt_id').fetchall()
    (id_a, source_a, hash_a), (id_b, source_b, hash_b) = rows
    assert source_a != source_b and hash_a != hash_b
    db.sql.executemany('UPDATE transfermarkt_core_receipts_v1 SET source_capture_id = ? WHERE receipt_id = ?',
                       [(source_b, id_a), (source_a, id_b)])
    assert completion_error(report, lambda: db) is not None


def test_complete_replay_option_cannot_start_live_acquisition(monkeypatch):
    from dags.scripts import run_transfermarkt_core as cli
    from scrapers.transfermarkt import client

    monkeypatch.setattr(client, 'TransfermarktHttpClient', lambda: pytest.fail('unexpected live acquisition'))
    with pytest.raises(SystemExit) as failure:
        cli.main(['live', '--league', 'GB1', '--season', '2627', '--scope-id', 's',
                  '--cycle-id', 'c', '--player', '7', '--i-have-transport-permission', '--require-complete'])
    assert failure.value.code == 2


@pytest.mark.parametrize('malformed_first', [False, True])
def test_offline_malformed_transfer_cannot_hide_capture_conflict(malformed_first, tmp_path, monkeypatch, capsys):
    # Round 9 finding 8
    from dags.scripts import run_transfermarkt_core as cli

    squad = _load('squad')
    body = b'{"transfers":'
    transfer = replace(_load('transfer_events'), capture_id=squad.capture_id,
                       body=body, body_hash=hashlib.sha256(body).hexdigest())
    _write_replay_manifest(tmp_path, [transfer, squad])
    # Give the two endpoint records separate blobs, even though they claim one ID.
    (tmp_path / 'transfer.gz').write_bytes(gzip.compress(body))
    path = tmp_path / 'manifest.json'
    manifest = json.loads(path.read_text())
    manifest['fixtures'][0]['blob_file'] = 'transfer.gz'
    path.write_text(json.dumps({'fixtures': manifest['fixtures'][:1]}))
    fetch = cli._fixture_fetch(cli._load_records(tmp_path))
    malformed = fetch(transfer.url, as_json=True, label='transfer_events')
    assert (malformed.status, malformed.error, malformed.raw_capture_id, malformed.raw_body_hash) == (
        FetchStatus.SCHEMA_ERROR, 'invalid_json', transfer.capture_id, transfer.body_hash)
    assert fetch.requested == fetch.reached == {transfer.url}
    if not malformed_first:
        manifest['fixtures'].reverse()
    path.write_text(json.dumps(manifest))
    monkeypatch.setattr(cli, '_write_options', lambda args: pytest.fail('unexpected writer setup'))
    with pytest.raises(SystemExit) as caught:
        cli.main(['offline', '--fixtures-root', str(tmp_path), '--league', 'GB1',
                  '--season', '2627', '--write'])
    assert caught.value.code == 2
    assert capsys.readouterr().err.rstrip().endswith(': capture_evidence_conflict')


@pytest.mark.parametrize('edition', ['2026', '2025', None])
def test_offline_attendance_respects_explicit_edition(edition, tmp_path, monkeypatch, capsys):
    # Round 9 finding 10
    # Round 10 finding 10
    from dags.scripts import run_transfermarkt_core as cli
    from tests.unit.scrapers.test_transfermarkt_sections import (
        ATTENDANCE_PAGE_2, ATTENDANCE_START, PAGE_1_CAPTURED, PAGE_2_CAPTURED, _attendance_capture,
    )

    captures = [_attendance_capture('page_1.html', ATTENDANCE_START, PAGE_1_CAPTURED),
                _attendance_capture('page_2.html', ATTENDANCE_PAGE_2, PAGE_2_CAPTURED)]
    if edition != '2025':
        captures.insert(0, _load('squad'))  # 2026 squad and 2025 attendance
    _write_replay_manifest(tmp_path, captures)
    path = tmp_path / 'report.json'
    args = ['offline', '--fixtures-root', str(tmp_path), '--league', 'GB1',
            '--season', '2526' if edition == '2025' else '2627', '--report-out', str(path)]
    if edition is not None:
        args.extend(['--edition-id', edition])
    if edition == '2026':
        monkeypatch.setattr(cli, '_fixture_fetch', lambda *a: pytest.fail('unexpected fetch setup'))
        monkeypatch.setattr(cli, '_write_options', lambda *a: pytest.fail('unexpected writer setup'))
        with pytest.raises(SystemExit) as caught:
            cli.main([*args, '--write'])
        assert caught.value.code == 2
        assert capsys.readouterr().err.rstrip().endswith(': attendance_edition_mismatch')
        return
    assert cli.main(args) == 0
    report = json.loads(path.read_text())
    assert report['plan']['edition_inferred'] is (edition is None)
    assert report['plan']['edition_id'] == (edition or '2026')
    assert report['fetched'] == len(captures)
    attendance, = [item for item in report['outcomes'] if item['entity'] == 'attendance_observations']
    assert (attendance['status'], attendance['rows']) == ('observed_present', 2)


def test_live_cli_refuses_foreign_attendance_before_transport(monkeypatch, capsys):
    # Round 9 finding 10
    from dags.scripts import run_transfermarkt_core as cli
    from scrapers.transfermarkt import client

    plan = _plan(attendance_editions=(orchestrator.AttendanceEditionTarget('GB1', 2026),
                                      orchestrator.AttendanceEditionTarget('GB1', 2025)))
    monkeypatch.setattr(cli, '_live_plan', lambda args: plan)
    monkeypatch.setattr(client, 'TransfermarktHttpClient', lambda: pytest.fail('unexpected transport setup'))
    with pytest.raises(SystemExit) as caught:
        cli.main(['live', '--league', 'GB1', '--season', '2627', '--edition-id', '2026',
                  '--scope-id', 's', '--cycle-id', 'c', '--club', '11:arsenal',
                  '--i-have-transport-permission'])
    assert caught.value.code == 2
    assert capsys.readouterr().err.rstrip().endswith(': attendance_edition_mismatch')


@pytest.mark.parametrize('lane,exception,error', [
    ('attendance', CoreRunError, 'attendance_edition_mismatch'),
    ('referee_directory', CoreRunError, 'referee_directory_edition_mismatch'),
    ('squad', CoreParseError, 'row_scope_mismatch'),
])
def test_direct_run_rejects_foreign_edition_before_fetch(lane, exception, error):
    # Round 10 finding 10
    plan = _plan()
    if lane == 'attendance':
        plan = replace(plan, attendance_editions=(orchestrator.AttendanceEditionTarget('GB1', 2025),))
    elif lane == 'referee_directory':
        plan = replace(plan, referee_directories=(orchestrator.RefereeDirectoryTarget('XY1', '2025'),))
    else:
        plan = replace(plan, clubs=(ClubTarget('11', 'arsenal', squad_url=squad_url('arsenal', '11', 2025)),))
    run = CoreRun(lambda *a, **kw: pytest.fail('unexpected fetch'))
    with pytest.raises(exception, match=f'^{error}$'):
        run.run(plan, writer=object(), connection_factory=lambda: pytest.fail('unexpected connection'))


@pytest.mark.parametrize('conflict', [True, False])
def test_failed_json_fetch_binds_its_supplied_evidence_before_writes(conflict):
    # Round 10 finding 11
    squad = _load('squad')
    replay = _ReplayFetch({'squad'})
    club_id = squad.url.split('/verein/')[1].split('/')[0]
    plan = _plan(clubs=(ClubTarget(club_id, 'club', squad_url=squad.url),), transfer_player_ids=('7',))

    def fetch(url, **kwargs):
        if url == squad.url:
            return replay.fetch(url, **kwargs)
        assert url == transfers_url('7')
        digest = hashlib.sha256(b'{').hexdigest() if conflict else squad.body_hash
        return FetchOutcome(status=FetchStatus.SCHEMA_ERROR, error='invalid_json',
                            raw_capture_id=squad.capture_id, raw_body_hash=digest)

    run = CoreRun(fetch, extracted_at=EXTRACTED_AT)
    if conflict:
        with pytest.raises(CoreRunError, match='^capture_evidence_conflict$'):
            run.run(plan, writer=object(), connection_factory=lambda: pytest.fail('unexpected connection'))
    else:
        db = CoreDB()
        report = run.run(plan, writer=CoreWriter(db), connection_factory=lambda: db)
        failed = report.outcomes[-1]
        assert (failed['status'], failed['source_capture_id']) == ('unavailable', None)
        receipt, = report.receipts
        assert receipt['verified'] is True


@pytest.mark.parametrize('strict_args', [[], ['--require-complete']], ids=['default', 'require_complete'])
def test_offline_career_capture_aliases_keep_both_request_records(tmp_path, monkeypatch, strict_args):
    # Round 10 finding 12
    from dags.scripts import run_transfermarkt_core as cli
    from scrapers.transfermarkt.native_writer import _timestamp

    body = b'{"list":[],"transfers":[]}'
    digest = hashlib.sha256(body).hexdigest()
    mv = SourceCapture(url=mv_history_url('7'), endpoint='market_value_points', body=body,
                       capture_id='a' * 64, body_hash=digest, captured_at='2026-01-01T09:00:00.000000+00:00')
    transfer = replace(mv, endpoint='transfer_events', url=transfers_url('7'),
                       captured_at='2026-01-01T10:00:00.000000+00:00')
    _write_replay_manifest(tmp_path, [transfer, mv])
    db = CoreDB()
    options = {'writer': CoreWriter(db), 'connection_factory': lambda: db}
    monkeypatch.setattr(cli, '_write_options', lambda args: options)
    path = tmp_path / 'report.json'
    assert cli.main(['offline', '--fixtures-root', str(tmp_path), '--league', 'GB1', '--season', '2627',
                     '--write', '--report-out', str(path), *strict_args]) == 0
    report = json.loads(path.read_text())
    assert report['dq']['errors'] == []
    assert report['dq']['outcome_status_counts'] == {'observed_empty': 2}
    if strict_args:
        assert report['completion'] == {'passed': True, 'error': None}
    assert len(report['receipts']) == 2 and all(receipt['verified'] for receipt in report['receipts'])
    records = db.sql.execute('SELECT entity, captured_at, source_capture_id, source_body_hash '
                             'FROM transfermarkt_core_receipts_v1')
    assert {(entity, _timestamp(clock), cid, sha) for entity, clock, cid, sha in records} == {
        (c.endpoint, _timestamp(c.captured_at), c.capture_id, c.body_hash) for c in (mv, transfer)}


@pytest.mark.parametrize('different_body', [False, True], ids=['aliases', 'conflict'])
def test_shared_empty_squad_capture_keeps_each_requested_club(different_body):
    # Round 9 finding 12
    from scrapers.transfermarkt.native_writer import _timestamp

    empty = _load('squad', 3)
    clubs = tuple(ClubTarget(club_id, slug, squad_url=squad_url(slug, club_id, YEAR))
                  for club_id, slug in [('11', 'first'), ('12', 'second')])
    second_body = empty.body + b' ' if different_body else empty.body
    second_clock = '2026-11-21T11:00:00.000000+00:00'
    assert second_clock != empty.captured_at
    responses = {clubs[0].squad_url: (empty.body, empty.captured_at),
                 clubs[1].squad_url: (second_body, second_clock)}

    def fetch(url, **kwargs):
        body, clock = responses[url]
        return FetchOutcome(status=FetchStatus.OK, value=body.decode(), status_code=200,
                            raw_capture_id=empty.capture_id, raw_body_hash=hashlib.sha256(body).hexdigest(),
                            raw_fetched_at=clock)

    plan = _plan(clubs=clubs)
    run = CoreRun(fetch, extracted_at=EXTRACTED_AT)
    if different_body:
        with pytest.raises(CoreRunError, match='^capture_evidence_conflict$'):
            run.run(plan, writer=object(), connection_factory=lambda: pytest.fail('unexpected connection'))
        return
    db = CoreDB()
    report = run.run(plan, writer=CoreWriter(db), connection_factory=lambda: db)
    assert report.dq['errors'] == []
    assert report.dq['outcome_status_counts'] == {'observed_empty': 6}
    assert len(report.receipts) == 2 and all(r['verified'] is True for r in report.receipts)
    rows = db.sql.execute(
        "SELECT scope_values_json, captured_at, source_capture_id, source_body_hash "
        "FROM transfermarkt_core_receipts_v1 WHERE entity = 'squad_memberships'")
    assert {(dict(json.loads(scope))['club_id'], _timestamp(clock), capture_id, body_hash)
            for scope, clock, capture_id, body_hash in rows} == {
        (club.club_id, _timestamp(responses[club.squad_url][1]), empty.capture_id, empty.body_hash)
        for club in clubs}


@pytest.mark.parametrize('case', ['complete', 'club_values', 'unreached', 'missing_start', 'duplicate_start'])
def test_finding_17_offline_cli_accounts_for_every_manifest_record(case, tmp_path, monkeypatch, capsys):
    # Round 7 finding 17: success requires a representable edition and every fixture to be reached.
    from dataclasses import replace

    from dags.scripts import run_transfermarkt_core as cli
    from tests.unit.scrapers.test_transfermarkt_sections import (
        ATTENDANCE_PAGE_2, ATTENDANCE_START, PAGE_1_CAPTURED, PAGE_2_CAPTURED,
        _attendance_capture, _club_value_capture,
    )

    first = _attendance_capture('page_1.html', ATTENDANCE_START + '?page=01', PAGE_1_CAPTURED)
    second = _attendance_capture('page_2.html', ATTENDANCE_PAGE_2, PAGE_2_CAPTURED)
    if case == 'unreached':
        # An unavailable first page leaves the saved second page unrequested.
        first = replace(first, status_code=503)
    captures = [_load('squad'), second]
    if case != 'missing_start':
        captures.append(first)
    if case == 'duplicate_start':
        captures.append(replace(first, url=ATTENDANCE_START, capture_id='a' * 64))
    if case == 'club_values':
        captures.append(_club_value_capture())
    _write_replay_manifest(tmp_path, captures)
    report_path = tmp_path / 'report.json'
    args = ['offline', '--fixtures-root', str(tmp_path), '--league', 'GB1', '--season', '2627',
            '--write', '--report-out', str(report_path)]

    db = CoreDB()
    writer = CoreWriter(db)
    monkeypatch.setattr(cli, '_write_options', lambda args: {'writer': writer, 'connection_factory': lambda: db})
    plan_errors = {
        'club_values': "The offline replay plan cannot represent 'club_values' fixtures yet",
        'missing_start': 'attendance_first_page_missing',
        'duplicate_start': 'attendance_duplicate_first_page',
    }
    if case in plan_errors:
        with pytest.raises(SystemExit) as caught:
            cli.main(args)
        assert caught.value.code == 2
        assert plan_errors[case] in capsys.readouterr().err
        assert writer.writes == []
        return

    if case == 'unreached':
        assert cli.main(args) == 2
        assert capsys.readouterr().err.splitlines() == ['Unreached fixture records:', second.url]
        report = json.loads(report_path.read_text())
        assert len(report['receipts']) == 1 and report['receipts'][0]['verified'] is True
        return

    assert cli.main(args) == 0
    report = json.loads(report_path.read_text())
    assert report['fetched'] == 3
    assert len(report['receipts']) == 2 and all(item['verified'] for item in report['receipts'])
    assert db.sql.execute('SELECT COUNT(*) FROM transfermarkt_squad_memberships').fetchone() == (38,)
    assert db.sql.execute('SELECT COUNT(*) FROM transfermarkt_attendance_observations').fetchone() == (2,)


def test_r8_manifest_endpoint_must_match_the_record(tmp_path, monkeypatch, capsys):
    # Round 8 finding 20
    from dags.scripts import run_transfermarkt_core as cli

    squad = _load('squad')
    _write_replay_manifest(tmp_path, [squad])
    path = tmp_path / 'manifest.json'
    manifest = json.loads(path.read_text())
    manifest['fixtures'][0]['endpoint'] = 'coach_history'
    path.write_text(json.dumps(manifest))
    (tmp_path / 'captures/squad').rename(tmp_path / 'captures/coach_history')
    monkeypatch.setattr(cli, '_offline_plan', lambda *args: pytest.fail('unexpected dispatch'))
    with pytest.raises(SystemExit) as caught:
        cli.main(['offline', '--fixtures-root', str(tmp_path), '--league', 'GB1', '--season', '2627'])
    assert caught.value.code == 2
    record_path = tmp_path / 'captures/coach_history' / f'{squad.capture_id}.json'
    assert capsys.readouterr().err.rstrip().endswith(f'Fixture endpoint mismatch in {record_path}')


@pytest.mark.parametrize('case', ['conflicting_squad', 'missing_continuation', 'unreached_core'])
def test_r8_offline_replay_requires_every_request_and_eligible_record(case, tmp_path, monkeypatch, capsys):
    # Round 8 finding 21
    from dataclasses import replace

    from dags.scripts import run_transfermarkt_core as cli
    from tests.unit.scrapers.test_transfermarkt_sections import (
        ATTENDANCE_PAGE_2, ATTENDANCE_START, PAGE_1_CAPTURED, _attendance_capture,
    )

    squad = _load('squad')
    club_id = squad.url.split('/verein/')[1].split('/')[0]
    if case == 'conflicting_squad':
        extra = replace(squad, url=squad_url('another-slug', club_id, YEAR), capture_id='a' * 64)
    elif case == 'missing_continuation':
        extra = _attendance_capture('page_1.html', ATTENDANCE_START, PAGE_1_CAPTURED)
    else:
        extra = _load('coach_profile')
        offline_plan = cli._offline_plan

        def skip_coach(*args):
            return replace(offline_plan(*args), coach_profile_ids=())

        monkeypatch.setattr(cli, '_offline_plan', skip_coach)
    _write_replay_manifest(tmp_path, [squad, extra])
    report_path = tmp_path / 'report.json'
    args = ['offline', '--fixtures-root', str(tmp_path), '--league', 'GB1', '--season', '2627',
            '--write', '--report-out', str(report_path)]
    db = CoreDB()
    writer = CoreWriter(db)
    monkeypatch.setattr(cli, '_write_options', lambda args: {'writer': writer, 'connection_factory': lambda: db})

    if case == 'conflicting_squad':
        with pytest.raises(SystemExit) as caught:
            cli.main(args)
        assert caught.value.code == 2
        assert capsys.readouterr().err.rstrip().endswith(
            f'Conflicting squad fixture URLs for club {club_id}: {squad.url}, {extra.url}')
        assert writer.writes == []
        return

    assert cli.main(args) == 2
    expected = (['Missing fixture responses:', ATTENDANCE_PAGE_2] if case == 'missing_continuation'
                else ['Unreached fixture records:', extra.url])
    assert capsys.readouterr().err.splitlines() == expected
    receipt, = json.loads(report_path.read_text())['receipts']
    assert receipt['verified'] is True
    assert db.sql.execute('SELECT COUNT(*) FROM transfermarkt_squad_memberships').fetchone() == (38,)


def test_offline_native_connection_submits_once(tmp_path, monkeypatch):
    from inspect import signature
    from unittest.mock import Mock

    import trino.dbapi

    from dags.scripts import run_transfermarkt_core as cli
    from scrapers.transfermarkt import writer

    connect = Mock()
    monkeypatch.setattr(trino.dbapi, 'connect', connect)
    writer_mock = Mock()
    monkeypatch.setattr(writer, 'TransfermarktIcebergWriter', writer_mock)
    monkeypatch.delenv('TRINO_PASSWORD', raising=False)
    args = cli._parser().parse_args(['offline', '--fixtures-root', str(tmp_path), '--league', 'GB1',
                                     '--season', '2627', '--write', '--trino-host', 'offline.invalid',
                                     '--trino-port', '8080', '--trino-user', 'replay'])
    cli._write_options(args)['connection_factory']()
    writer_mock.assert_called_once_with(trino_host='offline.invalid', trino_port=8080, trino_user='replay')
    expected = dict(host='offline.invalid', port=8080, user='replay', catalog='iceberg', schema='bronze',
                    http_scheme='http', auth=None, request_timeout=300.0,
                    session_properties={'enable_dynamic_filtering': 'false'}, max_attempts=1)
    if 'legacy_prepared_statements' in signature(trino.dbapi.Connection).parameters:
        expected['legacy_prepared_statements'] = False
    connect.assert_called_once_with(**expected)


def test_offline_load_records_rejects_path_traversal_and_live_wires_lease_provider(tmp_path, monkeypatch):
    from dags.scripts import run_transfermarkt_core as cli
    from scrapers.transfermarkt.client import ProxyFilterLeaseProvider

    squad = _load('squad')
    _write_replay_manifest(tmp_path, [squad])
    manifest_path = tmp_path / 'manifest.json'
    manifest = json.loads(manifest_path.read_text())
    manifest['fixtures'][0]['blob_file'] = '../outside.gz'
    manifest_path.write_text(json.dumps(manifest))
    with pytest.raises(ValueError, match='escapes root'):
        cli._load_records(tmp_path)

    monkeypatch.setenv('TM_PROXY_CONTROL_URL', 'http://transfermarkt_gw:8899')
    monkeypatch.setenv('TM_PROXY_CONTROL_TOKEN', 't' * 32)
    args = cli._parser().parse_args([
        'live', '--i-have-transport-permission', '--league', 'GB1', '--season', '2627',
        '--scope-id', 'scope-1', '--cycle-id', 'cycle-1', '--club', '11:arsenal',
    ])
    live_client = cli._build_live_client(args)
    try:
        assert isinstance(live_client._lease_provider, ProxyFilterLeaseProvider)
        assert live_client._lease_metadata['run_id'] == 'cycle-1'
    finally:
        live_client.close()
