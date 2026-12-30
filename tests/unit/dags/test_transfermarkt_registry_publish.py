"""Zero-Trino PyIceberg unit tests for Transfermarkt registry publication."""
from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timezone

import pyarrow as pa
import pytest

from dags.utils import transfermarkt_registry_publish as publish
from scrapers.base.pyiceberg_writer import WriteSpec
from scrapers.transfermarkt.writer import (
    discovery_competitions_arrow_schema,
    discovery_editions_arrow_schema,
)
from tests.unit.scrapers._tm_pyiceberg_test_harness import make_pyiceberg_writer

SNAPSHOT_ID = 'tm-discovery-' + 'a' * 24
OLD_SNAPSHOT_ID = 'tm-discovery-' + 'b' * 24
NOW = datetime(2026, 11, 20, 12, 0, tzinfo=timezone.utc)


def _manifest(*, previous_snapshot_id: str | None = OLD_SNAPSHOT_ID) -> tuple[dict, str]:
    scopes = [{'competition_id': 'GB1', 'edition_id': '2025', 'scope_id': 'tm-scope-gb1'}]
    value = {
        'status': 'success',
        'dry_run': False,
        'cycle_id': 'registry-cycle-1',
        'snapshot_id': SNAPSHOT_ID,
        'previous_snapshot_id': previous_snapshot_id,
        'snapshot_hash': '1' * 64,
        'page_count': 2,
        'source_body_hashes': ['2' * 64, '3' * 64],
        'rows': {'competitions': 2, 'competition_editions': 3},
        'hashes': {
            'competitions': '4' * 64,
            'competition_editions': '5' * 64,
            'crawl_scopes': publish.stable_hash(scopes),
        },
        'classification_counts': {'eligible': 1, 'excluded': 1},
        'blocked_competition_ids': [],
        'promotable': True,
        'crawl_scope_count': len(scopes),
        'crawl_scopes': scopes,
        'writes': [
            {'table': 'iceberg.bronze.transfermarkt_competitions', 'rows': 2},
            {'table': 'iceberg.bronze.transfermarkt_competition_editions', 'rows': 3},
        ],
    }
    return value, publish.stable_hash(value)


def _comp_row(cid: str, *, snap: str = SNAPSHOT_ID, c_status: str = 'eligible', active: bool = True):
    return {
        'competition_id': cid,
        'slug': cid.lower(),
        'name': f'Comp {cid}',
        'country': 'England',
        'confederation': 'UEFA',
        'competition_type': 'domestic_league',
        'gender': 'men',
        'team_type': 'club',
        'age_category': 'senior',
        'season_format': 'split_year',
        'active': active,
        'source_url': f'https://www.transfermarkt.com/{cid.lower()}/startseite/wettbewerb/{cid}',
        'discovered_at': NOW.replace(tzinfo=None),
        'canonical_competition_id': f'TM-{cid}',
        'classification_status': c_status,
        'classification_evidence': '["ok"]',
        'registry_snapshot_id': snap,
        'source_body_hash': 'a' * 64,
        'parser_revision': 'v1',
        'schema_revision': '1',
        'fetched_at': NOW.replace(tzinfo=None),
        'cycle_id': 'c1',
        'scope_id': f's-{cid}',
        '_source': 'transfermarkt',
        '_entity_type': 'competition',
        '_ingested_at': NOW.replace(tzinfo=None),
        '_batch_id': 'b1',
    }


def _ed_row(cid: str, eid: str, *, snap: str = SNAPSHOT_ID, current: bool = True, season: str = '2526'):
    return {
        'competition_id': cid,
        'edition_id': eid,
        'edition_label': f'{eid}/{int(eid) + 1}',
        'canonical_season': season,
        'season_format': 'split_year',
        'start_date': datetime(int(eid), 7, 1).date(),
        'end_date': datetime(int(eid) + 1, 6, 30).date(),
        'active': True,
        'current': current,
        'participant_count': 20,
        'participant_hash': 'b' * 64,
        'source_url': f'https://www.transfermarkt.com/{cid.lower()}/startseite/wettbewerb/{cid}/saison_id/{eid}',
        'discovered_at': NOW.replace(tzinfo=None),
        'registry_snapshot_id': snap,
        'source_body_hash': 'c' * 64,
        'parser_revision': 'v1',
        'schema_revision': '1',
        'fetched_at': NOW.replace(tzinfo=None),
        'cycle_id': 'c1',
        'scope_id': f's-{cid}-{eid}',
        '_source': 'transfermarkt',
        '_entity_type': 'edition',
        '_ingested_at': NOW.replace(tzinfo=None),
        '_batch_id': 'b1',
    }


def _seed_bronze(py_writer, comps, eds, *, prev_state=None):
    py_writer.ensure_table('bronze', 'transfermarkt_competitions', discovery_competitions_arrow_schema())
    py_writer.ensure_table('bronze', 'transfermarkt_competition_editions', discovery_editions_arrow_schema())
    py_writer.commit_batch(
        comps,
        WriteSpec(
            database='bronze', table='transfermarkt_competitions', mode='append',
            natural_key=('competition_id',), scope_filter={}, source='transfermarkt',
        ),
    )
    py_writer.commit_batch(
        eds,
        WriteSpec(
            database='bronze', table='transfermarkt_competition_editions', mode='append',
            natural_key=('competition_id', 'edition_id'), scope_filter={}, source='transfermarkt',
        ),
    )
    py_writer.ensure_table('ops', 'transfermarkt_registry_state_v2', publish.registry_state_arrow_schema())
    if prev_state is not None:
        py_writer.commit_batch(
            [prev_state],
            WriteSpec(
                database='ops', table='transfermarkt_registry_state_v2', mode='append',
                natural_key=('state_key',), scope_filter={}, source='transfermarkt',
            ),
        )


def _prev_state(*, snapshot_id=OLD_SNAPSHOT_ID, revision=5):
    return {
        'state_key': 'canonical',
        'registry_snapshot_id': snapshot_id,
        'source_hash': '9' * 64,
        'competition_count': 7,
        'edition_count': 11,
        'unknown_active_count': 0,
        'status': 'promoted',
        'revision': revision,
        'promoted_at': NOW.replace(tzinfo=None),
    }


def test_dry_plan_is_side_effect_free_and_targets_bronze_plus_state():
    manifest, mhash = _manifest()
    assert publish.COMPETITIONS_TABLE == 'iceberg.bronze.transfermarkt_competitions'
    assert publish.EDITIONS_TABLE == 'iceberg.bronze.transfermarkt_competition_editions'
    assert publish.REGISTRY_STATE_TABLE == 'iceberg.ops.transfermarkt_registry_state_v2'
    result = publish.publish_registry(
        manifest,
        manifest_hash=mhash,
        snapshot_id=SNAPSHOT_ID,
        competition_count=2,
        edition_count=3,
        expected_revision=5,
        apply=False,
    )
    assert result.applied is False
    assert result.plan.staging_tables == ()
    assert result.plan.promoted_revision == 6
    assert len(result.plan.registry_manifest_hash) == 64


def test_publish_advances_canonical_state_and_preserves_history(tmp_path):
    py_writer = make_pyiceberg_writer(tmp_path, 'reg_ok')
    comps = [_comp_row('GB1'), _comp_row('ES1', c_status='excluded')]
    eds = [
        _ed_row('GB1', '2025', current=True, season='2526'),
        _ed_row('GB1', '2024', current=False, season='2425'),
        _ed_row('ES1', '2025', current=True, season='2526'),
    ]
    _seed_bronze(py_writer, comps, eds, prev_state=_prev_state())
    manifest, mhash = _manifest()

    res = publish.publish_registry(
        manifest,
        manifest_hash=mhash,
        snapshot_id=SNAPSHOT_ID,
        competition_count=2,
        edition_count=3,
        expected_revision=5,
        apply=True,
        py_writer=py_writer,
    )
    assert res.applied is True
    assert res.promoted_state.registry_snapshot_id == SNAPSHOT_ID
    assert res.promoted_state.revision == 6
    assert dict(res.dq)['bronze.unknown_active_count'] == 0

    all_rows = py_writer.scan_table('ops', 'transfermarkt_registry_state_v2').to_pylist()
    by_key = {r['state_key']: r for r in all_rows}
    assert set(by_key) == {'canonical', 'history:5'}
    assert by_key['history:5']['registry_snapshot_id'] == OLD_SNAPSHOT_ID
    assert by_key['canonical']['registry_snapshot_id'] == SNAPSHOT_ID


def test_unknown_active_and_season_violations_block_before_cas(tmp_path):
    py_writer = make_pyiceberg_writer(tmp_path, 'reg_dq_fail')
    comps = [_comp_row('GB1'), _comp_row('ES1', c_status='unknown', active=True)]
    eds = [
        _ed_row('GB1', '2025', current=True, season='2526'),
        _ed_row('GB1', '2024', current=False, season='2425'),
        _ed_row('ES1', '2025', current=True, season='2526'),
    ]
    _seed_bronze(py_writer, comps, eds, prev_state=_prev_state())
    manifest, mhash = _manifest()

    with pytest.raises(publish.RegistryDQError, match='unknown_active_count'):
        publish.publish_registry(
            manifest,
            manifest_hash=mhash,
            snapshot_id=SNAPSHOT_ID,
            competition_count=2,
            edition_count=3,
            expected_revision=5,
            apply=True,
            py_writer=py_writer,
        )
    assert publish.read_canonical_registry_state(py_writer).revision == 5


def test_revision_and_base_drift_fail_closed(tmp_path):
    py_writer = make_pyiceberg_writer(tmp_path, 'reg_cas_fail')
    comps = [_comp_row('GB1'), _comp_row('ES1', c_status='excluded')]
    eds = [
        _ed_row('GB1', '2025', current=True, season='2526'),
        _ed_row('GB1', '2024', current=False, season='2425'),
        _ed_row('ES1', '2025', current=True, season='2526'),
    ]
    _seed_bronze(py_writer, comps, eds, prev_state=_prev_state(revision=7))
    manifest, mhash = _manifest()

    with pytest.raises(publish.RegistryCasError, match='expected revision 5, found 7'):
        publish.publish_registry(
            manifest,
            manifest_hash=mhash,
            snapshot_id=SNAPSHOT_ID,
            competition_count=2,
            edition_count=3,
            expected_revision=5,
            apply=True,
            py_writer=py_writer,
        )

    wrong_base, wb_hash = _manifest(previous_snapshot_id='tm-discovery-' + 'c' * 24)
    with pytest.raises(publish.RegistryCasError, match='discovery base drifted'):
        publish.publish_registry(
            wrong_base,
            manifest_hash=wb_hash,
            snapshot_id=SNAPSHOT_ID,
            competition_count=2,
            edition_count=3,
            expected_revision=7,
            apply=True,
            py_writer=py_writer,
        )


def test_trino_connection_and_executor_are_rejected(tmp_path):
    manifest, mhash = _manifest()
    with pytest.raises(publish.RegistryPublicationError, match='retired'):
        publish.publish_registry(
            manifest,
            manifest_hash=mhash,
            snapshot_id=SNAPSHOT_ID,
            competition_count=2,
            edition_count=3,
            expected_revision=5,
            apply=True,
            connection=object(),
        )
    with pytest.raises(publish.RegistryPublicationError, match='retired'):
        publish.publish_registry(
            manifest,
            manifest_hash=mhash,
            snapshot_id=SNAPSHOT_ID,
            competition_count=2,
            edition_count=3,
            expected_revision=5,
            apply=True,
            executor=lambda sql: [],
        )


def test_a6_report_flags_only_live_pokal_disagreements():
    from types import SimpleNamespace

    manifest = deepcopy(_manifest()[0])
    manifest['discovery_report'] = {'regulation_current': {'C1': 2026, 'L1': 2025}}
    denom = SimpleNamespace(
        row=lambda cid: (
            SimpleNamespace(competition_id='C1', live=True, route='pokal', current_saison_id=2025)
            if cid == 'C1'
            else SimpleNamespace(competition_id='L1', live=True, route='league', current_saison_id=2024)
        )
    )
    report = publish.a6_report(manifest, denominator=denom)
    assert report == {
        'status': 'checked',
        'checked': 1,
        'mismatches': [{'competition_id': 'C1', 'denominator': 2025, 'regulation': 2026}],
    }


@pytest.mark.parametrize('bad_rev', [-1, True, False, '1'])
def test_registry_state_rejects_invalid_revision(bad_rev):
    row = _prev_state()
    row['revision'] = bad_rev
    with pytest.raises(publish.RegistryCasError, match='non-negative integer'):
        publish.RegistryState.from_mapping(row)


def test_initial_publish_readback_failure_leaves_canonical_absent(tmp_path, monkeypatch):
    py_writer = make_pyiceberg_writer(tmp_path, 'reg_init_rollback')
    comps = [_comp_row('GB1'), _comp_row('ES1', c_status='excluded')]
    eds = [
        _ed_row('GB1', '2025', current=True, season='2526'),
        _ed_row('GB1', '2024', current=False, season='2425'),
        _ed_row('ES1', '2025', current=True, season='2526'),
    ]
    _seed_bronze(py_writer, comps, eds, prev_state=None)
    manifest, mhash = _manifest(previous_snapshot_id=None)

    monkeypatch.setattr(publish, '_assert_readback', lambda *a, **kw: (_ for _ in ()).throw(publish.RegistryCasError('transient')))
    with pytest.raises(publish.RegistryCasError, match='transient'):
        publish.publish_registry(
            manifest,
            manifest_hash=mhash,
            snapshot_id=SNAPSHOT_ID,
            competition_count=2,
            edition_count=3,
            expected_revision=0,
            apply=True,
            py_writer=py_writer,
        )
    assert publish.read_canonical_registry_state(py_writer) is None
