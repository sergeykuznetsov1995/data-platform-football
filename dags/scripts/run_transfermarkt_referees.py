"""Resumable Zero-Trino weekly/monthly referee ingest and historical directory backfill."""
from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import time
from typing import Any, Mapping

from scrapers.base.atomic_state import atomic_write_json
from scrapers.transfermarkt.referees import RefereeCaptureError, referee_scopes
from scrapers.transfermarkt.writer import is_missing_iceberg_table_error

WEEKLY = timedelta(days=7)
MONTHLY = timedelta(days=30)


def run_referee_sweep(
    registry_rows: list[Mapping[str, Any]],
    *,
    mode: str,
    run_id: str,
    state_dir: Any,
    selected_scope_ids=(),
    max_scopes: int = 100,
    client_factory=None,
    py_writer=None,
    directory_writer=None,
    profile_writer=None,
    now_fn=None,
    monotonic_fn=None,
    max_seconds: int = 3600,
) -> dict[str, Any]:
    if mode not in {'current', 'history'}:
        raise RefereeCaptureError('mode_invalid')
    if isinstance(max_scopes, bool) or not isinstance(max_scopes, int) or max_scopes < 1:
        raise RefereeCaptureError('max_scopes_invalid')
    now_fn = now_fn or (lambda: datetime.now(timezone.utc))
    monotonic_fn = monotonic_fn or time.monotonic
    now = _utc(now_fn())
    started_monotonic = monotonic_fn()
    historical = mode == 'history'
    available = referee_scopes(registry_rows, historical=historical)
    selected = tuple(str(value) for value in selected_scope_ids)
    known = {row['scope_id'] for row in available}
    if selected and not set(selected) <= known:
        raise RefereeCaptureError('selected_scope_unknown')
    scopes = [row for row in available if not selected or row['scope_id'] in selected]
    if not scopes:
        raise RefereeCaptureError('referee_scope_denominator_empty')
    snapshots = {row['registry_snapshot_id'] for row in available}
    if len(snapshots) != 1 or not next(iter(snapshots)):
        raise RefereeCaptureError('registry_snapshot_invalid')
    universe_version = next(iter(snapshots))
    selection_id = hashlib.sha256(json.dumps(sorted(scopes_ids(scopes))).encode()).hexdigest()
    directory = Path(state_dir)
    directory.mkdir(parents=True, exist_ok=True)
    state_path = directory / f'{mode}-state.json'
    state = _load_state(state_path, mode, universe_version, selection_id)

    client_factory = client_factory or production_referee_client
    if directory_writer is None or profile_writer is None:
        from dags.utils.transfermarkt_referees import (
            capture_and_write_referee_directory,
            capture_and_write_referee_profiles,
        )

        directory_writer = directory_writer or capture_and_write_referee_directory
        profile_writer = profile_writer or capture_and_write_referee_profiles
    if py_writer is None:
        from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter

        py_writer = PyIcebergBronzeWriter()

    worked = 0
    processed = 0
    continuation = False
    for scope in scopes:
        scope_id = scope['scope_id']
        saved = state['scopes'].setdefault(scope_id, _empty_scope(scope))
        directory_due = _due(saved.get('directory_completed_at'), now, WEEKLY if mode == 'current' else None)
        profile_due = (
            mode == 'current' and bool(saved.get('referee_ids'))
            and _due(saved.get('profiles_completed_at'), now, MONTHLY)
        )
        if not directory_due and not profile_due:
            continue
        if processed >= max_scopes or monotonic_fn() - started_monotonic >= max_seconds:
            continuation = True
            break
        processed += 1
        client = client_factory(scope)
        try:
            if directory_due:
                try:
                    proof = directory_writer(
                        client,
                        py_writer,
                        scope,
                        run_id=run_id,
                        universe_version=universe_version,
                    )
                    _verify_proof(proof)
                except Exception as exc:
                    saved['deferred'] = _error(exc)
                    _save_state(state_path, state)
                    continue
                saved['directory_completed_at'] = now.isoformat()
                saved['referee_ids'] = sorted(
                    {str(rid) for rid in proof.get('referee_ids') or ()}, key=int,
                )
                saved.pop('deferred', None)
                worked += 1
                _save_state(state_path, state)

            profile_due = (
                mode == 'current' and bool(saved.get('referee_ids'))
                and _due(saved.get('profiles_completed_at'), now, MONTHLY)
            )
            if not profile_due:
                continue
            try:
                proof = profile_writer(
                    client,
                    py_writer,
                    saved['referee_ids'],
                    scope=scope,
                    run_id=run_id,
                    universe_version=universe_version,
                )
                _verify_proof(proof)
            except Exception as exc:
                saved['deferred'] = _error(exc)
                _save_state(state_path, state)
                continue
            saved['profiles_completed_at'] = now.isoformat()
            saved.pop('deferred', None)
            worked += 1
            _save_state(state_path, state)
        finally:
            close_fn = getattr(client, 'close', None)
            if callable(close_fn):
                close_fn()

    report = _coverage_report(
        state, scopes, len(available), now, mode, bool(selected), continuation, run_id,
    )
    report['work_items'] = worked
    if report['unresolved_scopes']:
        report['status'] = 'error'
    elif continuation:
        report['status'] = 'continuation'
    elif not worked:
        report['status'] = 'no_op'
    else:
        report['status'] = 'complete'
    atomic_write_json(directory / f'{mode}-last-report.json', report)
    return report


def production_referee_client(scope: Mapping[str, Any]):
    from dags.utils.transfermarkt_approval import load_standing_policy
    from dags.utils.transfermarkt_referees import validate_referee_write_policy
    from scrapers.transfermarkt.client import ProxyFilterLeaseProvider, TransfermarktHttpClient
    from scrapers.transfermarkt.models import (
        SCOPE_HARD_PROVIDER_BYTE_CAP,
        SCOPE_REQUEST_LIMIT,
        SCOPE_RETRY_LIMIT,
        SCOPE_SOFT_PROVIDER_BYTE_STOP,
        SharedTrafficLedger,
    )
    from scrapers.transfermarkt.raw_store import RawResponseStore
    from scrapers.utils.rate_limiter import RateLimiter

    if os.environ.get('TM_STANDING_POLICY_ENABLED', '').lower() not in {'true', '1'}:
        raise RefereeCaptureError('standing_policy_gate_required')
    is_current = scope.get('current') is True
    control_variable = 'TM_PROXY_CONTROL_URL' if is_current else 'TM_BACKFILL_PROXY_CONTROL_URL'
    control_url = os.environ.get(control_variable)
    if not control_url:
        raise RefereeCaptureError('metered_proxy_required')
    if os.environ.get('TRANSFERMARKT_REQUIRE_RAW_STORE', '').lower() not in {'true', '1'}:
        raise RefereeCaptureError('raw_store_required')
    policy = load_standing_policy(os.environ.get('TM_STANDING_POLICY_PATH'))
    validate_referee_write_policy(policy)
    dag_id = os.environ.get(
        'TM_DAG_ID',
        'dag_ingest_transfermarkt_referees' if is_current else 'dag_backfill_transfermarkt_referees',
    )
    web_rpm = int(os.environ.get('TM_DAILY_REFRESH_WEB_RPM', '11'))
    client = TransfermarktHttpClient(
        lease_provider=ProxyFilterLeaseProvider(control_url),
        traffic_ledger=SharedTrafficLedger(
            hard_provider_bytes=SCOPE_HARD_PROVIDER_BYTE_CAP,
            soft_provider_bytes=SCOPE_SOFT_PROVIDER_BYTE_STOP,
            retry_limit=SCOPE_RETRY_LIMIT,
        ),
        raw_store=RawResponseStore.from_env(),
        require_raw_store=True,
        rate_limiter=RateLimiter(max_requests=web_rpm, window_seconds=60, burst_size=3),
        lease_metadata={
            'dag_id': dag_id,
            'run_id': os.environ.get('TM_RUN_ID', ''),
            'task_id': 'referee_sweep',
            'scope': scope['scope_id'],
        },
        lease_ttl_seconds=3600,
        timeout_seconds=30,
    )
    client.begin_request_scope(request_attempt_budget=SCOPE_REQUEST_LIMIT)
    return client


def _iceberg_utc(value: Any) -> Any:
    if isinstance(value, datetime) and value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value


def _dedup_rank(row: Mapping[str, Any]) -> tuple[str, str, str, str]:
    return (
        str(row.get('discovered_at') or ''),
        str(row.get('_ingested_at') or ''),
        str(row.get('_batch_id') or ''),
        str(row.get('source_body_hash') or ''),
    )


def _dedup_by(rows: list[dict[str, Any]], keys: tuple[str, ...]) -> list[dict[str, Any]]:
    best: dict[tuple[str, ...], tuple[tuple[str, str, str, str], dict[str, Any]]] = {}
    for row in rows:
        if any(row.get(k) is None for k in keys):
            continue
        key = tuple(str(row[k]) for k in keys)
        rank = _dedup_rank(row)
        prev = best.get(key)
        if prev is None or rank > prev[0]:
            best[key] = (rank, row)
    return [item[1] for item in best.values()]


def read_promoted_referee_rows(py_writer: Any = None) -> list[dict[str, Any]]:
    """Read promoted registry scopes directly from Bronze + ops via PyIceberg (0 Trino)."""
    if py_writer is None:
        from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter

        py_writer = PyIcebergBronzeWriter()
    try:
        state_arrow = py_writer.scan_keys(
            'ops',
            'transfermarkt_registry_state_v2',
            ('registry_snapshot_id', 'unknown_active_count', 'status', 'state_key'),
            scope_filter={'state_key': 'canonical', 'status': 'promoted'},
        )
    except Exception as exc:
        if is_missing_iceberg_table_error(exc):
            raise RefereeCaptureError('promoted_registry_empty') from exc
        raise
    states = state_arrow.to_pylist()
    if len(states) != 1:
        raise RefereeCaptureError('promoted_registry_empty')
    if int(states[0].get('unknown_active_count') or 0) != 0:
        raise RefereeCaptureError('promoted_registry_has_unknown_active')
    snapshot_id = str(states[0]['registry_snapshot_id'])

    comp_rows = _dedup_by(
        py_writer.scan_table(
            'bronze',
            'transfermarkt_competitions',
            row_filter={'registry_snapshot_id': snapshot_id},
        ).to_pylist(),
        ('competition_id',),
    )
    ed_rows = _dedup_by(
        py_writer.scan_table(
            'bronze',
            'transfermarkt_competition_editions',
            row_filter={'registry_snapshot_id': snapshot_id},
        ).to_pylist(),
        ('competition_id', 'edition_id'),
    )
    if not comp_rows or not ed_rows:
        raise RefereeCaptureError('promoted_registry_empty')

    comp_by_id = {str(r['competition_id']): r for r in comp_rows}
    joined: list[dict[str, Any]] = []
    for ed in ed_rows:
        cid = str(ed['competition_id'])
        comp = comp_by_id.get(cid)
        if comp is None:
            continue
        joined.append({
            'competition_id': cid,
            'slug': comp.get('slug'),
            'name': comp.get('name'),
            'country': comp.get('country'),
            'confederation': comp.get('confederation'),
            'competition_type': comp.get('competition_type'),
            'gender': comp.get('gender'),
            'team_type': comp.get('team_type'),
            'age_category': comp.get('age_category'),
            'competition_season_format': comp.get('season_format'),
            'competition_active': bool(comp.get('active')),
            'classification_status': comp.get('classification_status'),
            'classification_evidence': comp.get('classification_evidence'),
            'canonical_competition_id': comp.get('canonical_competition_id'),
            'competition_source_url': comp.get('source_url'),
            'competition_discovered_at': _iceberg_utc(comp.get('discovered_at')),
            'competition_source_body_hash': comp.get('source_body_hash'),
            'competition_parser_revision': comp.get('parser_revision'),
            'competition_schema_revision': comp.get('schema_revision'),
            'edition_id': str(ed.get('edition_id')),
            'edition_label': ed.get('edition_label'),
            'canonical_season': ed.get('canonical_season'),
            'edition_season_format': ed.get('season_format'),
            'edition_active': bool(ed.get('active')),
            'is_current': bool(ed.get('current', ed.get('is_current'))),
            'start_date': ed.get('start_date'),
            'end_date': ed.get('end_date'),
            'participant_count': ed.get('participant_count'),
            'participant_hash': ed.get('participant_hash'),
            'edition_source_url': ed.get('source_url'),
            'edition_discovered_at': _iceberg_utc(ed.get('discovered_at')),
            'edition_source_body_hash': ed.get('source_body_hash'),
            'edition_parser_revision': ed.get('parser_revision'),
            'edition_schema_revision': ed.get('schema_revision'),
            'registry_snapshot_id': snapshot_id,
        })
    if not joined:
        raise RefereeCaptureError('promoted_registry_empty')
    return joined


def _load_state(path, mode, universe_version, selection_id):
    if not path.exists():
        return {
            'mode': mode, 'universe_version': universe_version,
            'selection_id': selection_id, 'scopes': {},
        }
    value = json.loads(path.read_text())
    if value.get('mode') != mode:
        raise RefereeCaptureError('state_mode_mismatch')
    if value.get('universe_version') != universe_version or value.get('selection_id') != selection_id:
        return {
            'mode': mode, 'universe_version': universe_version,
            'selection_id': selection_id, 'scopes': {},
        }
    if not isinstance(value.get('scopes'), dict):
        raise RefereeCaptureError('state_invalid')
    return value


def _empty_scope(scope):
    return {
        'scope': {key: value for key, value in scope.items() if not key.startswith('_')},
        'directory_completed_at': None,
        'profiles_completed_at': None,
        'referee_ids': [],
    }


def _due(completed_at, now, interval):
    if completed_at is None:
        return True
    if interval is None:
        return False
    return now - _utc(completed_at) >= interval


def _coverage_report(state, scopes, universe_count, now, mode, explicit, continuation, run_id):
    expected = len(scopes)
    deferred = sum('deferred' in row for row in state['scopes'].values())
    if mode == 'history':
        completed = sum(
            row.get('directory_completed_at') is not None
            for row in state['scopes'].values()
        )
        aggregate_fresh = completed
        profile_fresh = 0
    else:
        aggregate_fresh = sum(
            not _due(row.get('directory_completed_at'), now, WEEKLY)
            for row in state['scopes'].values()
        )
        profile_fresh = sum(
            not _due(row.get('profiles_completed_at'), now, MONTHLY)
            for row in state['scopes'].values()
        )
    complete = (
        aggregate_fresh == expected and deferred == 0 and not continuation
        and (mode == 'history' or profile_fresh == expected)
    )
    report = {
        'mode': mode, 'run_id': run_id,
        'universe_version': state['universe_version'],
        'universe_scopes': universe_count,
        'expected_scopes': expected,
        'fresh_aggregate_scopes': aggregate_fresh,
        'fresh_profile_scopes': profile_fresh,
        'aggregate_coverage': aggregate_fresh / expected,
        'profile_coverage': profile_fresh / expected if mode == 'current' else None,
        'unresolved_scopes': deferred,
        'unresolved_ratio': deferred / expected,
        'continuation_required': continuation or deferred > 0,
        'coverage_complete': complete and not explicit,
        'explicit_selection': explicit,
        'match_row_count': 0,
    }
    if mode == 'history':
        report['completed_history_scopes'] = completed
        report['history_coverage'] = completed / expected
    return report


def _verify_proof(proof):
    if (
        not isinstance(proof, Mapping)
        or proof.get('verified') is not True
        or proof.get('receipt_readback') is not True
    ):
        raise RefereeCaptureError('writer_receipt_mismatch')


def _save_state(path, state):
    atomic_write_json(path, state)


def _utc(value):
    try:
        parsed = datetime.fromisoformat(value.replace('Z', '+00:00')) if isinstance(value, str) else value
    except ValueError as exc:
        raise RefereeCaptureError('timestamp_invalid') from exc
    if not isinstance(parsed, datetime) or parsed.tzinfo is None or parsed.utcoffset() is None:
        raise RefereeCaptureError('timestamp_invalid')
    return parsed.astimezone(timezone.utc)


def _error(exc):
    return f'{type(exc).__name__}: {str(exc)[:300]}'


def scopes_ids(scopes):
    return [row['scope_id'] for row in scopes]


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument('--mode', choices=('current', 'history'), required=True)
    parser.add_argument('--run-id', required=True)
    parser.add_argument('--state-dir', required=True)
    parser.add_argument('--scope', action='append', default=[])
    parser.add_argument('--scopes-json', default='[]')
    parser.add_argument('--max-scopes', type=int, default=100)
    parser.add_argument('--max-seconds', type=int, default=3600)
    args = parser.parse_args(argv)
    selected = json.loads(args.scopes_json)
    if not isinstance(selected, list) or not all(isinstance(value, str) for value in selected):
        parser.error('--scopes-json must be an array of scope IDs')
    report = run_referee_sweep(
        read_promoted_referee_rows(),
        mode=args.mode,
        run_id=args.run_id,
        state_dir=args.state_dir,
        selected_scope_ids=[*args.scope, *selected],
        max_scopes=args.max_scopes,
        max_seconds=args.max_seconds,
    )
    print(json.dumps(report, sort_keys=True, ensure_ascii=False))
    return 0 if report['status'] in {'complete', 'no_op', 'continuation'} else 1


if __name__ == '__main__':
    raise SystemExit(main())
