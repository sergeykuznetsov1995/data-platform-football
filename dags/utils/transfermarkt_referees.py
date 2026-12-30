"""Zero-Trino PyIceberg writes and physical DQ for nonmatch referee observations."""
from __future__ import annotations

from collections.abc import Iterable, Mapping
import os
import re
from typing import Any

from dags.utils.transfermarkt_approval import load_standing_policy
from scrapers.transfermarkt import core
from scrapers.transfermarkt.orchestrator import CoreRun, CoreScopePlan, RefereeDirectoryTarget
from scrapers.transfermarkt.referees import RefereeCaptureError
from scrapers.transfermarkt.writer import is_missing_iceberg_table_error

REFEREE_PROFILE_TABLE = 'iceberg.bronze.transfermarkt_referee_profiles'
REFEREE_AGGREGATE_TABLE = 'iceberg.bronze.transfermarkt_referee_aggregate_observations'
REFEREE_RECEIPTS_TABLE = 'iceberg.ops.transfermarkt_core_receipts_v1'
REFEREE_PAGES_TABLE = 'iceberg.ops.transfermarkt_core_pages_v1'

REFEREE_PROFILE_KEY = core.CORE_NATURAL_KEYS['referee_profiles']
REFEREE_AGGREGATE_KEY = core.CORE_NATURAL_KEYS['referee_aggregate_observations']
_REFEREE_ENTITIES = frozenset({'referee_profiles', 'referee_aggregate_observations'})
_REQUIRED_LINEAGE = (
    'source_url', 'source_endpoint', 'raw_capture_id', 'source_capture_id',
    'source_body_hash', 'scope_id', 'cycle_id', 'run_id', 'universe_version',
    'captured_at', 'observed_at', 'extracted_at', 'parser_revision',
    'schema_revision', '_batch_id', '_ingested_at',
)
_CORE_LEAGUE_RE = re.compile(r'[A-Z0-9]{2,6}')


def validate_referee_write_policy(policy) -> None:
    allowed = set(policy.allowed_write_tables)
    missing = tuple(
        table for table in (
            REFEREE_PROFILE_TABLE,
            REFEREE_AGGREGATE_TABLE,
            REFEREE_RECEIPTS_TABLE,
            REFEREE_PAGES_TABLE,
        )
        if table not in allowed
    )
    if missing:
        raise RefereeCaptureError(
            'standing policy does not authorize referee writes to: ' + ', '.join(missing),
        )


def _check_policy() -> None:
    policy_path = os.environ.get('TM_STANDING_POLICY_PATH')
    if policy_path:
        validate_referee_write_policy(load_standing_policy(policy_path))


def _core_league_token(competition_id: str) -> str:
    """Normalize mixed-case competition IDs (e.g. ``ofb``, ``BRga``) for ScopeContext."""
    raw = str(competition_id or '')
    cleaned = re.sub(r'[^A-Z0-9]', '', raw.upper())[:6]
    if _CORE_LEAGUE_RE.fullmatch(cleaned):
        return cleaned
    return f"C{cleaned or '0'}"


def _season_for_scope(scope: Mapping[str, Any]) -> str:
    canonical = str(scope.get('canonical_season') or '').strip()
    if re.fullmatch(r'[0-9]{4}', canonical):
        return canonical
    edition = str(scope.get('edition_id') or '').strip()
    if re.fullmatch(r'[0-9]{4}', edition):
        return f'{edition[2:4]}{(int(edition) + 1) % 100:02d}'
    raise RefereeCaptureError('season_invalid')


def _require_verified_report(report: Any, *, expected_min_outcomes: int = 1) -> None:
    if len(report.outcomes) < expected_min_outcomes:
        raise RefereeCaptureError('referee_outcomes_empty')
    bad = [
        item for item in report.outcomes
        if item.get('status') not in core.CONCLUSIVE_CORE_STATUSES
    ]
    if bad:
        reason = bad[0].get('status_reason') or bad[0].get('status') or 'inconclusive'
        raise RefereeCaptureError(f'referee_capture_failed:{reason}')
    if report.dq.get('passed') is not True:
        raise RefereeCaptureError('referee_core_dq_failed')
    if not report.receipts:
        raise RefereeCaptureError('referee_receipt_missing')
    for receipt in report.receipts:
        if receipt.get('verified') is not True or receipt.get('receipt_readback') is not True:
            raise RefereeCaptureError('referee_receipt_unverified')


def _raw_loader_for(client: Any, raw_loader: Any):
    if raw_loader is not None:
        return raw_loader
    raw_store = getattr(client, '_raw_store', None)
    if raw_store is not None:
        return raw_store.load_capture
    return None


def capture_and_write_referee_directory(
    client: Any,
    py_writer: Any,
    scope: Mapping[str, Any],
    *,
    run_id: str,
    universe_version: str,
    raw_loader: Any = None,
    extracted_at: str | None = None,
) -> dict[str, Any]:
    """Fetch, parse, and commit one referee directory scope via PyIceberg (0 Trino)."""
    _check_policy()
    competition_id = str(scope['competition_id'])
    edition_id = str(scope['edition_id'])
    season = _season_for_scope(scope)
    plan = CoreScopePlan(
        league=_core_league_token(competition_id),
        season=season,
        scope_id=str(scope['scope_id']),
        cycle_id=str(run_id),
        edition_id=edition_id,
        edition_inferred=True,
        referee_directories=(
            RefereeDirectoryTarget(
                competition_id=competition_id,
                edition_id=edition_id,
                slug=str(scope.get('slug') or ''),
                route=str(scope.get('route') or 'wettbewerb'),
            ),
        ),
    )
    runner = CoreRun(
        client.fetch,
        raw_loader=_raw_loader_for(client, raw_loader),
        universe_version=universe_version,
        extracted_at=extracted_at,
    )
    report = runner.run(plan, writer=py_writer)
    _require_verified_report(report)

    referee_ids: list[str] = []
    if any(item.get('status') == 'observed_present' and item.get('rows', 0) > 0 for item in report.outcomes):
        try:
            arrow = py_writer.scan_keys(
                'bronze',
                core.CORE_TABLES['referee_aggregate_observations'],
                ('referee_id',),
                scope_filter={
                    'competition_id': competition_id,
                    'edition_id': edition_id,
                },
            )
            raw_ids = {
                str(val) for val in arrow['referee_id'].to_pylist()
                if val is not None and str(val).isdigit() and int(str(val)) > 0
            }
            referee_ids = sorted(raw_ids, key=int)
        except Exception as exc:
            if not is_missing_iceberg_table_error(exc):
                raise

    return {
        'verified': True,
        'receipt_readback': True,
        'row_count': sum(int(item.get('rows') or 0) for item in report.outcomes),
        'raw_capture_ids': sorted({
            str(item['source_capture_id']) for item in report.outcomes
            if item.get('source_capture_id')
        }),
        'receipt_ids': [
            rid for receipt in report.receipts for rid in (receipt.get('receipt_ids') or ())
        ],
        'referee_ids': referee_ids,
        'report': report,
    }


def capture_and_write_referee_profiles(
    client: Any,
    py_writer: Any,
    referee_ids: Iterable[Any],
    *,
    scope: Mapping[str, Any],
    run_id: str,
    universe_version: str,
    raw_loader: Any = None,
    extracted_at: str | None = None,
) -> dict[str, Any]:
    """Fetch, parse, and commit referee profiles via PyIceberg (0 Trino)."""
    _check_policy()
    ids = tuple(sorted({str(int(str(value))) for value in referee_ids}, key=int))
    if not ids:
        raise RefereeCaptureError('profile_denominator_empty')
    competition_id = str(scope['competition_id'])
    edition_id = str(scope['edition_id'])
    season = _season_for_scope(scope)
    plan = CoreScopePlan(
        league=_core_league_token(competition_id),
        season=season,
        scope_id=str(scope['scope_id']),
        cycle_id=str(run_id),
        edition_id=edition_id,
        edition_inferred=True,
        referee_profile_ids=ids,
    )
    runner = CoreRun(
        client.fetch,
        raw_loader=_raw_loader_for(client, raw_loader),
        universe_version=universe_version,
        extracted_at=extracted_at,
    )
    report = runner.run(plan, writer=py_writer)
    _require_verified_report(report, expected_min_outcomes=len(ids))

    return {
        'verified': True,
        'receipt_readback': True,
        'row_count': sum(int(item.get('rows') or 0) for item in report.outcomes),
        'raw_capture_ids': sorted({
            str(item['source_capture_id']) for item in report.outcomes
            if item.get('source_capture_id')
        }),
        'receipt_ids': [
            rid for receipt in report.receipts for rid in (receipt.get('receipt_ids') or ())
        ],
        'report': report,
    }


def _norm_key_value(value: Any) -> str:
    if value is None:
        return ''
    if hasattr(value, 'isoformat'):
        return value.isoformat()
    return str(value)


def run_referee_physical_dq(
    py_writer: Any = None,
    *,
    run_id: str | None = None,
) -> dict[str, Any]:
    """Read-only PyIceberg DQ for referee profiles and aggregate observations (0 Trino)."""
    if py_writer is None:
        from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter

        py_writer = PyIcebergBronzeWriter()

    errors: list[str] = []
    tables: dict[str, dict[str, int]] = {}
    specs = (
        (REFEREE_PROFILE_TABLE, 'transfermarkt_referee_profiles', REFEREE_PROFILE_KEY),
        (
            REFEREE_AGGREGATE_TABLE,
            'transfermarkt_referee_aggregate_observations',
            REFEREE_AGGREGATE_KEY,
        ),
    )
    for fqn, table_name, key_columns in specs:
        selected = tuple(dict.fromkeys((*key_columns, *_REQUIRED_LINEAGE)))
        try:
            arrow = py_writer.scan_keys('bronze', table_name, selected)
            rows = arrow.to_pylist()
        except Exception as exc:
            if not is_missing_iceberg_table_error(exc):
                raise
            rows = []

        null_lineage = 0
        seen_keys: set[tuple[str, ...]] = set()
        duplicate_keys = 0
        for row in rows:
            for col in _REQUIRED_LINEAGE:
                val = row.get(col)
                if val is None or val == '':
                    null_lineage += 1
            key = tuple(_norm_key_value(row.get(col)) for col in key_columns)
            if key in seen_keys:
                duplicate_keys += 1
            else:
                seen_keys.add(key)

        tables[fqn] = {
            'row_count': len(rows),
            'null_lineage_count': null_lineage,
            'duplicate_natural_keys': duplicate_keys,
        }
        if null_lineage:
            errors.append(f'null_lineage:{fqn}')
        if duplicate_keys:
            errors.append(f'duplicate_natural_key:{fqn}')

    receipt_count: int | None = None
    if run_id is not None:
        try:
            rec_arrow = py_writer.scan_keys(
                'ops',
                'transfermarkt_core_receipts_v1',
                ('receipt_id', 'entity', 'cycle_id', 'run_id'),
            )
            rec_rows = rec_arrow.to_pylist()
        except Exception as exc:
            if not is_missing_iceberg_table_error(exc):
                raise
            rec_rows = []
        receipt_count = sum(
            1
            for row in rec_rows
            if row.get('entity') in _REFEREE_ENTITIES
            and (str(row.get('cycle_id') or '') == run_id or str(row.get('run_id') or '') == run_id)
        )

    return {
        'completed': True,
        'status': 'GREEN' if not errors else 'RED',
        'errors': errors,
        'tables': tables,
        'run_id': run_id,
        'receipt_count': receipt_count,
        'match_row_count': 0,
    }


__all__ = [
    'REFEREE_AGGREGATE_KEY',
    'REFEREE_AGGREGATE_TABLE',
    'REFEREE_PAGES_TABLE',
    'REFEREE_PROFILE_KEY',
    'REFEREE_PROFILE_TABLE',
    'REFEREE_RECEIPTS_TABLE',
    'capture_and_write_referee_directory',
    'capture_and_write_referee_profiles',
    'run_referee_physical_dq',
    'validate_referee_write_policy',
]
