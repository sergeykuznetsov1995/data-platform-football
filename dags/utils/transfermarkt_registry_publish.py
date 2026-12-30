"""Fail-closed Zero-Trino publication of a discovered Transfermarkt registry snapshot.

Discovery writes immutable Bronze snapshots (``bronze.transfermarkt_competitions``
and ``bronze.transfermarkt_competition_editions``).  Charter §8 Silver models read
directly from Bronze.  This publisher validates the exact discovery manifest and
all 12 registry DQ invariants directly over Bronze via ``PyIcebergBronzeWriter``,
and only then advances the canonical pointer in
``ops.transfermarkt_registry_state_v2`` with atomic Iceberg OCC compare-and-swap
semantics and mandatory readback.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass
from datetime import date, datetime, timezone
import hashlib
import json
from pathlib import Path
import re
from typing import Any

import pyarrow as pa
from pyiceberg.exceptions import CommitFailedException

from scrapers.transfermarkt.writer import (
    is_missing_iceberg_table_error,
    transfermarkt_write_lock_context,
)


REGISTRY_STATE_TABLE = 'iceberg.ops.transfermarkt_registry_state_v2'
COMPETITIONS_TABLE = 'iceberg.bronze.transfermarkt_competitions'
EDITIONS_TABLE = 'iceberg.bronze.transfermarkt_competition_editions'

_HEX_64 = re.compile(r'^[a-f0-9]{64}$')
# More carried-over competitions than this is a source outage (#1391).
MAX_CARRIED_SHARE = 0.10
_SNAPSHOT_ID = re.compile(r'^tm-discovery-[a-f0-9]{24}$')
_EDITION_ID_RE = re.compile(r'^(18|19|20|21)[0-9]{2}$')
_SEASON_RE = re.compile(r'^[0-9]{4}$')

_STATE_COLUMNS = (
    'state_key', 'registry_snapshot_id', 'source_hash', 'competition_count',
    'edition_count', 'unknown_active_count', 'status', 'revision',
)
_DQ_FIELDS = (
    'competition_count', 'competition_distinct_count', 'edition_count',
    'edition_distinct_count', 'orphan_editions',
    'competitions_without_editions', 'current_edition_violations',
    'canonical_season_violations',
    'classification_evidence_violations', 'classification_field_violations',
    'unknown_active_count', 'content_mismatch_count',
)
_ALLOWED_CLASSIFICATION_STATUSES = frozenset({'eligible', 'excluded', 'unknown', 'conflict'})
_ALLOWED_SEASON_FORMATS = frozenset({'split_year', 'single_year'})
_ALLOWED_COMPETITION_TYPES = frozenset({
    'domestic_league', 'domestic_cup', 'continental_club',
    'national_team_tournament',
})


class RegistryPublicationError(RuntimeError):
    """Base class for publication failures."""


class RegistryManifestError(RegistryPublicationError, ValueError):
    """Discovery evidence is incomplete, inconsistent, or not promotable."""


class RegistryDQError(RegistryPublicationError):
    """The exact Bronze snapshot violates the registry data contract."""


class RegistryCasError(RegistryPublicationError):
    """The canonical registry revision changed or CAS readback did not match."""


def registry_state_arrow_schema() -> pa.Schema:
    """Arrow schema matching physical ``iceberg.ops.transfermarkt_registry_state_v2``."""

    return pa.schema([
        pa.field('state_key', pa.string(), nullable=True),
        pa.field('registry_snapshot_id', pa.string(), nullable=True),
        pa.field('source_hash', pa.string(), nullable=True),
        pa.field('competition_count', pa.int64(), nullable=True),
        pa.field('edition_count', pa.int64(), nullable=True),
        pa.field('unknown_active_count', pa.int64(), nullable=True),
        pa.field('status', pa.string(), nullable=True),
        pa.field('revision', pa.int64(), nullable=True),
        pa.field('promoted_at', pa.timestamp('us'), nullable=True),
    ])


def stable_hash(value: Any) -> str:
    raw = json.dumps(
        value,
        sort_keys=True,
        separators=(',', ':'),
        ensure_ascii=False,
        default=str,
    ).encode('utf-8')
    return hashlib.sha256(raw).hexdigest()


def _required_text(value: Any, *, field: str) -> str:
    text = str(value).strip()
    if not text:
        raise RegistryManifestError(f'{field} is required')
    if text != str(value):
        raise RegistryManifestError(f'{field} must not have outer whitespace')
    if any(character in text for character in ('\x00', '\n', '\r')):
        raise RegistryManifestError(f'{field} contains a control character')
    return text


def _integer(value: Any, *, field: str, minimum: int = 0) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise RegistryManifestError(f'{field} must be an integer')
    result = value
    if result < minimum:
        raise RegistryManifestError(
            f'{field} must be an integer >= {minimum}'
        )
    return result


def _split_fqn(fqn: str) -> tuple[str, str]:
    parts = fqn.split('.')
    if len(parts) == 3 and parts[0] == 'iceberg':
        return parts[1], parts[2]
    if len(parts) == 2:
        return parts[0], parts[1]
    raise RegistryPublicationError(f'unsupported Iceberg table identifier: {fqn}')


def _naive_utc(value: datetime | None = None) -> datetime:
    moment = value or datetime.now(timezone.utc)
    if moment.tzinfo is None or moment.utcoffset() is None:
        return moment
    return moment.astimezone(timezone.utc).replace(tzinfo=None)


def _as_utc_aware(value: Any) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)
    text = str(value).strip()
    if not text:
        return None
    if text.endswith('Z'):
        text = text[:-1] + '+00:00'
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _as_date(value: Any) -> date | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value).strip()
    if not text:
        return None
    try:
        return date.fromisoformat(text[:10])
    except ValueError:
        return None


def _as_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    text = str(value).strip().lower()
    return text in {'true', '1', 'yes'}


def _dedup_rank(row: Mapping[str, Any]) -> tuple[float, float, str, str]:
    disc = _as_utc_aware(row.get('discovered_at'))
    ing = _as_utc_aware(row.get('_ingested_at'))
    return (
        disc.timestamp() if disc is not None else float('-inf'),
        ing.timestamp() if ing is not None else float('-inf'),
        str(row.get('_batch_id') or ''),
        str(row.get('source_body_hash') or ''),
    )


def _dedup_rows(
    rows: Sequence[Mapping[str, Any]],
    key_fields: tuple[str, ...],
) -> list[dict[str, Any]]:
    best: dict[tuple[str, ...], tuple[tuple[float, float, str, str], dict[str, Any]]] = {}
    for raw in rows:
        if any(raw.get(field) is None for field in key_fields):
            continue
        key = tuple(str(raw[field]) for field in key_fields)
        rank = _dedup_rank(raw)
        current = best.get(key)
        if current is None or rank > current[0]:
            best[key] = (rank, dict(raw))
    return [entry[1] for entry in best.values()]


@dataclass(frozen=True)
class RegistryState:
    state_key: str
    registry_snapshot_id: str
    source_hash: str
    competition_count: int
    edition_count: int
    unknown_active_count: int
    status: str
    revision: int
    promoted_at: datetime | None = None

    @classmethod
    def from_mapping(cls, value: Mapping[str, Any]) -> 'RegistryState':
        missing = [field for field in _STATE_COLUMNS if field not in value]
        if missing:
            raise RegistryCasError(f'registry state is missing fields: {missing}')
        return cls(
            state_key=str(value['state_key']),
            registry_snapshot_id=str(value['registry_snapshot_id'] or ''),
            source_hash=str(value['source_hash'] or ''),
            competition_count=int(value['competition_count'] or 0),
            edition_count=int(value['edition_count'] or 0),
            unknown_active_count=int(value['unknown_active_count'] or 0),
            status=str(value['status'] or ''),
            revision=int(value['revision']),
            promoted_at=_as_utc_aware(value.get('promoted_at')),
        )


@dataclass(frozen=True)
class RegistryPublicationPlan:
    snapshot_id: str
    snapshot_hash: str
    discovery_manifest_hash: str
    registry_manifest_hash: str
    competition_count: int
    edition_count: int
    expected_revision: int
    promoted_revision: int
    staging_tables: tuple[tuple[str, str], ...] = ()
    transform_sql: tuple[tuple[str, str], ...] = ()
    statements: tuple[str, ...] = ()
    rollback_statements: tuple[str, ...] = ()

    @property
    def manifest_hash(self) -> str:
        """Alias for the publication manifest bound to snapshot and revision."""

        return self.registry_manifest_hash

    @property
    def sql_statements(self) -> tuple[str, ...]:
        return self.statements

    @property
    def rollback_sql(self) -> tuple[str, ...]:
        return self.rollback_statements

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class RegistryPublicationResult:
    plan: RegistryPublicationPlan
    applied: bool
    previous_state: RegistryState | None = None
    promoted_state: RegistryState | None = None
    dq: tuple[tuple[str, int], ...] = ()
    # Report only (#1391): denominator current_saison_id vs regulation.
    a6: Mapping[str, Any] | None = None

    def as_dict(self) -> dict[str, Any]:
        return {
            'plan': self.plan.as_dict(),
            'applied': self.applied,
            'previous_state': (
                asdict(self.previous_state) if self.previous_state else None
            ),
            'promoted_state': (
                asdict(self.promoted_state) if self.promoted_state else None
            ),
            'dq': dict(self.dq),
            'a6': dict(self.a6) if self.a6 is not None else None,
        }


def _validate_manifest(
    manifest: Mapping[str, Any],
    *,
    manifest_hash: str,
    snapshot_id: str,
    competition_count: int,
    edition_count: int,
) -> tuple[str, str, int, int]:
    if not isinstance(manifest, Mapping):
        raise RegistryManifestError('discovery_manifest must be an object')
    expected_hash = _required_text(manifest_hash, field='manifest_hash')
    if not _HEX_64.fullmatch(expected_hash):
        raise RegistryManifestError('manifest_hash must be a sha256 digest')
    actual_hash = stable_hash(manifest)
    if actual_hash != expected_hash:
        raise RegistryManifestError('discovery manifest hash mismatch')

    expected_snapshot = _required_text(snapshot_id, field='snapshot_id')
    if not _SNAPSHOT_ID.fullmatch(expected_snapshot):
        raise RegistryManifestError('snapshot_id has an unsafe format')
    if manifest.get('snapshot_id') != expected_snapshot:
        raise RegistryManifestError('snapshot_id disagrees with discovery manifest')
    snapshot_hash = str(manifest.get('snapshot_hash') or '')
    if not _HEX_64.fullmatch(snapshot_hash):
        raise RegistryManifestError('snapshot_hash must be a sha256 digest')

    competitions = _integer(
        competition_count, field='competition_count', minimum=1,
    )
    editions = _integer(edition_count, field='edition_count', minimum=1)
    rows = manifest.get('rows')
    if not isinstance(rows, Mapping) or {
        'competitions': rows.get('competitions'),
        'competition_editions': rows.get('competition_editions'),
    } != {
        'competitions': competitions,
        'competition_editions': editions,
    }:
        raise RegistryManifestError('exact discovery row counts do not match')

    if manifest.get('status') != 'success' or bool(manifest.get('dry_run')):
        raise RegistryManifestError('only a successful written discovery can publish')
    if manifest.get('promotable') is not True:
        raise RegistryManifestError('discovery snapshot is not promotable')
    blocked = manifest.get('blocked_competition_ids')
    if not isinstance(blocked, Sequence) or isinstance(blocked, (str, bytes)):
        raise RegistryManifestError('blocked_competition_ids must be an array')
    if blocked:
        raise RegistryManifestError('unknown/conflicting competitions block promotion')

    classifications = manifest.get('classification_counts')
    if not isinstance(classifications, Mapping):
        raise RegistryManifestError('classification_counts must be an object')
    if set(classifications) - _ALLOWED_CLASSIFICATION_STATUSES:
        raise RegistryManifestError('classification_counts has an unknown status')
    parsed_classifications = {
        key: _integer(value, field=f'classification_counts.{key}')
        for key, value in classifications.items()
    }
    if sum(parsed_classifications.values()) != competitions:
        raise RegistryManifestError('classification counts are partial')
    if parsed_classifications.get('unknown', 0) or parsed_classifications.get(
        'conflict', 0,
    ):
        raise RegistryManifestError('unknown/conflicting classification blocks promotion')

    hashes = manifest.get('hashes')
    if not isinstance(hashes, Mapping):
        raise RegistryManifestError('discovery entity hashes are missing')
    for entity in ('competitions', 'competition_editions', 'crawl_scopes'):
        if not _HEX_64.fullmatch(str(hashes.get(entity) or '')):
            raise RegistryManifestError(f'{entity} hash is missing or invalid')
    scopes = manifest.get('crawl_scopes')
    if not isinstance(scopes, Sequence) or isinstance(scopes, (str, bytes)):
        raise RegistryManifestError('crawl_scopes must be an array')
    if _integer(
        manifest.get('crawl_scope_count'), field='crawl_scope_count',
    ) != len(scopes):
        raise RegistryManifestError('crawl scope count is partial')
    if stable_hash(scopes) != hashes['crawl_scopes']:
        raise RegistryManifestError('crawl scope hash mismatch')

    page_count = _integer(manifest.get('page_count'), field='page_count', minimum=1)
    source_hashes = manifest.get('source_body_hashes')
    if (
        not isinstance(source_hashes, Sequence)
        or isinstance(source_hashes, (str, bytes))
        or len(source_hashes) < page_count
        or any(not _HEX_64.fullmatch(str(value)) for value in source_hashes)
    ):
        raise RegistryManifestError('source page evidence is partial')

    report = manifest.get('discovery_report')
    if report is not None:
        if not isinstance(report, Mapping):
            raise RegistryManifestError('discovery_report must be an object')
        carried = report.get('carried_competition_ids', [])
        if not isinstance(carried, Sequence) or isinstance(carried, (str, bytes)):
            raise RegistryManifestError('carried_competition_ids must be an array')
        if len(carried) > MAX_CARRIED_SHARE * competitions:
            raise RegistryManifestError(
                f'{len(carried)} of {competitions} competitions are carried '
                f'over (more than {MAX_CARRIED_SHARE:.0%})'
            )

    writes = manifest.get('writes')
    if not isinstance(writes, Sequence) or isinstance(writes, (str, bytes)):
        raise RegistryManifestError('Bronze write manifest is missing')
    expected_writes = {
        COMPETITIONS_TABLE: competitions,
        EDITIONS_TABLE: editions,
    }
    actual_writes: dict[str, int] = {}
    for item in writes:
        if not isinstance(item, Mapping):
            raise RegistryManifestError('Bronze write manifest row is invalid')
        table = str(item.get('table') or '')
        if table in actual_writes:
            raise RegistryManifestError(f'duplicate Bronze write evidence: {table}')
        actual_writes[table] = _integer(
            item.get('rows'), field=f'writes.{table}.rows',
        )
    if actual_writes != expected_writes:
        raise RegistryManifestError('Bronze writes are incomplete or out of scope')
    return expected_snapshot, snapshot_hash, competitions, editions


def _build_plan(
    manifest: Mapping[str, Any],
    *,
    manifest_hash: str,
    snapshot_id: str,
    competition_count: int,
    edition_count: int,
    expected_revision: int,
) -> RegistryPublicationPlan:
    snapshot, snapshot_hash, competitions, editions = _validate_manifest(
        manifest,
        manifest_hash=manifest_hash,
        snapshot_id=snapshot_id,
        competition_count=competition_count,
        edition_count=edition_count,
    )
    revision = _integer(expected_revision, field='expected_revision')
    promoted_revision = revision + 1
    registry_identity = {
        'snapshot_id': snapshot,
        'snapshot_hash': snapshot_hash,
        'discovery_manifest_hash': manifest_hash,
        'competition_count': competitions,
        'edition_count': editions,
        'expected_revision': revision,
        'promoted_revision': promoted_revision,
        'state_table': REGISTRY_STATE_TABLE,
        'competitions_table': COMPETITIONS_TABLE,
        'editions_table': EDITIONS_TABLE,
    }
    return RegistryPublicationPlan(
        snapshot_id=snapshot,
        snapshot_hash=snapshot_hash,
        discovery_manifest_hash=manifest_hash,
        registry_manifest_hash=stable_hash(registry_identity),
        competition_count=competitions,
        edition_count=editions,
        expected_revision=revision,
        promoted_revision=promoted_revision,
        staging_tables=(),
        transform_sql=(),
        statements=(),
        rollback_statements=(),
    )


def _compute_bronze_snapshot_dq(
    competitions: Sequence[Mapping[str, Any]],
    editions: Sequence[Mapping[str, Any]],
) -> dict[str, int]:
    comp_ids = [str(row['competition_id']) for row in competitions]
    comp_id_set = set(comp_ids)
    ed_keys = [(str(row['competition_id']), str(row['edition_id'])) for row in editions]
    ed_comp_set = {cid for cid, _ in ed_keys}

    current_counts: dict[str, int] = {}
    for row in editions:
        cid = str(row['competition_id'])
        if _as_bool(row.get('current', row.get('is_current'))):
            current_counts[cid] = current_counts.get(cid, 0) + 1

    orphan_editions = sum(1 for cid, _ in ed_keys if cid not in comp_id_set)
    competitions_without_editions = sum(1 for cid in comp_ids if cid not in ed_comp_set)
    current_edition_violations = sum(1 for cid in comp_ids if current_counts.get(cid, 0) != 1)

    canonical_season_violations = 0
    for row in editions:
        eid = str(row.get('edition_id') or '')
        season = str(row.get('canonical_season') or '')
        fmt = str(row.get('season_format') or '')
        label_digits = re.sub(r'[^0-9]', '', str(row.get('edition_label') or ''))
        is_current = _as_bool(row.get('current', row.get('is_current')))
        is_active = _as_bool(row.get('active'))
        start_dt = _as_date(row.get('start_date'))
        end_dt = _as_date(row.get('end_date'))
        bad = (
            not _EDITION_ID_RE.fullmatch(eid)
            or not _SEASON_RE.fullmatch(season)
            or fmt not in _ALLOWED_SEASON_FORMATS
            or (fmt == 'single_year' and season != label_digits)
            or (
                fmt == 'split_year'
                and season != f'{eid[2:4]}{(int(eid) + 1) % 100:02d}'
            )
            or (is_current and not is_active)
            or (start_dt is not None and end_dt is not None and end_dt < start_dt)
        )
        if bad:
            canonical_season_violations += 1

    classification_evidence_violations = 0
    classification_field_violations = 0
    unknown_active_count = 0
    for row in competitions:
        evidence = row.get('classification_evidence')
        ev_text = str(evidence).strip() if evidence is not None else ''
        if not ev_text or ev_text in {'[]', 'null'}:
            classification_evidence_violations += 1
        else:
            try:
                json.loads(ev_text)
            except (TypeError, ValueError):
                classification_evidence_violations += 1

        c_status = str(row.get('classification_status') or '')
        fmt = str(row.get('season_format') or '')
        field_bad = (
            c_status not in _ALLOWED_CLASSIFICATION_STATUSES
            or fmt not in _ALLOWED_SEASON_FORMATS
            or (
                c_status == 'eligible'
                and (
                    row.get('gender') != 'men'
                    or row.get('team_type') not in {'club', 'national_team'}
                    or row.get('age_category') != 'senior'
                    or row.get('competition_type') not in _ALLOWED_COMPETITION_TYPES
                )
            )
        )
        if field_bad:
            classification_field_violations += 1

        if _as_bool(row.get('active')) and c_status in {'unknown', 'conflict'}:
            unknown_active_count += 1

    return {
        'competition_count': len(competitions),
        'competition_distinct_count': len(comp_id_set),
        'edition_count': len(editions),
        'edition_distinct_count': len(set(ed_keys)),
        'orphan_editions': orphan_editions,
        'competitions_without_editions': competitions_without_editions,
        'current_edition_violations': current_edition_violations,
        'canonical_season_violations': canonical_season_violations,
        'classification_evidence_violations': classification_evidence_violations,
        'classification_field_violations': classification_field_violations,
        'unknown_active_count': unknown_active_count,
        'content_mismatch_count': 0,
    }


def _validate_dq(
    metrics: Mapping[str, int],
    *,
    competition_count: int,
    edition_count: int,
    label: str,
) -> dict[str, int]:
    missing = [field for field in _DQ_FIELDS if field not in metrics]
    if missing:
        raise RegistryDQError(f'{label} DQ is missing fields: {missing}')
    parsed = {field: int(metrics[field]) for field in _DQ_FIELDS}
    expected = {
        'competition_count': competition_count,
        'competition_distinct_count': competition_count,
        'edition_count': edition_count,
        'edition_distinct_count': edition_count,
    }
    if any(parsed[field] != count for field, count in expected.items()):
        raise RegistryDQError(f'{label} exact snapshot counts do not match')
    violations = {
        field: value for field, value in parsed.items()
        if field not in expected and value != 0
    }
    if violations:
        raise RegistryDQError(f'{label} registry DQ failed: {violations}')
    return parsed


def _assert_state_before(
    state: RegistryState | None,
    *,
    expected_revision: int,
) -> None:
    if state is None:
        if expected_revision != 0:
            raise RegistryCasError(
                'registry state is missing but expected_revision is not zero'
            )
        return
    if state.revision != expected_revision:
        raise RegistryCasError(
            f'registry CAS drift: expected revision {expected_revision}, '
            f'found {state.revision}'
        )
    if state.status != 'promoted':
        raise RegistryCasError('existing canonical registry is not promoted')


def _assert_discovery_base(
    state: RegistryState | None, manifest: Mapping[str, Any],
) -> None:
    """The snapshot must be built on the canonical this CAS replaces (#1391)."""

    if 'previous_snapshot_id' not in manifest:
        return
    base = manifest.get('previous_snapshot_id') or None
    current = (state.registry_snapshot_id or None) if state is not None else None
    if base != current:
        raise RegistryCasError(
            f'discovery base drifted: snapshot built on {base}, '
            f'canonical is {current}'
        )


def _assert_readback(state: RegistryState | None, plan: RegistryPublicationPlan) -> None:
    if state is None:
        raise RegistryCasError('registry CAS produced no canonical row')
    expected = {
        'registry_snapshot_id': plan.snapshot_id,
        'source_hash': plan.discovery_manifest_hash,
        'competition_count': plan.competition_count,
        'edition_count': plan.edition_count,
        'unknown_active_count': 0,
        'status': 'promoted',
        'revision': plan.promoted_revision,
    }
    actual = {field: getattr(state, field) for field in expected}
    if actual != expected:
        raise RegistryCasError(
            f'registry CAS readback mismatch: expected={expected} actual={actual}'
        )


def read_canonical_registry_state(
    py_writer: Any = None,
) -> RegistryState | None:
    """Read the live canonical registry pointer via PyIceberg (0 Trino)."""

    from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter

    writer = py_writer or PyIcebergBronzeWriter()
    state_db, state_tbl = _split_fqn(REGISTRY_STATE_TABLE)
    try:
        arrow = writer.scan_table(
            state_db, state_tbl, row_filter={'state_key': 'canonical'},
        )
    except Exception as exc:
        if is_missing_iceberg_table_error(exc):
            return None
        raise
    rows = arrow.to_pylist()
    if not rows:
        return None
    if len(rows) != 1:
        raise RegistryCasError('canonical registry state must be exactly one row')
    return RegistryState.from_mapping(rows[0])


def _state_row_dict(
    state_key: str,
    *,
    registry_snapshot_id: str,
    source_hash: str,
    competition_count: int,
    edition_count: int,
    unknown_active_count: int,
    status: str,
    revision: int,
    promoted_at: datetime,
) -> dict[str, Any]:
    return {
        'state_key': state_key,
        'registry_snapshot_id': registry_snapshot_id,
        'source_hash': source_hash,
        'competition_count': int(competition_count),
        'edition_count': int(edition_count),
        'unknown_active_count': int(unknown_active_count),
        'status': status,
        'revision': int(revision),
        'promoted_at': _naive_utc(promoted_at),
    }


def _overwrite_state_rows(table: Any, rows: Sequence[Mapping[str, Any]]) -> None:
    arrow_schema = table.schema().as_arrow()
    aligned: list[dict[str, Any]] = []
    for raw in rows:
        entry: dict[str, Any] = {}
        for field in arrow_schema:
            val = raw.get(field.name)
            if pa.types.is_timestamp(field.type) and val is not None:
                val = _naive_utc(val if isinstance(val, datetime) else _as_utc_aware(val))
            entry[field.name] = val
        aligned.append(entry)
    payload = pa.Table.from_pylist(aligned, schema=arrow_schema)
    with table.transaction() as txn:
        txn.overwrite(payload)


def a6_report(
    manifest: Mapping[str, Any], *, denominator: Any | None = None,
) -> dict[str, Any]:
    """Denominator ``current_saison_id`` against the regulation (#1391, A6)."""

    report = manifest.get('discovery_report')
    current = (
        report.get('regulation_current') if isinstance(report, Mapping) else None
    )
    if not isinstance(current, Mapping):
        return {'status': 'no_regulation', 'checked': 0, 'mismatches': []}
    try:
        if denominator is None:
            from scrapers.transfermarkt.denominator import load_denominator

            denominator = load_denominator()
        rows = [
            row for row in (
                denominator.row(competition_id) for competition_id in current
            )
            if row is not None and row.live and row.route == 'pokal'
        ]
    except Exception as exc:  # noqa: BLE001 - a report never blocks publication
        return {'status': f'unavailable: {exc}', 'checked': 0, 'mismatches': []}
    mismatches = [
        {
            'competition_id': row.competition_id,
            'denominator': row.current_saison_id,
            'regulation': int(current[row.competition_id]),
        }
        for row in sorted(rows, key=lambda item: item.competition_id)
        if int(current[row.competition_id]) != row.current_saison_id
    ]
    return {'status': 'checked', 'checked': len(rows), 'mismatches': mismatches}


def publish_registry(
    discovery_manifest: Mapping[str, Any],
    *,
    manifest_hash: str,
    snapshot_id: str,
    competition_count: int,
    edition_count: int,
    expected_revision: int,
    apply: bool = False,
    py_writer: Any = None,
    connection: Any = None,
    executor: Any = None,
    sql_root: str | Path | None = None,
) -> RegistryPublicationResult:
    """Plan or apply one exact Zero-Trino registry publication via PyIceberg."""

    del sql_root  # Retired Silver v2 SQL path; kept only for signature compatibility.
    plan = _build_plan(
        discovery_manifest,
        manifest_hash=manifest_hash,
        snapshot_id=snapshot_id,
        competition_count=competition_count,
        edition_count=edition_count,
        expected_revision=expected_revision,
    )
    a6 = a6_report(discovery_manifest)
    if not apply:
        return RegistryPublicationResult(plan=plan, applied=False, a6=a6)

    if executor is not None:
        raise RegistryPublicationError(
            'Trino SQL executor is retired; pass PyIcebergBronzeWriter'
        )
    from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter

    if connection is not None:
        if isinstance(connection, PyIcebergBronzeWriter):
            if py_writer is None:
                py_writer = connection
        else:
            raise RegistryPublicationError(
                'Trino connection is retired; pass PyIcebergBronzeWriter'
            )

    writer = py_writer or PyIcebergBronzeWriter()
    state_db, state_tbl = _split_fqn(REGISTRY_STATE_TABLE)
    comp_db, comp_tbl = _split_fqn(COMPETITIONS_TABLE)
    ed_db, ed_tbl = _split_fqn(EDITIONS_TABLE)

    lock_factory = transfermarkt_write_lock_context()
    with lock_factory():
        writer.ensure_table(state_db, state_tbl, registry_state_arrow_schema())
        previous = read_canonical_registry_state(writer)
        _assert_state_before(previous, expected_revision=plan.expected_revision)
        _assert_discovery_base(previous, discovery_manifest)

        comp_rows = _dedup_rows(
            writer.scan_table(
                comp_db, comp_tbl, row_filter={'registry_snapshot_id': plan.snapshot_id},
            ).to_pylist(),
            ('competition_id',),
        )
        ed_rows = _dedup_rows(
            writer.scan_table(
                ed_db, ed_tbl, row_filter={'registry_snapshot_id': plan.snapshot_id},
            ).to_pylist(),
            ('competition_id', 'edition_id'),
        )
        bronze_dq = _validate_dq(
            _compute_bronze_snapshot_dq(comp_rows, ed_rows),
            competition_count=plan.competition_count,
            edition_count=plan.edition_count,
            label='bronze',
        )

        now_naive = _naive_utc()
        tbl = writer.load_table(state_db, state_tbl)
        existing_all = tbl.scan().to_arrow().to_pylist()
        canonical_rows = [r for r in existing_all if r.get('state_key') == 'canonical']
        if len(canonical_rows) > 1:
            raise RegistryCasError('canonical registry state must be exactly one row')
        snapshot_previous = RegistryState.from_mapping(canonical_rows[0]) if canonical_rows else None
        _assert_state_before(snapshot_previous, expected_revision=plan.expected_revision)
        _assert_discovery_base(snapshot_previous, discovery_manifest)

        history_rows = [r for r in existing_all if r.get('state_key') != 'canonical']
        history_key = f'history:{plan.expected_revision}'
        if snapshot_previous is not None and not any(
            r.get('state_key') == history_key for r in history_rows
        ):
            history_rows.append(
                _state_row_dict(
                    history_key,
                    registry_snapshot_id=snapshot_previous.registry_snapshot_id,
                    source_hash=snapshot_previous.source_hash,
                    competition_count=snapshot_previous.competition_count,
                    edition_count=snapshot_previous.edition_count,
                    unknown_active_count=snapshot_previous.unknown_active_count,
                    status=snapshot_previous.status,
                    revision=snapshot_previous.revision,
                    promoted_at=snapshot_previous.promoted_at or now_naive,
                )
            )
        new_canonical = _state_row_dict(
            'canonical',
            registry_snapshot_id=plan.snapshot_id,
            source_hash=plan.discovery_manifest_hash,
            competition_count=plan.competition_count,
            edition_count=plan.edition_count,
            unknown_active_count=0,
            status='promoted',
            revision=plan.promoted_revision,
            promoted_at=now_naive,
        )
        updated_rows = [*history_rows, new_canonical]

        try:
            _overwrite_state_rows(tbl, updated_rows)
        except CommitFailedException as exc:
            raise RegistryCasError(f'registry CAS commit conflict: {exc}') from exc

        try:
            promoted = read_canonical_registry_state(writer)
            _assert_readback(promoted, plan)
        except Exception as exc:
            try:
                comp_tbl_obj = writer.load_table(state_db, state_tbl)
                comp_now = _naive_utc()
                if snapshot_previous is None:
                    rollback_canonical = _state_row_dict(
                        'canonical',
                        registry_snapshot_id='',
                        source_hash='',
                        competition_count=0,
                        edition_count=0,
                        unknown_active_count=0,
                        status='uninitialized',
                        revision=plan.promoted_revision + 1,
                        promoted_at=comp_now,
                    )
                else:
                    rollback_canonical = _state_row_dict(
                        'canonical',
                        registry_snapshot_id=snapshot_previous.registry_snapshot_id,
                        source_hash=snapshot_previous.source_hash,
                        competition_count=snapshot_previous.competition_count,
                        edition_count=snapshot_previous.edition_count,
                        unknown_active_count=snapshot_previous.unknown_active_count,
                        status=snapshot_previous.status,
                        revision=plan.promoted_revision + 1,
                        promoted_at=snapshot_previous.promoted_at or comp_now,
                    )
                _overwrite_state_rows(comp_tbl_obj, [*history_rows, rollback_canonical])
            except Exception as rollback_exc:
                raise RegistryCasError(
                    'registry publication failed after CAS and automatic '
                    f'rollback was not proven: {rollback_exc}'
                ) from exc
            raise

        combined = {f'bronze.{key}': value for key, value in bronze_dq.items()}
        return RegistryPublicationResult(
            plan=plan,
            applied=True,
            previous_state=snapshot_previous,
            promoted_state=promoted,
            dq=tuple(sorted(combined.items())),
            a6=a6,
        )


__all__ = [
    'COMPETITIONS_TABLE',
    'EDITIONS_TABLE',
    'REGISTRY_STATE_TABLE',
    'RegistryCasError',
    'RegistryDQError',
    'RegistryManifestError',
    'RegistryPublicationError',
    'RegistryPublicationPlan',
    'RegistryPublicationResult',
    'RegistryState',
    'a6_report',
    'publish_registry',
    'read_canonical_registry_state',
    'registry_state_arrow_schema',
    'stable_hash',
]
