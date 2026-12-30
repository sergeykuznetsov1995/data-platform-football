"""Minimal Trino connection and reader-state compatibility shim.

The legacy Transfermarkt native-v2 control plane was retired in #2851/#2950.
This module retains only ``connect()`` and the read-only ``ReaderState`` /
canonical view helpers still imported by frozen ``dag_master_pipeline.py``,
read-only daily/traffic reports, and ``test_silver_slots.py``.
"""
from __future__ import annotations

import os
import re
from dataclasses import asdict, dataclass
from typing import Any

from .silver_slots import (
    inactive_slot as _shared_inactive_slot,
    slotted_relation as _shared_slotted_relation,
)

STATE_KEY = 'canonical'
STATE_TABLE = 'iceberg.ops.transfermarkt_reader_state_v2'
SLOTS = ('a', 'b')


class StateInvariantError(RuntimeError):
    """The persisted reader state is missing, ambiguous or malformed."""


class ReadinessError(RuntimeError):
    """A requested state transition has not passed all readiness gates."""


class RevisionConflict(RuntimeError):
    """A compare-and-set revision no longer matches persisted state."""


@dataclass(frozen=True)
class ReaderState:
    exists: bool
    state_key: str = STATE_KEY
    active_version: str = 'legacy'
    active_slot: str | None = None
    approved_cycle_id: str | None = None
    approved_league: str | None = None
    approved_season: int | None = None
    approved_model_revision: int | None = None
    approved_scope_set_id: str | None = None
    previous_slot: str | None = None
    previous_cycle_id: str | None = None
    previous_league: str | None = None
    previous_season: int | None = None
    previous_model_revision: int | None = None
    previous_scope_set_id: str | None = None
    revision: int = 0
    activated_at: Any = None
    retention_until: Any = None
    rollback_verified_at: Any = None
    updated_at: Any = None
    updated_by: str | None = None
    legacy_writers_disabled_at: Any = None
    cleanup_completed_at: Any = None
    slot_rollback_verified_at: Any = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class ReaderRelation:
    """Stable canonical relation and its identical-schema versioned inputs."""

    canonical: str
    legacy: str
    v2: str

    def for_slot(self, slot: str) -> str:
        return slotted_relation(self.v2, slot)

    @property
    def v2_a(self) -> str:
        return self.for_slot('a')

    @property
    def v2_b(self) -> str:
        return self.for_slot('b')


def _versioned_reader(canonical: str) -> ReaderRelation:
    return ReaderRelation(
        canonical=canonical,
        legacy=f'{canonical}_legacy',
        v2=f'{canonical}_v2',
    )


CANONICAL_READER_RELATIONS = tuple(map(_versioned_reader, (
    'iceberg.silver.transfermarkt_players',
    'iceberg.silver.transfermarkt_coaches',
    'iceberg.gold.dim_manager',
    'iceberg.gold.fct_transfer',
    'iceberg.gold.fct_player_market_value',
    'iceberg.gold.transfermarkt_team_season_market_value',
)))


def _table_missing(exc: BaseException) -> bool:
    message = str(exc).lower()
    return any(
        token in message
        for token in ('table_not_found', 'table not found', 'does not exist')
    )


def inactive_slot(state: ReaderState) -> str:
    return _shared_inactive_slot(state)


def slotted_relation(relation: str, slot: str) -> str:
    return _shared_slotted_relation(relation, slot)


def connect():
    """Build the production Trino connection without importing Airflow."""
    import trino

    host = os.environ.get('TRINO_HOST', 'localhost')
    password = os.environ.get('TRINO_PASSWORD')
    port = int(os.environ.get('TRINO_PORT', '8443' if password else '8080'))
    user = os.environ.get('TRINO_USER', 'airflow')
    kwargs: dict[str, Any] = {
        'host': host,
        'port': port,
        'user': user,
        'catalog': 'iceberg',
    }
    if password:
        from trino.auth import BasicAuthentication

        kwargs.update(
            http_scheme='https',
            auth=BasicAuthentication(user, password),
            verify=False,
        )
    return trino.dbapi.connect(**kwargs)


def reader_selector_sql() -> str:
    """Return the canonical-view selector contract."""
    complete_v2 = """active_version = 'v2'
             AND active_slot IN ('a', 'b')
             AND NULLIF(TRIM(approved_cycle_id), '') IS NOT NULL
             AND NULLIF(TRIM(approved_league), '') IS NOT NULL
             AND approved_season IS NOT NULL
             AND approved_model_revision >= 0
             AND REGEXP_LIKE(approved_scope_set_id, '^[0-9a-f]{64}$')
             AND revision >= 0"""
    return f"""
SELECT
    CASE
        WHEN COUNT(*) = 1
         AND COUNT_IF({complete_v2}) = 1
        THEN 'v2'
        ELSE 'legacy'
    END AS active_version,
    CASE
        WHEN COUNT(*) = 1
         AND COUNT_IF({complete_v2}) = 1
        THEN MAX(active_slot)
    END AS active_slot,
    CASE WHEN COUNT(*) = 1 THEN MAX(revision) ELSE CAST(-1 AS bigint) END AS revision,
    CASE WHEN COUNT(*) = 1 THEN MAX(approved_cycle_id) END AS approved_cycle_id,
    CASE WHEN COUNT(*) = 1 THEN MAX(approved_league) END AS approved_league,
    CASE WHEN COUNT(*) = 1 THEN MAX(approved_season) END AS approved_season,
    CASE WHEN COUNT(*) = 1 THEN MAX(approved_scope_set_id) END
        AS approved_scope_set_id
FROM {STATE_TABLE}
WHERE state_key = '{STATE_KEY}'
""".strip()


def verify_reader_views(
    cur,
    *,
    expected_version: str | None = None,
    expected_revision: int | None = None,
    expected_slot: str | None = None,
    allow_static_slot: bool = False,
    require_no_legacy: bool = False,
) -> dict[str, Any]:
    """Verify every registered canonical view and, optionally, active route."""
    relations: dict[str, Any] = {}
    for relation in CANONICAL_READER_RELATIONS:
        cur.execute(f'SHOW CREATE VIEW {relation.canonical}')
        rows = list(cur.fetchall())
        ddl = ' '.join(str(value) for row in rows for value in row)
        normalised_ddl = ''.join(ddl.replace('"', '').lower().split())
        dynamic_passed = all(
            ''.join(item.lower().split()) in normalised_ddl
            for item in (
                STATE_TABLE, relation.legacy, relation.v2_a, relation.v2_b,
            )
        )
        v2_only_passed = bool(
            allow_static_slot
            and all(
                ''.join(item.lower().split()) in normalised_ddl
                for item in (STATE_TABLE, relation.v2_a, relation.v2_b)
            )
            and ''.join(relation.legacy.lower().split()) not in normalised_ddl
        )
        passed = all((
            bool(rows),
            v2_only_passed if require_no_legacy else (
                dynamic_passed or v2_only_passed
            ),
        ))
        relations[relation.canonical] = {
            'legacy': relation.legacy,
            'v2_a': relation.v2_a,
            'v2_b': relation.v2_b,
            'passed': passed,
        }
    route = None
    if expected_version is not None or expected_revision is not None:
        cur.execute(reader_selector_sql())
        rows = list(cur.fetchall())
        route = {
            'active_version': rows[0][0] if len(rows) == 1 else None,
            'active_slot': rows[0][1] if len(rows) == 1 else None,
            'revision': int(rows[0][2]) if len(rows) == 1 else None,
            'approved_cycle_id': rows[0][3] if len(rows) == 1 else None,
            'passed': bool(
                len(rows) == 1
                and (
                    expected_version is None
                    or rows[0][0] == expected_version
                )
                and (
                    expected_revision is None
                    or int(rows[0][2]) == int(expected_revision)
                )
                and (
                    expected_slot is None
                    or rows[0][1] == expected_slot
                )
            ),
        }
    return {
        'passed': (
            all(item['passed'] for item in relations.values())
            and (route is None or route['passed'])
        ),
        'relations': relations,
        'route': route,
    }


def read_reader_state(cur, *, allow_missing: bool = True) -> ReaderState:
    sql = f"""
SELECT state_key, active_version, active_slot,
       approved_cycle_id, approved_league, approved_season,
       approved_model_revision, approved_scope_set_id,
       previous_slot, previous_cycle_id, previous_league,
       previous_season, previous_model_revision, previous_scope_set_id,
       revision,
       activated_at, retention_until, rollback_verified_at,
       updated_at, updated_by, legacy_writers_disabled_at,
       cleanup_completed_at, slot_rollback_verified_at
FROM {STATE_TABLE}
WHERE state_key = '{STATE_KEY}'
"""
    try:
        cur.execute(sql)
        rows = cur.fetchall()
    except Exception as exc:  # noqa: BLE001 - connector exception hierarchy varies
        if allow_missing and _table_missing(exc):
            return ReaderState(exists=False)
        raise
    if not rows:
        if allow_missing:
            return ReaderState(exists=False)
        raise StateInvariantError('Transfermarkt reader singleton is missing')
    if len(rows) != 1:
        raise StateInvariantError(
            f'Transfermarkt reader state is not a singleton: rows={len(rows)}'
        )
    row = rows[0]
    if len(row) == 11:
        state = ReaderState(
            exists=True,
            state_key=str(row[0]),
            active_version=str(row[1]),
            approved_cycle_id=(str(row[2]) if row[2] is not None else None),
            approved_league=(str(row[3]) if row[3] is not None else None),
            approved_season=(int(row[4]) if row[4] is not None else None),
            revision=int(row[5]),
            activated_at=row[6], retention_until=row[7],
            rollback_verified_at=row[8], updated_at=row[9],
            updated_by=(str(row[10]) if row[10] is not None else None),
        )
    elif len(row) == 15:
        state = ReaderState(
            exists=True,
            state_key=str(row[0]), active_version=str(row[1]),
            active_slot=(str(row[2]) if row[2] is not None else None),
            approved_cycle_id=(str(row[3]) if row[3] is not None else None),
            approved_league=(str(row[4]) if row[4] is not None else None),
            approved_season=(int(row[5]) if row[5] is not None else None),
            approved_model_revision=(int(row[6]) if row[6] is not None else None),
            revision=int(row[7]), activated_at=row[8], retention_until=row[9],
            rollback_verified_at=row[10], updated_at=row[11],
            updated_by=(str(row[12]) if row[12] is not None else None),
            legacy_writers_disabled_at=row[13], cleanup_completed_at=row[14],
        )
    elif len(row) == 21:
        state = ReaderState(
            exists=True,
            state_key=str(row[0]), active_version=str(row[1]),
            active_slot=(str(row[2]) if row[2] is not None else None),
            approved_cycle_id=(str(row[3]) if row[3] is not None else None),
            approved_league=(str(row[4]) if row[4] is not None else None),
            approved_season=(int(row[5]) if row[5] is not None else None),
            approved_model_revision=(int(row[6]) if row[6] is not None else None),
            previous_slot=(str(row[7]) if row[7] is not None else None),
            previous_cycle_id=(str(row[8]) if row[8] is not None else None),
            previous_league=(str(row[9]) if row[9] is not None else None),
            previous_season=(int(row[10]) if row[10] is not None else None),
            previous_model_revision=(int(row[11]) if row[11] is not None else None),
            revision=int(row[12]), activated_at=row[13], retention_until=row[14],
            rollback_verified_at=row[15], updated_at=row[16],
            updated_by=(str(row[17]) if row[17] is not None else None),
            legacy_writers_disabled_at=row[18], cleanup_completed_at=row[19],
            slot_rollback_verified_at=row[20],
        )
    elif len(row) == 23:
        state = ReaderState(
            exists=True,
            state_key=str(row[0]), active_version=str(row[1]),
            active_slot=(str(row[2]) if row[2] is not None else None),
            approved_cycle_id=(str(row[3]) if row[3] is not None else None),
            approved_league=(str(row[4]) if row[4] is not None else None),
            approved_season=(int(row[5]) if row[5] is not None else None),
            approved_model_revision=(int(row[6]) if row[6] is not None else None),
            approved_scope_set_id=(str(row[7]) if row[7] is not None else None),
            previous_slot=(str(row[8]) if row[8] is not None else None),
            previous_cycle_id=(str(row[9]) if row[9] is not None else None),
            previous_league=(str(row[10]) if row[10] is not None else None),
            previous_season=(int(row[11]) if row[11] is not None else None),
            previous_model_revision=(int(row[12]) if row[12] is not None else None),
            previous_scope_set_id=(
                str(row[13]) if row[13] is not None else None
            ),
            revision=int(row[14]), activated_at=row[15], retention_until=row[16],
            rollback_verified_at=row[17], updated_at=row[18],
            updated_by=(str(row[19]) if row[19] is not None else None),
            legacy_writers_disabled_at=row[20], cleanup_completed_at=row[21],
            slot_rollback_verified_at=row[22],
        )
    else:
        raise StateInvariantError(
            f'unsupported Transfermarkt reader state shape: columns={len(row)}'
        )
    if state.state_key != STATE_KEY:
        raise StateInvariantError(f'unexpected state key: {state.state_key!r}')
    if state.active_version not in {'legacy', 'v2'}:
        raise StateInvariantError(
            f'unsupported active_version: {state.active_version!r}'
        )
    if state.revision < 0:
        raise StateInvariantError(f'invalid negative revision: {state.revision}')
    if state.active_slot is not None and state.active_slot not in SLOTS:
        raise StateInvariantError(f'invalid active_slot: {state.active_slot!r}')
    if state.active_version == 'v2' and not all((
        state.active_slot in SLOTS,
        state.approved_cycle_id,
        state.approved_league,
        state.approved_season is not None,
        state.approved_model_revision is not None,
        state.approved_scope_set_id,
    )):
        raise StateInvariantError('v2 state has no complete approved cycle scope')
    for field_name, scope_set_id in (
        ('approved_scope_set_id', state.approved_scope_set_id),
        ('previous_scope_set_id', state.previous_scope_set_id),
    ):
        if scope_set_id is not None and not re.fullmatch(
            r'[0-9a-f]{64}', scope_set_id
        ):
            raise StateInvariantError(f'{field_name} is not a sha256 digest')
    previous_values = (
        state.previous_slot, state.previous_cycle_id, state.previous_league,
        state.previous_season, state.previous_model_revision,
        state.previous_scope_set_id,
    )
    if any(value is not None for value in previous_values) and not all(
        value is not None for value in previous_values
    ):
        raise StateInvariantError('previous-slot evidence is partial/malformed')
    if state.previous_slot is not None and (
        state.previous_slot not in SLOTS or state.previous_slot == state.active_slot
    ):
        raise StateInvariantError('previous_slot must be the inactive A/B slot')
    return state


def readiness(*_args: Any, **_kwargs: Any) -> dict[str, Any]:
    """Fail-closed placeholder: native_v2 A/B slots were retired in #2851/#2950."""
    raise ReadinessError(
        'Transfermarkt A/B native_v2 slots were retired in #2851/#2950; '
        'use dag_transform_transfermarkt_silver'
    )


__all__ = [
    'CANONICAL_READER_RELATIONS',
    'SLOTS',
    'STATE_KEY',
    'STATE_TABLE',
    'ReaderRelation',
    'ReaderState',
    'ReadinessError',
    'RevisionConflict',
    'StateInvariantError',
    'connect',
    'inactive_slot',
    'read_reader_state',
    'reader_selector_sql',
    'readiness',
    'slotted_relation',
    'verify_reader_views',
]
