"""One-shot approval packets for paid Transfermarkt and production actions.

This module deliberately does not execute commands.  It freezes the complete
operator-visible intent into canonical JSON, binds approval to its SHA-256
digest and permits the exact command vector to be consumed once before a
separate caller executes it.
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import tempfile
import threading
from collections.abc import Callable, Mapping, MutableMapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Literal


MIB = 1024 * 1024
ApprovalAction = Literal['paid_proxy', 'production_write']
ApprovalStatus = Literal['issued', 'approved', 'consumed', 'failed']


class ApprovalError(RuntimeError):
    """Base class for approval validation and journal failures."""


class ApprovalValidationError(ApprovalError, ValueError):
    """The proposed action is incomplete or cannot be represented safely."""


class ApprovalStateError(ApprovalError):
    """The requested journal transition is not allowed."""


class ApprovalExpiredError(ApprovalStateError):
    """The one-shot approval window has expired."""


class ApprovalDriftError(ApprovalStateError):
    """The presented packet or execution command differs from the approval."""


def _utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ApprovalValidationError('approval timestamps must be timezone-aware')
    return value.astimezone(timezone.utc)


def _timestamp(value: datetime) -> str:
    return _utc(value).isoformat(timespec='microseconds').replace('+00:00', 'Z')


def _parse_timestamp(value: str) -> datetime:
    return datetime.fromisoformat(value.replace('Z', '+00:00')).astimezone(
        timezone.utc,
    )


def _validate_text(value: str, *, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ApprovalValidationError(f'{field} must contain non-blank text')
    if value != value.strip():
        raise ApprovalValidationError(f'{field} must not have outer whitespace')
    if any(character in value for character in ('\x00', '\n', '\r')):
        raise ApprovalValidationError(f'{field} contains a control character')
    return value


def _validate_argv(argv: Sequence[str], *, field: str) -> tuple[str, ...]:
    if isinstance(argv, (str, bytes)) or not argv:
        raise ApprovalValidationError(f'{field} must be a non-empty argv vector')
    result = tuple(
        _validate_text(value, field=f'{field}[{index}]')
        for index, value in enumerate(argv)
    )
    executable = Path(result[0]).name
    if executable in {'sh', 'bash', 'dash', 'zsh', 'fish', 'ksh'}:
        raise ApprovalValidationError(
            f'{field} must disclose argv directly, not invoke a shell',
        )
    for value in result:
        if '$' in value or '`' in value or '<(' in value or '>(' in value:
            raise ApprovalValidationError(
                f'{field} contains an unexpanded shell substitution',
            )
        if value == '~' or value.startswith('~/'):
            raise ApprovalValidationError(
                f'{field} contains an unexpanded home-directory shortcut',
            )
    return result


def _validate_commands(
    commands: Sequence[Sequence[str]],
    *,
    field: str,
) -> tuple[tuple[str, ...], ...]:
    if isinstance(commands, (str, bytes)) or not commands:
        raise ApprovalValidationError(f'{field} must contain at least one command')
    return tuple(
        _validate_argv(command, field=f'{field}[{index}]')
        for index, command in enumerate(commands)
    )


def _unique_texts(values: Sequence[str], *, field: str) -> tuple[str, ...]:
    if isinstance(values, (str, bytes)):
        raise ApprovalValidationError(f'{field} must be a sequence of values')
    result = tuple(
        _validate_text(value, field=f'{field}[{index}]')
        for index, value in enumerate(values)
    )
    if len(result) != len(set(result)):
        raise ApprovalValidationError(f'{field} contains duplicate values')
    return result


@dataclass(frozen=True)
class ApprovalPacket:
    """Complete immutable intent shown before a paid or production action."""

    packet_id: str
    action: ApprovalAction
    argv: tuple[str, ...]
    byte_cap_bytes: int
    byte_cap_mib: Decimal
    request_limit: int
    retry_limit: int
    concurrency: int
    expected_duration_seconds: int
    affected_tables: tuple[str, ...]
    affected_files: tuple[str, ...]
    stop_conditions: tuple[str, ...]
    backup_commands: tuple[tuple[str, ...], ...]
    rollback_commands: tuple[tuple[str, ...], ...]

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            'packet_id',
            _validate_text(self.packet_id, field='packet_id'),
        )
        if self.action not in ('paid_proxy', 'production_write'):
            raise ApprovalValidationError(f'unsupported action: {self.action!r}')
        object.__setattr__(self, 'argv', _validate_argv(self.argv, field='argv'))

        if isinstance(self.byte_cap_bytes, bool):
            raise ApprovalValidationError('byte_cap_bytes must be an integer')
        try:
            cap_bytes = int(self.byte_cap_bytes)
        except (TypeError, ValueError, OverflowError) as exc:
            raise ApprovalValidationError(
                'byte_cap_bytes must be an integer',
            ) from exc
        if cap_bytes != self.byte_cap_bytes or cap_bytes < 0:
            raise ApprovalValidationError(
                'byte_cap_bytes must be a non-negative integer',
            )
        try:
            cap_mib = Decimal(str(self.byte_cap_mib))
        except (InvalidOperation, ValueError) as exc:
            raise ApprovalValidationError('byte_cap_mib is invalid') from exc
        if not cap_mib.is_finite() or cap_mib < 0:
            raise ApprovalValidationError('byte_cap_mib must be finite and non-negative')
        if cap_mib * MIB != cap_bytes:
            raise ApprovalValidationError(
                'byte_cap_bytes and byte_cap_mib describe different limits',
            )
        if self.action == 'paid_proxy' and cap_bytes == 0:
            raise ApprovalValidationError('paid proxy actions require a positive byte cap')
        object.__setattr__(self, 'byte_cap_bytes', cap_bytes)
        object.__setattr__(self, 'byte_cap_mib', cap_mib.normalize())

        integer_fields = {
            'request_limit': self.request_limit,
            'retry_limit': self.retry_limit,
            'concurrency': self.concurrency,
            'expected_duration_seconds': self.expected_duration_seconds,
        }
        for field, value in integer_fields.items():
            if isinstance(value, bool) or not isinstance(value, int):
                raise ApprovalValidationError(f'{field} must be an integer')
        if self.request_limit < 0:
            raise ApprovalValidationError('request_limit must be non-negative')
        if self.action == 'paid_proxy' and self.request_limit == 0:
            raise ApprovalValidationError(
                'paid proxy actions require a positive request limit',
            )
        if self.retry_limit < 0:
            raise ApprovalValidationError('retry_limit must be non-negative')
        if self.concurrency < 1:
            raise ApprovalValidationError('concurrency must be positive')
        if self.expected_duration_seconds < 1:
            raise ApprovalValidationError(
                'expected_duration_seconds must be positive',
            )

        tables = _unique_texts(self.affected_tables, field='affected_tables')
        files = _unique_texts(self.affected_files, field='affected_files')
        if not tables and not files:
            raise ApprovalValidationError(
                'at least one affected table or file must be declared',
            )
        object.__setattr__(self, 'affected_tables', tables)
        object.__setattr__(self, 'affected_files', files)
        stop_conditions = _unique_texts(
            self.stop_conditions,
            field='stop_conditions',
        )
        if not stop_conditions:
            raise ApprovalValidationError('stop_conditions cannot be empty')
        object.__setattr__(self, 'stop_conditions', stop_conditions)
        object.__setattr__(
            self,
            'backup_commands',
            _validate_commands(self.backup_commands, field='backup_commands'),
        )
        object.__setattr__(
            self,
            'rollback_commands',
            _validate_commands(self.rollback_commands, field='rollback_commands'),
        )

    def payload(self) -> dict[str, Any]:
        """Return the exact JSON-safe structure bound to operator approval."""

        return {
            'action': self.action,
            'affected_files': list(self.affected_files),
            'affected_tables': list(self.affected_tables),
            'argv': list(self.argv),
            'backup_commands': [list(command) for command in self.backup_commands],
            'byte_cap_bytes': self.byte_cap_bytes,
            'byte_cap_mib': format(self.byte_cap_mib, 'f'),
            'concurrency': self.concurrency,
            'expected_duration_seconds': self.expected_duration_seconds,
            'packet_id': self.packet_id,
            'request_limit': self.request_limit,
            'retry_limit': self.retry_limit,
            'rollback_commands': [
                list(command) for command in self.rollback_commands
            ],
            'stop_conditions': list(self.stop_conditions),
        }

    @property
    def canonical_json(self) -> str:
        return json.dumps(
            self.payload(),
            ensure_ascii=False,
            sort_keys=True,
            separators=(',', ':'),
        )

    @property
    def packet_hash(self) -> str:
        return hashlib.sha256(self.canonical_json.encode('utf-8')).hexdigest()


@dataclass(frozen=True)
class JournalRecord:
    """Persistent evidence for one packet's monotonic state transitions."""

    packet_hash: str
    packet_id: str
    action: ApprovalAction
    status: ApprovalStatus
    canonical_json: str
    issued_at: str
    expires_at: str
    approved_at: str | None = None
    consumed_at: str | None = None
    failed_at: str | None = None
    failure_reason: str | None = None

    def as_dict(self) -> dict[str, Any]:
        return dict(self.__dict__)

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> 'JournalRecord':
        return cls(**value)


Storage = MutableMapping[str, dict[str, Any]] | str | os.PathLike[str]


class ApprovalJournal:
    """One-shot journal backed by an injected mapping or an atomic JSON file."""

    def __init__(
        self,
        storage: Storage,
        *,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        if not isinstance(storage, (MutableMapping, str, os.PathLike)):
            raise TypeError('storage must be a mutable mapping or file path')
        self._mapping = storage if isinstance(storage, MutableMapping) else None
        self._path = None if self._mapping is not None else Path(storage)
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self._thread_lock = threading.RLock()

    def _now(self) -> datetime:
        return _utc(self._clock())

    @staticmethod
    def _decode_records(value: Any) -> dict[str, dict[str, Any]]:
        if not isinstance(value, dict):
            raise ApprovalStateError('approval journal must contain a JSON object')
        records: dict[str, dict[str, Any]] = {}
        for key, record in value.items():
            if not isinstance(key, str) or not isinstance(record, dict):
                raise ApprovalStateError('approval journal contains an invalid record')
            records[key] = dict(record)
        return records

    def _read_file_unlocked(self) -> dict[str, dict[str, Any]]:
        assert self._path is not None
        if not self._path.exists():
            return {}
        try:
            return self._decode_records(json.loads(self._path.read_text('utf-8')))
        except (OSError, json.JSONDecodeError) as exc:
            raise ApprovalStateError('approval journal file is unreadable') from exc

    def _write_file_unlocked(self, records: dict[str, dict[str, Any]]) -> None:
        assert self._path is not None
        self._path.parent.mkdir(parents=True, exist_ok=True)
        descriptor, temporary = tempfile.mkstemp(
            prefix=f'.{self._path.name}.',
            suffix='.tmp',
            dir=self._path.parent,
        )
        try:
            os.fchmod(descriptor, 0o600)
            with os.fdopen(descriptor, 'w', encoding='utf-8') as handle:
                json.dump(
                    records,
                    handle,
                    ensure_ascii=False,
                    sort_keys=True,
                    separators=(',', ':'),
                )
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary, self._path)
        except BaseException:
            try:
                os.close(descriptor)
            except OSError:
                pass
            try:
                os.unlink(temporary)
            except FileNotFoundError:
                pass
            raise

    def _mutate(
        self,
        operation: Callable[[dict[str, dict[str, Any]]], JournalRecord],
    ) -> JournalRecord:
        with self._thread_lock:
            if self._mapping is not None:
                records = self._decode_records(dict(self._mapping))
                result = operation(records)
                self._mapping.clear()
                self._mapping.update(records)
                return result

            assert self._path is not None
            self._path.parent.mkdir(parents=True, exist_ok=True)
            lock_path = self._path.with_name(f'.{self._path.name}.lock')
            with lock_path.open('a+', encoding='utf-8') as lock:
                fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
                records = self._read_file_unlocked()
                result = operation(records)
                self._write_file_unlocked(records)
                return result

    def _read(self) -> dict[str, dict[str, Any]]:
        with self._thread_lock:
            if self._mapping is not None:
                return self._decode_records(dict(self._mapping))
            assert self._path is not None
            self._path.parent.mkdir(parents=True, exist_ok=True)
            lock_path = self._path.with_name(f'.{self._path.name}.lock')
            with lock_path.open('a+', encoding='utf-8') as lock:
                fcntl.flock(lock.fileno(), fcntl.LOCK_SH)
                return self._read_file_unlocked()

    def get(self, packet_hash: str) -> JournalRecord:
        try:
            return JournalRecord.from_dict(self._read()[packet_hash])
        except KeyError as exc:
            raise ApprovalStateError('approval packet was not issued') from exc

    @staticmethod
    def _assert_presented_hash(
        packet: ApprovalPacket,
        presented_hash: str,
    ) -> None:
        if presented_hash != packet.packet_hash:
            raise ApprovalDriftError('presented hash does not match the packet')

    @staticmethod
    def _assert_exact(
        record: JournalRecord,
        packet: ApprovalPacket,
        presented_hash: str,
    ) -> None:
        ApprovalJournal._assert_presented_hash(packet, presented_hash)
        if record.packet_hash != presented_hash:
            raise ApprovalDriftError('journal hash does not match the packet')
        if record.packet_id != packet.packet_id:
            raise ApprovalDriftError('journal packet id does not match the packet')
        if record.canonical_json != packet.canonical_json:
            raise ApprovalDriftError('packet content changed after it was issued')

    @staticmethod
    def _assert_not_expired(record: JournalRecord, now: datetime) -> None:
        if now >= _parse_timestamp(record.expires_at):
            raise ApprovalExpiredError('approval packet has expired')

    def issue(
        self,
        packet: ApprovalPacket,
        *,
        expires_at: datetime,
    ) -> JournalRecord:
        now = self._now()
        expiry = _utc(expires_at)
        if expiry <= now:
            raise ApprovalExpiredError('approval expiry must be in the future')

        def operation(records: dict[str, dict[str, Any]]) -> JournalRecord:
            if packet.packet_hash in records:
                raise ApprovalStateError('approval packet hash cannot be reissued')
            if any(
                record.get('packet_id') == packet.packet_id
                for record in records.values()
            ):
                raise ApprovalStateError('approval packet id cannot be reused')
            result = JournalRecord(
                packet_hash=packet.packet_hash,
                packet_id=packet.packet_id,
                action=packet.action,
                status='issued',
                canonical_json=packet.canonical_json,
                issued_at=_timestamp(now),
                expires_at=_timestamp(expiry),
            )
            records[packet.packet_hash] = result.as_dict()
            return result

        return self._mutate(operation)

    def approve(
        self,
        packet: ApprovalPacket,
        *,
        presented_hash: str,
    ) -> JournalRecord:
        now = self._now()
        self._assert_presented_hash(packet, presented_hash)

        def operation(records: dict[str, dict[str, Any]]) -> JournalRecord:
            try:
                current = JournalRecord.from_dict(records[presented_hash])
            except KeyError as exc:
                raise ApprovalStateError('approval packet was not issued') from exc
            self._assert_exact(current, packet, presented_hash)
            self._assert_not_expired(current, now)
            if current.status != 'issued':
                raise ApprovalStateError(
                    f'cannot approve packet in {current.status!r} state',
                )
            result = replace(
                current,
                status='approved',
                approved_at=_timestamp(now),
            )
            records[presented_hash] = result.as_dict()
            return result

        return self._mutate(operation)

    def consume(
        self,
        packet: ApprovalPacket,
        *,
        presented_hash: str,
        execution_argv: Sequence[str],
    ) -> JournalRecord:
        """Consume approval once after checking the exact command to be run."""

        now = self._now()
        command = _validate_argv(execution_argv, field='execution_argv')
        self._assert_presented_hash(packet, presented_hash)

        def operation(records: dict[str, dict[str, Any]]) -> JournalRecord:
            try:
                current = JournalRecord.from_dict(records[presented_hash])
            except KeyError as exc:
                raise ApprovalStateError('approval packet was not issued') from exc
            self._assert_exact(current, packet, presented_hash)
            self._assert_not_expired(current, now)
            if current.status != 'approved':
                raise ApprovalStateError(
                    f'cannot consume packet in {current.status!r} state',
                )
            if command != packet.argv:
                raise ApprovalDriftError(
                    'execution argv differs from the approved command',
                )
            result = replace(
                current,
                status='consumed',
                consumed_at=_timestamp(now),
            )
            records[presented_hash] = result.as_dict()
            return result

        return self._mutate(operation)

    def fail(
        self,
        packet: ApprovalPacket,
        *,
        presented_hash: str,
        reason: str,
    ) -> JournalRecord:
        """Close a packet permanently, including after a failed command attempt."""

        now = self._now()
        failure_reason = _validate_text(reason, field='reason')
        self._assert_presented_hash(packet, presented_hash)

        def operation(records: dict[str, dict[str, Any]]) -> JournalRecord:
            try:
                current = JournalRecord.from_dict(records[presented_hash])
            except KeyError as exc:
                raise ApprovalStateError('approval packet was not issued') from exc
            self._assert_exact(current, packet, presented_hash)
            if current.status == 'failed':
                raise ApprovalStateError('failed approval packet cannot be reused')
            result = replace(
                current,
                status='failed',
                failed_at=_timestamp(now),
                failure_reason=failure_reason,
            )
            records[presented_hash] = result.as_dict()
            return result

        return self._mutate(operation)


def _coerce_timestamp(value: Any, *, field: str) -> datetime:
    if isinstance(value, datetime):
        return _utc(value)
    if isinstance(value, str):
        text = _validate_text(value, field=field)
        try:
            parsed = datetime.fromisoformat(text.replace('Z', '+00:00'))
        except ValueError as exc:
            raise ApprovalValidationError(
                f'{field} is not a valid timestamp',
            ) from exc
        # A naive string would silently mean the parsing host's local zone and
        # make the policy hash depend on it; _utc rejects it before astimezone.
        return _utc(parsed)
    raise ApprovalValidationError(f'{field} must be a timestamp')


def _validate_cap(value: Any, *, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ApprovalValidationError(f'{field} must be an integer')
    if value < 0:
        raise ApprovalValidationError(f'{field} must be non-negative')
    return value


@dataclass(frozen=True)
class StandingPolicyBudget:
    """Exact per-action caps a standing policy binds an operator's name to."""

    byte_cap_bytes: int
    request_limit: int
    retry_limit: int
    concurrency: int

    def __post_init__(self) -> None:
        for field in ('byte_cap_bytes', 'request_limit', 'retry_limit'):
            _validate_cap(getattr(self, field), field=field)
        if (
            isinstance(self.concurrency, bool)
            or not isinstance(self.concurrency, int)
            or self.concurrency < 1
        ):
            raise ApprovalValidationError('concurrency must be a positive integer')

    def payload(self) -> dict[str, Any]:
        return {
            'byte_cap_bytes': self.byte_cap_bytes,
            'concurrency': self.concurrency,
            'request_limit': self.request_limit,
            'retry_limit': self.retry_limit,
        }


@dataclass(frozen=True)
class StandingPolicyScaling:
    """How a standing paid budget grows with the work it covers (#1391).

    The ``paid_proxy`` caps stay the floors.  A DAG whose work is known only
    at run time (the registry discovery: competitions of the last canonical
    snapshot, configured country pages, canonical second-profile requests)
    derives its exact caps from these committed factors instead of one fixed
    number.
    """

    request_multiplier: float
    seed_pages: int
    full_requests_per_competition: int
    daily_requests_per_competition: int
    retry_share: float
    provider_bytes_per_request: int
    # Committed full-mode lower bounds (#2145, owner authorization
    # 2026-11-07, extended 2026-11-10): replay of the actual listings
    # measured 2041 candidates, 486 valid listing documents + 26 listing
    # errors = 512 outcomes and 609 canonical second-profile requests, so a
    # full crawl never sizes below that work.  Daily sizing is unaffected.
    full_min_competitions: int
    full_listing_pages: int
    full_canonical_profile_requests: int

    def __post_init__(self) -> None:
        for field in ('request_multiplier', 'retry_share'):
            value = getattr(self, field)
            if (
                isinstance(value, bool)
                or not isinstance(value, (int, float))
                or not value > 0
            ):
                raise ApprovalValidationError(f'{field} must be positive')
        for field in (
            'seed_pages',
            'full_requests_per_competition',
            'daily_requests_per_competition',
            'provider_bytes_per_request',
        ):
            value = getattr(self, field)
            if isinstance(value, bool) or not isinstance(value, int) or value < 1:
                raise ApprovalValidationError(
                    f'{field} must be a positive integer'
                )
        for field in ('full_min_competitions', 'full_listing_pages',
                      'full_canonical_profile_requests'):
            value = getattr(self, field)
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                raise ApprovalValidationError(
                    f'{field} must be a non-negative integer'
                )

    def payload(self) -> dict[str, Any]:
        return {
            'daily_requests_per_competition': self.daily_requests_per_competition,
            'full_canonical_profile_requests': self.full_canonical_profile_requests,
            'full_listing_pages': self.full_listing_pages,
            'full_min_competitions': self.full_min_competitions,
            'full_requests_per_competition': self.full_requests_per_competition,
            'provider_bytes_per_request': self.provider_bytes_per_request,
            'request_multiplier': self.request_multiplier,
            'retry_share': self.retry_share,
            'seed_pages': self.seed_pages,
        }


@dataclass(frozen=True)
class StandingPolicy:
    """A named, expiring approval that stands for scheduled runs of one DAG."""

    policy_version: int
    dag_id: str
    approved_by: str
    approved_at: datetime
    expires_at: datetime
    paid_proxy: StandingPolicyBudget
    production_write: StandingPolicyBudget
    allowed_write_tables: tuple[str, ...]
    # Optional: absent keeps the fixed caps (and the policy hash) unchanged.
    scaling: StandingPolicyScaling | None = None

    def __post_init__(self) -> None:
        if (
            isinstance(self.policy_version, bool)
            or not isinstance(self.policy_version, int)
            or self.policy_version < 1
        ):
            raise ApprovalValidationError(
                'policy_version must be a positive integer',
            )
        object.__setattr__(
            self, 'dag_id', _validate_text(self.dag_id, field='dag_id'),
        )
        object.__setattr__(
            self,
            'approved_by',
            _validate_text(self.approved_by, field='approved_by'),
        )
        approved_at = _coerce_timestamp(self.approved_at, field='approved_at')
        expires_at = _coerce_timestamp(self.expires_at, field='expires_at')
        if expires_at <= approved_at:
            raise ApprovalValidationError('expires_at must be after approved_at')
        object.__setattr__(self, 'approved_at', approved_at)
        object.__setattr__(self, 'expires_at', expires_at)
        for field in ('paid_proxy', 'production_write'):
            value = getattr(self, field)
            if isinstance(value, Mapping):
                try:
                    value = StandingPolicyBudget(**value)
                except TypeError as exc:
                    raise ApprovalValidationError(
                        f'{field} budget is invalid',
                    ) from exc
            if not isinstance(value, StandingPolicyBudget):
                raise ApprovalValidationError(f'{field} budget is invalid')
            object.__setattr__(self, field, value)
        if self.paid_proxy.byte_cap_bytes == 0:
            raise ApprovalValidationError(
                'paid_proxy standing budget requires a positive byte cap',
            )
        if self.paid_proxy.request_limit == 0:
            raise ApprovalValidationError(
                'paid_proxy standing budget requires a positive request limit',
            )
        write = self.production_write
        if (
            write.byte_cap_bytes != 0
            or write.request_limit != 0
            or write.retry_limit != 0
        ):
            raise ApprovalValidationError(
                'production_write standing budgets must be zero',
            )
        tables = _unique_texts(
            self.allowed_write_tables, field='allowed_write_tables',
        )
        if not tables:
            raise ApprovalValidationError('allowed_write_tables cannot be empty')
        object.__setattr__(self, 'allowed_write_tables', tables)
        if isinstance(self.scaling, Mapping):
            try:
                object.__setattr__(
                    self, 'scaling', StandingPolicyScaling(**self.scaling),
                )
            except TypeError as exc:
                raise ApprovalValidationError('scaling is invalid') from exc
        if self.scaling is not None and not isinstance(
            self.scaling, StandingPolicyScaling,
        ):
            raise ApprovalValidationError('scaling is invalid')

    def payload(self) -> dict[str, Any]:
        """Return the exact JSON-safe structure bound to operator approval."""

        payload = {
            'allowed_write_tables': list(self.allowed_write_tables),
            'approved_at': _timestamp(self.approved_at),
            'approved_by': self.approved_by,
            'dag_id': self.dag_id,
            'expires_at': _timestamp(self.expires_at),
            'paid_proxy': self.paid_proxy.payload(),
            'policy_version': self.policy_version,
            'production_write': self.production_write.payload(),
        }
        if self.scaling is not None:
            payload['scaling'] = self.scaling.payload()
        return payload

    @property
    def canonical_json(self) -> str:
        return json.dumps(
            self.payload(),
            ensure_ascii=False,
            sort_keys=True,
            separators=(',', ':'),
        )

    @property
    def policy_hash(self) -> str:
        return hashlib.sha256(self.canonical_json.encode('utf-8')).hexdigest()

    def assert_not_expired(self, now: datetime) -> None:
        if _utc(now) >= self.expires_at:
            raise ApprovalExpiredError('standing approval policy has expired')


def load_standing_policy(path: str | os.PathLike[str]) -> StandingPolicy:
    """Load one standing policy file, failing closed on any defect."""

    try:
        raw = Path(path).read_text('utf-8')
    except OSError as exc:
        raise ApprovalStateError(
            f'standing policy file is unreadable: {path}',
        ) from exc
    try:
        value = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise ApprovalStateError(
            f'standing policy file is not valid JSON: {path}',
        ) from exc
    if not isinstance(value, dict):
        raise ApprovalStateError(
            f'standing policy file must contain a JSON object: {path}',
        )
    try:
        return StandingPolicy(**value)
    except TypeError as exc:
        raise ApprovalValidationError(
            'standing policy fields do not match the schema',
        ) from exc


DAILY_REFRESH_DAG_ID = 'dag_ingest_transfermarkt'
DEFAULT_STANDING_POLICY_PATH = (
    Path(__file__).resolve().parents[1]
    / 'configs'
    / 'transfermarkt'
    / 'standing_approval_policy.json'
)


def required_daily_refresh_tables() -> frozenset[str]:
    """Return the Bronze and ops tables written by daily_refresh."""
    from scrapers.transfermarkt.careers_replay import CAREER_REPLAY_TABLES

    return frozenset(
        {f'iceberg.bronze.{table}' for table in CAREER_REPLAY_TABLES.values()}
        | {'iceberg.ops.transfermarkt_core_receipts_v1'}
    )


def validate_daily_refresh_standing_policy(
    *,
    now: datetime | None = None,
    policy_path: Path | None = None,
) -> StandingPolicy:
    """Validate flag, DAG binding, expiry, and allowed tables for daily_refresh."""
    if os.getenv('TM_STANDING_POLICY_ENABLED', '').strip().lower() != 'true':
        raise ValueError('Scheduled Transfermarkt Bronze writes are disabled')
    raw_path = os.getenv('TM_STANDING_POLICY_PATH', '').strip()
    resolved = (
        policy_path
        or (Path(raw_path) if raw_path else DEFAULT_STANDING_POLICY_PATH)
    )
    policy = load_standing_policy(resolved)
    if policy.dag_id != DAILY_REFRESH_DAG_ID:
        raise ValueError(
            f'Standing policy dag_id mismatch: expected {DAILY_REFRESH_DAG_ID!r}, '
            f'got {policy.dag_id!r}'
        )
    policy.assert_not_expired(now or datetime.now(timezone.utc))
    missing = sorted(
        required_daily_refresh_tables() - set(policy.allowed_write_tables)
    )
    if missing:
        raise ValueError(
            'Standing policy is missing required daily_refresh tables: '
            + ', '.join(missing)
        )
    return policy
