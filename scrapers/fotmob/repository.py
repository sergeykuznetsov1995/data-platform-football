"""Canonical Iceberg persistence for the FotMob ingestion pipeline.

The legacy scraper writes nine convenient, but partly season-mislabelled,
tables directly.  The native pipeline keeps source identity intact and uses an
append-only manifest as its logical commit point:

* every physical row carries a deterministic ``_target_batch_id``;
* a successful manifest is appended only after all rows for the target were
  written;
* zero-row, not-available and excluded targets are explicit manifest states;
* raw object identity and transport counters travel with every commit.

This module intentionally contains no FotMob parsing or HTTP code.  It accepts
plain row mappings, which makes raw replay and unit testing deterministic.
"""

from __future__ import annotations

import hashlib
import json
import logging
import math
import random
import sys
import time
from contextlib import contextmanager, nullcontext
from dataclasses import asdict, dataclass, field, is_dataclass, replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from enum import Enum
from functools import reduce
from itertools import islice
from typing import (
    Any,
    Callable,
    ContextManager,
    Iterable,
    Iterator,
    Mapping,
    Optional,
    Protocol,
    Sequence,
)

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc

from scrapers.base.iceberg_writer import IcebergWriter
from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter
from scrapers.fotmob.domain import (
    CompetitionScopeEvidence,
    ProbeStatus,
    ScopeDecision,
)
from scrapers.fotmob.match_refresh import match_time, source_observed_at
from scrapers.fotmob.planner import ScopeAttemptState
from scrapers.fotmob.heatmap_collector import HEATMAP_COLLECTOR_RETRY_COOLDOWN
from scrapers.fotmob.player_collector import PLAYER_COLLECTOR_NOT_AVAILABLE_COOLDOWN
from scrapers.fotmob.row_identity import OBSERVATION_COLUMNS, multiset_signature, row_multiset


logger = logging.getLogger(__name__)

PARSER_VERSION = "fotmob-native-v2"
# Planner/completion reads intentionally ignore v1 so every scope is reparsed.
# Current views alone retain v1 as a rolling-deploy last-good fallback until a
# successful v2 replacement or an explicit v2 tombstone exists.
LEGACY_PARSER_VERSION = "fotmob-native-v1"
MANIFEST_TABLE = "fotmob_ingest_manifest"
SCOPE_OBSERVATIONS_TABLE = "fotmob_competition_scope_observations"

SCOPE_ATTEMPT_OUTCOMES = frozenset(
    {"success", "retryable", "terminal", "source_gap", "deferred"}
)

# Оптимистическая конкуренция Iceberg на пути записи FotMob (#1199).
#
# Единственность писателя держит advisory-замок (B7), но он защищает только от
# ВТОРОГО FotMob: bronze-таблицы общие, и любой другой писатель в тот же снимок
# отправляет наш коммит в ICEBERG_COMMIT_ERROR. Без ретрая проигравший теряет
# цель целиком и молча — ровно то, что делает кампанию истории рядом с волной
# контура недопустимой.
#
# Ретрай живёт на уровне flush(), а НЕ вокруг одной физической записи, и это
# принципиально. Конфликт коммита не доказывает, что ничего не записалось:
# staged-путь общего писателя коммитит INSERT в цель и только потом удаляет
# временный стейдж, поэтому распознаваемый конфликт может прилететь уже ПОСЛЕ
# того, как строки стали видны, — повтор такой записи задвоил бы цель. flush()
# начинается со сверки `_reconcile_pending_table` / `_reconcile_pending_manifest`,
# которая считает уже сохранённые строки по детерминированному
# `_target_batch_id` и снимает подтверждённые пакеты с буфера (а при частичном
# совпадении падает закрыто). Повторяя именно flush(), мы переиспользуем этот
# готовый механизм exactly-once вместо того, чтобы предполагать недоказуемое.
# Отпечаток строки манифеста включает скоуп наблюдения, а точный дубль в буфере
# схлопывается вместо отказа: сверка обязана ронять волну только на настоящей
# половинной пачке, а не на двух скоупах одной глобальной цели (#1255).
#
# Неблокированный путь `commit()` при batch_size<=1 пишет без буфера и сверки —
# он ретраем НЕ прикрыт сознательно. Боевые раны идут с `--commit-batch-size 50`,
# то есть через flush().
#
# Ретрай в FotMob, а не в общем `scrapers/base/trino_manager.py`, потому что тот
# файл входит в опечатанный список WhoScored (`EXPECTED_RUNTIME_FILES`), и правка
# там требует ротации чужого доверенного корня.
#
# Расписание пауз при пяти попытках: 0,5 / 1 / 2 / 4 с плюс джиттер до 0,5 с
# (после пятой попытки ошибка пробрасывается, поэтому потолок ниже нужен только
# как ограничитель роста, если число попыток поднимут).
_COMMIT_CONFLICT_RETRIES = 5
_COMMIT_CONFLICT_BASE_DELAY = 0.5
_COMMIT_CONFLICT_MAX_DELAY = 8.0

_SCOPE_EVIDENCE_FIELDS = (
    "competition_id",
    "catalog_name",
    "profile_name",
    "source_gender",
    "source_age_group",
    "source_type",
    "probe_status",
    "decision",
    "reason",
    "policy_rule",
    "classifier_version",
    "profile_target_key",
    "profile_content_hash",
    "catalog_fingerprint",
    "authoritative_miss_count",
    "probe_attempt_count",
    "next_probe_at",
    "observed_at",
)


class ManifestStatus(str, Enum):
    """Exhaustive terminal/non-terminal result of one source target."""

    SUCCESS = "success"
    NOT_MODIFIED = "not_modified"
    NOT_AVAILABLE = "not_available"
    RETRYABLE_FAILURE = "retryable_failure"
    TERMINAL_FAILURE = "terminal_failure"
    EXCLUDED = "excluded"
    REVIEW_REQUIRED = "review_required"
    SCHEMA_DRIFT = "schema_drift"
    INTERRUPTED = "interrupted"


SUCCESS_STATES = frozenset(
    {ManifestStatus.SUCCESS.value, ManifestStatus.NOT_MODIFIED.value}
)
# Only these states supersede a previously published entity observation.  A
# retryable/terminal infrastructure or parse failure must leave the last good
# snapshot visible, while an entity-specific NOT_AVAILABLE is a tombstone.
TERMINAL_OBSERVATION_STATES = frozenset(
    {*SUCCESS_STATES, ManifestStatus.NOT_AVAILABLE.value}
)
# The exhaustive scheduler journal, failures included: latest_entity_attempt
# answers backoff/cooldown decisions from it, not just from publishable states.
ALL_MANIFEST_STATUSES = frozenset({status.value for status in ManifestStatus})


class RepositoryWriter(Protocol):
    def write_dataframe(
        self,
        df: pd.DataFrame,
        database: str,
        table: str,
        partition_spec: Optional[list[tuple[str, str]]] = None,
        mode: str = "append",
        add_metadata: bool = True,
        source: Optional[str] = None,
        delete_filter: Optional[str] = None,
        merge_keys: Optional[Sequence[str]] = None,
    ) -> str: ...


def utc_now() -> datetime:
    """Return a timezone-naive UTC timestamp accepted by Trino/Iceberg."""

    return datetime.now(timezone.utc).replace(tzinfo=None)


def _evidence_datetime(value: Any) -> Optional[datetime]:
    if value is None:
        return None
    if isinstance(value, datetime):
        parsed = value
    else:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if parsed.tzinfo is not None:
        parsed = parsed.astimezone(timezone.utc).replace(tzinfo=None)
    return parsed


def _scope_evidence_from_row(
    row: Mapping[str, Any],
) -> CompetitionScopeEvidence:
    def enum_value(value: Any) -> str:
        return str(value.value if isinstance(value, Enum) else value)

    observed_at = _evidence_datetime(row.get("observed_at"))
    if observed_at is None:
        raise ValueError("scope evidence observed_at is required")
    return CompetitionScopeEvidence(
        competition_id=int(row["competition_id"]),
        catalog_name=str(row.get("catalog_name") or ""),
        profile_name=(
            str(row["profile_name"]) if row.get("profile_name") is not None else None
        ),
        source_gender=(
            str(row["source_gender"])
            if row.get("source_gender") is not None
            else None
        ),
        source_age_group=(
            str(row["source_age_group"])
            if row.get("source_age_group") is not None
            else None
        ),
        source_type=(
            str(row["source_type"]) if row.get("source_type") is not None else None
        ),
        probe_status=ProbeStatus(enum_value(row["probe_status"])),
        decision=ScopeDecision(enum_value(row["decision"])),
        reason=str(row.get("reason") or ""),
        policy_rule=str(row.get("policy_rule") or ""),
        classifier_version=str(row.get("classifier_version") or ""),
        profile_target_key=(
            str(row["profile_target_key"])
            if row.get("profile_target_key") is not None
            else None
        ),
        profile_content_hash=(
            str(row["profile_content_hash"])
            if row.get("profile_content_hash") is not None
            else None
        ),
        catalog_fingerprint=str(row.get("catalog_fingerprint") or ""),
        authoritative_miss_count=int(row.get("authoritative_miss_count") or 0),
        probe_attempt_count=(
            int(row["probe_attempt_count"])
            if row.get("probe_attempt_count") is not None
            else None
        ),
        next_probe_at=_evidence_datetime(row.get("next_probe_at")),
        observed_at=observed_at,
    )


def _json_default(value: Any) -> Any:
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, datetime):
        return value.isoformat()
    if is_dataclass(value):
        return asdict(value)
    raise TypeError(f"not JSON serializable: {type(value).__name__}")


class JsonText(str):
    """Already encoded JSON, distinguished from a source string value.

    Kept through the repository's two normalization passes. Callers supplying
    pre-encoded JSON must use stable_json instead of an unmarked string.
    """


def _sanitize_json_floats(value: Any) -> Any:
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, Mapping):
        return {k: _sanitize_json_floats(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_sanitize_json_floats(item) for item in value]
    if isinstance(value, tuple):
        return [_sanitize_json_floats(item) for item in value]
    if is_dataclass(value):
        return _sanitize_json_floats(asdict(value))
    return value


def stable_json(value: Any) -> JsonText:
    """Serialize nested source values without lossy coercion or NaN/Infinity tokens."""

    return JsonText(json.dumps(
        _sanitize_json_floats(value),
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=_json_default,
        allow_nan=False,
    ))


def _scope_attempt_target_key(
    competition_id: int, source_season_key: str, plan_signature: str
) -> str:
    material = stable_json(
        {
            "competition_id": int(competition_id),
            "source_season_key": str(source_season_key),
            "plan_signature": str(plan_signature),
            "target_type": "scope_attempt",
        }
    ).encode("utf-8")
    return hashlib.sha256(material).hexdigest()


def _scope_source_gap_records(
    rows: Iterable[Mapping[str, Any]], plan_signature: str, parser_version: str,
) -> dict[tuple[int, str], dict[str, Any]]:
    """Decode explicit gap markers separately from full coverage successes."""
    output: dict[tuple[int, str], dict[str, Any]] = {}
    for row in rows:
        if (
            row.get("target_type") != "scope_source_gap"
            or row.get("entity_id") != plan_signature
            or row.get("parser_version") != parser_version
            or row.get("status") != ManifestStatus.NOT_AVAILABLE.value
        ):
            continue
        try:
            raw = row.get("capabilities_json")
            values = json.loads(raw) if isinstance(raw, str) else dict(raw or {})
            completed = _evidence_datetime(row.get("completed_at"))
            identity = (int(row["competition_id"]), str(row["source_season_key"]))
            proofs = values.get("source_gap_matches")
            if (
                completed is None or not identity[1]
                or values.get("plan_signature") != plan_signature
                or values.get("outcome") != "source_gap"
                or not isinstance(proofs, list) or not proofs
                or any(not isinstance(proof, Mapping) or any(
                    not proof.get(key) for key in
                    ("match_id", "target_key", "raw_uri", "content_hash", "run_id", "observed_at")
                ) or proof.get("reason") != "source_data_not_found" for proof in proofs)
            ):
                continue
            expected = values.get("match_ids")
            available = values.get("available_match_ids")
            if not isinstance(expected, list) or not isinstance(available, list):
                continue
            missing = [proof["match_id"] for proof in proofs]
            if (
                len(set(expected)) != len(expected)
                or len(set(available)) != len(available)
                or len(set(missing)) != len(missing)
                or set(available) & set(missing)
                or set(available) | set(missing) != set(expected)
            ):
                continue
            record = {**values, "completed_at": completed, "run_id": row.get("run_id")}
            if identity not in output or completed >= output[identity]["completed_at"]:
                output[identity] = record
        except (KeyError, TypeError, ValueError, json.JSONDecodeError):
            continue
    return output


def _scope_attempt_state_from_values(
    *,
    competition_id: Any,
    source_season_key: Any,
    plan_signature: Any,
    completed_at: Any,
    retry_after: Any,
    capabilities: Any,
) -> Optional[ScopeAttemptState]:
    try:
        values = (
            json.loads(capabilities)
            if isinstance(capabilities, str)
            else dict(capabilities or {})
        )
        last_attempt_at = _evidence_datetime(
            values.get("last_attempt_at") or completed_at
        )
        if last_attempt_at is None:
            return None
        next_retry_at = _evidence_datetime(
            values.get("next_retry_at") or retry_after
        )
        return ScopeAttemptState(
            competition_id=int(competition_id),
            source_season_key=str(source_season_key),
            plan_signature=str(plan_signature),
            attempt_count=int(values["attempt_count"]),
            last_attempt_at=last_attempt_at,
            next_retry_at=next_retry_at,
            outcome=str(values["outcome"]),
            reason=str(values.get("reason") or ""),
            attempt_identities=tuple(
                str(value) for value in values.get("attempt_identities") or ()
            ),
        )
    except (KeyError, TypeError, ValueError, json.JSONDecodeError):
        return None


def _scope_attempt_commit(
    *,
    run_id: str,
    competition_id: int,
    source_season_key: str,
    plan_signature: str,
    attempt_count: int,
    outcome: str,
    reason: str,
    last_attempt_at: Optional[datetime],
    next_retry_at: Optional[datetime],
    attempt_identities: Iterable[str],
) -> tuple[TargetCommit, ScopeAttemptState]:
    # Defined below TargetCommit at runtime; annotations are postponed.
    normalized_outcome = str(outcome).strip().casefold()
    if normalized_outcome not in SCOPE_ATTEMPT_OUTCOMES:
        raise ValueError(f"unsupported scope attempt outcome: {outcome!r}")
    signature = str(plan_signature).strip()
    season = str(source_season_key)
    normalized_reason = str(reason).strip()
    if not signature or not season or not normalized_reason:
        raise ValueError("scope attempt signature, season, and reason are required")
    if type(competition_id) is not int or competition_id <= 0:
        raise ValueError("scope attempt competition ID must be positive")
    if int(attempt_count) <= 0:
        raise ValueError("scope attempt count must be positive")
    attempted_at = _evidence_datetime(last_attempt_at) or utc_now()
    due_at = _evidence_datetime(next_retry_at)
    if normalized_outcome in {"retryable", "deferred"} and due_at is None:
        raise ValueError(f"{normalized_outcome} scope attempt requires next_retry_at")
    # Вызывающий отсчитывает бэкофф от НАЧАЛА работы над скоупом, а попытка
    # фиксируется в её конце: скоуп, работавший дольше собственного окна повтора
    # (сотни игроков за часы), приносил next_retry_at в прошлом и краснил приёмку
    # каталога («next_retry_at must follow its attempt»). Ожидание в этом случае
    # уже отбыто самой попыткой — повтор доступен со следующей полосы.
    if due_at is not None and due_at <= attempted_at:
        due_at = attempted_at + timedelta(seconds=1)
    identities = tuple(dict.fromkeys(str(value).strip() for value in attempt_identities))
    if any(not value for value in identities):
        raise ValueError("scope attempt identities must not be empty")
    if normalized_outcome == "source_gap" and len(identities) < 2:
        raise ValueError("source_gap requires two distinct attempt identities")
    state = ScopeAttemptState(
        competition_id=competition_id,
        source_season_key=season,
        plan_signature=signature,
        attempt_count=int(attempt_count),
        last_attempt_at=attempted_at,
        next_retry_at=due_at,
        outcome=normalized_outcome,
        reason=normalized_reason,
        attempt_identities=identities,
    )
    capabilities = {
        "plan_signature": signature,
        "attempt_count": state.attempt_count,
        "last_attempt_at": attempted_at.isoformat(),
        "next_retry_at": due_at.isoformat() if due_at else None,
        "outcome": normalized_outcome,
        "reason": normalized_reason,
        "attempt_identities": list(identities),
        "run_id": str(run_id),
    }
    status = {
        "success": ManifestStatus.SUCCESS,
        "retryable": ManifestStatus.RETRYABLE_FAILURE,
        "deferred": ManifestStatus.RETRYABLE_FAILURE,
        "terminal": ManifestStatus.TERMINAL_FAILURE,
        "source_gap": ManifestStatus.NOT_AVAILABLE,
    }[normalized_outcome]
    rendered = stable_json(capabilities)
    commit = TargetCommit(
        run_id=str(run_id),
        target_type="scope_attempt",
        target_key=_scope_attempt_target_key(competition_id, season, signature),
        status=status,
        competition_id=str(competition_id),
        source_season_key=season,
        entity_id=signature,
        content_hash=hashlib.sha256(rendered.encode("utf-8")).hexdigest(),
        observation_id=str(run_id),
        capabilities=capabilities,
        error_code=(None if normalized_outcome == "success" else normalized_outcome),
        error=(None if normalized_outcome == "success" else normalized_reason),
        retry_after=due_at,
        completed_at=attempted_at,
    )
    return commit, state


def deterministic_target_batch_id(
    target_key: str,
    content_hash: Optional[str],
    parser_version: str = PARSER_VERSION,
    observation_identity: Optional[str] = None,
) -> str:
    """Stable identity for idempotent replay of one logical observation.

    Most targets use content identity alone. Catalog discovery is different:
    two validated observations of unchanged bytes are two tombstone-policy
    snapshots, so callers provide a stable run/observation identity as well.
    """

    material = (
        f"{str(target_key).strip()}\0{content_hash or 'no-content'}\0"
        f"{parser_version}\0{observation_identity or 'content-observation'}"
    ).encode("utf-8")
    return "fm1-" + hashlib.sha256(material).hexdigest()


_NON_FINITE_STRINGS = frozenset({"Infinity", "-Infinity", "NaN"})


def _scalar(value: Any) -> Any:
    """Make arbitrary parser values safe for an Arrow dataframe column.

    Canonical parsers expose nested source fragments in explicit ``*_json``
    columns.  This defensive conversion also prevents a future mixed
    int/dict value from reproducing the player-details Arrow failure that the
    legacy runner used to hide.
    """

    if isinstance(value, Enum):
        return value.value
    if is_dataclass(value):
        return stable_json(asdict(value))
    if isinstance(value, (dict, list, tuple, set)):
        return stable_json(value)
    if isinstance(value, datetime) and value.tzinfo is not None:
        return value.astimezone(timezone.utc).replace(tzinfo=None)
    # #1384: the source sends .NET/JSON-extension non-finite tokens ("Infinity"
    # in leaderboard StatValue); the strict bronze DOUBLE guard rejects them.
    # The raw payload keeps the original value, so the typed row stores NULL.
    if isinstance(value, (float, np.floating)) and not math.isfinite(value):
        return None
    if isinstance(value, Decimal) and not value.is_finite():
        return None
    if isinstance(value, str) and value.strip() in _NON_FINITE_STRINGS:
        return None
    return value


# Field-inventory rows carry no target identity: every match of a season emits
# the same ~600 (target_type, competition, season, json_path, disposition) rows.
# Fifty buffered targets therefore staged ~30k rows of which ~600 were distinct,
# and that single table accounted for most of the run's Trino statements (#930).
DEDUP_KEYS: dict[str, tuple[str, ...]] = {
    "fotmob_field_inventory": (
        "target_type",
        "competition_id",
        "source_season_key",
        "json_path",
        "disposition",
    ),
}

# Player inventory keys carry no scope columns, so one preload would pull the
# whole ~3.8M-key population for rows the run-level dedup already collapses.
INVENTORY_PRELOAD_SKIP: frozenset[str] = frozenset({"player"})
# A single season can have thousands of inventory keys under the same parser.
DISCOVERY_INVENTORY_SCOPES = 6


def _inventory_sql_values(value: str) -> tuple[str, ...]:
    escaped = value.replace("'", "''")
    # Older pandas frames stored numeric scopes as VARCHARs ending in ".0".
    return (f"'{escaped}'", f"'{escaped}.0'") if value.isdigit() else (f"'{escaped}'",)


def _inventory_filter_values(value: str) -> list[str]:
    return [value, f"{value}.0"] if value.isdigit() else [value]


def _balanced_and(terms: Sequence[Any]) -> Any:
    from pyiceberg.expressions import And

    if len(terms) == 1:
        return terms[0]
    mid = len(terms) // 2
    return And(_balanced_and(terms[:mid]), _balanced_and(terms[mid:]))


def _balanced_or(terms: Sequence[Any]) -> Any:
    from pyiceberg.expressions import Or

    if len(terms) == 1:
        return terms[0]
    mid = len(terms) // 2
    return Or(_balanced_or(terms[:mid]), _balanced_or(terms[mid:]))


def _dedup_key_value(value: Any) -> Optional[str]:
    """Normalize a dedup key value to its canonical string spelling.

    Live rows carry ints while the table column is VARCHAR holding both '53'
    and '53.0' spellings (pandas floats int columns in frames that mix scoped
    and scope-less rows); comparing un-normalized values would silently never
    match across that boundary.
    """

    if value is None:
        return None
    text = str(value)
    if text.endswith(".0") and text[:-2].isdigit():
        text = text[:-2]
    return text


SOURCE_OBSERVATION_ORDER = """
                                       COALESCE(
                                           TRY(CAST(from_iso8601_timestamp(
                                               json_extract_scalar(capabilities_json,
                                                   '$.source_observed_at')
                                           ) AS TIMESTAMP(6))), fetched_at, completed_at
                                       ) DESC,
                        """


def _canonical_time_key(value: Any) -> str:
    if value is None or value == "":
        return ""
    try:
        parsed = _evidence_datetime(value)
    except (TypeError, ValueError):
        return str(value)
    if parsed is None:
        return ""
    return parsed.isoformat(sep=" ", timespec="microseconds")


def _source_order_key(view: Mapping[str, Any]) -> str:
    capabilities = view.get("capabilities_json") or {}
    if isinstance(capabilities, str):
        try:
            capabilities = json.loads(capabilities)
        except (ValueError, TypeError):
            capabilities = {}
    try:
        observed = _evidence_datetime(capabilities.get("source_observed_at"))
    except (ValueError, TypeError):
        observed = None
    fetched = _evidence_datetime(view.get("fetched_at"))
    return _canonical_time_key(observed or fetched or _evidence_datetime(view.get("completed_at")))


def _completed_at_key(view: Mapping[str, Any]) -> str:
    """Order manifest views by completion time without assuming a dtype."""

    return _canonical_time_key(view.get("completed_at"))


def _latest_discovery_times(rows: Iterable[tuple[str, Any]]) -> dict[int, datetime]:
    times: dict[int, datetime] = {}
    for entity_id, completed_at in rows:
        timestamp = match_time(completed_at)
        if timestamp is not None:
            competition_id = int(entity_id)
            times[competition_id] = max(timestamp, times.get(competition_id, datetime.min))
    return times


def _raw_entity_rank(view: Mapping[str, Any]) -> tuple[int, str, str, str, str]:
    """Choose the authoritative v2/v1 terminal observation deterministically."""

    version_rank = 1 if view.get("parser_version") == PARSER_VERSION else 0
    return (
        version_rank,
        _source_order_key(view),
        _completed_at_key(view),
        str(view.get("batch_id") or ""),
        str(view.get("target_key") or ""),
    )


def _newer_raw_entity_view(
    current: Optional[Mapping[str, Any]], candidate: Mapping[str, Any]
) -> dict[str, Any]:
    normalized = dict(candidate)
    if current is None or _raw_entity_rank(normalized) >= _raw_entity_rank(current):
        return normalized
    return dict(current)


def _indexed_view(
    index: Mapping[Any, dict[str, Any]], key: Any, row: Sequence[Any], columns: Sequence[str]
) -> Optional[dict[str, Any]]:
    """The dict stored for ``key`` when it describes exactly ``row``, else ``None``.

    The manifest indexes read the same rows in several queries.  Each index
    used to keep its own copy of every view, three dicts per target in
    production (#2518).  Readers of an index always get copies, so sharing one
    dict between the indexes is invisible to them.  A row that differs in any
    column is never matched and keeps a dict of its own.
    """

    candidate = index.get(key)
    if candidate is not None and all(
        candidate.get(column) == row[position]
        for position, column in enumerate(columns)
    ):
        return candidate
    return None


def _keep_newest(
    index: dict[Any, dict[str, Any]], key: Any, view: dict[str, Any]
) -> None:
    """Index ``view`` itself unless the indexed observation is newer.

    Same choice as ``_newer_raw_entity_view``, without the copy: ``view`` is a
    dict nothing else mutates, and the indexes may share it.
    """

    current = index.get(key)
    if current is None or _raw_entity_rank(view) >= _raw_entity_rank(current):
        index[key] = view


def _latest_terminal(
    durable: Optional[Mapping[str, Any]], pending: Optional[Mapping[str, Any]],
) -> Optional[dict[str, Any]]:
    selected = _newer_raw_entity_view(durable, pending) if pending is not None else durable
    return (
        dict(selected)
        if selected and selected.get("status") in TERMINAL_OBSERVATION_STATES
        else None
    )


def _successful_terminal(
    durable: Optional[Mapping[str, Any]], pending: Optional[Mapping[str, Any]],
) -> Optional[dict[str, Any]]:
    selected = _latest_terminal(durable, pending)
    return selected if selected and selected.get("status") in SUCCESS_STATES else None


def _is_sha256(value: object) -> bool:
    text = str(value or "")
    return len(text) == 64 and all(
        character in "0123456789abcdef" for character in text
    )


def _raw_entity_result(
    target_type: str,
    entity_id: str,
    view: Optional[Mapping[str, Any]],
) -> Optional[dict[str, Any]]:
    if (
        view is None
        or view.get("status") not in TERMINAL_OBSERVATION_STATES
        or view.get("parser_version") not in {PARSER_VERSION, LEGACY_PARSER_VERSION}
        or not _is_sha256(view.get("target_key"))
        or not _is_sha256(view.get("content_hash"))
        or not str(view.get("raw_uri") or "").strip()
    ):
        return None
    fields = (
        "target_key",
        "batch_id",
        "content_hash",
        "raw_uri",
        "parser_version",
        "status",
        "stale",
        "fetched_at",
        "completed_at",
        "actual_counts_json",
        "capabilities_json",
    )
    return {
        "target_type": target_type,
        "entity_id": entity_id,
        **{field: view.get(field) for field in fields},
    }


def normalize_rows(rows: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Return rows with homogeneous, Arrow-safe scalar values."""

    output: list[dict[str, Any]] = []
    for row in rows:
        if not isinstance(row, Mapping):
            raise TypeError(f"repository row must be a mapping, got {type(row)!r}")
        output.append({
            str(key): (
                value if isinstance(value, JsonText) else stable_json(value)
            ) if str(key).endswith("_json") else _scalar(value)
            for key, value in row.items()
        })
    return output


@dataclass(frozen=True)
class TableRows:
    """One physical canonical dataset produced by a source target."""

    table: str
    rows: Sequence[Mapping[str, Any]]
    entity_type: str
    partition_cols: tuple[str, ...] = ()
    distinct_key: Optional[str] = None


@dataclass(frozen=True)
class TargetCommit:
    """Logical result for one catalog/API target."""

    run_id: str
    target_type: str
    target_key: str
    status: ManifestStatus
    competition_id: Optional[str] = None
    source_season_key: Optional[str] = None
    stage_id: Optional[str] = None
    entity_id: Optional[str] = None
    content_hash: Optional[str] = None
    observation_id: Optional[str] = None
    raw_uri: Optional[str] = None
    parser_version: str = PARSER_VERSION
    fetch_outcome: Optional[str] = None
    http_status: Optional[int] = None
    attempts: int = 0
    retries: int = 0
    cache_hit: bool = False
    stale: bool = False
    fetched_at: Optional[datetime] = None
    direct_bytes: int = 0
    proxy_bytes: int = 0
    encoded_bytes: int = 0
    decoded_bytes: int = 0
    expected_counts: Mapping[str, int] = field(default_factory=dict)
    actual_counts: Mapping[str, int] = field(default_factory=dict)
    capabilities: Mapping[str, Any] = field(default_factory=dict)
    exclusions: Sequence[Mapping[str, Any] | str] = field(default_factory=tuple)
    unknown_paths: Sequence[str] = field(default_factory=tuple)
    error_code: Optional[str] = None
    error: Optional[str] = None
    retry_after: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    validated_at: Optional[datetime] = None

    @property
    def batch_id(self) -> str:
        return deterministic_target_batch_id(
            self.target_key,
            self.content_hash,
            self.parser_version,
            self.observation_id,
        )

    def manifest_row(self) -> dict[str, Any]:
        completed_at = self.completed_at or utc_now()
        capabilities = dict(self.capabilities)
        if self.validated_at is not None:
            capabilities["validated_at"] = self.validated_at.isoformat()
        return {
            "run_id": self.run_id,
            "target_type": self.target_type,
            "target_key": self.target_key,
            "competition_id": self.competition_id,
            "source_season_key": self.source_season_key,
            "stage_id": self.stage_id,
            "entity_id": self.entity_id,
            "batch_id": self.batch_id,
            "content_hash": self.content_hash,
            "observation_id": self.observation_id,
            "raw_uri": self.raw_uri,
            "parser_version": self.parser_version,
            "status": self.status.value,
            "fetch_outcome": self.fetch_outcome,
            "http_status": self.http_status,
            "attempts": int(self.attempts),
            "retries": int(self.retries),
            "cache_hit": bool(self.cache_hit),
            "stale": bool(self.stale),
            "fetched_at": self.fetched_at,
            "completed_at": completed_at,
            "retry_after": self.retry_after,
            "direct_bytes": int(self.direct_bytes),
            "proxy_bytes": int(self.proxy_bytes),
            "encoded_bytes": int(self.encoded_bytes),
            "decoded_bytes": int(self.decoded_bytes),
            "expected_counts_json": stable_json(dict(self.expected_counts)),
            "actual_counts_json": stable_json(dict(self.actual_counts)),
            "capabilities_json": stable_json(capabilities),
            "exclusions_json": stable_json(list(self.exclusions)),
            "unknown_paths_json": stable_json(sorted(set(self.unknown_paths))),
            "error_code": self.error_code,
            "error": self.error,
        }


# Physical partitioning is intentionally source-native.  In particular,
# source_season_key is VARCHAR and is never derived from a year integer.
TABLE_PARTITIONS: dict[str, tuple[str, ...]] = {
    "fotmob_competitions": ("discovery_date",),
    SCOPE_OBSERVATIONS_TABLE: ("competition_id",),
    "fotmob_competition_seasons": ("competition_id",),
    "fotmob_competition_season_history": ("competition_id",),
    "fotmob_season_stages": ("competition_id", "source_season_key"),
    "fotmob_matches": ("competition_id", "source_season_key"),
    "fotmob_standings": ("competition_id", "source_season_key"),
    "fotmob_leaderboard_categories": ("competition_id", "source_season_key"),
    "fotmob_leaderboards": ("competition_id", "source_season_key"),
    "fotmob_match_payloads": ("competition_id", "source_season_key"),
    "fotmob_heatmap_assets": ("competition_id", "source_season_key"),
    "fotmob_heatmap_points": ("competition_id", "source_season_key"),
    "fotmob_heatmap_player_identities": ("competition_id", "source_season_key"),
    "fotmob_team_snapshots": ("snapshot_date",),
    "fotmob_squad_snapshots": ("snapshot_date",),
    "fotmob_player_snapshots": ("snapshot_date",),
    "fotmob_transfer_events": ("event_year",),
    "fotmob_playoff_brackets": ("competition_id", "source_season_key"),
    "fotmob_season_teams": ("competition_id", "source_season_key"),
    "fotmob_field_inventory": ("target_type",),
    MANIFEST_TABLE: ("target_type",),
}


CURRENT_VIEW_SPECS: dict[str, tuple[str, tuple[str, ...]]] = {
    "fotmob_competitions": ("all_leagues", ("competition_id",)),
    SCOPE_OBSERVATIONS_TABLE: ("competition_profile", ("competition_id",)),
    "fotmob_competition_seasons": (
        "competition_seasons",
        ("competition_id", "source_season_key"),
    ),
    "fotmob_competition_season_history": (
        "competition_seasons",
        ("competition_id", "history_season_label"),
    ),
    "fotmob_season_stages": (
        "league_season",
        ("competition_id", "source_season_key", "stage_id"),
    ),
    "fotmob_matches": (
        "league_season",
        ("competition_id", "source_season_key", "match_id"),
    ),
    "fotmob_standings": (
        "league_season",
        (
            "competition_id",
            "source_season_key",
            "table_id",
            "table_name",
            "table_type",
            "team_id",
            "position",
        ),
    ),
    "fotmob_playoff_brackets": (
        "league_season",
        (
            "competition_id",
            "source_season_key",
            "stage_id",
            "draw_order",
            "match_ids",
        ),
    ),
    "fotmob_season_teams": (
        "league_season",
        ("competition_id", "source_season_key", "team_id"),
    ),
    "fotmob_leaderboard_categories": (
        "league_season",
        (
            "competition_id",
            "source_season_key",
            "participant_type",
            "source_order",
            # The source advertises team and player boards under the same
            # source_order, so the category name is part of row identity
            # (#2096); without it one board silently replaced the other.
            "name",
        ),
    ),
    "fotmob_leaderboards": (
        "leaderboard",
        (
            "competition_id",
            "source_season_key",
            "participant_type",
            "participant_id",
            "team_id",
            "stat_name",
            "rank",
            "top_list_index",
        ),
    ),
    "fotmob_match_payloads": (
        "match",
        ("competition_id", "source_season_key", "match_id"),
    ),
    "fotmob_heatmap_assets": (
        "heatmap",
        ("competition_id", "source_season_key", "match_id"),
    ),
    "fotmob_heatmap_points": (
        "heatmap",
        (
            "competition_id",
            "source_season_key",
            "match_id",
            "player_id",
            "point_index",
        ),
    ),
    "fotmob_heatmap_player_identities": (
        "heatmap_identity",
        ("competition_id", "source_season_key", "match_id", "player_key"),
    ),
    "fotmob_team_snapshots": ("team", ("team_id",)),
    "fotmob_squad_snapshots": (
        "team",
        ("team_id", "member_type", "member_id"),
    ),
    "fotmob_player_snapshots": ("player", ("player_id",)),
    "fotmob_transfer_events": ("transfers_page", ("transfer_event_id",)),
}


# These entities are complete snapshots of one logical API target.  Restrict
# their current views to the newest successful batch per target before
# deduplicating natural keys.  Otherwise a fixture removed after postponement,
# a team leaving a table, or a player leaving a squad would survive forever
# from an older batch.  Catalog/history/event tables deliberately retain older
# natural keys and apply their own tombstone/history semantics.
REPLACE_TARGET_CURRENT_TABLES = frozenset(
    {
        "fotmob_season_stages",
        "fotmob_matches",
        "fotmob_standings",
        "fotmob_playoff_brackets",
        "fotmob_season_teams",
        "fotmob_leaderboard_categories",
        "fotmob_leaderboards",
        "fotmob_match_payloads",
        "fotmob_heatmap_assets",
        "fotmob_heatmap_points",
        "fotmob_heatmap_player_identities",
        "fotmob_team_snapshots",
        "fotmob_squad_snapshots",
        "fotmob_player_snapshots",
    }
)


# A physical URL is not always the logical snapshot identity.  In particular,
# the selected league payload may first arrive through ``?id=`` and then be
# durably rebound to ``?id=&season=``.  Choose the newest successful manifest
# per source entity/scope before applying each table's natural row key.
REPLACE_TARGET_MANIFEST_IDENTITIES: dict[str, tuple[str, ...]] = {
    "fotmob_season_stages": (
        "target_type",
        "competition_id",
        "source_season_key",
    ),
    "fotmob_matches": (
        "target_type",
        "competition_id",
        "source_season_key",
    ),
    "fotmob_standings": (
        "target_type",
        "competition_id",
        "source_season_key",
    ),
    "fotmob_playoff_brackets": (
        "target_type",
        "competition_id",
        "source_season_key",
    ),
    "fotmob_season_teams": (
        "target_type",
        "competition_id",
        "source_season_key",
    ),
    "fotmob_leaderboard_categories": (
        "target_type",
        "competition_id",
        "source_season_key",
    ),
    # ``fetchAllUrl`` may rotate or disappear while the advertised category
    # remains the same logical snapshot. v1 and v2 both persist its source
    # category name in entity_id, so this identity also lets a v2 explicit
    # absence retire the rolling v1 fallback.
    "fotmob_leaderboards": (
        "target_type",
        "competition_id",
        "source_season_key",
        "entity_id",
    ),
    "fotmob_match_payloads": ("target_type", "entity_id"),
    "fotmob_heatmap_assets": ("target_type", "entity_id"),
    "fotmob_heatmap_points": ("target_type", "entity_id"),
    "fotmob_heatmap_player_identities": ("target_type", "entity_id"),
    "fotmob_team_snapshots": ("target_type", "entity_id"),
    "fotmob_squad_snapshots": ("target_type", "entity_id"),
    "fotmob_player_snapshots": ("target_type", "entity_id"),
}


_MANIFEST_READ_COLUMNS: tuple[str, ...] = (
    "target_key",
    "batch_id",
    "content_hash",
    "raw_uri",
    "parser_version",
    "status",
    # Реплей старого сырья тоже коммитится как success со свежим
    # completed_at, поэтому планировщику свежести нужен сам признак.
    "stale",
    "fetched_at",
    "completed_at",
    "actual_counts_json",
    "capabilities_json",
    "error_code",
)
_MANIFEST_READ_COLUMN_INDEX: dict[str, int] = {
    col: idx for idx, col in enumerate(_MANIFEST_READ_COLUMNS)
}
_MISSING = object()


class _CompactManifestView(Mapping[str, Any]):
    """Memory-compact read-only manifest row view (~6x smaller than Python dict)."""

    __slots__ = ("_values", "_run_id")

    def __init__(self, values: tuple[Any, ...], run_id: Any = _MISSING) -> None:
        self._values = values
        self._run_id = run_id

    def set_run_id(self, run_id: Any) -> None:
        self._run_id = run_id

    def __getitem__(self, key: str) -> Any:
        if key == "run_id":
            if self._run_id is _MISSING:
                raise KeyError(key)
            return self._run_id
        idx = _MANIFEST_READ_COLUMN_INDEX.get(key)
        if idx is None:
            raise KeyError(key)
        return self._values[idx]

    def get(self, key: str, default: Any = None) -> Any:
        if key == "run_id":
            return default if self._run_id is _MISSING else self._run_id
        idx = _MANIFEST_READ_COLUMN_INDEX.get(key)
        if idx is None:
            return default
        return self._values[idx]

    def __contains__(self, key: object) -> bool:
        if key == "run_id":
            return self._run_id is not _MISSING
        return key in _MANIFEST_READ_COLUMN_INDEX

    def __iter__(self) -> Iterator[str]:
        yield from _MANIFEST_READ_COLUMNS
        if self._run_id is not _MISSING:
            yield "run_id"

    def __len__(self) -> int:
        return len(_MANIFEST_READ_COLUMNS) + (0 if self._run_id is _MISSING else 1)

    def __eq__(self, other: object) -> bool:
        if isinstance(other, Mapping):
            if len(self) != len(other):
                return False
            return all(other.get(k, _MISSING) == self[k] for k in self)
        return NotImplemented

    def __repr__(self) -> str:
        return f"_CompactManifestView({dict(self)!r})"


_TS_MISSING = -(1 << 62)
_EPOCH_UTC = datetime(1970, 1, 1)


def _dt_to_us(dt: Optional[datetime]) -> int:
    if dt is None:
        return _TS_MISSING
    delta = dt - _EPOCH_UTC
    return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds


def _arrow_ts_us_list(
    batch: pa.RecordBatch, col_name: str, available: set[str], n_rows: int
) -> list[int]:
    if col_name not in available:
        return [_TS_MISSING] * n_rows
    arr = batch.column(col_name)
    if pa.types.is_timestamp(arr.type):
        target_type = (
            pa.timestamp("us", tz="UTC") if arr.type.tz is not None else pa.timestamp("us")
        )
        casted = arr if arr.type == target_type else pc.cast(arr, target_type, safe=False)
        raw_us = casted.cast(pa.int64()).to_pylist()
        return [v if v is not None else _TS_MISSING for v in raw_us]
    out: list[int] = []
    for val in arr.to_pylist():
        if val is None or val == "":
            out.append(_TS_MISSING)
            continue
        try:
            out.append(_dt_to_us(_evidence_datetime(val)))
        except (TypeError, ValueError):
            out.append(_TS_MISSING)
    return out


def _extract_source_observed_at_us(cap_val: Any) -> int:
    if not cap_val:
        return _TS_MISSING
    if isinstance(cap_val, Mapping):
        raw = cap_val.get("source_observed_at")
    elif isinstance(cap_val, str):
        if "source_observed_at" not in cap_val:
            return _TS_MISSING
        raw = _MISSING
        key_pos = cap_val.find('"source_observed_at"')
        if (
            key_pos != -1
            and cap_val.find("{", 1, key_pos) == -1
            and cap_val.count('"source_observed_at"') == 1
        ):
            pos = key_pos + 20
            length = len(cap_val)
            while pos < length and cap_val[pos] in " \t\r\n":
                pos += 1
            if pos < length and cap_val[pos] == ":":
                pos += 1
                while pos < length and cap_val[pos] in " \t\r\n":
                    pos += 1
                if cap_val.startswith("null", pos) and cap_val.rstrip().endswith("}"):
                    return _TS_MISSING
                if pos < length and cap_val[pos] == '"':
                    end = cap_val.find('"', pos + 1)
                    if (
                        end != -1
                        and "\\" not in cap_val[pos + 1 : end]
                        and cap_val.lstrip().startswith("{")
                        and cap_val.rstrip().endswith("}")
                    ):
                        raw = cap_val[pos + 1 : end]
        if raw is _MISSING:
            try:
                parsed = json.loads(cap_val)
            except (ValueError, TypeError):
                return _TS_MISSING
            raw = (
                parsed.get("source_observed_at") if isinstance(parsed, Mapping) else None
            )
    else:
        return _TS_MISSING
    if raw is None or raw == "":
        return _TS_MISSING
    try:
        return _dt_to_us(_evidence_datetime(raw))
    except (ValueError, TypeError):
        return _TS_MISSING


_DEFAULT_PARQUET_BYTE_THRESHOLD = 4 * 1024 * 1024
_DEFAULT_SMALL_BUF_MAX_BYTES = 16 * 1024 * 1024
_DEFAULT_TARGET_BATCH_BYTES = 4 * 1024 * 1024
_STORED_BATCH_PROBE_BYTE_THRESHOLD = 4 * 1024 * 1024
_STORED_BATCH_PROBE_GROUP_MAX_BYTES = 16 * 1024 * 1024
_STORED_BATCH_PROBE_GROUP_MAX_FILES = 64


def _group_probe_tasks(
    tasks: Sequence[Any],
    *,
    byte_threshold: int,
    max_group_bytes: int,
    max_group_files: int,
) -> list[list[Any]]:
    """Group small Iceberg tasks together while isolating large files for probe scans."""
    groups: list[list[Any]] = []
    current_group: list[Any] = []
    current_bytes = 0
    for task in tasks:
        file_bytes = int(getattr(getattr(task, "file", None), "file_size_in_bytes", 0) or 0)
        if byte_threshold > 0 and file_bytes >= byte_threshold:
            if current_group:
                groups.append(current_group)
                current_group = []
                current_bytes = 0
            groups.append([task])
            continue
        if (
            current_group
            and (
                len(current_group) >= max_group_files
                or (max_group_bytes > 0 and current_bytes + file_bytes > max_group_bytes)
            )
        ):
            groups.append(current_group)
            current_group = []
            current_bytes = 0
        current_group.append(task)
        current_bytes += file_bytes
    if current_group:
        groups.append(current_group)
    return groups


def stream_pyiceberg_tasks(
    target: Any,
    tasks: Sequence[Any],
    present: Sequence[str],
    *,
    row_filter: Any = None,
    check_fn: Optional[Callable[[], Any]] = None,
    batch_size: int = 32_768,
    parquet_row_threshold: int = 50_000,
    parquet_byte_threshold: int = _DEFAULT_PARQUET_BYTE_THRESHOLD,
    small_buf_max_bytes: int = _DEFAULT_SMALL_BUF_MAX_BYTES,
    target_batch_bytes: int = _DEFAULT_TARGET_BATCH_BYTES,
) -> Iterator[pa.RecordBatch]:
    """Stream Iceberg FileScanTasks with ParquetFile row/byte-bounded batching."""
    if not tasks or not present:
        return

    from pyiceberg.expressions import AlwaysFalse, AlwaysTrue
    from pyiceberg.io import pyarrow as pio
    from pyiceberg.io.pyarrow import ArrowScan

    projected_schema = target.schema().select(*present)
    expr = row_filter if row_filter is not None else AlwaysTrue()
    arrow_scan = ArrowScan(
        target.metadata,
        target.io,
        projected_schema,
        expr,
        case_sensitive=True,
    )

    try:
        import pyarrow.parquet as pq
        from pyiceberg.expressions.visitors import bind, translate_column_names
        from pyiceberg.manifest import DataFileContent, FileFormat
        from pyiceberg.schema import prune_columns

        pyarrow_to_schema = pio.pyarrow_to_schema
        get_proj_values = pio._get_column_projection_values
        to_requested_schema = pio._to_requested_schema
        expression_to_pyarrow = pio.expression_to_pyarrow
        combine_pos_deletes = getattr(pio, "_combine_positional_deletes", None)
        can_stream_parquet = callable(pq.ParquetFile)
    except Exception:
        combine_pos_deletes = None
        can_stream_parquet = False

    read_deletes_fn = getattr(pio, "_read_all_delete_files", None)
    deletes_per_file = (
        read_deletes_fn(target.io, tasks)
        if callable(read_deletes_fn) and any(getattr(t, "delete_files", None) for t in tasks)
        else {}
    )
    stream_fn = getattr(arrow_scan, "_record_batches_from_scan_tasks_and_deletes", None)

    table_schema = target.metadata.schema()
    name_mapping = target.metadata.name_mapping()
    specs = target.metadata.specs()
    format_version = target.metadata.format_version
    downcast_ns = (
        arrow_scan._downcast_ns_timestamp_to_us
        if arrow_scan._downcast_ns_timestamp_to_us is not None
        else format_version <= 2
    )
    bound_row_filter = arrow_scan._bound_row_filter
    projected_field_ids = arrow_scan._projected_field_ids

    small_buf: list[Any] = []
    small_buf_bytes = 0

    def _flush_small_buf() -> Iterator[pa.RecordBatch]:
        nonlocal small_buf_bytes
        if not small_buf:
            return
        batch_tasks = list(small_buf)
        small_buf.clear()
        small_buf_bytes = 0
        if check_fn is not None:
            check_fn()
        try:
            for batch in arrow_scan.to_record_batches(batch_tasks):
                if check_fn is not None:
                    check_fn()
                yield batch
        finally:
            pa.default_memory_pool().release_unused()

    try:
        for task in tasks:
            task_deletes = getattr(task, "delete_files", None) or ()
            has_deletes = bool(task_deletes)
            only_pos_deletes = (
                has_deletes
                and can_stream_parquet
                and callable(combine_pos_deletes)
                and all(
                    getattr(df, "content", None) == DataFileContent.POSITION_DELETES
                    for df in task_deletes
                )
            )
            dfile = task.file
            is_parquet = (
                getattr(dfile, "file_format", None) == FileFormat.PARQUET
                if can_stream_parquet
                else False
            )
            record_count = int(getattr(dfile, "record_count", 0) or 0)
            file_bytes = int(getattr(dfile, "file_size_in_bytes", 0) or 0)
            use_parquet_stream = (
                can_stream_parquet
                and (not has_deletes or only_pos_deletes)
                and is_parquet
                and (
                    parquet_row_threshold <= 0
                    or record_count >= parquet_row_threshold
                    or (parquet_byte_threshold > 0 and file_bytes >= parquet_byte_threshold)
                )
            )
            if use_parquet_stream:
                effective_batch_size = batch_size
                if target_batch_bytes > 0 and record_count > 0 and file_bytes > 0:
                    avg_row_bytes = file_bytes / record_count
                    if avg_row_bytes > 0:
                        effective_batch_size = min(
                            batch_size,
                            max(16, int(target_batch_bytes / avg_row_bytes)),
                        )
                yield from _flush_small_buf()
                if check_fn is not None:
                    check_fn()
                with target.io.new_input(dfile.file_path).open() as fin:
                    pf = pq.ParquetFile(fin, pre_buffer=False)
                    physical_schema = pf.schema_arrow
                    file_schema = pyarrow_to_schema(
                        physical_schema,
                        name_mapping,
                        downcast_ns_timestamp_to_us=downcast_ns,
                        format_version=format_version,
                    )
                    projected_missing = get_proj_values(
                        dfile,
                        arrow_scan._projected_schema,
                        table_schema,
                        specs.get(dfile.spec_id),
                        file_schema.field_ids,
                    )
                    pyarrow_filter = None
                    skip_task = False
                    if bound_row_filter is not AlwaysTrue():
                        translated = translate_column_names(
                            bound_row_filter,
                            file_schema,
                            case_sensitive=True,
                            projected_field_values=projected_missing,
                        )
                        bound_file_filter = bind(
                            file_schema, translated, case_sensitive=True
                        )
                        if bound_file_filter is AlwaysFalse():
                            skip_task = True
                        elif bound_file_filter is not AlwaysTrue():
                            pyarrow_filter = expression_to_pyarrow(
                                bound_file_filter, file_schema
                            )
                    if skip_task:
                        continue
                    file_project_schema = prune_columns(
                        file_schema, projected_field_ids, select_full_types=False
                    )
                    file_cols = [col.name for col in file_project_schema.columns]
                    if not file_cols:
                        if callable(stream_fn):
                            for batch in stream_fn([task], deletes_per_file):
                                if check_fn is not None:
                                    check_fn()
                                yield batch
                        else:
                            for batch in arrow_scan.to_record_batches([task]):
                                if check_fn is not None:
                                    check_fn()
                                yield batch
                        continue
                    positional_deletes = (
                        deletes_per_file.get(dfile.file_path) if has_deletes else None
                    )
                    next_index = 0
                    for current_batch in pf.iter_batches(
                        batch_size=effective_batch_size,
                        columns=file_cols,
                        use_threads=False,
                    ):
                        current_index = next_index
                        next_index += len(current_batch)
                        if check_fn is not None:
                            check_fn()
                        if positional_deletes:
                            indices = combine_pos_deletes(
                                positional_deletes, current_index, next_index
                            )
                            current_batch = current_batch.take(indices)
                        if current_batch.num_rows == 0:
                            continue
                        if pyarrow_filter is not None:
                            filtered_tbl = pa.Table.from_batches([current_batch]).filter(
                                pyarrow_filter
                            )
                            if filtered_tbl.num_rows == 0:
                                continue
                            current_batch = filtered_tbl.combine_chunks().to_batches()[0]
                        yield to_requested_schema(
                            arrow_scan._projected_schema,
                            file_project_schema,
                            current_batch,
                            downcast_ns_timestamp_to_us=downcast_ns,
                            projected_missing_fields=projected_missing,
                            allow_timestamp_tz_mismatch=True,
                        )
                pa.default_memory_pool().release_unused()
            elif has_deletes and callable(stream_fn):
                yield from _flush_small_buf()
                if check_fn is not None:
                    check_fn()
                for batch in stream_fn([task], deletes_per_file):
                    if check_fn is not None:
                        check_fn()
                    yield batch
                pa.default_memory_pool().release_unused()
            else:
                if (
                    small_buf
                    and small_buf_max_bytes > 0
                    and small_buf_bytes + file_bytes > small_buf_max_bytes
                ):
                    yield from _flush_small_buf()
                small_buf.append(task)
                small_buf_bytes += file_bytes
                if len(small_buf) >= 64 or (
                    small_buf_max_bytes > 0 and small_buf_bytes >= small_buf_max_bytes
                ):
                    yield from _flush_small_buf()
        yield from _flush_small_buf()
    finally:
        pa.default_memory_pool().release_unused()


def _manifest_target_types_for_inventory(target_type: Optional[str]) -> tuple[str, ...]:
    if target_type == "transfers":
        return ("transfers", "transfers_page")
    if target_type == "league_season":
        return ("league_season", "competition_seasons")
    if target_type is None:
        return ()
    return (str(target_type),)


class FotMobRepository:
    """Append-only physical writes plus manifest-backed logical commits."""

    # Manifest columns the incremental planner reads back. Buffered commits
    # must answer those reads from memory, otherwise batching would hide a
    # target that this very run already committed.
    _READ_COLUMNS = _MANIFEST_READ_COLUMNS

    def __init__(
        self,
        *,
        writer: Optional[RepositoryWriter] = None,
        catalog: str = "iceberg",
        schema: str = "bronze",
        batch_size: int = 1,
        max_buffered_rows: int = 20_000,
        write_guard: Optional[Callable[[], ContextManager[Any]]] = None,
        min_flush_interval_s: float = 0.0,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        # N1/N2 pacing (#2126): every violation of the <=1 commit/min table
        # budgets came from one run flushing the same physical table twice
        # inside a single UTC minute. The cooldown is per physical table, so
        # disjoint tables still flush immediately.
        if (
            isinstance(min_flush_interval_s, bool)
            or not isinstance(min_flush_interval_s, (int, float))
            or not math.isfinite(min_flush_interval_s)
            or min_flush_interval_s < 0
        ):
            raise ValueError("min_flush_interval_s must be non-negative")
        self.min_flush_interval_s = float(min_flush_interval_s)
        self._clock = clock
        self._sleep = sleep
        self._last_table_flush_at: dict[str, float] = {}
        if writer is None:
            from scrapers.fotmob.trino_instrumentation import FotMobIcebergWriter

            self.writer: RepositoryWriter = FotMobIcebergWriter(
                run_id="fotmob-repository",
                catalog=catalog,
            )
        else:
            self.writer = writer
        # Межпроцессная единственность писателя bronze держится ровно на время
        # физической записи, а не на весь ран: между записями замка нет, поэтому
        # волна контура и юнит кампании работают одновременно. Корректность
        # exactly-once уже построена на сверке пачек ПЕРЕД записью внутри
        # `_flush_once`, а это check-then-write — она верна только при
        # сериализованных flush, что и обеспечивает guard.
        self._write_guard: Callable[[], ContextManager[Any]] = (
            write_guard or nullcontext
        )
        # Один раз потерянное право записи не возвращается в этом процессе:
        # повторное ожидание замка на каждом следующем commit/flush превратило
        # бы отказ в многочасовое зависание вместо красного рана.
        self._write_guard_failure: Optional[BaseException] = None
        self.catalog = catalog
        self.schema = schema
        # One Iceberg commit per target makes the manifest table grow one
        # single-row data file per target; commit cost then scales with the
        # file count (production: 4.3k files -> 9.5 s per one-row insert).
        # Buffering N targets into one commit per table keeps that cost flat.
        self.batch_size = int(batch_size)
        self.max_buffered_rows = int(max_buffered_rows)
        if self.batch_size < 1:
            raise ValueError("batch_size must be positive")
        if self.max_buffered_rows < 1:
            raise ValueError("max_buffered_rows must be positive")
        self._pending: dict[
            tuple[str, str, Optional[tuple[str, ...]]], list[dict[str, Any]]
        ] = {}
        self._pending_manifest: list[dict[str, Any]] = []
        # Dedup keys deliberately outlive flush(): inventory rows carry no
        # target identity, so a key seen once needs no second row this run —
        # matches of one season share almost every json_path, and re-emitting
        # them each flush wrote ~2.4M rows per iteration where ~200k were new.
        self._seen_keys: dict[str, set[tuple[Any, ...]]] = {}
        self._seeded_scopes: set[tuple[Any, ...]] = set()
        self._discovery_inventory: set[tuple[Any, ...]] = set()
        self._pending_targets: dict[str, dict[str, Any]] = {}
        self._pending_entities: dict[tuple[str, str], dict[str, Any]] = {}
        # Offline replay needs the exact historical raw target for entities whose
        # canonical URL rotates (Next.js players).  Keep the newest terminal
        # observation, including tombstones: an older payload must not be
        # resurrected after a proven source absence.
        self._pending_raw_entities: dict[tuple[str, str], dict[str, Any]] = {}
        self._pending_rows = 0
        # A repeated submission is distinct from duplicate rows legitimately
        # produced inside one dataset. Keep its signature after flush as well.
        self._submitted_datasets: set[tuple[Any, ...]] = set()
        self._interrupted = False
        # Батчи, чьи строки лежат в таблице без строки в манифесте: обломки
        # прерванной записи. Их физическая запись идёт с DELETE перед INSERT,
        # чтобы обломок не смешался с полной пачкой (#1311).
        self._overwrite_batches: dict[str, set[str]] = {}
        # Incremental planning asks "did we already ingest this target?" once
        # per target. As a Trino round-trip that was the single most expensive
        # thing the backfill did (678 of ~1900 queries per 40 min, ~7 queries
        # and ~13 s per target). Preloading the answer once makes those reads
        # free; commits keep the index current so read-your-writes still holds.
        self._match_source_index: Optional[dict[str, dict[str, Any]]] = None
        self._manifest_index: dict[str, dict[str, Any]] = {}
        self._entity_index: dict[tuple[str, str], dict[str, Any]] = {}
        # The all-status attempt journal is a separate index: match backoff
        # reads it per match (3.6k queries/day in production), and preloading
        # the newest attempt per (target_type, entity_id) once makes those
        # reads free without widening the publishable-state indexes.
        self._attempt_entity_index: dict[tuple[str, str], dict[str, Any]] = {}
        self._run_manifest_index: dict[str, dict[str, Any]] = {}
        self._run_entity_index: dict[tuple[str, str], dict[str, Any]] = {}
        self._preloaded_run_id: Optional[str] = None
        self._raw_entity_index: dict[tuple[str, str], dict[str, Any]] = {}
        self._scope_attempt_run_ids: dict[tuple[str, int, str], str] = {}
        # Карта попыток читается полным оконным запросом по всему манифесту, а
        # record_scope_attempt зовёт её на КАЖДУЮ попытку. Под контентной
        # подписью запрос возвращал ноль строк и цена была незаметна; под
        # стабильной он возвращает всю историю полосы, а вызовов за ран —
        # сотни. Держим срез Trino на время рана и досыпаем в него собственные
        # записи, чтобы read-your-writes сохранилось после flush().
        self._scope_attempt_states: dict[
            tuple[str, str], dict[tuple[int, str], ScopeAttemptState]
        ] = {}
        self._scope_attempt_loaded: set[tuple[str, str]] = set()
        self._preloaded = False
        self._preloaded_target_types: Optional[frozenset[str]] = None
        self._pyiceberg_table_cache: dict[str, tuple[Optional[int], Any]] = {}
        self._committed_success_batches_by_type: dict[str, set[str]] = {}

    def _invalidate_pyiceberg_table_cache(self, table: Optional[str] = None) -> None:
        if table is None:
            self._pyiceberg_table_cache.clear()
        else:
            self._pyiceberg_table_cache.pop(table, None)

    def close(self) -> None:
        """Release cached Iceberg table handles and underlying writer resources."""
        self._pyiceberg_table_cache.clear()
        self._committed_success_batches_by_type.clear()
        writer = getattr(self, "writer", None)
        if writer is None:
            return
        close_writer = getattr(writer, "close", None)
        if callable(close_writer):
            close_writer()
            return
        manager = getattr(writer, "_trino_manager", None)
        if manager is not None:
            writer._trino_manager = None
            close_manager = getattr(manager, "close", None)
            if callable(close_manager):
                close_manager()

    def _pyiceberg_writer(self) -> Optional[PyIcebergBronzeWriter]:
        if isinstance(self.writer, PyIcebergBronzeWriter):
            return self.writer
        getter = getattr(self.writer, "_get_pyiceberg_writer", None)
        if not callable(getter):
            return None
        candidate = getter()
        return candidate if isinstance(candidate, PyIcebergBronzeWriter) else None

    def _check_writer_read_authority(self) -> None:
        checker = getattr(self.writer, "check_write_authority", None)
        if callable(checker):
            checker(mutation=False)

    @staticmethod
    def _coerce_iceberg_filter_value(target: Any, column: str, value: Any) -> Any:
        from pyiceberg.types import (
            BooleanType,
            IntegerType,
            LongType,
            StringType,
        )

        field = target.schema().find_field(column)
        ftype = field.field_type
        if isinstance(ftype, (LongType, IntegerType)):
            return int(value)
        if isinstance(ftype, StringType):
            return str(value)
        if isinstance(ftype, BooleanType):
            return bool(value)
        return value

    def _pyiceberg_table_or_none(self, table: str):
        from pyiceberg.exceptions import NoSuchTableError

        pywriter = self._pyiceberg_writer()
        if pywriter is None:
            return None
        self._check_writer_read_authority()
        epoch = getattr(self.writer, "_mutation_epoch", None)
        if isinstance(epoch, int):
            cached = self._pyiceberg_table_cache.get(table)
            if cached is not None and cached[0] == epoch:
                return cached[1]
        try:
            target = pywriter.load_table(self.schema, table)
        except NoSuchTableError:
            return None
        finally:
            self._check_writer_read_authority()
        if isinstance(epoch, int):
            self._pyiceberg_table_cache[table] = (epoch, target)
        return target

    def _pyiceberg_scan_keys_or_empty(
        self,
        table: str,
        columns: Sequence[str],
        scope_filter: Optional[Mapping[str, Any]] = None,
    ) -> list[dict[str, Any]]:
        from pyiceberg.exceptions import NoSuchTableError

        pywriter = self._pyiceberg_writer()
        if pywriter is None:
            return []
        self._check_writer_read_authority()
        try:
            arrow_table = pywriter.scan_keys(
                self.schema,
                table,
                columns,
                scope_filter=scope_filter,
            )
            return arrow_table.to_pylist()
        except NoSuchTableError:
            return []
        finally:
            self._check_writer_read_authority()

    def _pyiceberg_stream_scan(
        self,
        target: Any,
        present: Sequence[str],
        *,
        row_filter: Any = None,
        parquet_row_threshold: int = 50_000,
    ) -> Iterator[pa.RecordBatch]:
        """Stream Arrow RecordBatches one FileScanTask at a time without materializing whole files."""
        if not present:
            return
        self._check_writer_read_authority()
        scan = (
            target.scan(row_filter=row_filter, selected_fields=present)
            if row_filter is not None
            else target.scan(selected_fields=present)
        )
        tasks = list(scan.plan_files())
        if not tasks:
            return
        try:
            yield from stream_pyiceberg_tasks(
                target,
                tasks,
                present,
                row_filter=row_filter,
                check_fn=self._check_writer_read_authority,
                parquet_row_threshold=parquet_row_threshold,
            )
        finally:
            self._check_writer_read_authority()

    def _pyiceberg_iter_filtered(
        self,
        table: str,
        columns: Sequence[str],
        *,
        row_filter: Any = None,
    ) -> Iterator[dict[str, Any]]:
        target = self._pyiceberg_table_or_none(table)
        if target is None:
            return
        available = {field.name for field in target.schema().fields}
        present = tuple(dict.fromkeys(col for col in columns if col in available))
        missing = tuple(col for col in columns if col not in available)
        self._check_writer_read_authority()
        if not present:
            scan = (
                target.scan(row_filter=row_filter, selected_fields=())
                if row_filter is not None
                else target.scan(selected_fields=())
            )
            count = scan.to_arrow().num_rows
            self._check_writer_read_authority()
            for _ in range(count):
                yield {col: None for col in columns}
            return
        for batch in self._pyiceberg_stream_scan(
            target, present, row_filter=row_filter
        ):
            for row in batch.to_pylist():
                if missing:
                    for col in missing:
                        row.setdefault(col, None)
                yield row

    def _pyiceberg_scan_filtered(
        self,
        table: str,
        columns: Sequence[str],
        *,
        row_filter: Any = None,
    ) -> list[dict[str, Any]]:
        return list(
            self._pyiceberg_iter_filtered(table, columns, row_filter=row_filter)
        )

    def _committed_entity_batches_pyiceberg(
        self,
        target_type: str,
        entity_ids: Optional[set[str]] = None,
    ) -> dict[str, str]:
        from pyiceberg.expressions import EqualTo, In

        base_preds: list[Any] = [
            EqualTo("target_type", target_type),
            In("parser_version", [PARSER_VERSION, LEGACY_PARSER_VERSION]),
            In("status", list(TERMINAL_OBSERVATION_STATES)),
        ]
        if entity_ids is not None and not entity_ids:
            return {}
        if entity_ids is not None and len(entity_ids) <= 5_000:
            base_preds.append(In("entity_id", sorted(entity_ids)))
        manifest_rows = self._pyiceberg_iter_filtered(
            MANIFEST_TABLE,
            (
                "batch_id",
                "entity_id",
                "parser_version",
                "status",
                "capabilities_json",
                "fetched_at",
                "completed_at",
            ),
            row_filter=_balanced_and(base_preds),
        )
        best: dict[str, tuple[tuple[int, str, str, str], dict[str, Any]]] = {}
        for row in manifest_rows:
            ent = row.get("entity_id")
            if ent is None:
                continue
            ent_key = str(ent)
            if entity_ids is not None and ent_key not in entity_ids:
                continue
            pv = row.get("parser_version")
            st = row.get("status")
            eligible = (
                pv == PARSER_VERSION and st in TERMINAL_OBSERVATION_STATES
            ) or (pv == LEGACY_PARSER_VERSION and st in SUCCESS_STATES)
            if not eligible:
                continue
            rank = (
                1 if pv == PARSER_VERSION else 0,
                _source_order_key(row),
                _completed_at_key(row),
                str(row.get("batch_id") or ""),
            )
            current = best.get(ent_key)
            if current is None or rank >= current[0]:
                best[ent_key] = (rank, row)
        return {
            str(winner["batch_id"]): str(winner["parser_version"])
            for _, winner in best.values()
            if winner.get("status") in SUCCESS_STATES and winner.get("batch_id") is not None
        }

    @contextmanager
    def _guarded_write(self) -> Iterator[None]:
        """Держать право записи ровно на время физического обращения к хранилищу."""

        if self._write_guard_failure is not None:
            raise self._write_guard_failure
        try:
            guard = self._write_guard()
            authority = guard.__enter__()
        except BaseException as exc:
            # Отказ ЗАХВАТА — не отказ записи: он запоминается, чтобы каждый
            # следующий commit/flush поднял его немедленно и ран покраснел.
            if isinstance(exc, Exception):
                self._write_guard_failure = exc
            raise
        bind = None
        revoke_target: Any = None
        check = getattr(authority, "check", None)
        try:
            writer_bind = getattr(self.writer, "set_write_authority", None)
            if callable(writer_bind):
                bind = writer_bind
                revoke_target = self.writer
            elif self._pyiceberg_writer() is None:
                manager_getter = getattr(self.writer, "_get_trino_manager", None)
                manager = manager_getter() if manager_getter is not None else None
                bind = getattr(manager, "set_write_authority", None)
                revoke_target = manager
            if bind is not None:
                bind(authority if check is not None else None)
            if check is not None:
                check()
            self._invalidate_pyiceberg_table_cache()
            yield
            if check is not None:
                check()
        except BaseException as exc:
            from scrapers.fotmob.writer_lock import WriterLockLost

            if isinstance(exc, WriterLockLost):
                self._write_guard_failure = exc
                revoke = getattr(revoke_target, "revoke_write_authority", None)
                if revoke is not None:
                    revoke(exc)
            if not guard.__exit__(type(exc), exc, exc.__traceback__):
                raise
        else:
            guard.__exit__(None, None, None)
        finally:
            if bind is not None:
                bind(None)

    def _write(
        self,
        table: str,
        rows: Iterable[Mapping[str, Any]],
        *,
        entity_type: str,
        partition_cols: Optional[Sequence[str]] = None,
        delete_filter: Optional[str] = None,
        merge_keys: Optional[Sequence[str]] = None,
    ) -> Optional[str]:
        normalized = normalize_rows(rows)
        if not normalized:
            return None
        frame = pd.DataFrame(normalized)
        now = utc_now()
        if "_source" not in frame:
            frame["_source"] = "fotmob"
        if "_entity_type" not in frame:
            frame["_entity_type"] = entity_type
        if "_ingested_at" not in frame:
            frame["_ingested_at"] = now
        partitions = tuple(
            partition_cols
            if partition_cols is not None
            else TABLE_PARTITIONS.get(table, ())
        )
        missing = [column for column in partitions if column not in frame.columns]
        if missing:
            raise ValueError(f"{table}: partition columns absent from rows: {missing}")
        self._invalidate_pyiceberg_table_cache(table)
        return self.writer.write_dataframe(
            frame,
            database=self.schema,
            table=table,
            partition_spec=[(column, "identity") for column in partitions] or None,
            add_metadata=False,
            source="fotmob",
            delete_filter=delete_filter,
            **({"merge_keys": merge_keys} if merge_keys else {}),
        )

    def _pending_flush_wait_s(self) -> float:
        """Seconds until every pending physical table may be flushed again.

        Only tables that are both pending NOW and were flushed by this process
        participate: a table absent from the buffer has nothing to pace, and a
        table never flushed here has no cooldown to honour yet.
        """

        if self.min_flush_interval_s <= 0 or not self._pending:
            return 0.0
        now = self._clock()
        wait_s = 0.0
        for table in {key[0] for key in self._pending}:
            last = self._last_table_flush_at.get(table)
            if last is not None:
                wait_s = max(
                    wait_s, self.min_flush_interval_s - (now - last)
                )
        return max(0.0, wait_s)

    def commit(
        self,
        commit: TargetCommit,
        datasets: Sequence[TableRows] = (),
    ) -> list[str]:
        """Write target datasets, then append the logical commit manifest.

        A non-success result must not carry rows.  For success, the repository
        derives actual counts and rejects disagreement with caller-provided
        counts before touching storage.  Replays of the same content/parser
        get the same batch id; current views can therefore deduplicate them.
        """

        if self._interrupted:
            raise RuntimeError("FotMob repository was interrupted; start a new attempt")
        if self._write_guard_failure is not None:
            raise self._write_guard_failure
        if commit.status not in {ManifestStatus.SUCCESS, ManifestStatus.NOT_MODIFIED}:
            if any(dataset.rows for dataset in datasets):
                raise ValueError(
                    f"{commit.status.value} target cannot commit physical rows"
                )

        derived_counts = {
            dataset.entity_type: len(dataset.rows) for dataset in datasets
        }
        expected_mismatches = {
            entity_type: (int(expected), derived_counts[entity_type])
            for entity_type, expected in commit.expected_counts.items()
            if entity_type in derived_counts
            and int(expected) != derived_counts[entity_type]
        }
        if expected_mismatches:
            raise ValueError(
                "source expected counts disagree with physical datasets: "
                f"{expected_mismatches!r}"
            )
        if commit.actual_counts and dict(commit.actual_counts) != derived_counts:
            raise ValueError(
                "manifest actual counts disagree with physical datasets: "
                f"manifest={dict(commit.actual_counts)!r}, rows={derived_counts!r}"
            )

        # Rebuild a frozen commit only when counts were intentionally omitted.
        if not commit.actual_counts and derived_counts:
            values = asdict(commit)
            values["status"] = commit.status
            values["actual_counts"] = derived_counts
            commit = TargetCommit(**values)

        prepared: list[
            tuple[str, str, Optional[tuple[str, ...]], list[dict[str, Any]]]
        ] = []
        for dataset in datasets:
            rows = normalize_rows(dataset.rows)
            if not rows:
                continue
            for row in rows:
                row.setdefault("_target_batch_id", commit.batch_id)
                row.setdefault("_payload_sha256", commit.content_hash)
                row.setdefault("_parser_version", commit.parser_version)
                row.setdefault("_raw_uri", commit.raw_uri)
                row.setdefault("_observed_at", commit.fetched_at or utc_now())
            prepared.append(
                (
                    dataset.table,
                    dataset.entity_type,
                    tuple(dataset.partition_cols) if dataset.partition_cols else None,
                    rows,
                )
            )
        manifest_row = commit.manifest_row()

        # Небуферизованного пути записи больше нет. Прямая запись обходила
        # сверку пачки с хранилищем (`_flush_once` → `_reconcile_pending_table`),
        # а это единственная защита от повторной записи уже лежащей пачки:
        # при batch_size<=1 два писателя под общим замком писали одну и ту же
        # пачку дважды, каждый в свой заход. Теперь любой batch_size кладёт
        # цель в буфер, а порог `batch_size` тут же вызывает flush() — сверка,
        # ретрай конфликта коммита и замок писателя переиспользуются как есть.
        #
        # Inventory deduplication may need authoritative Trino reads. Do all
        # of those reads before mutating the write buffer so a metadata/query
        # failure cannot leave half a target queued. New keys live in a small
        # per-target overlay until every dataset is prepared; copying the
        # run-long seen set here would become quadratic during a backfill.
        staged_seen: dict[str, set[tuple[Any, ...]]] = {}
        buffered_prepared: list[
            tuple[str, str, Optional[tuple[str, ...]], list[dict[str, Any]]]
        ] = []
        staged_submissions: set[tuple[Any, ...]] = set()
        for table, entity_type, partition_cols, rows in prepared:
            columns = sorted(set().union(*(row.keys() for row in rows)) - OBSERVATION_COLUMNS)
            # The set survives the whole run: the multiset is kept as its exact
            # compact signature, not as a tuple with two objects per row (#2548).
            identity = (
                table, entity_type, partition_cols, commit.batch_id,
                tuple(columns),
                multiset_signature(row_multiset(rows, columns, {})),
            )
            if identity in self._submitted_datasets or identity in staged_submissions:
                continue
            staged_submissions.add(identity)
            deduplicated = self._deduplicate(
                table,
                rows,
                staged_seen=staged_seen,
            )
            if deduplicated:
                buffered_prepared.append(
                    (table, entity_type, partition_cols, deduplicated)
                )

        for table, keys in staged_seen.items():
            self._seen_keys.setdefault(table, set()).update(keys)
        self._submitted_datasets.update(staged_submissions)

        for table, entity_type, partition_cols, rows in buffered_prepared:
            self._pending.setdefault((table, entity_type, partition_cols), []).extend(
                rows
            )
            self._pending_rows += len(rows)
        self._pending_manifest.append(manifest_row)
        self._index_pending(manifest_row)
        if self._pending_rows >= self.max_buffered_rows:
            # The row-budget barrier cannot be deferred: memory grows with
            # every buffered target, so flush (sleeping out the cooldown).
            return self.flush()
        if len(self._pending_manifest) >= self.batch_size and (
            self._pending_flush_wait_s() > 0
        ):
            # Defer the batch-size auto-flush until the per-table cooldown
            # elapses; the next commit after the interval (or an explicit
            # flush()) drains the buffer without breaking table pacing.
            return []
        if len(self._pending_manifest) >= self.batch_size:
            return self.flush()
        return []

    def _deduplicate(
        self,
        table: str,
        rows: list[dict[str, Any]],
        *,
        staged_seen: Optional[dict[str, set[tuple[Any, ...]]]] = None,
    ) -> list[dict[str, Any]]:
        """Drop rows this run already emitted under the same logical key.

        Only tables whose rows carry no target identity are deduplicated (see
        ``DEDUP_KEYS``); the surviving row keeps a batch id that this run has
        already committed (or commits in the same flush), so manifest gating
        is unaffected.  The seen-set survives flush() on purpose: a failed
        flush keeps both the buffer and the keys, so retrying flush writes the
        same buffered rows while later duplicate commits remain suppressed.
        Note that manifest ``actual_counts`` for these tables
        mean "observed by the parser", not "physically written" — counts are
        derived before deduplication.
        """

        key_columns = DEDUP_KEYS.get(table)
        if not key_columns:
            return rows
        seen = self._seen_keys.setdefault(table, set())
        staged = (
            staged_seen.setdefault(table, set()) if staged_seen is not None else seen
        )
        output: list[dict[str, Any]] = []
        for row in rows:
            key = tuple(_dedup_key_value(row.get(column)) for column in key_columns)
            if key in staged or key in seen:
                continue
            if table == "fotmob_field_inventory" and key in self._discovery_inventory:
                staged.add(key)
                continue
            self._seed_scope_keys(table, key_columns, key)
            if key in seen:
                continue
            staged.add(key)
            output.append(row)
        return output

    def _pyiceberg_committed_batches_for_inventory(
        self, target_types: Sequence[str]
    ) -> set[str]:
        manifest_types = tuple(
            dict.fromkeys(
                mt
                for tt in target_types
                for mt in _manifest_target_types_for_inventory(tt)
            )
        )
        if not manifest_types:
            return set()
        missing_types = [
            mt
            for mt in manifest_types
            if mt not in self._committed_success_batches_by_type
        ]
        if missing_types:
            from pyiceberg.expressions import EqualTo, In

            m_tbl = self._pyiceberg_table_or_none(MANIFEST_TABLE)
            if m_tbl is not None:
                for mt in missing_types:
                    self._committed_success_batches_by_type.setdefault(mt, set())
                m_filter = _balanced_and(
                    (
                        (
                            EqualTo("target_type", missing_types[0])
                            if len(missing_types) == 1
                            else In("target_type", missing_types)
                        ),
                        EqualTo("parser_version", PARSER_VERSION),
                        In("status", list(SUCCESS_STATES)),
                    )
                )
                for batch in self._pyiceberg_stream_scan(
                    m_tbl, ("target_type", "batch_id"), row_filter=m_filter
                ):
                    if batch.num_rows == 0:
                        continue
                    tt_vals = batch.column("target_type").to_pylist()
                    bid_vals = batch.column("batch_id").to_pylist()
                    for mt_val, bid_val in zip(tt_vals, bid_vals):
                        if mt_val is not None and bid_val is not None:
                            self._committed_success_batches_by_type.setdefault(
                                str(mt_val), set()
                            ).add(str(bid_val))
        committed: set[str] = set()
        for mt in manifest_types:
            committed.update(self._committed_success_batches_by_type.get(mt, ()))
        return committed

    @staticmethod
    def _pyiceberg_filter_inventory_batch(
        batch: pa.RecordBatch,
        *,
        committed_pa: Optional[pa.Array] = None,
        exact_filters: Sequence[tuple[str, Optional[Sequence[str]]]] = (),
    ) -> pa.RecordBatch:
        if batch.num_rows == 0:
            return batch
        names = set(batch.schema.names)
        mask: Optional[pa.Array] = None
        for col, spellings in exact_filters:
            if col not in names:
                continue
            arr = batch.column(col)
            if spellings is None:
                cond = pc.is_null(arr)
            else:
                cond = pc.is_in(
                    pc.cast(arr, pa.string()),
                    value_set=pa.array(list(spellings), type=pa.string()),
                )
            mask = cond if mask is None else pc.and_kleene(mask, cond)
            if not pc.any(mask).as_py():
                return batch.slice(0, 0)
        if "_target_batch_id" in names:
            bid_col = batch.column("_target_batch_id")
            if committed_pa is not None:
                cond = pc.is_in(pc.cast(bid_col, pa.string()), value_set=committed_pa)
            else:
                cond = pc.is_valid(bid_col)
            mask = cond if mask is None else pc.and_kleene(mask, cond)
            if not pc.any(mask).as_py():
                return batch.slice(0, 0)
        return batch.filter(mask) if mask is not None else batch

    @contextmanager
    def discovery_inventory(self, scopes: Iterable[tuple[int, str]]) -> Iterator[None]:
        """Share only committed inventory keys across a short group of league roots."""
        group = tuple(islice(scopes, DISCOVERY_INVENTORY_SCOPES))
        pywriter = self._pyiceberg_writer()
        if pywriter is not None:
            if len(group) < 2:
                yield
                return
            wanted_pairs = {
                (str(int(cid)), _dedup_key_value(season_key) or "")
                for cid, season_key in group
            }
            previous = self._discovery_inventory
            self._discovery_inventory = set()
            try:
                inv_tbl = self._pyiceberg_table_or_none("fotmob_field_inventory")
                if (
                    inv_tbl is not None
                    and self._pyiceberg_table_or_none(MANIFEST_TABLE) is not None
                ):
                    from pyiceberg.expressions import EqualTo, In

                    committed = self._pyiceberg_committed_batches_for_inventory(
                        ("league_season",)
                    )
                    if committed:
                        cid_spellings = sorted(
                            {
                                s
                                for cid, _ in wanted_pairs
                                for s in _inventory_filter_values(cid)
                            }
                        )
                        sk_spellings = sorted(
                            {
                                s
                                for _, sk in wanted_pairs
                                for s in _inventory_filter_values(sk)
                            }
                        )
                        inv_filter = _balanced_and(
                            (
                                EqualTo("target_type", "league_season"),
                                In("competition_id", cid_spellings),
                                In("source_season_key", sk_spellings),
                            )
                        )
                        available = {field.name for field in inv_tbl.schema().fields}
                        wanted_cols = (
                            "competition_id",
                            "source_season_key",
                            "json_path",
                            "disposition",
                            "_target_batch_id",
                        )
                        present = tuple(col for col in wanted_cols if col in available)
                        found: set[tuple[Any, ...]] = set()
                        exact_filters = (
                            ("competition_id", cid_spellings),
                            ("source_season_key", sk_spellings),
                        )
                        for batch in self._pyiceberg_stream_scan(
                            inv_tbl, present, row_filter=inv_filter
                        ):
                            filtered = self._pyiceberg_filter_inventory_batch(
                                batch,
                                exact_filters=exact_filters,
                            )
                            if filtered.num_rows == 0:
                                continue
                            col_map = {
                                col: (
                                    filtered.column(col).to_pylist()
                                    if col in available
                                    else [None] * filtered.num_rows
                                )
                                for col in wanted_cols
                            }
                            for cid_raw, sk_raw, jp_raw, disp_raw, bid_raw in zip(
                                col_map["competition_id"],
                                col_map["source_season_key"],
                                col_map["json_path"],
                                col_map["disposition"],
                                col_map["_target_batch_id"],
                            ):
                                if bid_raw is None or str(bid_raw) not in committed:
                                    continue
                                cid_norm = _dedup_key_value(cid_raw)
                                sk_norm = _dedup_key_value(sk_raw)
                                if (cid_norm or "", sk_norm or "") not in wanted_pairs:
                                    continue
                                found.add(
                                    (
                                        "league_season",
                                        cid_norm,
                                        sk_norm,
                                        _dedup_key_value(jp_raw),
                                        _dedup_key_value(disp_raw),
                                    )
                                )
                                if len(found) >= 16384:
                                    break
                            if len(found) >= 16384:
                                break
                        self._discovery_inventory = found
            except Exception:
                logger.warning(
                    "FotMob discovery inventory preload failed; using scoped reads",
                    exc_info=True,
                )
            try:
                yield
            finally:
                self._discovery_inventory = previous
            return

        getter = getattr(self.writer, "_get_trino_manager", None)
        if len(group) < 2 or getter is None:
            yield
            return
        pairs = {
            f"({cid}, {season})"
            for competition_id, season_key in group
            for cid in _inventory_sql_values(str(competition_id))
            for season in _inventory_sql_values(_dedup_key_value(season_key) or "")
        }
        previous = self._discovery_inventory
        self._discovery_inventory = set()
        try:
            trino = getter()
            if trino.table_exists(self.schema, "fotmob_field_inventory"):
                # The cap bounds memory on older seasons with many historical paths.
                # A partial result is safe: misses use the ordinary per-scope read.
                records = trino.execute_query(f"""
                    SELECT DISTINCT i.competition_id, i.source_season_key, i.json_path, i.disposition
                    FROM {self.catalog}.{self.schema}.fotmob_field_inventory i
                    JOIN {self.catalog}.{self.schema}.{MANIFEST_TABLE} m ON m.batch_id = i._target_batch_id
                    WHERE i.target_type = 'league_season' AND m.parser_version = '{PARSER_VERSION}'
                      AND m.status IN ('success', 'not_modified')
                      AND (i.competition_id, i.source_season_key) IN ({", ".join(sorted(pairs))})
                    LIMIT 16384
                """)
                self._discovery_inventory = {
                    ("league_season", *(_dedup_key_value(v) for v in record))
                    for record in records
                }
        except Exception:
            # The usual single-scope read still checks storage before any write.
            logger.warning("FotMob discovery inventory preload failed; using scoped reads", exc_info=True)
        try:
            yield
        finally:
            self._discovery_inventory = previous

    @contextmanager
    def scope_inventory(
        self,
        scopes: Iterable[tuple[int, str]],
        target_types: Iterable[str],
    ) -> Iterator[None]:
        """Share committed inventory keys across a chunk of wave scopes."""
        types = tuple(
            dict.fromkeys(
                str(target_type)
                for target_type in target_types
                if target_type and str(target_type) not in INVENTORY_PRELOAD_SKIP
            )
        )
        group = tuple(
            dict.fromkeys(
                (int(competition_id), str(season_key))
                for competition_id, season_key in islice(
                    scopes, DISCOVERY_INVENTORY_SCOPES
                )
            )
        )
        pywriter = self._pyiceberg_writer()
        if pywriter is not None:
            if not types or len(group) < 2:
                yield
                return
            wanted_pairs = {
                (str(int(cid)), _dedup_key_value(season_key) or "")
                for cid, season_key in group
            }
            previous = self._discovery_inventory
            self._discovery_inventory = set()
            try:
                inv_tbl = self._pyiceberg_table_or_none("fotmob_field_inventory")
                if (
                    inv_tbl is not None
                    and self._pyiceberg_table_or_none(MANIFEST_TABLE) is not None
                ):
                    from pyiceberg.expressions import In

                    committed = self._pyiceberg_committed_batches_for_inventory(types)
                    if committed:
                        cid_spellings = sorted(
                            {
                                s
                                for cid, _ in wanted_pairs
                                for s in _inventory_filter_values(cid)
                            }
                        )
                        sk_spellings = sorted(
                            {
                                s
                                for _, sk in wanted_pairs
                                for s in _inventory_filter_values(sk)
                            }
                        )
                        inv_filter = _balanced_and(
                            (
                                In("target_type", list(types)),
                                In("competition_id", cid_spellings),
                                In("source_season_key", sk_spellings),
                            )
                        )
                        available = {field.name for field in inv_tbl.schema().fields}
                        wanted_cols = (
                            "target_type",
                            "competition_id",
                            "source_season_key",
                            "json_path",
                            "disposition",
                            "_target_batch_id",
                        )
                        present = tuple(col for col in wanted_cols if col in available)
                        found: set[tuple[Any, ...]] = set()
                        exact_filters = (
                            ("target_type", list(types)),
                            ("competition_id", cid_spellings),
                            ("source_season_key", sk_spellings),
                        )
                        for batch in self._pyiceberg_stream_scan(
                            inv_tbl, present, row_filter=inv_filter
                        ):
                            filtered = self._pyiceberg_filter_inventory_batch(
                                batch,
                                exact_filters=exact_filters,
                            )
                            if filtered.num_rows == 0:
                                continue
                            col_map = {
                                col: (
                                    filtered.column(col).to_pylist()
                                    if col in available
                                    else [None] * filtered.num_rows
                                )
                                for col in wanted_cols
                            }
                            for tt_raw, cid_raw, sk_raw, jp_raw, disp_raw, bid_raw in zip(
                                col_map["target_type"],
                                col_map["competition_id"],
                                col_map["source_season_key"],
                                col_map["json_path"],
                                col_map["disposition"],
                                col_map["_target_batch_id"],
                            ):
                                if bid_raw is None or str(bid_raw) not in committed:
                                    continue
                                cid_norm = _dedup_key_value(cid_raw)
                                sk_norm = _dedup_key_value(sk_raw)
                                if (cid_norm or "", sk_norm or "") not in wanted_pairs:
                                    continue
                                found.add(
                                    (
                                        _dedup_key_value(tt_raw),
                                        cid_norm,
                                        sk_norm,
                                        _dedup_key_value(jp_raw),
                                        _dedup_key_value(disp_raw),
                                    )
                                )
                                if len(found) >= 16384:
                                    break
                            if len(found) >= 16384:
                                break
                        self._discovery_inventory = found
            except Exception:
                logger.warning(
                    "FotMob scope inventory preload failed; using scoped reads",
                    exc_info=True,
                )
            try:
                yield
            finally:
                self._discovery_inventory = previous
            return

        getter = getattr(self.writer, "_get_trino_manager", None)
        if not types or len(group) < 2 or getter is None:
            yield
            return
        safe_types = ", ".join(
            "'" + target_type.replace("'", "''") + "'" for target_type in types
        )
        pairs = {
            f"({cid}, {season})"
            for competition_id, season_key in group
            for cid in _inventory_sql_values(str(competition_id))
            for season in _inventory_sql_values(_dedup_key_value(season_key) or "")
        }
        safe_version = PARSER_VERSION.replace("'", "''")
        previous = self._discovery_inventory
        self._discovery_inventory = set()
        try:
            trino = getter()
            if trino.table_exists(self.schema, "fotmob_field_inventory"):
                records = trino.execute_query(f"""
                    SELECT DISTINCT i.target_type, i.competition_id, i.source_season_key, i.json_path, i.disposition
                    FROM {self.catalog}.{self.schema}.fotmob_field_inventory i
                    JOIN {self.catalog}.{self.schema}.{MANIFEST_TABLE} m ON m.batch_id = i._target_batch_id
                    WHERE i.target_type IN ({safe_types}) AND m.parser_version = '{safe_version}'
                      AND m.status IN ('success', 'not_modified')
                      AND (i.competition_id, i.source_season_key) IN ({", ".join(sorted(pairs))})
                    LIMIT 16384
                """)
                self._discovery_inventory = {
                    tuple(_dedup_key_value(v) for v in record)
                    for record in records
                }
        except Exception:
            logger.warning(
                "FotMob scope inventory preload failed; using scoped reads",
                exc_info=True,
            )
        try:
            yield
        finally:
            self._discovery_inventory = previous

    def _seed_scope_keys(
        self,
        table: str,
        key_columns: tuple[str, ...],
        key: tuple[Optional[str], ...],
    ) -> None:
        """Lazily fold a scope's already-written dedup keys into the seen-set.

        Iterations resume mid-scope, so the json paths a season's matches
        share were usually written by an earlier run already — re-learning
        them re-writes ~150k inventory rows per scope.  One manifest-gated
        ``SELECT DISTINCT`` per (target_type, competition, season) replaces
        that. Metadata/query failures propagate: an uncommitted physical row
        or an unavailable manifest is not authoritative inventory state.
        """

        scope = (table,) + key[:3]
        if key[0] in INVENTORY_PRELOAD_SKIP or scope in self._seeded_scopes:
            return
        pywriter = self._pyiceberg_writer()
        if pywriter is not None:
            inv_tbl = self._pyiceberg_table_or_none(table)
            if inv_tbl is None or self._pyiceberg_table_or_none(MANIFEST_TABLE) is None:
                self._seeded_scopes.add(scope)
                return
            from pyiceberg.expressions import EqualTo, In, IsNull

            committed_set: Optional[set[str]] = None
            if table == "fotmob_field_inventory" and key[0] is not None:
                committed_set = self._pyiceberg_committed_batches_for_inventory(
                    (str(key[0]),)
                )
                if not committed_set:
                    self._seeded_scopes.add(scope)
                    return

            inv_available = {field.name for field in inv_tbl.schema().fields}
            inv_preds: list[Any] = []
            exact_filters: list[tuple[str, Optional[Sequence[str]]]] = []
            for column, value in zip(key_columns[:3], key[:3]):
                if column not in inv_available:
                    continue
                if value is None:
                    inv_preds.append(IsNull(column))
                    exact_filters.append((column, None))
                else:
                    spellings = _inventory_filter_values(value)
                    inv_preds.append(
                        EqualTo(column, spellings[0])
                        if len(spellings) == 1
                        else In(column, spellings)
                    )
                    exact_filters.append((column, spellings))
            inv_row_filter = _balanced_and(inv_preds) if inv_preds else None
            wanted_cols = (*key_columns, "_target_batch_id")
            present = tuple(dict.fromkeys(col for col in wanted_cols if col in inv_available))
            tails_by_batch: dict[str, set[tuple[Optional[str], ...]]] = {}
            seen = self._seen_keys.setdefault(table, set()) if committed_set is not None else None
            prefix_cols = key_columns[:3]
            tail_cols = key_columns[3:]

            for batch in self._pyiceberg_stream_scan(
                inv_tbl, present, row_filter=inv_row_filter
            ):
                filtered = self._pyiceberg_filter_inventory_batch(
                    batch,
                    exact_filters=exact_filters,
                )
                if filtered.num_rows == 0:
                    continue
                n_rows = filtered.num_rows
                col_map = {
                    col: (
                        filtered.column(col).to_pylist()
                        if col in inv_available
                        else [None] * n_rows
                    )
                    for col in (*key_columns, "_target_batch_id")
                }
                prefix_lists = [col_map[col] for col in prefix_cols]
                tail_lists = [col_map[col] for col in tail_cols]
                bid_list = col_map["_target_batch_id"]
                for idx in range(n_rows):
                    bid = bid_list[idx]
                    if bid is None:
                        continue
                    bid_str = str(bid)
                    if committed_set is not None and bid_str not in committed_set:
                        continue
                    row_prefix = tuple(
                        _dedup_key_value(plist[idx]) for plist in prefix_lists
                    )
                    if row_prefix != key[:3]:
                        continue
                    full_key = key[:3] + tuple(
                        _dedup_key_value(tlist[idx]) for tlist in tail_lists
                    )
                    if seen is not None:
                        seen.add(full_key)
                    else:
                        tails_by_batch.setdefault(bid_str, set()).add(full_key)

            if committed_set is None and tails_by_batch:
                candidate_batches = sorted(tails_by_batch)
                manifest_types = _manifest_target_types_for_inventory(key[0])
                committed: set[str] = set()
                for offset in range(0, len(candidate_batches), 500):
                    chunk = candidate_batches[offset : offset + 500]
                    m_preds: list[Any] = [
                        EqualTo("parser_version", PARSER_VERSION),
                        In("status", list(SUCCESS_STATES)),
                        In("batch_id", chunk),
                    ]
                    if manifest_types:
                        m_preds.insert(
                            0,
                            EqualTo("target_type", manifest_types[0])
                            if len(manifest_types) == 1
                            else In("target_type", list(manifest_types)),
                        )
                    for m in self._pyiceberg_iter_filtered(
                        MANIFEST_TABLE,
                        ("batch_id",),
                        row_filter=_balanced_and(m_preds),
                    ):
                        if m.get("batch_id") is not None:
                            committed.add(str(m["batch_id"]))
                if committed:
                    target_seen = self._seen_keys.setdefault(table, set())
                    for bid in committed:
                        target_seen.update(tails_by_batch.get(bid, ()))
            self._seeded_scopes.add(scope)
            return

        manager_getter = getattr(self.writer, "_get_trino_manager", None)
        if manager_getter is None:
            self._seeded_scopes.add(scope)
            return
        trino = manager_getter()
        if not trino.table_exists(self.schema, table):
            self._seeded_scopes.add(scope)
            return
        conditions = []
        for column, value in zip(key_columns[:3], key[:3]):
            qualified_column = f'i."{column}"'
            if value is None:
                conditions.append(f"{qualified_column} IS NULL")
                continue
            in_list = ", ".join(_inventory_sql_values(value))
            conditions.append(f"{qualified_column} IN ({in_list})")
        tail_columns = ", ".join(f'i."{column}"' for column in key_columns[3:])
        safe_version = PARSER_VERSION.replace("'", "''")
        rows = trino.execute_query(
            f"""
            SELECT DISTINCT {tail_columns}
            FROM {self.catalog}.{self.schema}.{table} i
            INNER JOIN {self.catalog}.{self.schema}.{MANIFEST_TABLE} m
                ON m.batch_id = i._target_batch_id
            WHERE {" AND ".join(conditions)}
              AND m.parser_version = '{safe_version}'
              AND m.status IN ('success', 'not_modified')
            """
        )
        seen = self._seen_keys.setdefault(table, set())
        for row in rows:
            seen.add(key[:3] + tuple(_dedup_key_value(value) for value in row))
        self._seeded_scopes.add(scope)

    def _index_pending(self, manifest_row: Mapping[str, Any]) -> None:
        """Make a buffered commit visible to this run's incremental reads."""

        self._index_match_source(manifest_row)
        status = str(manifest_row.get("status"))
        parser_version = manifest_row.get("parser_version")
        entity_id = manifest_row.get("entity_id")
        if (
            parser_version == PARSER_VERSION
            and status in SUCCESS_STATES
            and manifest_row.get("target_type") is not None
            and manifest_row.get("batch_id") is not None
            and str(manifest_row["target_type"]) in self._committed_success_batches_by_type
        ):
            self._committed_success_batches_by_type[
                str(manifest_row["target_type"])
            ].add(str(manifest_row["batch_id"]))
        if (
            parser_version in {PARSER_VERSION, LEGACY_PARSER_VERSION}
            and status in TERMINAL_OBSERVATION_STATES
            and entity_id is not None
        ):
            raw_key = (str(manifest_row.get("target_type")), str(entity_id))
            raw_view = {
                column: manifest_row.get(column) for column in self._READ_COLUMNS
            }
            raw_view["run_id"] = manifest_row.get("run_id")
            self._pending_raw_entities[raw_key] = _newer_raw_entity_view(
                self._pending_raw_entities.get(raw_key), raw_view
            )
        if (
            parser_version != PARSER_VERSION
            or status not in TERMINAL_OBSERVATION_STATES
        ):
            return
        view = {column: manifest_row.get(column) for column in self._READ_COLUMNS}
        view["run_id"] = manifest_row.get("run_id")
        target_key = str(manifest_row.get("target_key"))
        # Keep tombstones in the pending overlay too: absence must shadow an
        # older durable success until the manifest flush lands.
        self._pending_targets[target_key] = _newer_raw_entity_view(
            self._pending_targets.get(target_key), view
        )
        if entity_id is not None:
            key = (str(manifest_row.get("target_type")), str(entity_id))
            self._pending_entities[key] = _newer_raw_entity_view(
                self._pending_entities.get(key), view
            )

    def _index_committed(self, manifest_row: Mapping[str, Any]) -> None:
        """Fold a durable commit into the preloaded index."""

        self._index_match_source(manifest_row)
        status = str(manifest_row.get("status"))
        parser_version = manifest_row.get("parser_version")
        entity_id = manifest_row.get("entity_id")
        if (
            parser_version == PARSER_VERSION
            and status in SUCCESS_STATES
            and manifest_row.get("target_type") is not None
            and manifest_row.get("batch_id") is not None
            and str(manifest_row["target_type"]) in self._committed_success_batches_by_type
        ):
            self._committed_success_batches_by_type[
                str(manifest_row["target_type"])
            ].add(str(manifest_row["batch_id"]))
        # One dict serves every index that takes this row (#2518).
        view = {column: manifest_row.get(column) for column in self._READ_COLUMNS}
        view["run_id"] = manifest_row.get("run_id")
        key = (
            None
            if entity_id is None
            else (str(manifest_row.get("target_type")), str(entity_id))
        )
        if (
            self._preloaded
            and parser_version == PARSER_VERSION
            and status in ALL_MANIFEST_STATUSES
            and key is not None
        ):
            # Failures/interruptions/exclusions are attempts too, and this
            # block must run before the terminal-state early return below so
            # flush()/abort() commits stay visible to latest_entity_attempt.
            previous = self._attempt_entity_index.get(key)
            if previous is None or (
                (_completed_at_key(view), str(view.get("batch_id") or ""))
                >= (_completed_at_key(previous), str(previous.get("batch_id") or ""))
            ):
                self._attempt_entity_index[key] = view
        if (
            self._preloaded
            and parser_version in {PARSER_VERSION, LEGACY_PARSER_VERSION}
            and status in TERMINAL_OBSERVATION_STATES
            and key is not None
        ):
            _keep_newest(self._raw_entity_index, key, view)
        if (
            not self._preloaded
            or parser_version != PARSER_VERSION
            or status not in TERMINAL_OBSERVATION_STATES
        ):
            return
        target_key = str(manifest_row.get("target_key"))
        _keep_newest(self._manifest_index, target_key, view)
        if key is not None:
            _keep_newest(self._entity_index, key, view)
        if str(manifest_row.get("run_id") or "") == self._preloaded_run_id:
            _keep_newest(self._run_manifest_index, target_key, view)
            if key is not None:
                _keep_newest(self._run_entity_index, key, view)

    def preload_manifest_index(
        self,
        run_id: Optional[str] = None,
        *,
        target_types: Optional[Iterable[str]] = None,
    ) -> int:
        """Load every committed target once so per-target reads never query.

        The index is authoritative afterwards: a key that is absent was never
        committed, so a miss answers ``None`` without a Trino round-trip.
        Commits update it, which keeps replay/dedup decisions correct.  When an
        exact ``run_id`` is supplied, a second bounded index supports
        publication-local resume without treating an older generation as work
        completed by the current writer.
        """

        normalized_run_id = str(run_id).strip() if run_id is not None else None
        if run_id is not None and not normalized_run_id:
            raise ValueError("run_id must not be empty")
        normalized_types: Optional[frozenset[str]] = None
        if target_types is not None:
            normalized_types = frozenset(
                str(tt).strip() for tt in target_types if str(tt).strip()
            )
            if not normalized_types:
                raise ValueError("target_types must not be empty")

        pywriter = self._pyiceberg_writer()
        if pywriter is not None:
            manifest_tbl = self._pyiceberg_table_or_none(MANIFEST_TABLE)
            if manifest_tbl is None:
                self._manifest_index = {}
                self._entity_index = {}
                self._raw_entity_index = {}
                self._attempt_entity_index = {}
                self._run_manifest_index = {}
                self._run_entity_index = {}
                self._committed_success_batches_by_type = {}
                self._preloaded_run_id = normalized_run_id
                self._preloaded_target_types = normalized_types
                self._preloaded = True
                return 0
            from pyiceberg.expressions import EqualTo, In
            from pyiceberg.transforms import IdentityTransform

            self._manifest_index = {}
            self._entity_index = {}
            self._raw_entity_index = {}
            self._attempt_entity_index = {}
            self._run_manifest_index = {}
            self._run_entity_index = {}
            self._committed_success_batches_by_type = {}
            self._preloaded_run_id = normalized_run_id
            self._preloaded_target_types = normalized_types

            scan_cols = (*self._READ_COLUMNS, "run_id", "target_type", "entity_id")
            available = {field.name for field in manifest_tbl.schema().fields}
            present = tuple(col for col in scan_cols if col in available)
            valid_pvs = {PARSER_VERSION, LEGACY_PARSER_VERSION}
            intern = sys.intern
            # Skip redundant Arrow row_filter when scanning all types (Python loop filters pv/status).
            manifest_filter = (
                None
                if normalized_types is None
                else (
                    EqualTo("target_type", next(iter(normalized_types)))
                    if len(normalized_types) == 1
                    else In("target_type", sorted(normalized_types))
                )
            )

            self._check_writer_read_authority()
            scan = (
                manifest_tbl.scan(row_filter=manifest_filter, selected_fields=present)
                if manifest_filter is not None
                else manifest_tbl.scan(selected_fields=present)
            )
            all_tasks = list(scan.plan_files())
            specs = manifest_tbl.specs()
            schema = manifest_tbl.schema()
            spec_tt_idx: dict[int, Optional[int]] = {}
            grouped_tasks: dict[str, list[Any]] = {}
            all_partitioned = True
            for task in all_tasks:
                spec_id = task.file.spec_id
                if spec_id not in spec_tt_idx:
                    tt_pos: Optional[int] = None
                    spec = specs.get(spec_id)
                    if spec is not None:
                        for pos, pfield in enumerate(spec.fields):
                            if not isinstance(pfield.transform, IdentityTransform):
                                continue
                            try:
                                if schema.find_field(pfield.source_id).name == "target_type":
                                    tt_pos = pos
                                    break
                            except Exception:
                                continue
                    spec_tt_idx[spec_id] = tt_pos
                pos = spec_tt_idx[spec_id]
                if pos is None:
                    all_partitioned = False
                    break
                tt_val = task.file.partition[pos]
                grouped_tasks.setdefault("" if tt_val is None else str(tt_val), []).append(
                    task
                )
            task_groups = (
                list(grouped_tasks.values())
                if all_partitioned
                else ([all_tasks] if all_tasks else [])
            )

            rank_cols = (
                "target_key",
                "batch_id",
                "parser_version",
                "status",
                "capabilities_json",
                "target_type",
                "entity_id",
            )
            if normalized_run_id is not None:
                rank_cols = (*rank_cols, "run_id")
            heavy_cols = tuple(
                col for col in scan_cols if col not in rank_cols
            )
            heavy_present = [col for col in heavy_cols if col in available]

            mi_ranks: dict[str, tuple[int, int, int, str, str]] = {}
            run_mi_ranks: dict[str, tuple[int, int, int, str, str]] = {}
            ei_ranks: dict[tuple[str, str], tuple[int, int, int, str, str]] = {}
            rei_ranks: dict[tuple[str, str], tuple[int, int, int, str, str]] = {}
            run_ei_ranks: dict[tuple[str, str], tuple[int, int, int, str, str]] = {}
            aei_ranks: dict[tuple[str, str], tuple[int, str]] = {}
            aei_runs: dict[tuple[str, str], Any] = {}

            for group_tasks in task_groups:
                for batch in stream_pyiceberg_tasks(
                    manifest_tbl,
                    group_tasks,
                    present,
                    row_filter=manifest_filter,
                    check_fn=self._check_writer_read_authority,
                    parquet_row_threshold=50_000,
                ):
                    n_rows = batch.num_rows
                    if n_rows == 0:
                        continue
                    fet_us_list = _arrow_ts_us_list(batch, "fetched_at", available, n_rows)
                    comp_us_list = _arrow_ts_us_list(batch, "completed_at", available, n_rows)
                    r_lists = {
                        col: (
                            batch.column(col).to_pylist()
                            if col in available
                            else [None] * n_rows
                        )
                        for col in rank_cols
                    }
                    tk_list = r_lists["target_key"]
                    bid_list = r_lists["batch_id"]
                    pv_list = r_lists["parser_version"]
                    st_list = r_lists["status"]
                    cap_list = r_lists["capabilities_json"]
                    tt_list = r_lists["target_type"]
                    eid_list = r_lists["entity_id"]
                    run_r_list = r_lists.get("run_id")

                    b_mi: dict[str, int] = {}
                    b_ei: dict[tuple[str, str], int] = {}
                    b_rei: dict[tuple[str, str], int] = {}
                    b_aei: dict[tuple[str, str], int] = {}
                    b_run_mi: dict[str, int] = {}
                    b_run_ei: dict[tuple[str, str], int] = {}

                    for idx in range(n_rows):
                        pv = pv_list[idx]
                        if pv not in valid_pvs:
                            continue
                        st = st_list[idx]
                        if st not in ALL_MANIFEST_STATUSES:
                            continue
                        is_v2 = pv == PARSER_VERSION
                        is_terminal = st in TERMINAL_OBSERVATION_STATES
                        raw_eid = eid_list[idx]
                        if not is_terminal and (not is_v2 or raw_eid is None):
                            continue

                        raw_tt = tt_list[idx]
                        t_type_str = intern(str(raw_tt)) if raw_tt is not None else None
                        ent_key = (
                            None
                            if raw_eid is None
                            else ("None" if t_type_str is None else t_type_str, str(raw_eid))
                        )
                        tk_s = str(tk_list[idx])
                        bid_val = bid_list[idx]
                        bid_s = "" if bid_val is None else str(bid_val)
                        comp_us = comp_us_list[idx]

                        if is_terminal:
                            obs_us = _extract_source_observed_at_us(cap_list[idx])
                            src_us = (
                                obs_us
                                if obs_us != _TS_MISSING
                                else (
                                    fet_us_list[idx]
                                    if fet_us_list[idx] != _TS_MISSING
                                    else comp_us
                                )
                            )
                            term_rank = (
                                1 if is_v2 else 0,
                                src_us,
                                comp_us,
                                bid_s,
                                tk_s,
                            )
                            if is_v2:
                                prev_mi = mi_ranks.get(tk_s)
                                if prev_mi is None or term_rank >= prev_mi:
                                    mi_ranks[tk_s] = term_rank
                                    b_mi[tk_s] = idx
                                if ent_key is not None:
                                    prev_ei = ei_ranks.get(ent_key)
                                    if prev_ei is None or term_rank >= prev_ei:
                                        ei_ranks[ent_key] = term_rank
                                        b_ei[ent_key] = idx
                                if (
                                    normalized_run_id is not None
                                    and run_r_list is not None
                                    and str(run_r_list[idx] or "") == normalized_run_id
                                ):
                                    prev_rmi = run_mi_ranks.get(tk_s)
                                    if prev_rmi is None or term_rank >= prev_rmi:
                                        run_mi_ranks[tk_s] = term_rank
                                        b_run_mi[tk_s] = idx
                                    if ent_key is not None:
                                        prev_rei_r = run_ei_ranks.get(ent_key)
                                        if prev_rei_r is None or term_rank >= prev_rei_r:
                                            run_ei_ranks[ent_key] = term_rank
                                            b_run_ei[ent_key] = idx
                            if ent_key is not None:
                                prev_rei = rei_ranks.get(ent_key)
                                if prev_rei is None or term_rank >= prev_rei:
                                    rei_ranks[ent_key] = term_rank
                                    b_rei[ent_key] = idx

                        if is_v2 and ent_key is not None:
                            att_rank = (comp_us, bid_s)
                            prev_aei = aei_ranks.get(ent_key)
                            if prev_aei is None or att_rank >= prev_aei:
                                aei_ranks[ent_key] = att_rank
                                b_aei[ent_key] = idx

                    needed_set = (
                        set(b_mi.values())
                        | set(b_ei.values())
                        | set(b_rei.values())
                        | set(b_aei.values())
                        | set(b_run_mi.values())
                        | set(b_run_ei.values())
                    )
                    if not needed_set:
                        continue
                    needed_idxs = sorted(needed_set)
                    pos_map = {orig_idx: t_pos for t_pos, orig_idx in enumerate(needed_idxs)}
                    n_needed = len(needed_idxs)
                    taken = (
                        batch.select(heavy_present).take(needed_idxs)
                        if heavy_present
                        else None
                    )
                    h_lists = {
                        col: (
                            taken.column(col).to_pylist()
                            if taken is not None and col in available
                            else [None] * n_needed
                        )
                        for col in heavy_cols
                    }
                    ch_list = h_lists["content_hash"]
                    raw_list = h_lists["raw_uri"]
                    stale_list = h_lists["stale"]
                    fet_list = h_lists["fetched_at"]
                    comp_list = h_lists["completed_at"]
                    act_list = h_lists["actual_counts_json"]
                    err_list = h_lists["error_code"]
                    run_h_list = h_lists.get("run_id")

                    view_idxs = (
                        set(b_mi.values())
                        | set(b_ei.values())
                        | set(b_rei.values())
                        | set(b_aei.values())
                    )
                    run_view_idxs = set(b_run_mi.values()) | set(b_run_ei.values())
                    idx_to_view: dict[int, _CompactManifestView] = {}
                    idx_to_run_view: dict[int, _CompactManifestView] = {}

                    def _build_values(orig_idx: int) -> tuple[Any, ...]:
                        t_pos = pos_map[orig_idx]
                        err_val = err_list[t_pos]
                        if isinstance(err_val, str):
                            err_val = intern(err_val)
                        cap_val = cap_list[orig_idx]
                        if isinstance(cap_val, str) and len(cap_val) <= 256:
                            cap_val = intern(cap_val)
                        act_val = act_list[t_pos]
                        if isinstance(act_val, str) and len(act_val) <= 256:
                            act_val = intern(act_val)
                        return (
                            tk_list[orig_idx],
                            bid_list[orig_idx],
                            ch_list[t_pos],
                            raw_list[t_pos],
                            intern(pv_list[orig_idx]),
                            intern(st_list[orig_idx]),
                            stale_list[t_pos],
                            fet_list[t_pos],
                            comp_list[t_pos],
                            act_val,
                            cap_val,
                            err_val,
                        )

                    for orig_idx in needed_idxs:
                        vals = _build_values(orig_idx)
                        if orig_idx in view_idxs:
                            idx_to_view[orig_idx] = _CompactManifestView(vals)
                        if orig_idx in run_view_idxs:
                            idx_to_run_view[orig_idx] = _CompactManifestView(
                                vals, run_id=normalized_run_id
                            )

                    for tk_s, w_idx in b_mi.items():
                        self._manifest_index[tk_s] = idx_to_view[w_idx]
                    for ent_key, w_idx in b_ei.items():
                        self._entity_index[ent_key] = idx_to_view[w_idx]
                    for ent_key, w_idx in b_rei.items():
                        self._raw_entity_index[ent_key] = idx_to_view[w_idx]
                    for ent_key, w_idx in b_aei.items():
                        raw_run = (
                            run_r_list[w_idx]
                            if run_r_list is not None
                            else run_h_list[pos_map[w_idx]]
                        )
                        run_val = intern(raw_run) if isinstance(raw_run, str) else raw_run
                        self._attempt_entity_index[ent_key] = idx_to_view[w_idx]
                        aei_runs[ent_key] = run_val
                    for tk_s, w_idx in b_run_mi.items():
                        self._run_manifest_index[tk_s] = idx_to_run_view[w_idx]
                    for ent_key, w_idx in b_run_ei.items():
                        self._run_entity_index[ent_key] = idx_to_run_view[w_idx]

                for ent_key, run_val in aei_runs.items():
                    attempt_view = self._attempt_entity_index.get(ent_key)
                    if attempt_view is not None:
                        attempt_view.set_run_id(run_val)
                ei_ranks.clear()
                rei_ranks.clear()
                run_ei_ranks.clear()
                aei_ranks.clear()
                aei_runs.clear()

            del mi_ranks, run_mi_ranks
            self._preloaded = True
            return sum(
                v.get("status") in SUCCESS_STATES
                for v in self._manifest_index.values()
            )

        manager_getter = getattr(self.writer, "_get_trino_manager", None)
        if manager_getter is None:
            return 0
        trino = manager_getter()
        if not trino.table_exists(self.schema, MANIFEST_TABLE):
            self._raw_entity_index = {}
            self._attempt_entity_index = {}
            self._run_manifest_index = {}
            self._run_entity_index = {}
            self._committed_success_batches_by_type = {}
            self._preloaded_run_id = normalized_run_id
            self._preloaded_target_types = normalized_types
            self._preloaded = True
            return 0
        columns = ", ".join(self._READ_COLUMNS)
        safe_version = PARSER_VERSION.replace("'", "''")
        type_filter = (
            ""
            if normalized_types is None
            else "\n                  AND target_type IN ("
            + ", ".join("'" + t.replace("'", "''") + "'" for t in sorted(normalized_types))
            + ")"
        )
        rows = trino.execute_query(
            f"""
            SELECT {columns}, target_type, entity_id
            FROM (
                SELECT {columns}, target_type, entity_id,
                       ROW_NUMBER() OVER (
                           PARTITION BY target_key ORDER BY {SOURCE_OBSERVATION_ORDER} completed_at DESC, batch_id DESC, target_key DESC
                       ) AS rn
                FROM {self.catalog}.{self.schema}.{MANIFEST_TABLE}
                WHERE parser_version = '{safe_version}'
                  AND status IN ('success', 'not_modified', 'not_available'){type_filter}
            )
            WHERE rn = 1
            """
        )
        width = len(self._READ_COLUMNS)
        self._manifest_index = {}
        self._entity_index = {}
        latest_entities: dict[tuple[str, str], dict[str, Any]] = {}
        for row in rows:
            view = dict(zip(self._READ_COLUMNS, row[:width]))
            if view.get("parser_version") != PARSER_VERSION:
                continue
            target_type, entity_id = row[width], row[width + 1]
            self._manifest_index[str(view["target_key"])] = view
            if entity_id is not None:
                key = (str(target_type), str(entity_id))
                previous = latest_entities.get(key)
                # A rotating Next.js build id gives one entity several target
                # keys; an entity-specific absence must supersede all of them.
                if previous is None or _raw_entity_rank(view) >= _raw_entity_rank(previous):
                    latest_entities[key] = view
        self._entity_index = latest_entities
        # Each row list is about half the peak of the preload: it is released
        # as soon as its index is built, not when the method returns (#2518).
        del rows
        self._run_manifest_index = {}
        self._run_entity_index = {}
        self._preloaded_run_id = normalized_run_id
        if normalized_run_id is not None:
            safe_run_id = normalized_run_id.replace("'", "''")
            run_rows = trino.execute_query(
                f"""
                SELECT {columns}, target_type, entity_id
                FROM (
                    SELECT {columns}, target_type, entity_id,
                           ROW_NUMBER() OVER (
                               PARTITION BY target_key
                               ORDER BY {SOURCE_OBSERVATION_ORDER} completed_at DESC, batch_id DESC
                           ) AS rn
                    FROM {self.catalog}.{self.schema}.{MANIFEST_TABLE}
                    WHERE parser_version = '{safe_version}'
                      AND run_id = '{safe_run_id}'
                      AND status IN (
                          'success', 'not_modified', 'not_available'
                      ){type_filter}
                )
                WHERE rn = 1
                """
            )
            latest_run_entities: dict[tuple[str, str], dict[str, Any]] = {}
            for row in run_rows:
                view = dict(zip(self._READ_COLUMNS, row[:width]))
                view["run_id"] = normalized_run_id
                target_type, entity_id = row[width], row[width + 1]
                if (
                    view.get("parser_version") != PARSER_VERSION
                    or view.get("status") not in TERMINAL_OBSERVATION_STATES
                ):
                    continue
                self._run_manifest_index[str(view["target_key"])] = view
                if entity_id is not None:
                    key = (str(target_type), str(entity_id))
                    previous = latest_run_entities.get(key)
                    if previous is None or _raw_entity_rank(view) >= _raw_entity_rank(previous):
                        latest_run_entities[key] = view
            self._run_entity_index = latest_run_entities
            del run_rows
        safe_legacy_version = LEGACY_PARSER_VERSION.replace("'", "''")
        raw_rows = trino.execute_query(
            f"""
            SELECT {columns}, target_type, entity_id
            FROM (
                SELECT {columns}, target_type, entity_id,
                       ROW_NUMBER() OVER (
                           PARTITION BY target_type, entity_id
                           ORDER BY
                               CASE WHEN parser_version = '{safe_version}'
                                    THEN 1 ELSE 0 END DESC,
                               {SOURCE_OBSERVATION_ORDER} completed_at DESC, batch_id DESC, target_key DESC
                       ) AS rn
                FROM {self.catalog}.{self.schema}.{MANIFEST_TABLE}
                WHERE parser_version IN (
                          '{safe_version}', '{safe_legacy_version}'
                      )
                  AND status IN ('success', 'not_modified', 'not_available')
                  AND entity_id IS NOT NULL{type_filter}
            )
            WHERE rn = 1
            """
        )
        self._raw_entity_index = {}
        for row in raw_rows:
            target_type, entity_id = row[width], row[width + 1]
            if entity_id is None:
                continue
            key = (str(target_type), str(entity_id))
            # The newest current-version row of an entity is the one the
            # manifest index already holds for it: share that dict (#2518).
            view = _indexed_view(self._entity_index, key, row, self._READ_COLUMNS) or dict(
                zip(self._READ_COLUMNS, row[:width])
            )
            if (
                view.get("parser_version")
                not in {PARSER_VERSION, LEGACY_PARSER_VERSION}
                or view.get("status") not in TERMINAL_OBSERVATION_STATES
            ):
                continue
            _keep_newest(self._raw_entity_index, key, view)
        del raw_rows
        # The newest attempt per entity across ALL statuses backs
        # latest_entity_attempt; without this preload it cost one manifest
        # round-trip per match in production (3,649 queries/day).
        safe_statuses = ", ".join(f"'{status.value}'" for status in ManifestStatus)
        attempt_rows = trino.execute_query(
            f"""
            SELECT {columns}, run_id, target_type, entity_id
            FROM (
                SELECT {columns}, run_id, target_type, entity_id,
                       ROW_NUMBER() OVER (
                           PARTITION BY target_type, entity_id
                           ORDER BY completed_at DESC, batch_id DESC
                       ) AS rn
                FROM {self.catalog}.{self.schema}.{MANIFEST_TABLE}
                WHERE parser_version = '{safe_version}'
                  AND status IN ({safe_statuses})
                  AND entity_id IS NOT NULL{type_filter}
            )
            WHERE rn = 1
            """
        )
        self._attempt_entity_index = {}
        for row in attempt_rows:
            if len(row) == width + 3:
                run_id = row[width]
                target_type, entity_id = row[width + 1], row[width + 2]
            elif len(row) == width + 2:
                # Older test doubles return the pre-attempt-index row shape.
                run_id = None
                target_type, entity_id = row[width], row[width + 1]
            else:
                continue
            if entity_id is None:
                continue
            # The newest attempt of an entity is usually a row the manifest
            # index already holds: share that dict and keep the run id in it
            # (#2518).  A failure is not in that index and keeps its own.
            key = (str(target_type), str(entity_id))
            view = (
                _indexed_view(self._entity_index, key, row, self._READ_COLUMNS)
                or _indexed_view(self._manifest_index, str(row[0]), row, self._READ_COLUMNS)
                or dict(zip(self._READ_COLUMNS, row[:width]))
            )
            if (
                view.get("parser_version") != PARSER_VERSION
                or view.get("status") not in ALL_MANIFEST_STATUSES
            ):
                continue
            view["run_id"] = run_id
            previous = self._attempt_entity_index.get(key)
            if previous is None or (
                _completed_at_key(view), str(view.get("batch_id") or "")
            ) >= (
                _completed_at_key(previous), str(previous.get("batch_id") or "")
            ):
                self._attempt_entity_index[key] = view
        del attempt_rows
        self._preloaded_target_types = normalized_types
        self._committed_success_batches_by_type = {}
        self._preloaded = True
        return sum(view.get("status") in SUCCESS_STATES for view in self._manifest_index.values())

    @staticmethod
    def _manifest_fingerprint(row: Mapping[str, Any]) -> tuple[Any, ...]:
        """Logical manifest identity used to resolve ambiguous appends.

        SUCCESS and NOT_MODIFIED deliberately share a publishable fingerprint:
        both expose the same deterministic physical batch. ``run_id`` is the
        durable observation identity: a retry after a lost writer response in
        the same run is reconciled, while a later run that validates identical
        bytes still appends a fresh manifest/freshness observation.
        Failure/tombstone states remain distinct so an older failure with the
        same target bytes can never be mistaken for a later success.

        Скоуп наблюдения (``competition_id``/``source_season_key``/``stage_id``/
        ``entity_id``) входит в отпечаток обязательно: у глобальной цели
        (``/teams?id=N``) ``target_key`` скоупа не содержит, поэтому без этих
        колонок наблюдения одной команды в двух турнирах сливались в один
        отпечаток — и волна либо падала «расхождением» при целой таблице, либо
        молча выбрасывала наблюдение второго скоупа (#1255).
        """

        status = str(row.get("status"))
        semantic_status = "published" if status in SUCCESS_STATES else status

        def _scope(column: str) -> Optional[str]:
            value = row.get(column)
            return None if value is None else str(value)

        return (
            str(row.get("batch_id")),
            str(row.get("target_key")),
            None if row.get("content_hash") is None else str(row.get("content_hash")),
            str(row.get("parser_version")),
            str(row.get("run_id")),
            semantic_status,
            _scope("competition_id"),
            _scope("source_season_key"),
            _scope("stage_id"),
            _scope("entity_id"),
            (
                source_observed_at(row).isoformat()
                if row.get("target_type") == "match"
                and status in {"success", "not_modified"}
                and source_observed_at(row) is not None else None
            ),
        )

    def _stored_manifest_fingerprints(
        self,
        batch_ids: Iterable[str],
    ) -> Optional[dict[tuple[Any, ...], int]]:
        """Return stored manifest semantics for deterministic batch IDs."""

        pywriter = self._pyiceberg_writer()
        if pywriter is not None:
            resolved = tuple(dict.fromkeys(str(value) for value in batch_ids))
            if not resolved or self._pyiceberg_table_or_none(MANIFEST_TABLE) is None:
                return {}
            from pyiceberg.expressions import In

            cols = (
                "run_id",
                "batch_id",
                "target_key",
                "content_hash",
                "parser_version",
                "status",
                "competition_id",
                "source_season_key",
                "stage_id",
                "entity_id",
                "target_type",
                "capabilities_json",
                "stale",
                "fetched_at",
            )
            fingerprints: dict[tuple[Any, ...], int] = {}
            for offset in range(0, len(resolved), 500):
                chunk = list(resolved[offset : offset + 500])
                for row in self._pyiceberg_scan_filtered(
                    MANIFEST_TABLE,
                    cols,
                    row_filter=In("batch_id", chunk),
                ):
                    fp = self._manifest_fingerprint(row)
                    fingerprints[fp] = fingerprints.get(fp, 0) + 1
            return fingerprints

        manager_getter = getattr(self.writer, "_get_trino_manager", None)
        if manager_getter is None:
            return None
        trino = manager_getter()
        resolved = tuple(dict.fromkeys(str(value) for value in batch_ids))
        if not resolved or not trino.table_exists(self.schema, MANIFEST_TABLE):
            return {}
        fingerprints: dict[tuple[Any, ...], int] = {}
        for offset in range(0, len(resolved), 500):
            chunk = resolved[offset : offset + 500]
            values = ", ".join("'" + value.replace("'", "''") + "'" for value in chunk)
            rows = trino.execute_query(
                f"""
                SELECT run_id, batch_id, target_key, content_hash,
                       parser_version, status, competition_id,
                       source_season_key, stage_id, entity_id,
                       target_type, capabilities_json, stale, fetched_at
                FROM {self.catalog}.{self.schema}.{MANIFEST_TABLE}
                WHERE batch_id IN ({values})
                """
            )
            for (
                run_id,
                batch_id,
                target_key,
                content_hash,
                parser_version,
                status,
                competition_id,
                source_season_key,
                stage_id,
                entity_id,
                target_type, capabilities_json, stale, fetched_at,
            ) in rows:
                fingerprint = self._manifest_fingerprint(
                    {
                        "run_id": run_id,
                        "batch_id": batch_id,
                        "target_key": target_key,
                        "content_hash": content_hash,
                        "parser_version": parser_version,
                        "status": status,
                        "competition_id": competition_id,
                        "source_season_key": source_season_key,
                        "stage_id": stage_id,
                        "entity_id": entity_id,
                        "target_type": target_type,
                        "capabilities_json": capabilities_json,
                        "stale": stale, "fetched_at": fetched_at,
                    }
                )
                fingerprints[fingerprint] = fingerprints.get(fingerprint, 0) + 1
        return fingerprints

    def _stored_batch_rows(
        self, table: str, batch_ids: Iterable[str], columns: Sequence[str]
    ) -> Optional[tuple[dict[str, list[dict[str, Any]]], dict[str, str]]]:
        """Read only pending batches and fields; query/schema failures propagate."""

        pywriter = self._pyiceberg_writer()
        if pywriter is not None:
            from pyiceberg.expressions import In
            from pyiceberg.io.pyarrow import schema_to_pyarrow
            from scrapers.fotmob.trino_instrumentation import (
                iceberg_arrow_to_trino_types,
            )

            batches = tuple(dict.fromkeys(str(value) for value in batch_ids))
            stored: dict[str, list[dict[str, Any]]] = {batch: [] for batch in batches}
            target = self._pyiceberg_table_or_none(table)
            if target is None:
                return stored, {}
            types = iceberg_arrow_to_trino_types(schema_to_pyarrow(target.schema()))
            if "_target_batch_id" not in types:
                raise RuntimeError(f"{table}: cannot reconcile without _target_batch_id")
            projection = ("_target_batch_id", *columns)
            available = {field.name for field in target.schema().fields}
            present = tuple(dict.fromkeys(col for col in projection if col in available))
            probe_cols = ("_target_batch_id",)
            need_two_phase = len(present) > 1
            for offset in range(0, len(batches), 500):
                chunk = list(batches[offset : offset + 500])
                chunk_filter = In("_target_batch_id", chunk)
                self._check_writer_read_authority()
                tasks = list(
                    target.scan(
                        row_filter=chunk_filter,
                        selected_fields=probe_cols if need_two_phase else present,
                    ).plan_files()
                )
                if not tasks:
                    continue
                if need_two_phase:
                    chunk_set = set(chunk)
                    probe_groups = _group_probe_tasks(
                        tasks,
                        byte_threshold=_STORED_BATCH_PROBE_BYTE_THRESHOLD,
                        max_group_bytes=_STORED_BATCH_PROBE_GROUP_MAX_BYTES,
                        max_group_files=_STORED_BATCH_PROBE_GROUP_MAX_FILES,
                    )
                    hit_tasks: list[Any] = []
                    hit_batches: set[str] = set()
                    for group in probe_groups:
                        group_matched = False
                        for batch in stream_pyiceberg_tasks(
                            target,
                            group,
                            probe_cols,
                            row_filter=chunk_filter,
                            check_fn=self._check_writer_read_authority,
                        ):
                            if batch.num_rows == 0:
                                continue
                            for raw_bid in batch.column("_target_batch_id").to_pylist():
                                if raw_bid is None:
                                    continue
                                bid_str = str(raw_bid)
                                if bid_str in chunk_set:
                                    group_matched = True
                                    hit_batches.add(bid_str)
                        if group_matched:
                            hit_tasks.extend(group)
                    if not hit_tasks:
                        continue
                    read_tasks = hit_tasks
                    read_filter = In("_target_batch_id", sorted(hit_batches))
                else:
                    read_tasks = tasks
                    read_filter = chunk_filter
                for batch in stream_pyiceberg_tasks(
                    target,
                    read_tasks,
                    present,
                    row_filter=read_filter,
                    check_fn=self._check_writer_read_authority,
                ):
                    if batch.num_rows == 0:
                        continue
                    for row in batch.to_pylist():
                        batch = str(row.pop("_target_batch_id"))
                        if batch in stored:
                            stored[batch].append({col: row.get(col) for col in columns})
                self._check_writer_read_authority()
            return stored, types

        manager_getter = getattr(self.writer, "_get_trino_manager", None)
        if manager_getter is None:
            return None
        trino = manager_getter()
        batches = tuple(dict.fromkeys(str(value) for value in batch_ids))
        stored: dict[str, list[dict[str, Any]]] = {batch: [] for batch in batches}
        if not trino.table_exists(self.schema, table):
            return stored, {}
        get_columns = getattr(trino, "get_table_columns", None)
        types = dict(get_columns(self.schema, table)) if get_columns else {}
        if get_columns and "_target_batch_id" not in types:
            raise RuntimeError(f"{table}: cannot reconcile without _target_batch_id")
        projection = ["_target_batch_id", *columns]
        expressions = []
        for column in projection:
            quoted = '"' + column.replace('"', '""') + '"'
            expressions.append(
                f"NULL AS {quoted}" if get_columns and column not in types else quoted
            )
        for offset in range(0, len(batches), 500):
            chunk = batches[offset:offset + 500]
            values = ", ".join("'" + value.replace("'", "''") + "'" for value in chunk)
            for values_row in trino.execute_query(
                f"SELECT {', '.join(expressions)} "
                f"FROM {self.catalog}.{self.schema}.{table} "
                f"WHERE _target_batch_id IN ({values})"
            ):
                row = dict(zip(projection, values_row))
                batch = str(row.pop("_target_batch_id"))
                if batch in stored:
                    stored[batch].append(row)
        return stored, types

    def _successful_batch_ids(self, batch_ids: Iterable[str]) -> Optional[set[str]]:
        fingerprints = self._stored_manifest_fingerprints(batch_ids)
        if fingerprints is None:
            return None
        return {str(key[0]) for key in fingerprints if key[5] == "published"}

    def _can_refresh_team_snapshot(
        self,
        batch_id: str,
        actual: Sequence[Mapping[str, Any]],
        pending: Sequence[Mapping[str, Any]],
    ) -> bool:
        """Only a proven singleton of the same team/raw/parser may be merged."""

        if len(actual) != 1 or len(pending) != 1:
            return False
        identity = ("team_id", "_payload_sha256", "_parser_version")
        if any(
            not pending[0].get(column)
            or actual[0].get(column) != pending[0][column]
            for column in identity
        ):
            return False
        manifests = self._stored_manifest_fingerprints([batch_id])
        if manifests is None:
            return False
        for row in self._pending_manifest:
            if (
                row.get("batch_id") == batch_id
                and row.get("target_type") == "team"
                and row.get("entity_id") == pending[0]["team_id"]
                and row.get("content_hash") == pending[0]["_payload_sha256"]
                and row.get("parser_version") == pending[0]["_parser_version"]
                and any(
                    key[0] == batch_id
                    and key[1] == row["target_key"]
                    and key[2] == row["content_hash"]
                    and key[3] == row["parser_version"]
                    and key[5] == "published"
                    and key[9] == row["entity_id"]
                    for key in manifests
                )
            ):
                return True
        return False

    def _reconcile_pending_table(
        self,
        key: tuple[str, str, Optional[tuple[str, ...]]],
    ) -> None:
        """Confirm row identity, never just equal physical row counts."""

        rows = self._pending.get(key)
        if not rows:
            self._pending.pop(key, None)
            return
        table = key[0]
        inventory_keys = DEDUP_KEYS.get(table)
        columns = sorted(
            inventory_keys or (set().union(*(row.keys() for row in rows)) - OBSERVATION_COLUMNS)
        )
        # Match _write's DataFrame coercion (int -> float with NULL siblings).
        expected_rows = pd.DataFrame(rows).to_dict("records")
        by_batch: dict[str, list[dict[str, Any]]] = {}
        original_by_batch: dict[str, list[dict[str, Any]]] = {}
        for row in expected_rows:
            by_batch.setdefault(str(row["_target_batch_id"]), []).append(row)
        for row in rows:
            original_by_batch.setdefault(str(row["_target_batch_id"]), []).append(row)
        read_columns = columns
        if table == "fotmob_team_snapshots":
            read_columns = sorted(set(columns) | {"_payload_sha256", "_parser_version"})
        result = self._stored_batch_rows(table, by_batch, read_columns)
        if result is None:
            return
        stored, types = result
        encoded_types = {**types, **{
            column: "VARCHAR" for column in columns if column.endswith("_json")
        }}
        successes: Optional[set[str]] = None
        remaining: list[dict[str, Any]] = []
        for batch_id, pending in by_batch.items():
            actual = stored[batch_id]
            present = row_multiset(actual, columns, types)
            # New JSON values are text even if the legacy physical column was
            # BOOLEAN/DOUBLE. Casting "0" to BOOLEAN here would wrongly accept
            # a corrupt false. Only the exact legacy alternative uses that type.
            wanted = row_multiset(pending, columns, encoded_types)
            if inventory_keys:
                # Inventory ownership depends on target order. Only the keys
                # this attempt still needs participate in the comparison.
                present = type(present)({digest: count for digest, count in present.items() if digest in wanted})
            if present == wanted:
                continue
            if actual and not inventory_keys:
                # v2 previously applied _scalar to raw values even in *_json.
                # Derive that exact alternative from the pending source value,
                # never by guessing the meaning of a stored string ("false"
                # could have been a source string). Every row in the batch must
                # match one whole representation, including non-JSON columns.
                legacy = [
                    {column: _scalar(json.loads(value))
                     if column.endswith("_json") and isinstance(value, JsonText)
                     else value for column, value in row.items()}
                    for row in original_by_batch[batch_id]
                ]
                legacy = pd.DataFrame(legacy).to_dict("records")
                if present == row_multiset(legacy, columns, types):
                    continue
            if (
                table == "fotmob_team_snapshots"
                and self._can_refresh_team_snapshot(batch_id, actual, pending)
            ):
                # One atomic update, never DELETE followed by INSERT. The
                # writer lock covers this read/merge; retries recheck storage.
                self._write(
                    table, original_by_batch[batch_id],
                    entity_type=key[1], partition_cols=key[2],
                    merge_keys=("_target_batch_id",),
                )
                logger.warning(
                    "%s: confirmed batch %s has changed parser representation; "
                    "merged %d row with current parse",
                    table, batch_id, len(pending),
                )
                continue
            if actual:
                if successes is None:
                    successes = self._successful_batch_ids(by_batch)
                if (
                    inventory_keys
                    and successes is not None
                    and batch_id in successes
                    and all(
                        row.get(column) is not None
                        for row in actual
                        for column in ("target_type", "json_path", "disposition")
                    )
                    and all(count == 1 for count in row_multiset(actual, columns, types).values())
                    and all(count == 1 for count in wanted.values())
                ):
                    # Inventory is a scope-wide set, not immutable target
                    # payload. A field-map revision can add dispositions under
                    # the same raw/parser batch id. Preserve published keys and
                    # append only missing ones, including after a lost response.
                    remaining.extend(
                        row for row in original_by_batch[batch_id]
                        if not row_multiset([row], columns, encoded_types).keys() <= present.keys()
                    )
                    continue
                if successes is None or batch_id in successes:
                    raise RuntimeError(
                        f"{table}: batch {batch_id} has {len(actual)} stored "
                        f"rows; expected either 0 or {len(pending)} with matching "
                        f"row identity; inspect: SELECT * FROM "
                        f"{self.catalog}.{self.schema}.{table} "
                        f"WHERE _target_batch_id='{batch_id}'"
                    )
                logger.warning(
                    "%s: unconfirmed batch %s has different row identity; "
                    "overwriting %d orphan rows with %d pending rows",
                    table, batch_id, len(actual), len(pending),
                )
                self._overwrite_batches.setdefault(table, set()).add(batch_id)
            # Pandas unboxes JsonText to str. Keep the original encoded values
            # for _write's normalization; coerced rows are only for comparison.
            remaining.extend(original_by_batch[batch_id])
        if remaining:
            self._pending[key] = remaining
        else:
            self._pending.pop(key, None)
        self._pending_rows = sum(len(value) for value in self._pending.values())

    def _orphan_delete_filter(self, table: str) -> Optional[str]:
        """DELETE-условие для обломков прерванной записи этой таблицы (#1311).

        Условие снимается сразу: повторная запись той же таблицы в этом flush
        не должна стирать только что вставленные строки.
        """

        batch_ids = self._overwrite_batches.pop(table, None)
        if not batch_ids:
            return None
        values = ", ".join(
            "'" + batch_id.replace("'", "''") + "'" for batch_id in sorted(batch_ids)
        )
        return f"_target_batch_id IN ({values})"

    def _reconcile_pending_manifest(self) -> None:
        """Drop manifest rows already committed before an ambiguous failure."""

        if not self._pending_manifest:
            return
        # Точный дубль в буфере лечится схлопыванием, а не отказом: две
        # неразличимые строки одного наблюдения — это повтор внутри рана, а не
        # доказательство половинной пачки. Наблюдения одной глобальной цели в
        # разных скоупах отпечатками теперь различаются и НЕ схлопываются
        # (#1255).
        collapsed: dict[tuple[Any, ...], dict[str, Any]] = {}
        for row in self._pending_manifest:
            collapsed.setdefault(self._manifest_fingerprint(row), row)
        if len(collapsed) != len(self._pending_manifest):
            self._pending_manifest = list(collapsed.values())
            self._rebuild_pending_indexes()
        stored = self._stored_manifest_fingerprints(
            str(row.get("batch_id")) for row in self._pending_manifest
        )
        if stored is None:
            return
        confirmed_fingerprints: set[tuple[Any, ...]] = set()
        # После схлопывания на каждый отпечаток приходится ровно одна
        # буферизованная строка, поэтому ожидание — 0 или 1.
        for fingerprint, row in collapsed.items():
            actual_count = int(stored.get(fingerprint, 0))
            if actual_count == 1:
                confirmed_fingerprints.add(fingerprint)
            elif actual_count != 0:
                raise RuntimeError(self._manifest_mismatch_message(row, actual_count))
        if not confirmed_fingerprints:
            return
        for row in self._pending_manifest:
            if self._manifest_fingerprint(row) in confirmed_fingerprints:
                self._index_committed(row)
        self._pending_manifest = [
            row
            for row in self._pending_manifest
            if self._manifest_fingerprint(row) not in confirmed_fingerprints
        ]
        self._rebuild_pending_indexes()

    def _manifest_mismatch_message(
        self,
        row: Mapping[str, Any],
        actual_count: int,
    ) -> str:
        """Закрытый отказ с готовым путём диагностики (#1255)."""

        batch_id = str(row.get("batch_id"))
        return (
            f"{MANIFEST_TABLE}: semantic batch {batch_id} "
            f"(run_id={row.get('run_id')} target_key={row.get('target_key')} "
            f"competition_id={row.get('competition_id')} "
            f"source_season_key={row.get('source_season_key')} "
            f"stage_id={row.get('stage_id')} entity_id={row.get('entity_id')}) "
            f"has {actual_count} stored rows; expected either 0 or 1; inspect: "
            "SELECT run_id, target_type, entity_id, competition_id, "
            f"source_season_key, status FROM {self.catalog}.{self.schema}."
            f"{MANIFEST_TABLE} WHERE batch_id='{batch_id}'"
        )

    def _rebuild_pending_indexes(self) -> None:
        self._pending_targets = {}
        self._pending_entities = {}
        self._pending_raw_entities = {}
        for row in self._pending_manifest:
            self._index_pending(row)

    def abort(self, reason: str) -> list[str]:
        """Record unfinished observations without publishing or flushing payload.

        An ambiguous manifest append may have completed before TERM. Reconcile
        that success first; never replace it with interruption. An interrupted
        row is diagnostic, and cannot make its physical batch immutable.
        """

        self._interrupted = True
        if self._write_guard_failure is not None:
            raise self._write_guard_failure
        if not self._pending_manifest:
            return []
        paths: list[str] = []
        with self._guarded_write():
            self._reconcile_pending_manifest()
            interrupted = []
            for row in self._pending_manifest:
                interrupted.append({
                    **row,
                    "status": ManifestStatus.INTERRUPTED.value,
                    "error_code": "terminated",
                    "error": reason,
                    "completed_at": utc_now(),
                })
            # The remaining payload belongs to an aborted attempt. Removing it
            # before the diagnostic append also makes an ambiguous abort retry
            # incapable of accidentally publishing success via flush().
            self._pending = {}
            self._pending_rows = 0
            self._pending_manifest = interrupted
            self._rebuild_pending_indexes()
            self._reconcile_pending_manifest()
            if self._pending_manifest:
                path = self._write(
                    MANIFEST_TABLE, self._pending_manifest, entity_type="ingest_manifest"
                )
                if path:
                    paths.append(path)
                for row in self._pending_manifest:
                    self._index_committed(row)
            self._pending_manifest = []
            self._rebuild_pending_indexes()
        return paths

    def flush(self, *, respect_min_interval: bool = True) -> list[str]:
        """Flush buffered targets, retrying a lost Iceberg snapshot race (#1199).

        Retrying the whole flush — not one physical write — is what makes the
        retry safe. A recognised commit conflict does not prove that nothing
        landed: the shared writer commits the target INSERT before dropping its
        staging table, so the conflict can surface after the rows are already
        visible. ``_flush_once`` re-reconciles every pending batch against
        storage first, so a confirmed batch is dropped from the buffer instead
        of being appended twice, and a partial one fails closed.

        The written-table evidence has to survive the retry as well: the DAG
        turns this list into ``bronze_inputs_changed`` and decides from it
        whether Silver needs a rebuild. A table whose rows landed but whose
        write raised afterwards produces no path at all, so ``_flush_once``
        also emits a path for every batch that reconciliation confirms as
        already stored — otherwise a retried flush would report a green run
        over a stale Silver.
        """

        from pyiceberg.exceptions import CommitFailedException
        from scrapers.base.trino_manager import _is_iceberg_commit_conflict

        # Право записи потеряно раньше — писать нечего и ждать нечего: отказ
        # обязан подняться наверх, а не превратиться в тихий пропуск целей.
        if self._write_guard_failure is not None:
            raise self._write_guard_failure
        if self._interrupted and (self._pending or self._pending_manifest):
            raise RuntimeError("FotMob repository was interrupted; retry abort or start a new attempt")
        if not self._pending and not self._pending_manifest:
            return []
        # Пауза N1/N2 держится ДО захвата замка писателя: спать, держа общий
        # bronze-замок, — значит блокировать каждого другого писателя на всё
        # время охлаждения. Аварийный вызов (respect_min_interval=False)
        # пропускает ожидание: ран уже падает, задержка его не лечит.
        if respect_min_interval and not self._interrupted:
            wait_s = self._pending_flush_wait_s()
            if wait_s > 0:
                self._sleep(wait_s)
        paths: list[str] = []
        # Замок берётся на всю петлю ретраев: сверка пачек перед записью должна
        # видеть согласованное хранилище, иначе чужой flush между сверкой и
        # записью задвоил бы пачку.
        with self._guarded_write():
            for attempt in range(_COMMIT_CONFLICT_RETRIES):
                self._invalidate_pyiceberg_table_cache()
                try:
                    self._flush_once(paths)
                    return list(dict.fromkeys(paths))
                except Exception as error:
                    is_conflict = isinstance(
                        error, CommitFailedException
                    ) or _is_iceberg_commit_conflict(error)
                    if attempt >= _COMMIT_CONFLICT_RETRIES - 1 or not is_conflict:
                        raise
                    delay = min(
                        _COMMIT_CONFLICT_MAX_DELAY,
                        _COMMIT_CONFLICT_BASE_DELAY * (2**attempt),
                    ) + random.uniform(0, _COMMIT_CONFLICT_BASE_DELAY)
                    logger.warning(
                        "Iceberg commit conflict on flush (attempt %d/%d), "
                        "reconciling and retrying in %.1fs",
                        attempt + 1,
                        _COMMIT_CONFLICT_RETRIES,
                        delay,
                    )
                    time.sleep(delay)

    def _flush_once(self, paths: list[str]) -> None:
        """Write every buffered target as one Iceberg commit per table.

        Physical rows go first and the manifest last, exactly as in the
        unbuffered path: a crash between the two can only lose visibility of
        rows (``*_current`` views are manifest-gated), never claim rows that
        were never written. Successfully acknowledged table commits are
        removed from the buffer immediately; ambiguous responses are resolved
        by counting the deterministic ``_target_batch_id`` before retrying.
        The manifest remains last, preserving logical visibility.

        ``paths`` is owned by the caller so that evidence of what was written
        survives a retry: a write whose rows landed before it raised returns no
        path of its own, and only reconciliation can attest to it.
        """

        if not self._pending and not self._pending_manifest:
            return
        # A prior process (or a writer that lost its response after commit) may
        # already have landed any prefix of the table writes. Reconcile every
        # deterministic target batch before appending again.
        #
        # Разрешение на удаление обломка живёт ровно одну попытку: между
        # упавшей попыткой и следующей чужой писатель мог дописать ту самую
        # пачку, и тогда она уже подтверждена — стереть её было бы потерей
        # данных. Список собирается сверкой заново на каждой попытке (#1311).
        self._overwrite_batches = {}
        for key in list(self._pending):
            buffered_before = len(self._pending.get(key, ()))
            try:
                self._reconcile_pending_table(key)
            finally:
                # Measure N1/N2 cooldown from query completion ("end" in load_meter).
                self._last_table_flush_at[key[0]] = self._clock()
            if len(self._pending.get(key, ())) < buffered_before:
                paths.append(self._qualified_table(key[0]))
        for key in list(self._pending):
            table, entity_type, partition_cols = key
            rows = self._pending[key]
            try:
                path = self._write(
                    table,
                    rows,
                    entity_type=entity_type,
                    partition_cols=partition_cols,
                    delete_filter=self._orphan_delete_filter(table),
                )
            finally:
                self._last_table_flush_at[table] = self._clock()
            if path:
                paths.append(path)
            # A returned write is an atomic Iceberg commit. Clear it now so a
            # later table failure cannot cause a same-process duplicate retry.
            self._pending.pop(key, None)
            self._pending_rows = sum(len(value) for value in self._pending.values())

        manifest_before = len(self._pending_manifest)
        self._reconcile_pending_manifest()
        if len(self._pending_manifest) < manifest_before:
            paths.append(self._qualified_table(MANIFEST_TABLE))
        flushed_manifest = list(self._pending_manifest)
        if flushed_manifest:
            manifest_path = self._write(
                MANIFEST_TABLE,
                flushed_manifest,
                entity_type="ingest_manifest",
            )
            if manifest_path:
                paths.append(manifest_path)
        # Fold the flushed commits into the durable index: clearing the pending
        # buffer must not make a target this run already ingested look absent.
        for manifest_row in flushed_manifest:
            self._index_committed(manifest_row)
        self._pending = {}
        self._pending_manifest = []
        self._pending_targets = {}
        self._pending_entities = {}
        self._pending_raw_entities = {}
        self._pending_rows = 0

    def _qualified_table(self, table: str) -> str:
        """Path of a table whose rows are durable but whose write returned none.

        Same shape the writer hands back on a normal commit, so the caller
        cannot tell a reconciled table from a freshly written one.
        """

        return f"{self.catalog}.{self.schema}.{table}"

    def record(self, commit: TargetCommit) -> str:
        """Append a target state that carries no physical rows."""

        paths = self.commit(commit)
        return paths[-1] if paths else ""

    def ensure_schema(self) -> None:
        """Create stable manifest/evidence tables used before entity fan-out.

        Entity tables are created by their first typed dataframe because some
        FotMob capabilities are competition-specific.  Manifest and scope
        evidence schemas are fixed so an unavailable first profile cannot
        create an unusable all-NULL inferred table. Heatmap identity also has
        a fixed schema because its first snapshot may contain only unresolved
        players and therefore all-NULL candidate/FotMob columns.
        """

        pywriter = self._pyiceberg_writer()
        if pywriter is not None:
            from scrapers.fotmob.trino_instrumentation import (
                ensure_fotmob_pyiceberg_table,
            )

            with self._guarded_write():
                self._invalidate_pyiceberg_table_cache()
                ensure_schema_fn = getattr(self.writer, "ensure_table_schema", None)
                for table, partition_cols in (
                    (MANIFEST_TABLE, ("target_type",)),
                    (SCOPE_OBSERVATIONS_TABLE, ("competition_id",)),
                    (
                        "fotmob_heatmap_player_identities",
                        ("competition_id", "source_season_key"),
                    ),
                ):
                    if callable(ensure_schema_fn):
                        ensure_schema_fn(
                            self.schema,
                            table,
                            partition_cols=partition_cols,
                        )
                    else:
                        ensure_fotmob_pyiceberg_table(
                            pywriter,
                            self.schema,
                            table,
                            partition_cols=partition_cols,
                        )
            return

        manager_getter = getattr(self.writer, "_get_trino_manager", None)
        if manager_getter is None:
            return
        trino = manager_getter()
        with self._guarded_write():
            trino._execute(
                f"""
                CREATE TABLE IF NOT EXISTS {self.catalog}.{self.schema}.{MANIFEST_TABLE} (
                    run_id VARCHAR,
                    target_type VARCHAR,
                    target_key VARCHAR,
                    competition_id VARCHAR,
                    source_season_key VARCHAR,
                    stage_id VARCHAR,
                    entity_id VARCHAR,
                    batch_id VARCHAR,
                    content_hash VARCHAR,
                    observation_id VARCHAR,
                    raw_uri VARCHAR,
                    parser_version VARCHAR,
                    status VARCHAR,
                    fetch_outcome VARCHAR,
                    http_status INTEGER,
                    attempts INTEGER,
                    retries INTEGER,
                    cache_hit BOOLEAN,
                    stale BOOLEAN,
                    fetched_at TIMESTAMP(6),
                    completed_at TIMESTAMP(6),
                    retry_after TIMESTAMP(6),
                    direct_bytes BIGINT,
                    proxy_bytes BIGINT,
                    encoded_bytes BIGINT,
                    decoded_bytes BIGINT,
                    expected_counts_json VARCHAR,
                    actual_counts_json VARCHAR,
                    capabilities_json VARCHAR,
                    exclusions_json VARCHAR,
                    unknown_paths_json VARCHAR,
                    error_code VARCHAR,
                    error VARCHAR,
                    _source VARCHAR,
                    _entity_type VARCHAR,
                    _ingested_at TIMESTAMP(6)
                ) WITH (partitioning = ARRAY['target_type'])
                """
            )
            trino._execute(
                f"""
                CREATE TABLE IF NOT EXISTS {self.catalog}.{self.schema}.{SCOPE_OBSERVATIONS_TABLE} (
                    competition_id VARCHAR,
                    catalog_name VARCHAR,
                    profile_name VARCHAR,
                    source_gender VARCHAR,
                    source_age_group VARCHAR,
                    source_type VARCHAR,
                    probe_status VARCHAR,
                    decision VARCHAR,
                    reason VARCHAR,
                    policy_rule VARCHAR,
                    classifier_version VARCHAR,
                    profile_target_key VARCHAR,
                    profile_content_hash VARCHAR,
                    catalog_fingerprint VARCHAR,
                    authoritative_miss_count INTEGER,
                    probe_attempt_count INTEGER,
                    next_probe_at TIMESTAMP(6),
                    observed_at TIMESTAMP(6),
                    discovery_run_id VARCHAR,
                    _target_batch_id VARCHAR,
                    _payload_sha256 VARCHAR,
                    _parser_version VARCHAR,
                    _raw_uri VARCHAR,
                    _observed_at TIMESTAMP(6),
                    _source VARCHAR,
                    _entity_type VARCHAR,
                    _ingested_at TIMESTAMP(6)
                ) WITH (partitioning = ARRAY['competition_id'])
                """
            )
            get_columns = getattr(trino, "get_table_columns", None)
            # The unconditional ALTER ran on every run while the column has
            # existed for ages, surfacing as commit_mismatch in the load meter.
            if (
                not callable(get_columns)
                or "probe_attempt_count"
                not in {
                    str(column).lower()
                    for column in get_columns(self.schema, SCOPE_OBSERVATIONS_TABLE)
                }
            ):
                column_cache = getattr(trino, "_column_cache", None)
                if isinstance(column_cache, dict):
                    column_cache.pop((self.schema, SCOPE_OBSERVATIONS_TABLE), None)
                trino._execute(
                    f"""
                    ALTER TABLE {self.catalog}.{self.schema}.{SCOPE_OBSERVATIONS_TABLE}
                    ADD COLUMN IF NOT EXISTS probe_attempt_count INTEGER
                    """
                )
            trino._execute(
                f"""
                CREATE TABLE IF NOT EXISTS {self.catalog}.{self.schema}.fotmob_heatmap_player_identities (
                    competition_id BIGINT,
                    source_season_key VARCHAR,
                    match_id BIGINT,
                    player_key VARCHAR,
                    player_key_suffix BIGINT,
                    match_status VARCHAR,
                    identity_status VARCHAR,
                    candidate_count INTEGER,
                    fotmob_player_id BIGINT,
                    identity_basis VARCHAR,
                    resolver_version VARCHAR,
                    candidate_fotmob_player_ids_json VARCHAR,
                    heatmap_batch_id VARCHAR,
                    parent_content_hash VARCHAR,
                    parent_raw_uri VARCHAR,
                    asset_content_hash VARCHAR,
                    _target_batch_id VARCHAR,
                    _payload_sha256 VARCHAR,
                    _parser_version VARCHAR,
                    _raw_uri VARCHAR,
                    _observed_at TIMESTAMP(6),
                    _source VARCHAR,
                    _entity_type VARCHAR,
                    _ingested_at TIMESTAMP(6)
                ) WITH (partitioning = ARRAY['competition_id', 'source_season_key'])
                """
            )

    def ensure_current_views(self) -> list[str]:
        """Create manifest-filtered, deduplicated ``*_current`` views.

        Physical writes are append-only.  These views expose only committed
        batches and choose the newest observation per canonical natural key;
        a crash before the manifest append is therefore invisible. During the
        v2 migration, last-good v1 snapshot batches remain visible until v2
        publishes a successful replacement or an explicit tombstone.
        """

        if self._pyiceberg_writer() is not None:
            with self._guarded_write():
                check_fn = getattr(self.writer, "check_write_authority", None)
                if callable(check_fn):
                    check_fn(mutation=True)
                created: list[str] = []
                for table, (_, natural_key) in CURRENT_VIEW_SPECS.items():
                    target = self._pyiceberg_table_or_none(table)
                    if target is None:
                        continue
                    available = {field.name.lower() for field in target.schema().fields}
                    required_metadata = {
                        "_target_batch_id",
                        "_observed_at",
                        "_ingested_at",
                    }
                    missing_metadata = sorted(required_metadata - available)
                    if missing_metadata:
                        raise ValueError(
                            f"{table}: current view commit columns are missing: "
                            f"{missing_metadata}"
                        )
                    missing_keys = [
                        key for key in natural_key if key.lower() not in available
                    ]
                    if missing_keys:
                        raise ValueError(
                            f"{table}: current view natural-key columns are missing: "
                            f"{missing_keys}"
                        )
                    if (
                        table in REPLACE_TARGET_CURRENT_TABLES
                        and not REPLACE_TARGET_MANIFEST_IDENTITIES.get(table)
                    ):
                        raise ValueError(
                            f"{table}: replacement target has no manifest identity"
                        )
                    if (
                        table == "fotmob_match_payloads"
                        and self._pyiceberg_table_or_none("fotmob_matches") is None
                    ):
                        raise ValueError("payload current requires the matches table")
                    created.append(f"{self.catalog}.{self.schema}.{table}_current")
                if callable(check_fn):
                    check_fn(mutation=True)
                return created

        manager_getter = getattr(self.writer, "_get_trino_manager", None)
        if manager_getter is None:
            return []
        trino = manager_getter()
        with self._guarded_write():
            created: list[str] = []
            safe_parser_version = PARSER_VERSION.replace("'", "''")
            safe_legacy_parser_version = LEGACY_PARSER_VERSION.replace("'", "''")
            for table, (target_types, natural_key) in CURRENT_VIEW_SPECS.items():
                if not trino.table_exists(self.schema, table):
                    continue
                columns = trino.get_table_columns(self.schema, table)
                available = {str(item).lower() for item in columns}
                required_metadata = {
                    "_target_batch_id",
                    "_observed_at",
                    "_ingested_at",
                }
                missing_metadata = sorted(required_metadata - available)
                if missing_metadata:
                    raise ValueError(
                        f"{table}: current view commit columns are missing: "
                        f"{missing_metadata}"
                    )
                missing_keys = [key for key in natural_key if key.lower() not in available]
                if missing_keys:
                    raise ValueError(
                        f"{table}: current view natural-key columns are missing: "
                        f"{missing_keys}"
                    )
                keys = list(natural_key)
                column_names = [
                    '"' + str(column).replace('"', '""') + '"' for column in columns
                ]
                quoted_columns = ", ".join(column_names)
                partition = ", ".join(f'r."{key}"' for key in keys)
                types = ", ".join(
                    "'" + item.strip().replace("'", "''") + "'"
                    for item in target_types.split(",")
                )
                view = f"{table}_current"
                calendar_filter = ""
                if table == "fotmob_matches":
                    # Old zero-success/304 manifests may already poison current.
                    # Rank only physically nonempty calendar batches or explicit
                    # tombstones. Never rank *after* joining physical rows: that
                    # would resurrect a snapshot hidden by a later tombstone.
                    # Trino removes a plain DISTINCT in this semi-join, which can
                    # broadcast every physical match row. The HAVING predicate
                    # keeps batch-key aggregation before the exchange (#1288).
                    calendar_filter = f"""
                          AND (status = 'not_available' OR batch_id IN (
                              SELECT _target_batch_id
                              FROM {self.catalog}.{self.schema}.fotmob_matches
                              GROUP BY _target_batch_id
                              HAVING count(*) > 0
                          ))
                    """
                if table in REPLACE_TARGET_CURRENT_TABLES:
                    manifest_identity = REPLACE_TARGET_MANIFEST_IDENTITIES.get(table)
                    if not manifest_identity:
                        raise ValueError(
                            f"{table}: replacement target has no manifest identity"
                        )
                    manifest_partition = ", ".join(manifest_identity)
                    observation_order = SOURCE_OBSERVATION_ORDER
                    committed_cte = f"""
                    observed_targets AS (
                        SELECT batch_id, target_key, parser_version, status,
                               ROW_NUMBER() OVER (
                                   PARTITION BY {manifest_partition}
                                   ORDER BY
                                       CASE WHEN parser_version =
                                                 '{safe_parser_version}'
                                            THEN 1 ELSE 0 END DESC,
                                       {observation_order}
                                       completed_at DESC, batch_id DESC
                               ) AS target_rn
                        FROM {self.catalog}.{self.schema}.{MANIFEST_TABLE}
                        WHERE target_type IN ({types})
                          AND (
                              (
                                  parser_version = '{safe_parser_version}'
                                  AND status IN (
                                      'success', 'not_modified', 'not_available'
                                  )
                              ) OR (
                                  parser_version = '{safe_legacy_parser_version}'
                                  AND status IN ('success', 'not_modified')
                              )
                          )
                          {calendar_filter}
                    ), committed AS (
                        SELECT DISTINCT batch_id, parser_version
                        FROM observed_targets
                        WHERE target_rn = 1
                          AND status IN ('success', 'not_modified')
                    )
                    """
                else:
                    committed_cte = f"""
                    committed AS (
                        SELECT DISTINCT batch_id, parser_version
                        FROM {self.catalog}.{self.schema}.{MANIFEST_TABLE}
                        WHERE target_type IN ({types})
                          AND parser_version IN (
                              '{safe_parser_version}',
                              '{safe_legacy_parser_version}'
                          )
                          AND status IN ('success', 'not_modified')
                    )
                    """
                projection = "r.*"
                membership = ""
                membership_order = ""
                if table == "fotmob_match_payloads":
                    if not trino.table_exists(self.schema, "fotmob_matches"):
                        raise ValueError("payload current requires the matches table")
                    committed_cte += f""", calendar_keys AS (
                        SELECT CAST(competition_id AS VARCHAR) AS competition_id,
                               CAST(match_id AS VARCHAR) AS match_id,
                               array_agg(source_season_key) AS seasons
                        FROM {self.catalog}.{self.schema}.fotmob_matches_current
                        GROUP BY 1, 2
                    )"""
                    membership = """
                        JOIN calendar_keys m
                          ON m.competition_id = CAST(r.competition_id AS VARCHAR)
                         AND m.match_id = CAST(r.match_id AS VARCHAR)
                         AND contains(m.seasons, r.source_season_key)
                        CROSS JOIN UNNEST(m.seasons) AS d(season_key)
                        WHERE d.season_key = r.source_season_key
                           OR (strpos(r.source_season_key, ' - ') = 0 AND d.season_key IN (
                               r.source_season_key || ' - Apertura',
                               r.source_season_key || ' - Clausura'))
                           OR (strpos(d.season_key, ' - ') = 0 AND r.source_season_key IN (
                               d.season_key || ' - Apertura', d.season_key || ' - Clausura'))
                    """
                    projection = ", ".join(
                        f"d.season_key AS {name}"
                        if name.lower() == '"source_season_key"' else f"r.{name}"
                        for name in column_names
                    )
                    partition = ", ".join(
                        "d.season_key" if key.lower() == "source_season_key" else f'r."{key}"'
                        for key in keys
                    )
                    # Historical copies of one batch can have different physical seasons.
                    membership_order = (
                        "(d.season_key = r.source_season_key) DESC, r.source_season_key,"
                    )
                trino._execute(
                    f"""
                    CREATE OR REPLACE VIEW {self.catalog}.{self.schema}.{view} AS
                    WITH {committed_cte}, ranked AS (
                        SELECT {projection},
                               ROW_NUMBER() OVER (
                                   PARTITION BY {partition}
                                   ORDER BY
                                            CASE WHEN c.parser_version =
                                                      '{safe_parser_version}'
                                                 THEN 1 ELSE 0 END DESC,
                                            {membership_order}
                                            r._observed_at DESC, r._ingested_at DESC,
                                            r._target_batch_id DESC
                               ) AS _current_rn
                        FROM {self.catalog}.{self.schema}.{table} r
                        INNER JOIN committed c
                            ON c.batch_id = r._target_batch_id
                        {membership}
                    )
                    SELECT {quoted_columns}
                    FROM ranked
                    WHERE _current_rn = 1
                    """
                )
                created.append(f"{self.catalog}.{self.schema}.{view}")
        return created

    def has_committed_matches(
        self, competition_id: int, source_season_key: str
    ) -> bool:
        """Whether this exact scope has ever published matches, including buffer.

        Inspect physical committed history, not current or just latest_success:
        both can already have been replaced by a legacy empty success. Query
        only when validating a zero calendar, so normal ingestion adds no reads.
        """
        cid, season = str(int(competition_id)), str(source_season_key)
        pending_batches = {
            str(row["batch_id"])
            for row in self._pending_manifest
            if row.get("target_type") == "league_season"
            and row.get("status") in SUCCESS_STATES
            and row.get("parser_version") in {PARSER_VERSION, LEGACY_PARSER_VERSION}
            and str(row.get("competition_id")) == cid
            and row.get("source_season_key") == season
        }
        for (table, _, _), rows in self._pending.items():
            if table == "fotmob_matches" and any(
                str(row.get("_target_batch_id")) in pending_batches
                and str(row.get("competition_id")) == cid
                and row.get("source_season_key") == season
                for row in rows
            ):
                return True
        if self._pyiceberg_writer() is not None:
            from pyiceberg.expressions import And, EqualTo

            matches_tbl = self._pyiceberg_table_or_none("fotmob_matches")
            manifest_tbl = self._pyiceberg_table_or_none(MANIFEST_TABLE)
            if matches_tbl is None or manifest_tbl is None:
                return False
            m_cid = self._coerce_iceberg_filter_value(manifest_tbl, "competition_id", cid)
            manifest_rows = self._pyiceberg_scan_filtered(
                MANIFEST_TABLE,
                ("batch_id", "parser_version", "status"),
                row_filter=reduce(
                    And,
                    (
                        EqualTo("target_type", "league_season"),
                        EqualTo("competition_id", m_cid),
                        EqualTo("source_season_key", season),
                    ),
                ),
            )
            committed = {
                str(r["batch_id"])
                for r in manifest_rows
                if r.get("parser_version") in {PARSER_VERSION, LEGACY_PARSER_VERSION}
                and r.get("status") in SUCCESS_STATES
                and r.get("batch_id") is not None
            }
            if not committed:
                return False
            r_cid = self._coerce_iceberg_filter_value(matches_tbl, "competition_id", cid)
            match_rows = self._pyiceberg_scan_filtered(
                "fotmob_matches",
                ("_target_batch_id",),
                row_filter=And(
                    EqualTo("competition_id", r_cid),
                    EqualTo("source_season_key", season),
                ),
            )
            return any(str(r.get("_target_batch_id")) in committed for r in match_rows)

        manager_getter = getattr(self.writer, "_get_trino_manager", None)
        if manager_getter is None:
            raise RuntimeError("calendar history query is unavailable")
        trino = manager_getter()
        if not trino.table_exists(self.schema, "fotmob_matches"):
            return False
        safe_season = season.replace("'", "''")
        return bool(trino.execute_query(f"""
            SELECT 1 FROM {self.catalog}.{self.schema}.fotmob_matches r
            INNER JOIN {self.catalog}.{self.schema}.{MANIFEST_TABLE} m
                ON m.batch_id = r._target_batch_id
            WHERE CAST(r.competition_id AS VARCHAR) = '{cid}'
              AND r.source_season_key = '{safe_season}'
              AND CAST(m.competition_id AS VARCHAR) = '{cid}'
              AND m.source_season_key = '{safe_season}'
              AND m.target_type = 'league_season'
              AND m.parser_version IN ('{PARSER_VERSION}', '{LEGACY_PARSER_VERSION}')
              AND m.status IN ('success', 'not_modified')
            LIMIT 1
        """))

    def latest_scope_evidence(
        self, competition_ids: Iterable[int]
    ) -> dict[int, CompetitionScopeEvidence]:
        """Return newest manifest-committed profile evidence for each id."""

        wanted = sorted({int(value) for value in competition_ids})
        if not wanted:
            return {}
        if self._pyiceberg_writer() is not None:
            from pyiceberg.expressions import In

            obs_tbl = self._pyiceberg_table_or_none(SCOPE_OBSERVATIONS_TABLE)
            if obs_tbl is None or self._pyiceberg_table_or_none(MANIFEST_TABLE) is None:
                return {}
            manifest_rows = self._pyiceberg_scan_keys_or_empty(
                MANIFEST_TABLE,
                ("batch_id", "parser_version", "status"),
                scope_filter={"target_type": "competition_profile"},
            )
            committed = {
                str(r["batch_id"])
                for r in manifest_rows
                if r.get("parser_version") == PARSER_VERSION
                and r.get("status") in SUCCESS_STATES
                and r.get("batch_id") is not None
            }
            if not committed:
                return {}
            coerced_wanted = [
                self._coerce_iceberg_filter_value(obs_tbl, "competition_id", v)
                for v in wanted
            ]
            obs_rows = self._pyiceberg_scan_filtered(
                SCOPE_OBSERVATIONS_TABLE,
                (*_SCOPE_EVIDENCE_FIELDS, "_ingested_at", "_target_batch_id"),
                row_filter=In("competition_id", coerced_wanted),
            )
            wanted_set = set(wanted)
            best: dict[int, tuple[tuple[str, str, str], CompetitionScopeEvidence]] = {}
            for raw in obs_rows:
                if str(raw.get("_target_batch_id")) not in committed:
                    continue
                row = {str(key).lower(): value for key, value in raw.items()}
                try:
                    evidence = _scope_evidence_from_row(row)
                except (KeyError, TypeError, ValueError):
                    logger.warning("ignoring malformed FotMob scope evidence row")
                    continue
                if evidence.competition_id not in wanted_set:
                    continue
                rank = (
                    _canonical_time_key(row.get("observed_at")),
                    _canonical_time_key(row.get("_ingested_at")),
                    str(row.get("_target_batch_id") or ""),
                )
                prev = best.get(evidence.competition_id)
                if prev is None or rank >= prev[0]:
                    best[evidence.competition_id] = (rank, evidence)
            return {cid_key: pair[1] for cid_key, pair in best.items()}

        manager_getter = getattr(self.writer, "_get_trino_manager", None)
        if manager_getter is None:
            return {}
        trino = manager_getter()
        if not trino.table_exists(self.schema, SCOPE_OBSERVATIONS_TABLE):
            return {}
        safe_version = PARSER_VERSION.replace("'", "''")
        id_values = ", ".join(f"'{value}'" for value in wanted)
        selected = ", ".join(f'e."{field}"' for field in _SCOPE_EVIDENCE_FIELDS)
        rows = trino.execute_query(
            f"""
            WITH committed AS (
                SELECT DISTINCT batch_id
                FROM {self.catalog}.{self.schema}.{MANIFEST_TABLE}
                WHERE target_type = 'competition_profile'
                  AND parser_version = '{safe_version}'
                  AND status IN ('success', 'not_modified')
            ), ranked AS (
                SELECT {selected},
                       ROW_NUMBER() OVER (
                           PARTITION BY e.competition_id
                           ORDER BY e.observed_at DESC,
                                    e._ingested_at DESC,
                                    e._target_batch_id DESC
                       ) AS evidence_rn
                FROM {self.catalog}.{self.schema}.{SCOPE_OBSERVATIONS_TABLE} e
                INNER JOIN committed m
                    ON m.batch_id = e._target_batch_id
                WHERE CAST(e.competition_id AS VARCHAR) IN ({id_values})
            )
            SELECT {', '.join(f'"{field}"' for field in _SCOPE_EVIDENCE_FIELDS)}
            FROM ranked
            WHERE evidence_rn = 1
            """
        )
        output: dict[int, CompetitionScopeEvidence] = {}
        for raw in rows:
            if isinstance(raw, Mapping):
                row = {str(key).lower(): value for key, value in raw.items()}
            else:
                row = dict(zip(_SCOPE_EVIDENCE_FIELDS, raw))
            try:
                evidence = _scope_evidence_from_row(row)
            except (KeyError, TypeError, ValueError):
                logger.warning("ignoring malformed FotMob scope evidence row")
                continue
            output[evidence.competition_id] = evidence
        return output

    def _index_match_source(
        self,
        row: Mapping[str, Any],
        target_index: Optional[dict[str, dict[str, Any]]] = None,
    ) -> None:
        index = self._match_source_index if target_index is None else target_index
        if index is None or not (
            row.get("target_type") == "match"
            and row.get("parser_version") == PARSER_VERSION
            and row.get("status") in {"success", "not_modified"}
        ):
            return
        observed = source_observed_at(row)
        if observed is not None:
            self._keep_match_source(index, str(row.get("target_key")), dict(row))

    @staticmethod
    def _keep_match_source(
        index: dict[str, dict[str, Any]], key: str, view: dict[str, Any]
    ) -> None:
        """Index the newer source observation; ``view`` is kept itself, not copied."""

        observed = source_observed_at(view)
        if observed is None:
            return
        previous = index.get(key)
        if previous is None or observed >= source_observed_at(previous):
            index[key] = view

    def latest_match_source(self, target_key: str) -> Optional[dict[str, Any]]:
        """Last published successful source observation, unaffected by failures."""
        if self._match_source_index is None:
            loaded: dict[str, dict[str, Any]] = {}
            if self._pyiceberg_writer() is not None:
                if self._pyiceberg_table_or_none(MANIFEST_TABLE) is not None:
                    from pyiceberg.expressions import EqualTo, In

                    columns = (*self._READ_COLUMNS, "target_type")
                    for record in self._pyiceberg_iter_filtered(
                        MANIFEST_TABLE,
                        columns,
                        row_filter=_balanced_and(
                            (
                                EqualTo("target_type", "match"),
                                EqualTo("parser_version", PARSER_VERSION),
                                In("status", ["success", "not_modified"]),
                            )
                        ),
                    ):
                        if (
                            record.get("parser_version") != PARSER_VERSION
                            or record.get("status") not in {"success", "not_modified"}
                            or bool(record.get("stale"))
                        ):
                            continue
                        key_str = str(record["target_key"])
                        row_tuple = tuple(record.get(col) for col in self._READ_COLUMNS)
                        view = _indexed_view(
                            self._manifest_index, key_str, row_tuple, self._READ_COLUMNS
                        )
                        if view is None:
                            view = {col: record.get(col) for col in columns}
                        self._keep_match_source(loaded, key_str, view)
            else:
                getter = getattr(self.writer, "_get_trino_manager", None)
                if getter is not None:
                    trino = getter()
                    if trino.table_exists(self.schema, MANIFEST_TABLE):
                        columns = (*self._READ_COLUMNS, "target_type")
                        rows = trino.execute_query(f"""
                            SELECT {", ".join(columns)}
                            FROM {self.catalog}.{self.schema}.{MANIFEST_TABLE}
                            WHERE target_type = 'match'
                              AND parser_version = '{PARSER_VERSION}'
                              AND status IN ('success', 'not_modified')
                              AND NOT coalesce(stale, false)
                        """)
                        for row in rows:
                            # The query has already applied the filters of
                            # _index_match_source.  For most matches the preload
                            # holds this very observation: index its dict rather
                            # than a second copy per match (#2548).
                            view = _indexed_view(
                                self._manifest_index, str(row[0]), row, self._READ_COLUMNS
                            )
                            if view is None:
                                view = dict(zip(columns, row))
                            self._keep_match_source(loaded, str(row[0]), view)
                        # The row list is not needed once the index is built.
                        del rows
            self._match_source_index = loaded
        for row in self._pending_manifest:
            self._index_match_source(row)
        found = self._match_source_index.get(str(target_key))
        if found is None or "target_type" in found:
            return found
        # A view shared with the preload lacks the target_type column of this
        # query and may carry keys of its own (run_id): the answer keeps
        # exactly the columns a row of this query always had.
        answer = {column: found[column] for column in self._READ_COLUMNS}
        answer["target_type"] = "match"
        return answer

    @property
    def match_source_shared(self) -> Optional[int]:
        """Rows of the loaded match-source index that are the preload's dict.

        A view of the preload has no ``target_type`` key; a row of the lazy
        query, and a committed or pending manifest row, always has one (#2548).
        """

        if self._match_source_index is None:
            return None
        return sum(1 for view in self._match_source_index.values() if "target_type" not in view)

    def stored_match_rows(self, match_ids: Optional[Iterable[int]] = None) -> list[dict[str, Any]]:
        """Read exact saved calendar metadata; never discover via HTTP."""
        ids = sorted({int(value) for value in match_ids}) if match_ids is not None else None
        if ids == []:
            return []
        columns = (
            "competition_id", "source_season_key", "match_id", "utc_time", "finished",
            "cancelled", "postponed", "home_team_id", "away_team_id", "page_url",
        )
        if self._pyiceberg_writer() is not None:
            from pyiceberg.expressions import And, EqualTo, In

            matches_tbl = self._pyiceberg_table_or_none("fotmob_matches")
            manifest_tbl = self._pyiceberg_table_or_none(MANIFEST_TABLE)
            if matches_tbl is None or manifest_tbl is None:
                return []
            scan_cols = (*columns, "_target_batch_id", "_observed_at", "_ingested_at")
            candidate_rows_list: Optional[list[dict[str, Any]]] = None
            if ids is not None:
                coerced_ids = [
                    self._coerce_iceberg_filter_value(matches_tbl, "match_id", v)
                    for v in ids
                ]
                candidate_rows_list = []
                for offset in range(0, len(coerced_ids), 5_000):
                    chunk = coerced_ids[offset : offset + 5_000]
                    candidate_rows_list.extend(
                        self._pyiceberg_iter_filtered(
                            "fotmob_matches",
                            scan_cols,
                            row_filter=In("match_id", chunk),
                        )
                    )
                if not candidate_rows_list:
                    return []
                candidate_scopes = {
                    (str(int(r["competition_id"])), str(r["source_season_key"]))
                    for r in candidate_rows_list
                    if r.get("competition_id") is not None
                    and r.get("source_season_key") is not None
                }
                if not candidate_scopes:
                    return []
                by_season: dict[str, list[Any]] = {}
                for cid, sk in sorted(candidate_scopes):
                    by_season.setdefault(sk, []).append(
                        self._coerce_iceberg_filter_value(
                            matches_tbl, "competition_id", cid
                        )
                    )
                season_terms = [
                    And(EqualTo("source_season_key", sk), In("competition_id", cids))
                    for sk, cids in sorted(by_season.items())
                ]
                nonempty_batches: set[str] = set()
                for offset in range(0, len(season_terms), 64):
                    scope_expr = _balanced_or(season_terms[offset : offset + 64])
                    for r in self._pyiceberg_iter_filtered(
                        "fotmob_matches",
                        ("_target_batch_id",),
                        row_filter=scope_expr,
                    ):
                        if r.get("_target_batch_id") is not None:
                            nonempty_batches.add(str(r["_target_batch_id"]))
            else:
                candidate_scopes = None
                nonempty_batches = {
                    str(r["_target_batch_id"])
                    for r in self._pyiceberg_iter_filtered(
                        "fotmob_matches",
                        ("_target_batch_id",),
                    )
                    if r.get("_target_batch_id") is not None
                }
                if not nonempty_batches:
                    return []

            manifest_rows = self._pyiceberg_iter_filtered(
                MANIFEST_TABLE,
                (
                    "batch_id",
                    "competition_id",
                    "source_season_key",
                    "parser_version",
                    "status",
                    "capabilities_json",
                    "fetched_at",
                    "completed_at",
                ),
                row_filter=_balanced_and(
                    (
                        EqualTo("target_type", "league_season"),
                        In("parser_version", [PARSER_VERSION, LEGACY_PARSER_VERSION]),
                        In("status", list(TERMINAL_OBSERVATION_STATES)),
                    )
                ),
            )
            best_manifest: dict[
                tuple[str, str], tuple[tuple[int, str, str, str], dict[str, Any]]
            ] = {}
            for m in manifest_rows:
                raw_cid = m.get("competition_id")
                raw_sk = m.get("source_season_key")
                if raw_cid is None or raw_sk is None:
                    continue
                try:
                    cid_str = str(int(raw_cid))
                except (TypeError, ValueError):
                    cid_str = str(raw_cid)
                scope_key = (cid_str, str(raw_sk))
                if candidate_scopes is not None and scope_key not in candidate_scopes:
                    continue
                pv = m.get("parser_version")
                st = m.get("status")
                eligible = (
                    pv == PARSER_VERSION and st in TERMINAL_OBSERVATION_STATES
                ) or (pv == LEGACY_PARSER_VERSION and st in SUCCESS_STATES)
                if not eligible:
                    continue
                if st != "not_available" and str(m.get("batch_id")) not in nonempty_batches:
                    continue
                rank = (
                    1 if pv == PARSER_VERSION else 0,
                    _source_order_key(m),
                    _completed_at_key(m),
                    str(m.get("batch_id") or ""),
                )
                prev = best_manifest.get(scope_key)
                if prev is None or rank >= prev[0]:
                    best_manifest[scope_key] = (rank, m)

            winning_batches = {
                str(w["batch_id"]): str(w["parser_version"])
                for _, w in best_manifest.values()
                if w.get("status") in SUCCESS_STATES and w.get("batch_id") is not None
            }
            if not winning_batches:
                return []

            row_stream: Iterable[dict[str, Any]] = (
                candidate_rows_list
                if candidate_rows_list is not None
                else self._pyiceberg_iter_filtered("fotmob_matches", scan_cols)
            )
            best_rows: dict[
                tuple[str, str, str], tuple[tuple[int, str, str, str], dict[str, Any]]
            ] = {}
            for r in row_stream:
                batch_id = str(r.get("_target_batch_id") or "")
                batch_pv = winning_batches.get(batch_id)
                if batch_pv is None:
                    continue
                nat_key = (
                    str(r.get("competition_id")),
                    str(r.get("source_season_key")),
                    str(r.get("match_id")),
                )
                row_rank = (
                    1 if batch_pv == PARSER_VERSION else 0,
                    _canonical_time_key(r.get("_observed_at")),
                    _canonical_time_key(r.get("_ingested_at")),
                    batch_id,
                )
                prev_row = best_rows.get(nat_key)
                if prev_row is None or row_rank >= prev_row[0]:
                    best_rows[nat_key] = (row_rank, r)

            id_set = set(ids) if ids is not None else None
            cutoff = utc_now() - timedelta(days=7) if ids is None else None
            result: list[dict[str, Any]] = []
            for _, r in best_rows.values():
                if id_set is not None:
                    try:
                        if int(r["match_id"]) not in id_set:
                            continue
                    except (TypeError, ValueError, KeyError):
                        continue
                else:
                    if not bool(r.get("finished")):
                        continue
                    ts = match_time(r.get("utc_time"))
                    if ts is None or (cutoff is not None and ts < cutoff):
                        continue
                result.append({col: r.get(col) for col in columns})
            return result

        getter = getattr(self.writer, "_get_trino_manager", None)
        if getter is None:
            return []
        trino = getter()
        if not trino.table_exists(self.schema, "fotmob_matches_current"):
            return []
        where = (
            "CAST(match_id AS VARCHAR) IN (" + ", ".join(repr(str(value)) for value in ids) + ")"
            if ids is not None else
            "finished AND TRY(from_iso8601_timestamp(CAST(utc_time AS VARCHAR))) >= "
            "from_iso8601_timestamp('" + (utc_now() - timedelta(days=7)).isoformat() + "Z')"
        )
        rows = trino.execute_query(f"""
            SELECT {", ".join(columns)}
            FROM {self.catalog}.{self.schema}.fotmob_matches_current
            WHERE {where}
        """)
        return [dict(zip(columns, row)) for row in rows]

    def latest_success(
        self, target_key: str, *, run_id: Optional[str] = None
    ) -> Optional[dict[str, Any]]:
        """Return the newest successful manifest for incremental planning."""

        normalized_target = str(target_key)
        normalized_run_id = str(run_id).strip() if run_id is not None else None
        if run_id is not None and not normalized_run_id:
            raise ValueError("run_id must not be empty")
        buffered = self._pending_targets.get(normalized_target)
        if buffered is not None and normalized_run_id is not None:
            buffered = (
                buffered
                if str(buffered.get("run_id") or "") == normalized_run_id
                else None
            )
        if self._preloaded and normalized_run_id is None:
            hit = self._manifest_index.get(normalized_target)
            if hit is not None or self._preloaded_target_types is None:
                return _successful_terminal(hit, buffered)
        if (
            self._preloaded_run_id == normalized_run_id
            and normalized_run_id is not None
        ):
            hit = self._run_manifest_index.get(normalized_target)
            if hit is not None or self._preloaded_target_types is None:
                return _successful_terminal(hit, buffered)
        if self._pyiceberg_writer() is not None:
            from pyiceberg.expressions import And, EqualTo, In

            if self._pyiceberg_table_or_none(MANIFEST_TABLE) is None:
                return _successful_terminal(None, buffered)
            preds = [
                EqualTo("target_key", normalized_target),
                EqualTo("parser_version", PARSER_VERSION),
                In("status", list(TERMINAL_OBSERVATION_STATES)),
            ]
            if normalized_run_id is not None:
                preds.append(EqualTo("run_id", normalized_run_id))
            candidates = self._pyiceberg_scan_filtered(
                MANIFEST_TABLE,
                self._READ_COLUMNS,
                row_filter=reduce(And, preds),
            )
            view = max(candidates, key=_raw_entity_rank) if candidates else None
            return _successful_terminal(view, buffered)

        manager_getter = getattr(self.writer, "_get_trino_manager", None)
        if manager_getter is None:
            return _successful_terminal(None, buffered)
        trino = manager_getter()
        safe = normalized_target.replace("'", "''")
        safe_version = PARSER_VERSION.replace("'", "''")
        run_filter = (
            ""
            if normalized_run_id is None
            else "\n              AND run_id = '"
            + normalized_run_id.replace("'", "''")
            + "'"
        )
        rows = trino.execute_query(
            f"""
            SELECT target_key, batch_id, content_hash, raw_uri, parser_version,
                   status, stale, fetched_at, completed_at, actual_counts_json,
                   capabilities_json, error_code
            FROM {self.catalog}.{self.schema}.{MANIFEST_TABLE}
            WHERE target_key = '{safe}'
              AND parser_version = '{safe_version}'
              AND status IN ('success', 'not_modified', 'not_available')
              {run_filter}
            ORDER BY {SOURCE_OBSERVATION_ORDER} completed_at DESC, batch_id DESC, target_key DESC
            LIMIT 1
            """
        )
        view = dict(zip(self._READ_COLUMNS, rows[0])) if rows else None
        return _successful_terminal(view, buffered)

    def latest_entity_terminal(
        self,
        target_type: str,
        entity_id: str | int,
        *,
        run_id: Optional[str] = None,
    ) -> Optional[dict[str, Any]]:
        """Return the latest terminal observation (success, not_modified, or not_available)."""

        key = (str(target_type), str(entity_id))
        normalized_run_id = str(run_id).strip() if run_id is not None else None
        if run_id is not None and not normalized_run_id:
            raise ValueError("run_id must not be empty")
        buffered = self._pending_entities.get(key)
        if buffered is not None and normalized_run_id is not None:
            buffered = (
                buffered
                if str(buffered.get("run_id") or "") == normalized_run_id
                else None
            )
        if (
            self._preloaded
            and normalized_run_id is None
            and (
                self._preloaded_target_types is None
                or str(target_type) in self._preloaded_target_types
            )
        ):
            return _latest_terminal(self._entity_index.get(key), buffered)
        if (
            self._preloaded_run_id == normalized_run_id
            and normalized_run_id is not None
            and (
                self._preloaded_target_types is None
                or str(target_type) in self._preloaded_target_types
            )
        ):
            return _latest_terminal(self._run_entity_index.get(key), buffered)
        if self._pyiceberg_writer() is not None:
            from pyiceberg.expressions import And, EqualTo, In

            if self._pyiceberg_table_or_none(MANIFEST_TABLE) is None:
                return _latest_terminal(None, buffered)
            preds = [
                EqualTo("target_type", str(target_type)),
                EqualTo("entity_id", str(entity_id)),
                EqualTo("parser_version", PARSER_VERSION),
                In("status", list(TERMINAL_OBSERVATION_STATES)),
            ]
            if normalized_run_id is not None:
                preds.append(EqualTo("run_id", normalized_run_id))
            candidates = self._pyiceberg_scan_filtered(
                MANIFEST_TABLE,
                self._READ_COLUMNS,
                row_filter=reduce(And, preds),
            )
            view = max(candidates, key=_raw_entity_rank) if candidates else None
            return _latest_terminal(view, buffered)

        manager_getter = getattr(self.writer, "_get_trino_manager", None)
        if manager_getter is None:
            return _latest_terminal(None, buffered)
        trino = manager_getter()
        safe_type = str(target_type).replace("'", "''")
        safe_id = str(entity_id).replace("'", "''")
        safe_version = PARSER_VERSION.replace("'", "''")
        run_filter = (
            ""
            if normalized_run_id is None
            else "\n              AND run_id = '"
            + normalized_run_id.replace("'", "''")
            + "'"
        )
        rows = trino.execute_query(
            f"""
            SELECT target_key, batch_id, content_hash, raw_uri, parser_version,
                   status, stale, fetched_at, completed_at, actual_counts_json,
                   capabilities_json, error_code
            FROM {self.catalog}.{self.schema}.{MANIFEST_TABLE}
            WHERE target_type = '{safe_type}'
              AND entity_id = '{safe_id}'
              AND parser_version = '{safe_version}'
              AND status IN ('success', 'not_modified', 'not_available')
              {run_filter}
            ORDER BY {SOURCE_OBSERVATION_ORDER} completed_at DESC, batch_id DESC, target_key DESC
            LIMIT 1
            """
        )
        view = dict(zip(self._READ_COLUMNS, rows[0])) if rows else None
        return _latest_terminal(view, buffered)

    def latest_entity_success(
        self,
        target_type: str,
        entity_id: str | int,
        *,
        run_id: Optional[str] = None,
    ) -> Optional[dict[str, Any]]:
        """Return the latest logical success independent of a rotating URL.

        Next.js build ids change the physical player URL even when the player
        identity does not.  Incremental snapshot planning must therefore key
        freshness by ``(target_type, entity_id)`` rather than URL hash.
        """

        terminal = self.latest_entity_terminal(target_type, entity_id, run_id=run_id)
        return (
            terminal
            if terminal is not None and terminal.get("status") in SUCCESS_STATES
            else None
        )

    def latest_entity_attempt(
        self,
        target_type: str,
        entity_id: str | int,
        *,
        run_id: Optional[str] = None,
    ) -> Optional[dict[str, Any]]:
        """Return the newest scheduler attempt, including failure states."""

        normalized_type = str(target_type)
        normalized_id = str(entity_id)
        normalized_run_id = str(run_id).strip() if run_id is not None else None
        if run_id is not None and not normalized_run_id:
            raise ValueError("run_id must not be empty")

        pending = [
            row
            for row in self._pending_manifest
            if row.get("parser_version") == PARSER_VERSION
            and str(row.get("target_type")) == normalized_type
            and str(row.get("entity_id")) == normalized_id
            and (
                normalized_run_id is None
                or str(row.get("run_id") or "") == normalized_run_id
            )
        ]
        pending_view = None
        if pending:
            newest = max(
                pending,
                key=lambda row: (
                    _completed_at_key(row),
                    str(row.get("batch_id") or ""),
                ),
            )
            pending_view = {
                column: newest.get(column) for column in self._READ_COLUMNS
            }
            pending_view["run_id"] = newest.get("run_id")

        manager_getter = getattr(self.writer, "_get_trino_manager", None)
        if (
            self._preloaded
            and normalized_run_id is None
            and (
                self._preloaded_target_types is None
                or normalized_type in self._preloaded_target_types
            )
        ):
            # The preloaded all-status journal is authoritative: a key absent
            # from it was never attempted, so no Trino round-trip is needed.
            indexed = self._attempt_entity_index.get((normalized_type, normalized_id))
            durable_view = dict(indexed) if indexed is not None else None
            if pending_view is None:
                return durable_view
            if durable_view is None:
                return pending_view
            return max(
                (pending_view, durable_view),
                key=lambda view: (
                    _completed_at_key(view),
                    str(view.get("batch_id") or ""),
                ),
            )
        if self._pyiceberg_writer() is not None:
            from pyiceberg.expressions import And, EqualTo, In

            if self._pyiceberg_table_or_none(MANIFEST_TABLE) is None:
                return pending_view
            attempt_columns = (*self._READ_COLUMNS, "run_id")
            preds = [
                EqualTo("target_type", normalized_type),
                EqualTo("entity_id", normalized_id),
                EqualTo("parser_version", PARSER_VERSION),
                In("status", list(ALL_MANIFEST_STATUSES)),
            ]
            if normalized_run_id is not None:
                preds.append(EqualTo("run_id", normalized_run_id))
            candidates = self._pyiceberg_scan_filtered(
                MANIFEST_TABLE,
                attempt_columns,
                row_filter=reduce(And, preds),
            )
            durable_view = (
                max(
                    candidates,
                    key=lambda view: (
                        _completed_at_key(view),
                        str(view.get("batch_id") or ""),
                    ),
                )
                if candidates
                else None
            )
            if pending_view is None:
                return durable_view
            if durable_view is None:
                return pending_view
            return max(
                (pending_view, durable_view),
                key=lambda view: (
                    _completed_at_key(view),
                    str(view.get("batch_id") or ""),
                ),
            )
        if manager_getter is None:
            return pending_view
        trino = manager_getter()
        safe_type = normalized_type.replace("'", "''")
        safe_id = normalized_id.replace("'", "''")
        safe_version = PARSER_VERSION.replace("'", "''")
        safe_statuses = ", ".join(
            f"'{status.value}'" for status in ManifestStatus
        )
        run_filter = (
            ""
            if normalized_run_id is None
            else "\n              AND run_id = '"
            + normalized_run_id.replace("'", "''")
            + "'"
        )
        # Attempt identity must survive flush just as it does in pending_view.
        attempt_columns = (*self._READ_COLUMNS, "run_id")
        columns = ", ".join(attempt_columns)
        rows = trino.execute_query(
            f"""
            SELECT {columns}
            FROM {self.catalog}.{self.schema}.{MANIFEST_TABLE}
            WHERE target_type = '{safe_type}'
              AND entity_id = '{safe_id}'
              AND parser_version = '{safe_version}'
              AND status IN ({safe_statuses})
              {run_filter}
            ORDER BY completed_at DESC, batch_id DESC
            LIMIT 1
            """
        )
        durable_view = (
            dict(zip(attempt_columns, rows[0])) if rows else None
        )
        if pending_view is None:
            return durable_view
        if durable_view is None:
            return pending_view
        return max(
            (pending_view, durable_view),
            key=lambda view: (
                _completed_at_key(view),
                str(view.get("batch_id") or ""),
            ),
        )

    def competition_discovery_times(self, competition_ids: Iterable[int]) -> dict[int, datetime]:
        """Read the latest discovery attempt for every candidate in one manifest scan."""
        ids = {str(int(value)) for value in competition_ids}
        if not ids:
            return {}
        rows = [
            (row["entity_id"], row.get("completed_at"))
            for row in self._pending_manifest
            if row.get("target_type") == "competition_seasons"
            and row.get("parser_version") == PARSER_VERSION
            and str(row.get("entity_id")) in ids
        ]
        if self._pyiceberg_writer() is not None:
            from pyiceberg.expressions import And, EqualTo, In

            if self._pyiceberg_table_or_none(MANIFEST_TABLE) is not None:
                scanned = self._pyiceberg_scan_filtered(
                    MANIFEST_TABLE,
                    ("entity_id", "completed_at"),
                    row_filter=reduce(
                        And,
                        (
                            EqualTo("target_type", "competition_seasons"),
                            In("entity_id", sorted(ids)),
                            EqualTo("parser_version", PARSER_VERSION),
                            In("status", list(ALL_MANIFEST_STATUSES)),
                        ),
                    ),
                )
                rows.extend(
                    (r["entity_id"], r.get("completed_at"))
                    for r in scanned
                    if r.get("entity_id") is not None
                )
            return _latest_discovery_times(rows)
        manager_getter = getattr(self.writer, "_get_trino_manager", None)
        if manager_getter is not None:
            values = ", ".join(f"'{value}'" for value in sorted(ids))
            statuses = ", ".join(f"'{status.value}'" for status in ManifestStatus)
            rows.extend(manager_getter().execute_query(
                f"""
                SELECT entity_id, MAX(completed_at)
                FROM {self.catalog}.{self.schema}.{MANIFEST_TABLE}
                WHERE target_type = 'competition_seasons' AND entity_id IN ({values})
                  AND parser_version = '{PARSER_VERSION}' AND status IN ({statuses})
                GROUP BY entity_id
                """
            ))
        return _latest_discovery_times(rows)

    def entity_attempt_rows(
        self, target_type: str, entity_ids: Iterable[str | int]
    ) -> list[dict[str, Any]]:
        """Every manifest attempt of these entities, buffered ones included.

        История попыток, а не последняя строка: по ней раннер отличает дыру
        источника, подтверждённую двумя наблюдениями, от однократного «данных
        нет» (#1450). Версия парсера не фильтруется — ответ источника от неё
        не зависит.
        """

        normalized_type = str(target_type)
        ids = sorted({str(entity_id) for entity_id in entity_ids})
        if not ids:
            return []
        columns = ("entity_id", "run_id", "status", "error_code", "completed_at")
        rows = [
            {column: row.get(column) for column in columns}
            for row in self._pending_manifest
            if str(row.get("target_type")) == normalized_type
            and str(row.get("entity_id")) in ids
        ]
        if self._pyiceberg_writer() is not None:
            from pyiceberg.expressions import And, EqualTo, In

            if self._pyiceberg_table_or_none(MANIFEST_TABLE) is None:
                return rows
            durable_rows = self._pyiceberg_scan_filtered(
                MANIFEST_TABLE,
                columns,
                row_filter=And(
                    EqualTo("target_type", normalized_type),
                    In("entity_id", ids),
                ),
            )
            rows.extend({col: r.get(col) for col in columns} for r in durable_rows)
            return rows
        manager_getter = getattr(self.writer, "_get_trino_manager", None)
        if manager_getter is None:
            return rows
        trino = manager_getter()
        safe_type = normalized_type.replace("'", "''")
        safe_ids = ", ".join("'" + entity_id.replace("'", "''") + "'" for entity_id in ids)
        durable = trino.execute_query(
            f"""
            SELECT {", ".join(columns)}
            FROM {self.catalog}.{self.schema}.{MANIFEST_TABLE}
            WHERE target_type = '{safe_type}'
              AND entity_id IN ({safe_ids})
            """
        )
        rows.extend(dict(zip(columns, row)) for row in durable)
        return rows

    def latest_entity_raw_target(
        self, target_type: str, entity_id: str | int
    ) -> Optional[dict[str, Any]]:
        """Return the authoritative raw-bearing v2/v1 entity observation.

        Parser v2 is preferred over the rolling-migration v1 fallback.  Within
        one parser generation the newest terminal observation wins.  A
        raw-bearing ``not_available`` marker is replayable so the parser can
        reproduce the tombstone in v2.  A newer rawless marker still returns
        ``None`` instead of resurrecting an older payload.
        """

        normalized_type = str(target_type)
        normalized_id = str(entity_id)
        key = (normalized_type, normalized_id)
        durable: Optional[Mapping[str, Any]] = None
        if self._preloaded and (
            self._preloaded_target_types is None
            or normalized_type in self._preloaded_target_types
        ):
            durable = self._raw_entity_index.get(key)
        elif self._pyiceberg_writer() is not None:
            from pyiceberg.expressions import And, EqualTo, In

            if self._pyiceberg_table_or_none(MANIFEST_TABLE) is None:
                return None
            candidates = self._pyiceberg_scan_filtered(
                MANIFEST_TABLE,
                self._READ_COLUMNS,
                row_filter=reduce(
                    And,
                    (
                        EqualTo("target_type", normalized_type),
                        EqualTo("entity_id", normalized_id),
                        In("parser_version", [PARSER_VERSION, LEGACY_PARSER_VERSION]),
                        In("status", list(TERMINAL_OBSERVATION_STATES)),
                    ),
                ),
            )
            if candidates:
                durable = max(candidates, key=_raw_entity_rank)
        else:
            manager_getter = getattr(self.writer, "_get_trino_manager", None)
            if manager_getter is None:
                return None
            trino = manager_getter()
            safe_type = normalized_type.replace("'", "''")
            safe_id = normalized_id.replace("'", "''")
            safe_version = PARSER_VERSION.replace("'", "''")
            safe_legacy_version = LEGACY_PARSER_VERSION.replace("'", "''")
            columns = ", ".join(self._READ_COLUMNS)
            rows = trino.execute_query(
                f"""
                SELECT {columns}
                FROM {self.catalog}.{self.schema}.{MANIFEST_TABLE}
                WHERE target_type = '{safe_type}'
                  AND entity_id = '{safe_id}'
                  AND parser_version IN (
                          '{safe_version}', '{safe_legacy_version}'
                      )
                  AND status IN ('success', 'not_modified', 'not_available')
                ORDER BY
                    CASE WHEN parser_version = '{safe_version}'
                         THEN 1 ELSE 0 END DESC,
                    {SOURCE_OBSERVATION_ORDER} completed_at DESC, batch_id DESC, target_key DESC
                LIMIT 1
                """
            )
            if rows:
                durable = dict(zip(self._READ_COLUMNS, rows[0]))

        pending = self._pending_raw_entities.get(key)
        selected = (
            _newer_raw_entity_view(durable, pending)
            if pending is not None
            else dict(durable)
            if durable is not None
            else None
        )
        return _raw_entity_result(normalized_type, normalized_id, selected)

    @property
    def manifest_index_loaded(self) -> bool:
        """Is the manifest index in memory, so a lookup costs no query?"""

        return bool(self._preloaded)

    def completed_scope_keys(
        self,
        plan_signature: str,
        *,
        parser_version: str = PARSER_VERSION,
        run_id: Optional[str] = None,
    ) -> set[tuple[int, str]]:
        """Return completed scopes for an exact plan and optional writer run."""

        normalized_run_id = str(run_id).strip() if run_id is not None else None
        if run_id is not None and not normalized_run_id:
            raise ValueError("run_id must not be empty")
        if self._pyiceberg_writer() is not None:
            from pyiceberg.expressions import And, EqualTo, In

            if self._pyiceberg_table_or_none(MANIFEST_TABLE) is None:
                return set()
            preds = [
                EqualTo("target_type", "scope_completion"),
                EqualTo("entity_id", str(plan_signature)),
                EqualTo("parser_version", str(parser_version)),
                In("status", list(SUCCESS_STATES)),
            ]
            if normalized_run_id is not None:
                preds.append(EqualTo("run_id", normalized_run_id))
            scanned = self._pyiceberg_scan_filtered(
                MANIFEST_TABLE,
                ("competition_id", "source_season_key"),
                row_filter=reduce(And, preds),
            )
            output_py: set[tuple[int, str]] = set()
            for r in scanned:
                cid_val = r.get("competition_id")
                sk_val = r.get("source_season_key")
                if cid_val is None or sk_val is None:
                    continue
                try:
                    output_py.add((int(cid_val), str(sk_val)))
                except (TypeError, ValueError):
                    continue
            return output_py

        manager_getter = getattr(self.writer, "_get_trino_manager", None)
        if manager_getter is None:
            return set()
        trino = manager_getter()
        safe_signature = str(plan_signature).replace("'", "''")
        safe_version = str(parser_version).replace("'", "''")
        run_filter = (
            ""
            if normalized_run_id is None
            else "\n              AND run_id = '"
            + normalized_run_id.replace("'", "''")
            + "'"
        )
        rows = trino.execute_query(
            f"""
            SELECT DISTINCT competition_id, source_season_key
            FROM {self.catalog}.{self.schema}.{MANIFEST_TABLE}
            WHERE target_type = 'scope_completion'
              AND entity_id = '{safe_signature}'
              AND status IN ('success', 'not_modified')
              AND parser_version = '{safe_version}'
              {run_filter}
              AND competition_id IS NOT NULL
              AND source_season_key IS NOT NULL
            """
        )
        output: set[tuple[int, str]] = set()
        for competition_id, source_season_key in rows:
            try:
                output.add((int(competition_id), str(source_season_key)))
            except (TypeError, ValueError):
                continue
        return output

    def source_gap_scope_records(
        self, plan_signature: str, *, parser_version: str = PARSER_VERSION,
    ) -> dict[tuple[int, str], dict[str, Any]]:
        """Read explicit source-gap resolutions, including buffered markers."""
        columns = (
            "competition_id", "source_season_key", "entity_id", "parser_version",
            "target_type", "status", "capabilities_json", "completed_at", "run_id",
        )
        rows = list(self._pending_manifest)
        if self._pyiceberg_writer() is not None:
            from pyiceberg.expressions import And, EqualTo

            if self._pyiceberg_table_or_none(MANIFEST_TABLE) is not None:
                durable_rows = self._pyiceberg_scan_filtered(
                    MANIFEST_TABLE,
                    columns,
                    row_filter=reduce(
                        And,
                        (
                            EqualTo("target_type", "scope_source_gap"),
                            EqualTo("entity_id", str(plan_signature)),
                            EqualTo("parser_version", str(parser_version)),
                            EqualTo("status", "not_available"),
                        ),
                    ),
                )
                rows.extend(
                    {col: r.get(col) for col in columns} for r in durable_rows
                )
            return _scope_source_gap_records(rows, plan_signature, parser_version)
        getter = getattr(self.writer, "_get_trino_manager", None)
        if getter is not None:
            signature = str(plan_signature).replace("'", "''")
            version = str(parser_version).replace("'", "''")
            durable = getter().execute_query(f"""
                SELECT {", ".join(columns)}
                FROM {self.catalog}.{self.schema}.{MANIFEST_TABLE}
                WHERE target_type = 'scope_source_gap'
                  AND entity_id = '{signature}'
                  AND parser_version = '{version}'
                  AND status = 'not_available'
            """)
            rows.extend(dict(zip(columns, row)) for row in durable)
        return _scope_source_gap_records(rows, plan_signature, parser_version)

    def scope_attempt_states(
        self,
        plan_signature: str,
        *,
        parser_version: str = PARSER_VERSION,
    ) -> dict[tuple[int, str], ScopeAttemptState]:
        """Return the latest outcome for every exact scope, including failures."""

        signature = str(plan_signature).strip()
        if not signature:
            raise ValueError("plan_signature must not be empty")
        cache_key = (signature, str(parser_version))
        if cache_key not in self._scope_attempt_loaded:
            # Срез засчитывается загруженным только после успешного запроса:
            # иначе сорванный запрос застыл бы пустой картой на весь ран, а
            # вызывающий (record_scope_attempt) глотает исключение — вся полоса
            # молча поехала бы с нулевой историей попыток.
            loaded: dict[tuple[int, str], ScopeAttemptState] = {}
            if self._pyiceberg_writer() is not None:
                from pyiceberg.expressions import And, EqualTo

                if self._pyiceberg_table_or_none(MANIFEST_TABLE) is not None:
                    scanned = self._pyiceberg_scan_filtered(
                        MANIFEST_TABLE,
                        (
                            "competition_id",
                            "source_season_key",
                            "entity_id",
                            "completed_at",
                            "retry_after",
                            "capabilities_json",
                            "batch_id",
                        ),
                        row_filter=reduce(
                            And,
                            (
                                EqualTo("target_type", "scope_attempt"),
                                EqualTo("entity_id", signature),
                                EqualTo("parser_version", str(parser_version)),
                            ),
                        ),
                    )
                    best_attempts: dict[
                        tuple[int, str], tuple[tuple[str, int, str], dict[str, Any]]
                    ] = {}
                    for r in scanned:
                        cid_val = r.get("competition_id")
                        sk_val = r.get("source_season_key")
                        if cid_val is None or sk_val is None:
                            continue
                        try:
                            scope_key = (int(cid_val), str(sk_val))
                        except (TypeError, ValueError):
                            continue
                        cap_raw = r.get("capabilities_json")
                        attempt_count = 0
                        try:
                            cap_obj = (
                                json.loads(cap_raw)
                                if isinstance(cap_raw, str)
                                else cap_raw
                            )
                            attempt_count = int((cap_obj or {}).get("attempt_count") or 0)
                        except (TypeError, ValueError, json.JSONDecodeError):
                            attempt_count = 0
                        rank = (
                            _canonical_time_key(r.get("completed_at")),
                            attempt_count,
                            str(r.get("batch_id") or ""),
                        )
                        prev = best_attempts.get(scope_key)
                        if prev is None or rank >= prev[0]:
                            best_attempts[scope_key] = (rank, r)
                    for _, r in best_attempts.values():
                        state = _scope_attempt_state_from_values(
                            competition_id=r.get("competition_id"),
                            source_season_key=r.get("source_season_key"),
                            plan_signature=r.get("entity_id"),
                            completed_at=r.get("completed_at"),
                            retry_after=r.get("retry_after"),
                            capabilities=r.get("capabilities_json"),
                        )
                        if state is not None:
                            loaded[state.identity] = state
                            try:
                                cap_raw = r.get("capabilities_json")
                                values = (
                                    json.loads(cap_raw)
                                    if isinstance(cap_raw, str)
                                    else cap_raw
                                )
                                self._scope_attempt_run_ids[
                                    (signature, *state.identity)
                                ] = str((values or {}).get("run_id") or "")
                            except (TypeError, ValueError, json.JSONDecodeError):
                                pass
            else:
                manager_getter = getattr(self.writer, "_get_trino_manager", None)
                if manager_getter is not None:
                    trino = manager_getter()
                    safe_signature = signature.replace("'", "''")
                    safe_version = str(parser_version).replace("'", "''")
                    rows = trino.execute_query(
                        f"""
                        SELECT competition_id, source_season_key, entity_id,
                               completed_at, retry_after, capabilities_json
                        FROM (
                            SELECT competition_id, source_season_key, entity_id,
                                   completed_at, retry_after, capabilities_json,
                                   ROW_NUMBER() OVER (
                                       PARTITION BY competition_id, source_season_key
                                       ORDER BY completed_at DESC,
                                                COALESCE(CAST(json_extract_scalar(
                                                    capabilities_json,
                                                    '$.attempt_count'
                                                ) AS BIGINT), 0) DESC,
                                                batch_id DESC
                                   ) AS row_number
                            FROM {self.catalog}.{self.schema}.{MANIFEST_TABLE}
                            WHERE target_type = 'scope_attempt'
                              AND entity_id = '{safe_signature}'
                              AND parser_version = '{safe_version}'
                              AND competition_id IS NOT NULL
                              AND source_season_key IS NOT NULL
                        ) ranked
                        WHERE row_number = 1
                        """
                    )
                    for row in rows:
                        state = _scope_attempt_state_from_values(
                            competition_id=row[0],
                            source_season_key=row[1],
                            plan_signature=row[2],
                            completed_at=row[3],
                            retry_after=row[4],
                            capabilities=row[5],
                        )
                        if state is not None:
                            loaded[state.identity] = state
                            try:
                                values = (
                                    json.loads(row[5]) if isinstance(row[5], str) else row[5]
                                )
                                self._scope_attempt_run_ids[
                                    (signature, *state.identity)
                                ] = str((values or {}).get("run_id") or "")
                            except (TypeError, ValueError, json.JSONDecodeError):
                                pass
            store = self._scope_attempt_states.setdefault(cache_key, {})
            for identity, state in loaded.items():
                store.setdefault(identity, state)
            self._scope_attempt_loaded.add(cache_key)
        output: dict[tuple[int, str], ScopeAttemptState] = dict(
            self._scope_attempt_states.get(cache_key, {})
        )
        for row in self._pending_manifest:
            if row.get("target_type") != "scope_attempt" or row.get(
                "entity_id"
            ) != signature:
                continue
            state = _scope_attempt_state_from_values(
                competition_id=row.get("competition_id"),
                source_season_key=row.get("source_season_key"),
                plan_signature=row.get("entity_id"),
                completed_at=row.get("completed_at"),
                retry_after=row.get("retry_after"),
                capabilities=row.get("capabilities_json"),
            )
            current = output.get(state.identity) if state is not None else None
            if state is not None and (
                current is None
                or (state.last_attempt_at, state.attempt_count)
                >= (current.last_attempt_at, current.attempt_count)
            ):
                output[state.identity] = state
                try:
                    values = json.loads(row.get("capabilities_json") or "{}")
                    self._scope_attempt_run_ids[
                        (signature, *state.identity)
                    ] = str(values.get("run_id") or "")
                except (TypeError, ValueError, json.JSONDecodeError):
                    pass
        return output

    def record_scope_attempt(
        self,
        *,
        run_id: str,
        competition_id: int,
        source_season_key: str,
        plan_signature: str,
        outcome: str,
        reason: str,
        last_attempt_at: Optional[datetime] = None,
        next_retry_at: Optional[datetime] = None,
        attempt_identities: Iterable[str] = (),
    ) -> ScopeAttemptState:
        """Append one scheduler outcome without reusing HTTP attempt counters."""

        previous = self.scope_attempt_states(plan_signature).get(
            (int(competition_id), str(source_season_key))
        )
        previous_run_id = self._scope_attempt_run_ids.get(
            (str(plan_signature), int(competition_id), str(source_season_key))
        )
        commit, state = _scope_attempt_commit(
            run_id=run_id,
            competition_id=competition_id,
            source_season_key=source_season_key,
            plan_signature=plan_signature,
            attempt_count=(
                previous.attempt_count
                if previous is not None and previous_run_id == str(run_id)
                else previous.attempt_count + 1
                if previous is not None
                else 1
            ),
            outcome=outcome,
            reason=reason,
            last_attempt_at=last_attempt_at,
            next_retry_at=next_retry_at,
            attempt_identities=attempt_identities,
        )
        self.commit(commit)
        # Срез Trino прочитан один раз за ран; собственную запись досыпаем сюда
        # сразу, иначе после flush() состояние исчезнет из карты и счётчик
        # попыток поедет назад.
        self._scope_attempt_states.setdefault(
            (str(plan_signature).strip(), commit.parser_version), {}
        )[state.identity] = state
        self._scope_attempt_run_ids[
            (str(plan_signature).strip(), *state.identity)
        ] = str(run_id)
        return state

    def scope_completion_times(
        self,
        plan_signature: str,
        *,
        parser_version: str = PARSER_VERSION,
    ) -> dict[tuple[int, str], datetime]:
        """Return latest completion time for DAILY oldest-first fairness."""

        if self._pyiceberg_writer() is not None:
            from pyiceberg.expressions import And, EqualTo, In

            if self._pyiceberg_table_or_none(MANIFEST_TABLE) is None:
                return {}
            scanned = self._pyiceberg_scan_filtered(
                MANIFEST_TABLE,
                ("competition_id", "source_season_key", "completed_at"),
                row_filter=reduce(
                    And,
                    (
                        EqualTo("target_type", "scope_completion"),
                        EqualTo("entity_id", str(plan_signature)),
                        EqualTo("parser_version", str(parser_version)),
                        In("status", list(SUCCESS_STATES)),
                    ),
                ),
            )
            output_py: dict[tuple[int, str], datetime] = {}
            for r in scanned:
                cid_val = r.get("competition_id")
                sk_val = r.get("source_season_key")
                completed_at = r.get("completed_at")
                if cid_val is None or sk_val is None or completed_at is None:
                    continue
                try:
                    ts = (
                        completed_at
                        if isinstance(completed_at, datetime)
                        else datetime.fromisoformat(str(completed_at))
                    )
                    if ts.tzinfo is not None:
                        ts = ts.astimezone(timezone.utc).replace(tzinfo=None)
                    key_pair = (int(cid_val), str(sk_val))
                    prev_ts = output_py.get(key_pair)
                    if prev_ts is None or ts > prev_ts:
                        output_py[key_pair] = ts
                except (TypeError, ValueError):
                    continue
            return output_py

        manager_getter = getattr(self.writer, "_get_trino_manager", None)
        if manager_getter is None:
            return {}
        trino = manager_getter()
        safe_signature = str(plan_signature).replace("'", "''")
        safe_version = str(parser_version).replace("'", "''")
        rows = trino.execute_query(
            f"""
            SELECT competition_id, source_season_key, MAX(completed_at)
            FROM {self.catalog}.{self.schema}.{MANIFEST_TABLE}
            WHERE target_type = 'scope_completion'
              AND entity_id = '{safe_signature}'
              AND status IN ('success', 'not_modified')
              AND parser_version = '{safe_version}'
              AND competition_id IS NOT NULL
              AND source_season_key IS NOT NULL
            GROUP BY competition_id, source_season_key
            """
        )
        output: dict[tuple[int, str], datetime] = {}
        for competition_id, source_season_key, completed_at in rows:
            try:
                timestamp = completed_at
                if not isinstance(timestamp, datetime):
                    timestamp = datetime.fromisoformat(str(timestamp))
                output[(int(competition_id), str(source_season_key))] = timestamp
            except (TypeError, ValueError):
                continue
        return output

    def completed_competition_ids(
        self,
        plan_signature: str,
        *,
        parser_version: str = PARSER_VERSION,
        run_id: Optional[str] = None,
    ) -> set[int]:
        """Return completed streams for an exact plan and optional writer run."""

        normalized_run_id = str(run_id).strip() if run_id is not None else None
        if run_id is not None and not normalized_run_id:
            raise ValueError("run_id must not be empty")
        if self._pyiceberg_writer() is not None:
            from pyiceberg.expressions import And, EqualTo, In

            if self._pyiceberg_table_or_none(MANIFEST_TABLE) is None:
                return set()
            preds = [
                EqualTo("target_type", "competition_completion"),
                EqualTo("entity_id", str(plan_signature)),
                EqualTo("parser_version", str(parser_version)),
                In("status", list(SUCCESS_STATES)),
            ]
            if normalized_run_id is not None:
                preds.append(EqualTo("run_id", normalized_run_id))
            scanned = self._pyiceberg_scan_filtered(
                MANIFEST_TABLE,
                ("competition_id", "source_season_key"),
                row_filter=reduce(And, preds),
            )
            output_py: set[int] = set()
            for r in scanned:
                if r.get("competition_id") is None or r.get("source_season_key") is not None:
                    continue
                try:
                    output_py.add(int(r["competition_id"]))
                except (TypeError, ValueError):
                    continue
            return output_py

        manager_getter = getattr(self.writer, "_get_trino_manager", None)
        if manager_getter is None:
            return set()
        trino = manager_getter()
        safe_signature = str(plan_signature).replace("'", "''")
        safe_version = str(parser_version).replace("'", "''")
        run_filter = (
            ""
            if normalized_run_id is None
            else "\n              AND run_id = '"
            + normalized_run_id.replace("'", "''")
            + "'"
        )
        rows = trino.execute_query(
            f"""
            SELECT DISTINCT competition_id
            FROM {self.catalog}.{self.schema}.{MANIFEST_TABLE}
            WHERE target_type = 'competition_completion'
              AND entity_id = '{safe_signature}'
              AND status IN ('success', 'not_modified')
              AND parser_version = '{safe_version}'
              {run_filter}
              AND competition_id IS NOT NULL
              AND source_season_key IS NULL
            """
        )
        output: set[int] = set()
        for row in rows:
            competition_id = row[0] if isinstance(row, (tuple, list)) else row
            try:
                output.add(int(competition_id))
            except (TypeError, ValueError):
                continue
        return output

    def competition_completion_times(
        self,
        plan_signature: str,
        *,
        parser_version: str = PARSER_VERSION,
    ) -> dict[int, datetime]:
        """Return latest competition completion time for DAILY fairness."""

        if self._pyiceberg_writer() is not None:
            from pyiceberg.expressions import And, EqualTo, In

            if self._pyiceberg_table_or_none(MANIFEST_TABLE) is None:
                return {}
            scanned = self._pyiceberg_scan_filtered(
                MANIFEST_TABLE,
                ("competition_id", "source_season_key", "completed_at"),
                row_filter=reduce(
                    And,
                    (
                        EqualTo("target_type", "competition_completion"),
                        EqualTo("entity_id", str(plan_signature)),
                        EqualTo("parser_version", str(parser_version)),
                        In("status", list(SUCCESS_STATES)),
                    ),
                ),
            )
            output_py: dict[int, datetime] = {}
            for r in scanned:
                cid_val = r.get("competition_id")
                completed_at = r.get("completed_at")
                if (
                    cid_val is None
                    or r.get("source_season_key") is not None
                    or completed_at is None
                ):
                    continue
                try:
                    ts = (
                        completed_at
                        if isinstance(completed_at, datetime)
                        else datetime.fromisoformat(str(completed_at))
                    )
                    if ts.tzinfo is not None:
                        ts = ts.astimezone(timezone.utc).replace(tzinfo=None)
                    cid_int = int(cid_val)
                    prev_ts = output_py.get(cid_int)
                    if prev_ts is None or ts > prev_ts:
                        output_py[cid_int] = ts
                except (TypeError, ValueError):
                    continue
            return output_py

        manager_getter = getattr(self.writer, "_get_trino_manager", None)
        if manager_getter is None:
            return {}
        trino = manager_getter()
        safe_signature = str(plan_signature).replace("'", "''")
        safe_version = str(parser_version).replace("'", "''")
        rows = trino.execute_query(
            f"""
            SELECT competition_id, MAX(completed_at)
            FROM {self.catalog}.{self.schema}.{MANIFEST_TABLE}
            WHERE target_type = 'competition_completion'
              AND entity_id = '{safe_signature}'
              AND status IN ('success', 'not_modified')
              AND parser_version = '{safe_version}'
              AND competition_id IS NOT NULL
              AND source_season_key IS NULL
            GROUP BY competition_id
            """
        )
        output: dict[int, datetime] = {}
        for competition_id, completed_at in rows:
            try:
                timestamp = completed_at
                if not isinstance(timestamp, datetime):
                    timestamp = datetime.fromisoformat(str(timestamp))
                output[int(competition_id)] = timestamp
            except (TypeError, ValueError):
                continue
        return output

    def _buffered_squad_player_ids(self, team_id: str | int) -> set[int]:
        """Player IDs of a squad this run committed but has not flushed yet."""

        wanted = str(team_id)
        pending_team = self._pending_entities.get(("team", wanted))
        batch_id = pending_team.get("batch_id") if pending_team is not None else None
        output: set[int] = set()
        for (table, _, _), rows in self._pending.items():
            if table != "fotmob_squad_snapshots":
                continue
            for row in rows:
                if str(row.get("team_id")) != wanted:
                    continue
                if pending_team is not None and row.get("_target_batch_id") != batch_id:
                    continue
                if row.get("member_type") != "player":
                    continue
                try:
                    output.add(int(row.get("member_id")))
                except (TypeError, ValueError):
                    continue
        return output

    def current_squad_player_ids(self, team_id: str | int) -> set[int]:
        """Load player IDs from the latest committed snapshot of one team."""

        return self.current_squad_player_ids_for_teams([team_id])

    def current_squad_player_ids_for_teams(self, team_ids) -> set[int]:
        """Load current squad player IDs for teams with one durable query."""
        wanted = list(dict.fromkeys(str(team_id) for team_id in team_ids))
        if not wanted:
            return set()
        buffered: set[int] = set()
        for team_id in wanted:
            buffered.update(self._buffered_squad_player_ids(team_id))
        if self._pyiceberg_writer() is not None:
            from pyiceberg.expressions import In

            squad_tbl = self._pyiceberg_table_or_none("fotmob_squad_snapshots")
            if squad_tbl is None or self._pyiceberg_table_or_none(MANIFEST_TABLE) is None:
                return buffered
            committed_batches = self._committed_entity_batches_pyiceberg(
                "team", set(wanted)
            )
            if not committed_batches:
                return buffered
            coerced_teams = [
                self._coerce_iceberg_filter_value(squad_tbl, "team_id", tid)
                for tid in wanted
            ]
            scanned = self._pyiceberg_scan_filtered(
                "fotmob_squad_snapshots",
                ("team_id", "member_type", "member_id", "_target_batch_id"),
                row_filter=In("team_id", coerced_teams),
            )
            wanted_set = set(wanted)
            output_py: set[int] = set(buffered)
            for r in scanned:
                if str(r.get("_target_batch_id")) not in committed_batches:
                    continue
                if str(r.get("team_id")) not in wanted_set:
                    continue
                if r.get("member_type") != "player" or r.get("member_id") is None:
                    continue
                try:
                    output_py.add(int(r["member_id"]))
                except (TypeError, ValueError):
                    continue
            return output_py

        manager_getter = getattr(self.writer, "_get_trino_manager", None)
        if manager_getter is None:
            return buffered
        trino = manager_getter()
        table = "fotmob_squad_snapshots_current"
        if not trino.table_exists(self.schema, table):
            return buffered
        safe_ids = ", ".join("'" + team_id.replace("'", "''") + "'" for team_id in wanted)
        rows = trino.execute_query(
            f"""
            SELECT DISTINCT member_id
            FROM {self.catalog}.{self.schema}.{table}
            WHERE team_id IN ({safe_ids})
              AND member_type = 'player'
              AND member_id IS NOT NULL
            """
        )
        output: set[int] = set(buffered)
        for row in rows:
            member_id = row[0] if isinstance(row, (tuple, list)) else row
            try:
                output.add(int(member_id))
            except (TypeError, ValueError):
                continue
        return output

    def missing_current_squad_player_ids(self, limit: int) -> list[int]:
        """Return missing cards by oldest attempt, excluding recent source absences."""

        if type(limit) is not int or limit < 1:
            raise ValueError("limit must be positive")
        if self._pyiceberg_writer() is not None:
            squad_tbl = self._pyiceberg_table_or_none("fotmob_squad_snapshots")
            player_tbl = self._pyiceberg_table_or_none("fotmob_player_snapshots")
            if squad_tbl is None or player_tbl is None:
                raise RuntimeError("FotMob current view is unavailable")
            from pyiceberg.expressions import EqualTo

            committed_teams = self._committed_entity_batches_pyiceberg("team")
            if not committed_teams:
                return []
            squad_players: set[int] = set()
            for r in self._pyiceberg_iter_filtered(
                "fotmob_squad_snapshots",
                ("member_id", "member_type", "_target_batch_id"),
                row_filter=EqualTo("member_type", "player"),
            ):
                if str(r.get("_target_batch_id")) not in committed_teams:
                    continue
                if r.get("member_type") != "player" or r.get("member_id") is None:
                    continue
                try:
                    pid = int(r["member_id"])
                except (TypeError, ValueError):
                    continue
                if pid > 0:
                    squad_players.add(pid)
            if not squad_players:
                return []

            committed_players = self._committed_entity_batches_pyiceberg("player")
            existing_players: set[int] = set()
            if committed_players:
                for r in self._pyiceberg_iter_filtered(
                    "fotmob_player_snapshots",
                    ("player_id", "_target_batch_id"),
                ):
                    if str(r.get("_target_batch_id")) not in committed_players:
                        continue
                    try:
                        existing_players.add(int(r["player_id"]))
                    except (TypeError, ValueError, KeyError):
                        continue

            missing_players = squad_players - existing_players
            if not missing_players:
                return []

            last_attempt: dict[int, datetime] = {}
            last_unavailable: dict[int, datetime] = {}
            for r in self._pyiceberg_iter_filtered(
                MANIFEST_TABLE,
                ("entity_id", "attempts", "status", "completed_at"),
                row_filter=EqualTo("target_type", "player"),
            ):
                if (r.get("attempts") or 0) <= 0:
                    continue
                try:
                    pid = int(r["entity_id"])
                except (TypeError, ValueError, KeyError):
                    continue
                if pid not in missing_players:
                    continue
                ts = _evidence_datetime(r.get("completed_at"))
                if ts is None:
                    continue
                prev_att = last_attempt.get(pid)
                if prev_att is None or ts > prev_att:
                    last_attempt[pid] = ts
                if r.get("status") == "not_available":
                    prev_unavail = last_unavailable.get(pid)
                    if prev_unavail is None or ts > prev_unavail:
                        last_unavailable[pid] = ts

            cooldown_cutoff = utc_now() - PLAYER_COLLECTOR_NOT_AVAILABLE_COOLDOWN
            eligible_candidates = [
                pid
                for pid in missing_players
                if last_unavailable.get(pid) is None
                or last_unavailable[pid] <= cooldown_cutoff
            ]
            eligible_candidates.sort(
                key=lambda pid: (
                    0 if pid not in last_attempt else 1,
                    last_attempt.get(pid, datetime.min),
                    pid,
                )
            )
            return sorted(eligible_candidates[:limit])

        manager_getter = getattr(self.writer, "_get_trino_manager", None)
        if manager_getter is None:
            raise RuntimeError("FotMob current view is unavailable")
        trino = manager_getter()
        squad_table = "fotmob_squad_snapshots_current"
        player_table = "fotmob_player_snapshots_current"
        if not trino.table_exists(self.schema, squad_table) or not trino.table_exists(
            self.schema, player_table
        ):
            raise RuntimeError("FotMob current view is unavailable")
        rows = trino.execute_query(
            f"""
            WITH attempts AS (
                SELECT TRY_CAST(entity_id AS BIGINT) AS player_id,
                       MAX(completed_at) AS last_attempt,
                       MAX(CASE WHEN status = 'not_available'
                                THEN completed_at END) AS last_unavailable
                FROM {self.catalog}.{self.schema}.{MANIFEST_TABLE}
                WHERE target_type = 'player' AND attempts > 0
                GROUP BY TRY_CAST(entity_id AS BIGINT)
            ), candidates AS (
                SELECT DISTINCT TRY_CAST(s.member_id AS BIGINT) AS player_id,
                       a.last_attempt
                FROM {self.catalog}.{self.schema}.{squad_table} s
                LEFT JOIN {self.catalog}.{self.schema}.{player_table} p
                  ON TRY_CAST(p.player_id AS BIGINT) = TRY_CAST(s.member_id AS BIGINT)
                LEFT JOIN attempts a
                  ON a.player_id = TRY_CAST(s.member_id AS BIGINT)
                WHERE s.member_type = 'player'
                  AND TRY_CAST(s.member_id AS BIGINT) > 0
                  AND p.player_id IS NULL
                  AND (a.last_unavailable IS NULL OR a.last_unavailable <=
                       TIMESTAMP '{(utc_now() - PLAYER_COLLECTOR_NOT_AVAILABLE_COOLDOWN).isoformat(sep=" ")}')
                ORDER BY a.last_attempt ASC NULLS FIRST, player_id
                LIMIT {limit}
            )
            SELECT player_id FROM candidates ORDER BY player_id
            """
        )
        output: list[int] = []
        for row in rows:
            value = row[0] if isinstance(row, (tuple, list)) else row
            try:
                player_id = int(value)
            except (TypeError, ValueError):
                continue
            if player_id > 0 and player_id not in output:
                output.append(player_id)
        return output

    def missing_heatmap_matches(self, limit: int) -> list[dict[str, Any]]:
        """Return finished included matches missing heatmaps or matching identities.

        Zero-Trino on PyIceberg: reads ``fotmob_competition_scope_observations``,
        ``fotmob_ingest_manifest`` and ``fotmob_matches`` (never scanning
        ``fotmob_match_payloads``).  Ordered newest ``utc_time DESC, match_id DESC``.
        """

        if type(limit) is not int or limit < 1:
            raise ValueError("limit must be positive")
        from scrapers.fotmob.heatmap_service import (
            classify_terminal_heatmap_manifest,
            parse_manifest_capabilities,
        )
        from scrapers.fotmob.heatmaps import (
            HEATMAP_IDENTITY_RESOLVER_VERSION,
            HeatmapOutcome,
        )

        if self._pyiceberg_writer() is not None:
            from pyiceberg.expressions import EqualTo, In

            if (
                self._pyiceberg_table_or_none("fotmob_matches") is None
                or self._pyiceberg_table_or_none(SCOPE_OBSERVATIONS_TABLE) is None
                or self._pyiceberg_table_or_none(MANIFEST_TABLE) is None
            ):
                raise RuntimeError("FotMob current view is unavailable")

            # 1. Included adult-men competitions from latest committed profile observations.
            committed_profile_batches: set[str] = set()
            for r in self._pyiceberg_iter_filtered(
                MANIFEST_TABLE,
                ("batch_id",),
                row_filter=_balanced_and(
                    [
                        EqualTo("target_type", "competition_profile"),
                        In("parser_version", [PARSER_VERSION, LEGACY_PARSER_VERSION]),
                        In("status", list(SUCCESS_STATES)),
                    ]
                ),
            ):
                bid = r.get("batch_id")
                if bid is not None and str(bid).strip():
                    committed_profile_batches.add(str(bid))
            if not committed_profile_batches:
                return []

            best_scope: dict[int, tuple[tuple[str, str, str], str]] = {}
            for r in self._pyiceberg_iter_filtered(
                SCOPE_OBSERVATIONS_TABLE,
                ("competition_id", "decision", "observed_at", "_ingested_at", "_target_batch_id"),
            ):
                bid = str(r.get("_target_batch_id") or "")
                if bid not in committed_profile_batches:
                    continue
                try:
                    cid = int(r["competition_id"])
                except (TypeError, ValueError, KeyError):
                    continue
                decision = str(r.get("decision") or "").strip().lower()
                rank = (
                    _canonical_time_key(r.get("observed_at")),
                    _canonical_time_key(r.get("_ingested_at")),
                    bid,
                )
                prev = best_scope.get(cid)
                if prev is None or rank >= prev[0]:
                    best_scope[cid] = (rank, decision)
            included_competitions = {
                cid
                for cid, (_, decision) in best_scope.items()
                if cid > 0 and decision == ScopeDecision.INCLUDED.value
            }
            if not included_competitions:
                return []

            # 2. Raw-bearing committed v2 parent match manifests (compact tuples only,
            # matching latest_entity_success("match", match_id) PARSER_VERSION contract).
            best_match: dict[int, tuple[tuple[int, str, str, str, str], str, str, bool]] = {}
            for r in self._pyiceberg_iter_filtered(
                MANIFEST_TABLE,
                (
                    "entity_id",
                    "target_key",
                    "batch_id",
                    "parser_version",
                    "status",
                    "content_hash",
                    "raw_uri",
                    "capabilities_json",
                    "fetched_at",
                    "completed_at",
                ),
                row_filter=_balanced_and(
                    [
                        EqualTo("target_type", "match"),
                        EqualTo("parser_version", PARSER_VERSION),
                        In("status", list(TERMINAL_OBSERVATION_STATES)),
                    ]
                ),
            ):
                try:
                    mid = int(r["entity_id"])
                except (TypeError, ValueError, KeyError):
                    continue
                if mid <= 0:
                    continue
                st = str(r.get("status") or "").strip().lower()
                rank = _raw_entity_rank(r)
                prev_m = best_match.get(mid)
                if prev_m is None or rank >= prev_m[0]:
                    content_hash = str(r.get("content_hash") or "").strip()
                    has_raw = bool(str(r.get("raw_uri") or "").strip())
                    best_match[mid] = (rank, st, content_hash, has_raw)
            committed_match_hash = {
                mid: content_hash
                for mid, (_, st, content_hash, has_raw) in best_match.items()
                if st in SUCCESS_STATES and content_hash and has_raw
            }
            del best_match
            if not committed_match_hash:
                return []

            # 3. Latest heatmap_identity and heatmap manifests (settled vs cooldown vs repair).
            best_identity: dict[int, tuple[tuple[int, str, str, str, str], str, tuple[str, str, str]]] = {}
            for r in self._pyiceberg_iter_filtered(
                MANIFEST_TABLE,
                (
                    "entity_id",
                    "target_key",
                    "batch_id",
                    "parser_version",
                    "status",
                    "capabilities_json",
                    "fetched_at",
                    "completed_at",
                ),
                row_filter=_balanced_and(
                    [
                        EqualTo("target_type", "heatmap_identity"),
                        EqualTo("parser_version", PARSER_VERSION),
                        In("status", list(TERMINAL_OBSERVATION_STATES)),
                    ]
                ),
            ):
                try:
                    mid = int(r["entity_id"])
                except (TypeError, ValueError, KeyError):
                    continue
                if mid not in committed_match_hash:
                    continue
                st = str(r.get("status") or "").strip().lower()
                rank = _raw_entity_rank(r)
                prev_id = best_identity.get(mid)
                if prev_id is None or rank >= prev_id[0]:
                    caps = parse_manifest_capabilities(r) if st in SUCCESS_STATES else {}
                    triple = (
                        str(caps.get("heatmap_batch_id") or ""),
                        str(caps.get("parent_content_hash") or ""),
                        str(caps.get("resolver_version") or ""),
                    )
                    best_identity[mid] = (rank, st, triple)
            identity_map = {
                mid: triple
                for mid, (_, st, triple) in best_identity.items()
                if st in SUCCESS_STATES
            }
            del best_identity

            # Compact tuple instead of retaining raw row dicts across up to ~815k matches:
            # (rank, st, error_code, hm_batch_id, parent_hash_cap, valid_success, win_ts).
            best_hm_terminal: dict[
                int,
                tuple[
                    tuple[int, str, str, str, str],
                    str,
                    str,
                    str,
                    str,
                    bool,
                    datetime | None,
                ],
            ] = {}
            last_hm_failed: dict[int, datetime] = {}
            for r in self._pyiceberg_iter_filtered(
                MANIFEST_TABLE,
                (
                    "entity_id",
                    "target_key",
                    "batch_id",
                    "parser_version",
                    "status",
                    "error_code",
                    "content_hash",
                    "raw_uri",
                    "capabilities_json",
                    "fetched_at",
                    "completed_at",
                    "attempts",
                ),
                row_filter=_balanced_and(
                    [
                        EqualTo("target_type", "heatmap"),
                        EqualTo("parser_version", PARSER_VERSION),
                    ]
                ),
            ):
                try:
                    mid = int(r["entity_id"])
                except (TypeError, ValueError, KeyError):
                    continue
                if mid not in committed_match_hash:
                    continue
                st = str(r.get("status") or "").strip().lower()
                if st in TERMINAL_OBSERVATION_STATES:
                    rank = _raw_entity_rank(r)
                    prev_hm = best_hm_terminal.get(mid)
                    if prev_hm is None or rank >= prev_hm[0]:
                        err_code = str(r.get("error_code") or "").strip().lower()
                        tk = str(r.get("target_key") or "").strip()
                        ch = str(r.get("content_hash") or "").strip()
                        ru = str(r.get("raw_uri") or "").strip()
                        hm_batch_id = str(r.get("batch_id") or "").strip()
                        if not hm_batch_id and tk and ch:
                            hm_batch_id = deterministic_target_batch_id(
                                tk, ch, PARSER_VERSION
                            )
                        caps = (
                            parse_manifest_capabilities(r)
                            if (
                                st == ManifestStatus.NOT_AVAILABLE.value
                                and err_code == HeatmapOutcome.URL_MISSING.value
                            )
                            else {}
                        )
                        parent_hash_cap = str(caps.get("parent_content_hash") or "").strip()
                        valid_success = st in SUCCESS_STATES and bool(tk and ch and ru)
                        win_ts = _evidence_datetime(
                            r.get("completed_at") or r.get("fetched_at")
                        )
                        best_hm_terminal[mid] = (
                            rank,
                            st,
                            err_code,
                            hm_batch_id,
                            parent_hash_cap,
                            valid_success,
                            win_ts,
                        )
                elif (r.get("attempts") or 0) > 0:
                    ts = _evidence_datetime(r.get("completed_at") or r.get("fetched_at"))
                    if ts is not None:
                        prev_ts = last_hm_failed.get(mid)
                        if prev_ts is None or ts > prev_ts:
                            last_hm_failed[mid] = ts

            cooldown_cutoff = utc_now() - HEATMAP_COLLECTOR_RETRY_COOLDOWN
            settled_matches: set[int] = set()
            for mid in set(best_hm_terminal) | set(last_hm_failed):
                parent_hash = committed_match_hash[mid]
                entry = best_hm_terminal.get(mid)
                win_ts: datetime | None = None
                if entry is not None:
                    _, st, err_code, hm_batch_id, parent_hash_cap, valid_success, win_ts = entry
                    if (
                        st == ManifestStatus.NOT_AVAILABLE.value
                        and err_code == HeatmapOutcome.RESOURCE_UNAVAILABLE.value
                    ):
                        settled_matches.add(mid)
                        continue
                    if (
                        st == ManifestStatus.NOT_AVAILABLE.value
                        and err_code == HeatmapOutcome.URL_MISSING.value
                        and parent_hash_cap == parent_hash
                    ):
                        settled_matches.add(mid)
                        continue
                    if (
                        valid_success
                        and hm_batch_id
                        and identity_map.get(mid)
                        == (
                            hm_batch_id,
                            parent_hash,
                            HEATMAP_IDENTITY_RESOLVER_VERSION,
                        )
                    ):
                        settled_matches.add(mid)
                        continue
                failed_ts = last_hm_failed.get(mid)
                if failed_ts is not None and failed_ts > cooldown_cutoff:
                    if win_ts is None or failed_ts >= win_ts:
                        settled_matches.add(mid)
            del best_hm_terminal, last_hm_failed, identity_map

            # 4. Committed league_season batches -> scan fotmob_matches (~81 MiB).
            best_season: dict[str, tuple[tuple[int, str, str, str, str], str, str]] = {}
            for r in self._pyiceberg_iter_filtered(
                MANIFEST_TABLE,
                (
                    "target_key",
                    "batch_id",
                    "parser_version",
                    "status",
                    "capabilities_json",
                    "fetched_at",
                    "completed_at",
                ),
                row_filter=_balanced_and(
                    [
                        EqualTo("target_type", "league_season"),
                        In("parser_version", [PARSER_VERSION, LEGACY_PARSER_VERSION]),
                        In("status", list(TERMINAL_OBSERVATION_STATES)),
                    ]
                ),
            ):
                tk = str(r.get("target_key") or "").strip()
                if not tk:
                    continue
                pv = str(r.get("parser_version") or "")
                st = str(r.get("status") or "").strip().lower()
                eligible = (
                    pv == PARSER_VERSION and st in TERMINAL_OBSERVATION_STATES
                ) or (pv == LEGACY_PARSER_VERSION and st in SUCCESS_STATES)
                if not eligible:
                    continue
                rank = _raw_entity_rank(r)
                prev_s = best_season.get(tk)
                if prev_s is None or rank >= prev_s[0]:
                    best_season[tk] = (rank, st, str(r.get("batch_id") or ""))
            committed_season_batches = {
                bid
                for _, st, bid in best_season.values()
                if st in SUCCESS_STATES and bid
            }
            del best_season
            if not committed_season_batches:
                return []

            candidates: dict[int, tuple[tuple[str, str], int, str, str]] = {}
            for r in self._pyiceberg_iter_filtered(
                "fotmob_matches",
                (
                    "competition_id",
                    "source_season_key",
                    "match_id",
                    "utc_time",
                    "finished",
                    "cancelled",
                    "_target_batch_id",
                    "_ingested_at",
                ),
            ):
                bid = str(r.get("_target_batch_id") or "")
                if bid not in committed_season_batches:
                    continue
                if r.get("finished") is not True or bool(r.get("cancelled")):
                    continue
                try:
                    cid = int(r["competition_id"])
                    mid = int(r["match_id"])
                except (TypeError, ValueError, KeyError):
                    continue
                if (
                    mid <= 0
                    or cid not in included_competitions
                    or mid not in committed_match_hash
                    or mid in settled_matches
                ):
                    continue
                ssk = str(r.get("source_season_key") or "").strip()
                if not ssk:
                    continue
                ingested_rank = (_canonical_time_key(r.get("_ingested_at")), bid)
                prev_c = candidates.get(mid)
                if prev_c is None or ingested_rank >= prev_c[0]:
                    utc_key = _canonical_time_key(r.get("utc_time"))
                    candidates[mid] = (ingested_rank, cid, ssk, utc_key)

            ordered = sorted(
                candidates.items(),
                key=lambda item: (
                    1 if item[1][3] else 0,
                    item[1][3],
                    item[0],
                ),
                reverse=True,
            )
            return [
                {
                    "match_id": mid,
                    "competition_id": cid,
                    "source_season_key": ssk,
                }
                for mid, (_, cid, ssk, _) in ordered[:limit]
            ]

        manager_getter = getattr(self.writer, "_get_trino_manager", None)
        if manager_getter is None:
            raise RuntimeError("FotMob current view is unavailable")
        trino = manager_getter()
        if not trino.table_exists(self.schema, "fotmob_matches_current"):
            raise RuntimeError("FotMob current view is unavailable")
        cooldown_ts = (utc_now() - HEATMAP_COLLECTOR_RETRY_COOLDOWN).isoformat(sep=" ")
        rows = trino.execute_query(
            f"""
            WITH included AS (
                SELECT CAST(competition_id AS BIGINT) AS competition_id
                FROM {self.catalog}.{self.schema}.{SCOPE_OBSERVATIONS_TABLE}_current
                WHERE LOWER(decision) = '{ScopeDecision.INCLUDED.value}'
            ), parent_ranked AS (
                SELECT TRY_CAST(entity_id AS BIGINT) AS match_id,
                       status,
                       content_hash,
                       raw_uri,
                       ROW_NUMBER() OVER (
                           PARTITION BY TRY_CAST(entity_id AS BIGINT)
                           ORDER BY {SOURCE_OBSERVATION_ORDER}
                                    completed_at DESC,
                                    batch_id DESC,
                                    target_key DESC
                       ) AS rn
                FROM {self.catalog}.{self.schema}.{MANIFEST_TABLE}
                WHERE target_type = 'match'
                  AND parser_version = '{PARSER_VERSION}'
                  AND status IN ('success', 'not_modified', 'not_available')
            ), parent_matches AS (
                SELECT match_id,
                       content_hash AS parent_hash
                FROM parent_ranked
                WHERE rn = 1
                  AND status IN ('success', 'not_modified')
                  AND content_hash IS NOT NULL AND TRIM(content_hash) <> ''
                  AND raw_uri IS NOT NULL AND TRIM(raw_uri) <> ''
            ), hm_attempts AS (
                SELECT TRY_CAST(entity_id AS BIGINT) AS match_id,
                       MAX(CASE WHEN status IN ('success', 'not_modified', 'not_available')
                                THEN COALESCE(completed_at, fetched_at) END) AS last_terminal,
                       MAX(CASE WHEN status NOT IN ('success', 'not_modified', 'not_available')
                                 AND attempts > 0
                                THEN COALESCE(completed_at, fetched_at) END) AS last_failed
                FROM {self.catalog}.{self.schema}.{MANIFEST_TABLE}
                WHERE target_type = 'heatmap' AND parser_version = '{PARSER_VERSION}'
                GROUP BY TRY_CAST(entity_id AS BIGINT)
            ), hm_terminal_ranked AS (
                SELECT TRY_CAST(entity_id AS BIGINT) AS match_id,
                       status,
                       error_code,
                       batch_id,
                       target_key,
                       content_hash,
                       raw_uri,
                       capabilities_json,
                       ROW_NUMBER() OVER (
                           PARTITION BY TRY_CAST(entity_id AS BIGINT)
                           ORDER BY {SOURCE_OBSERVATION_ORDER}
                                    completed_at DESC,
                                    batch_id DESC,
                                    target_key DESC
                       ) AS rn
                FROM {self.catalog}.{self.schema}.{MANIFEST_TABLE}
                WHERE target_type = 'heatmap'
                  AND parser_version = '{PARSER_VERSION}'
                  AND status IN ('success', 'not_modified', 'not_available')
            ), hm_terminal AS (
                SELECT match_id,
                       status,
                       error_code,
                       batch_id,
                       target_key,
                       content_hash,
                       raw_uri,
                       capabilities_json
                FROM hm_terminal_ranked
                WHERE rn = 1
            ), hm_identity_ranked AS (
                SELECT TRY_CAST(entity_id AS BIGINT) AS match_id,
                       status,
                       json_extract_scalar(capabilities_json, '$.heatmap_batch_id') AS heatmap_batch_id,
                       json_extract_scalar(capabilities_json, '$.parent_content_hash') AS parent_content_hash,
                       json_extract_scalar(capabilities_json, '$.resolver_version') AS resolver_version,
                       ROW_NUMBER() OVER (
                           PARTITION BY TRY_CAST(entity_id AS BIGINT)
                           ORDER BY {SOURCE_OBSERVATION_ORDER}
                                    completed_at DESC,
                                    batch_id DESC,
                                    target_key DESC
                       ) AS rn
                FROM {self.catalog}.{self.schema}.{MANIFEST_TABLE}
                WHERE target_type = 'heatmap_identity'
                  AND parser_version = '{PARSER_VERSION}'
                  AND status IN ('success', 'not_modified', 'not_available')
            ), hm_identity AS (
                SELECT match_id,
                       heatmap_batch_id,
                       parent_content_hash,
                       resolver_version
                FROM hm_identity_ranked
                WHERE rn = 1
                  AND status IN ('success', 'not_modified')
            )
            SELECT DISTINCT
                   CAST(m.match_id AS BIGINT) AS match_id,
                   CAST(m.competition_id AS BIGINT) AS competition_id,
                   m.source_season_key,
                   m.utc_time
            FROM {self.catalog}.{self.schema}.fotmob_matches_current m
            INNER JOIN included inc
              ON inc.competition_id = CAST(m.competition_id AS BIGINT)
            INNER JOIN parent_matches pm
              ON pm.match_id = CAST(m.match_id AS BIGINT)
            LEFT JOIN hm_attempts ha
              ON ha.match_id = CAST(m.match_id AS BIGINT)
            LEFT JOIN hm_terminal ht
              ON ht.match_id = CAST(m.match_id AS BIGINT)
            LEFT JOIN hm_identity hi
              ON hi.match_id = CAST(m.match_id AS BIGINT)
            WHERE m.finished = true
              AND COALESCE(m.cancelled, false) = false
              AND NOT COALESCE((
                  (ht.status = 'not_available' AND ht.error_code = 'resource_unavailable')
                  OR (
                      ht.status = 'not_available'
                      AND ht.error_code = 'url_missing'
                      AND json_extract_scalar(ht.capabilities_json, '$.parent_content_hash') = pm.parent_hash
                  )
                  OR (
                      ht.status IN ('success', 'not_modified')
                      AND ht.content_hash IS NOT NULL AND TRIM(ht.content_hash) <> ''
                      AND ht.raw_uri IS NOT NULL AND TRIM(ht.raw_uri) <> ''
                      AND ht.target_key IS NOT NULL AND TRIM(ht.target_key) <> ''
                      AND hi.heatmap_batch_id = ht.batch_id
                      AND hi.parent_content_hash = pm.parent_hash
                      AND hi.resolver_version = '{HEATMAP_IDENTITY_RESOLVER_VERSION}'
                  )
              ), false)
              AND (
                  ha.last_failed IS NULL
                  OR ha.last_failed <= TIMESTAMP '{cooldown_ts}'
                  OR (ha.last_terminal IS NOT NULL AND ha.last_failed < ha.last_terminal)
              )
            ORDER BY m.utc_time DESC NULLS LAST, CAST(m.match_id AS BIGINT) DESC
            LIMIT {limit}
            """
        )
        output: list[dict[str, Any]] = []
        seen: set[int] = set()
        for row in rows:
            mid, cid, ssk = int(row[0]), int(row[1]), str(row[2] or "").strip()
            if mid > 0 and cid > 0 and ssk and mid not in seen:
                seen.add(mid)
                output.append(
                    {
                        "match_id": mid,
                        "competition_id": cid,
                        "source_season_key": ssk,
                    }
                )
        return output

    def previous_catalog_snapshots(self, limit: int = 2) -> list[set[int]]:
        """Return newest complete catalog ID sets before the current run."""

        if limit < 1:
            return []
        if self._pyiceberg_writer() is not None:
            if (
                self._pyiceberg_table_or_none("fotmob_competitions") is None
                or self._pyiceberg_table_or_none(MANIFEST_TABLE) is None
            ):
                return []
            from pyiceberg.expressions import EqualTo, In

            manifest_rows = self._pyiceberg_iter_filtered(
                MANIFEST_TABLE,
                ("batch_id", "parser_version", "status", "attempts", "stale"),
                row_filter=_balanced_and(
                    (
                        EqualTo("target_type", "all_leagues"),
                        EqualTo("parser_version", PARSER_VERSION),
                        In("status", list(SUCCESS_STATES)),
                    )
                ),
            )
            committed = {
                str(r["batch_id"])
                for r in manifest_rows
                if r.get("parser_version") == PARSER_VERSION
                and r.get("status") in SUCCESS_STATES
                and (r.get("attempts") or 0) > 0
                and not bool(r.get("stale"))
                and r.get("batch_id") is not None
            }
            if not committed:
                return []
            run_max_observed: dict[str, str] = {}
            ids_by_run_all: dict[str, set[int]] = {}
            for r in self._pyiceberg_iter_filtered(
                "fotmob_competitions",
                (
                    "discovery_run_id",
                    "competition_id",
                    "is_tombstoned",
                    "_observed_at",
                    "_target_batch_id",
                ),
            ):
                if str(r.get("_target_batch_id")) not in committed:
                    continue
                run_val = r.get("discovery_run_id")
                if run_val is None:
                    continue
                run_key = str(run_val)
                obs_key = _canonical_time_key(r.get("_observed_at"))
                prev_obs = run_max_observed.get(run_key)
                if prev_obs is None or obs_key > prev_obs:
                    run_max_observed[run_key] = obs_key
                if not bool(r.get("is_tombstoned")):
                    ids_by_run_all.setdefault(run_key, set())
                    try:
                        ids_by_run_all[run_key].add(int(r["competition_id"]))
                    except (TypeError, ValueError, KeyError):
                        continue
            if not run_max_observed:
                return []
            top_runs = [
                run_key
                for run_key, _ in sorted(
                    run_max_observed.items(),
                    key=lambda kv: kv[1],
                    reverse=True,
                )[: int(limit)]
            ]
            return [
                ids_by_run_all[rk] for rk in top_runs if rk in ids_by_run_all
            ][:limit]

        manager_getter = getattr(self.writer, "_get_trino_manager", None)
        if manager_getter is None:
            return []
        trino = manager_getter()
        if not trino.table_exists(self.schema, "fotmob_competitions"):
            return []
        safe_version = PARSER_VERSION.replace("'", "''")
        rows = trino.execute_query(
            f"""
            WITH committed AS (
                SELECT DISTINCT batch_id
                FROM {self.catalog}.{self.schema}.{MANIFEST_TABLE}
                WHERE target_type = 'all_leagues'
                  AND parser_version = '{safe_version}'
                  AND status IN ('success', 'not_modified')
                  AND attempts > 0
                  AND COALESCE(stale, FALSE) = FALSE
            ), runs AS (
                SELECT discovery_run_id, MAX(c._observed_at) AS observed_at
                FROM {self.catalog}.{self.schema}.fotmob_competitions c
                INNER JOIN committed m
                    ON m.batch_id = c._target_batch_id
                GROUP BY discovery_run_id
                ORDER BY observed_at DESC
                LIMIT {int(limit)}
            )
            SELECT discovery_run_id, c.competition_id
            FROM {self.catalog}.{self.schema}.fotmob_competitions c
            INNER JOIN runs r USING (discovery_run_id)
            WHERE COALESCE(c.is_tombstoned, FALSE) = FALSE
            ORDER BY r.observed_at DESC
            """
        )
        output: list[set[int]] = []
        by_run: dict[str, set[int]] = {}
        for run_id, competition_id in rows:
            key = str(run_id)
            if key not in by_run:
                by_run[key] = set()
                output.append(by_run[key])
            try:
                by_run[key].add(int(competition_id))
            except (TypeError, ValueError):
                continue
        return output[:limit]


class MemoryFotMobRepository:
    """Small repository double used by service/replay tests and benchmarks."""

    def __init__(self) -> None:
        self.commits: list[TargetCommit] = []
        self.tables: dict[str, list[dict[str, Any]]] = {}

    def ensure_schema(self) -> None:
        return None

    def ensure_current_views(self) -> list[str]:
        return []

    def has_committed_matches(
        self, competition_id: int, source_season_key: str
    ) -> bool:
        cid, season = str(int(competition_id)), str(source_season_key)
        batches = {
            commit.batch_id for commit in self.commits
            if commit.target_type == "league_season"
            and str(commit.competition_id) == cid
            and commit.source_season_key == season
            and commit.status.value in SUCCESS_STATES
            and commit.parser_version in {PARSER_VERSION, LEGACY_PARSER_VERSION}
        }
        return any(
            row.get("_target_batch_id") in batches
            and str(row.get("competition_id")) == cid
            and row.get("source_season_key") == season
            for row in self.tables.get("fotmob_matches", [])
        )

    @property
    def manifest_index_loaded(self) -> bool:
        """In-memory commits are the index: a lookup never queries anything."""

        return True

    def latest_scope_evidence(
        self, competition_ids: Iterable[int]
    ) -> dict[int, CompetitionScopeEvidence]:
        wanted = {int(value) for value in competition_ids}
        if not wanted:
            return {}
        committed_batches = {
            commit.batch_id
            for commit in self.commits
            if commit.target_type == "competition_profile"
            and commit.parser_version == PARSER_VERSION
            and commit.status.value in SUCCESS_STATES
        }
        selected: dict[int, tuple[tuple[datetime, str, str], CompetitionScopeEvidence]] = {}
        for row in self.tables.get(SCOPE_OBSERVATIONS_TABLE, []):
            if row.get("_target_batch_id") not in committed_batches:
                continue
            try:
                evidence = _scope_evidence_from_row(row)
            except (KeyError, TypeError, ValueError):
                continue
            if evidence.competition_id not in wanted:
                continue
            rank = (
                evidence.observed_at,
                str(row.get("_ingested_at") or ""),
                str(row.get("_target_batch_id") or ""),
            )
            current = selected.get(evidence.competition_id)
            if current is None or rank >= current[0]:
                selected[evidence.competition_id] = (rank, evidence)
        return {competition_id: value[1] for competition_id, value in selected.items()}

    def abort(self, reason: str) -> list[str]:
        return []

    def flush(self, *, respect_min_interval: bool = True) -> list[str]:
        return []

    def commit(
        self,
        commit: TargetCommit,
        datasets: Sequence[TableRows] = (),
    ) -> list[str]:
        if commit.status not in {ManifestStatus.SUCCESS, ManifestStatus.NOT_MODIFIED}:
            if any(dataset.rows for dataset in datasets):
                raise ValueError("failed targets cannot carry rows")
        derived = {dataset.entity_type: len(dataset.rows) for dataset in datasets}
        expected_mismatches = {
            entity_type: (int(expected), derived[entity_type])
            for entity_type, expected in commit.expected_counts.items()
            if entity_type in derived and int(expected) != derived[entity_type]
        }
        if expected_mismatches:
            raise ValueError("source expected count mismatch")
        if commit.actual_counts and dict(commit.actual_counts) != derived:
            raise ValueError("actual count mismatch")
        if not commit.actual_counts and derived:
            values = asdict(commit)
            values["status"] = commit.status
            values["actual_counts"] = derived
            commit = TargetCommit(**values)
        if commit.completed_at is None:
            # Persist completion time for every attempt, as in Bronze.
            commit = replace(commit, completed_at=utc_now())
        self.commits.append(commit)
        for dataset in datasets:
            target = self.tables.setdefault(dataset.table, [])
            for raw_row in dataset.rows:
                row = dict(raw_row)
                row.setdefault("_target_batch_id", commit.batch_id)
                row.setdefault("_payload_sha256", commit.content_hash)
                row.setdefault("_parser_version", commit.parser_version)
                row.setdefault("_raw_uri", commit.raw_uri)
                target.append(row)
        return [f"memory://{dataset.table}" for dataset in datasets] + [
            f"memory://{MANIFEST_TABLE}"
        ]

    def record(self, commit: TargetCommit) -> str:
        self.commit(commit)
        return f"memory://{MANIFEST_TABLE}"

    def latest_match_source(self, target_key: str) -> Optional[dict[str, Any]]:
        rows = [commit.manifest_row() for commit in self.commits
                if commit.target_key == target_key and commit.target_type == "match"
                and commit.parser_version == PARSER_VERSION
                and commit.status in {ManifestStatus.SUCCESS, ManifestStatus.NOT_MODIFIED}]
        rows = [row for row in rows if source_observed_at(row) is not None]
        return max(rows, key=source_observed_at) if rows else None

    def stored_match_rows(self, match_ids: Optional[Iterable[int]] = None) -> list[dict[str, Any]]:
        ids = {str(value) for value in match_ids} if match_ids is not None else None
        return [row for row in self.tables.get("fotmob_matches", [])
                if ids is None or str(row.get("match_id")) in ids]

    def latest_success(
        self, target_key: str, *, run_id: Optional[str] = None
    ) -> Optional[dict[str, Any]]:
        normalized_run_id = str(run_id).strip() if run_id is not None else None
        if run_id is not None and not normalized_run_id:
            raise ValueError("run_id must not be empty")
        for _, commit in sorted(
            enumerate(self.commits),
            key=lambda item: (_raw_entity_rank(item[1].manifest_row()), item[0]),
            reverse=True,
        ):
            if (
                commit.target_key == target_key
                and (normalized_run_id is None or commit.run_id == normalized_run_id)
                and commit.parser_version == PARSER_VERSION
                and commit.status.value in TERMINAL_OBSERVATION_STATES
            ):
                return (
                    commit.manifest_row()
                    if commit.status.value in SUCCESS_STATES
                    else None
                )
        return None

    def latest_entity_terminal(
        self,
        target_type: str,
        entity_id: str | int,
        *,
        run_id: Optional[str] = None,
    ) -> Optional[dict[str, Any]]:
        normalized_run_id = str(run_id).strip() if run_id is not None else None
        if run_id is not None and not normalized_run_id:
            raise ValueError("run_id must not be empty")
        for _, commit in sorted(
            enumerate(self.commits),
            key=lambda item: (_raw_entity_rank(item[1].manifest_row()), item[0]),
            reverse=True,
        ):
            if (
                commit.target_type == str(target_type)
                and commit.entity_id == str(entity_id)
                and (normalized_run_id is None or commit.run_id == normalized_run_id)
                and commit.parser_version == PARSER_VERSION
                and commit.status.value in TERMINAL_OBSERVATION_STATES
            ):
                return commit.manifest_row()
        return None

    def latest_entity_success(
        self,
        target_type: str,
        entity_id: str | int,
        *,
        run_id: Optional[str] = None,
    ) -> Optional[dict[str, Any]]:
        terminal = self.latest_entity_terminal(target_type, entity_id, run_id=run_id)
        return (
            terminal
            if terminal is not None and terminal.get("status") in SUCCESS_STATES
            else None
        )

    def latest_entity_attempt(
        self,
        target_type: str,
        entity_id: str | int,
        *,
        run_id: Optional[str] = None,
    ) -> Optional[dict[str, Any]]:
        normalized_run_id = str(run_id).strip() if run_id is not None else None
        if run_id is not None and not normalized_run_id:
            raise ValueError("run_id must not be empty")
        candidates = [
            (index, commit)
            for index, commit in enumerate(self.commits)
            if commit.target_type == str(target_type)
            and commit.entity_id == str(entity_id)
            and commit.parser_version == PARSER_VERSION
            and (
                normalized_run_id is None or commit.run_id == normalized_run_id
            )
        ]
        if not candidates:
            return None
        latest_index, latest = max(
            candidates,
            key=lambda indexed: (
                str(indexed[1].completed_at or ""),
                indexed[0],
            ),
        )
        view = latest.manifest_row()
        if latest.completed_at is None:
            view["completed_at"] = datetime.min + timedelta(
                microseconds=latest_index + 1
            )
        return view

    def competition_discovery_times(self, competition_ids: Iterable[int]) -> dict[int, datetime]:
        ids = {str(int(value)) for value in competition_ids}
        return _latest_discovery_times(
            (commit.entity_id, commit.completed_at or datetime.min + timedelta(microseconds=index + 1))
            for index, commit in enumerate(self.commits)
            if commit.target_type == "competition_seasons"
            and commit.parser_version == PARSER_VERSION
            and commit.entity_id in ids
        )

    def entity_attempt_rows(
        self, target_type: str, entity_ids: Iterable[str | int]
    ) -> list[dict[str, Any]]:
        ids = {str(entity_id) for entity_id in entity_ids}
        return [
            {
                "entity_id": commit.entity_id,
                "run_id": commit.run_id,
                "status": commit.status.value,
                "error_code": commit.error_code,
                "completed_at": commit.completed_at or commit.fetched_at,
            }
            for commit in self.commits
            if commit.target_type == str(target_type) and commit.entity_id in ids
        ]

    def latest_entity_raw_target(
        self, target_type: str, entity_id: str | int
    ) -> Optional[dict[str, Any]]:
        normalized_type = str(target_type)
        normalized_id = str(entity_id)
        selected: Optional[dict[str, Any]] = None
        for commit in self.commits:
            if (
                commit.target_type != normalized_type
                or commit.entity_id != normalized_id
                or commit.parser_version not in {PARSER_VERSION, LEGACY_PARSER_VERSION}
                or commit.status.value not in TERMINAL_OBSERVATION_STATES
            ):
                continue
            selected = _newer_raw_entity_view(selected, commit.manifest_row())
        return _raw_entity_result(normalized_type, normalized_id, selected)

    def completed_scope_keys(
        self,
        plan_signature: str,
        *,
        parser_version: str = PARSER_VERSION,
        run_id: Optional[str] = None,
    ) -> set[tuple[int, str]]:
        normalized_run_id = str(run_id).strip() if run_id is not None else None
        if run_id is not None and not normalized_run_id:
            raise ValueError("run_id must not be empty")
        return {
            (int(commit.competition_id), str(commit.source_season_key))
            for commit in self.commits
            if commit.target_type == "scope_completion"
            and commit.entity_id == str(plan_signature)
            and commit.status.value in SUCCESS_STATES
            and commit.parser_version == parser_version
            and (normalized_run_id is None or commit.run_id == normalized_run_id)
            and commit.competition_id is not None
            and commit.source_season_key is not None
        }

    def source_gap_scope_records(
        self, plan_signature: str, *, parser_version: str = PARSER_VERSION,
    ) -> dict[tuple[int, str], dict[str, Any]]:
        return _scope_source_gap_records(
            (commit.manifest_row() for commit in self.commits),
            plan_signature, parser_version,
        )

    def scope_attempt_states(
        self,
        plan_signature: str,
        *,
        parser_version: str = PARSER_VERSION,
    ) -> dict[tuple[int, str], ScopeAttemptState]:
        signature = str(plan_signature).strip()
        if not signature:
            raise ValueError("plan_signature must not be empty")
        output: dict[tuple[int, str], ScopeAttemptState] = {}
        for commit in self.commits:
            if (
                commit.target_type != "scope_attempt"
                or commit.entity_id != signature
                or commit.parser_version != parser_version
                or commit.competition_id is None
                or commit.source_season_key is None
            ):
                continue
            state = _scope_attempt_state_from_values(
                competition_id=commit.competition_id,
                source_season_key=commit.source_season_key,
                plan_signature=commit.entity_id,
                completed_at=commit.completed_at,
                retry_after=commit.retry_after,
                capabilities=commit.capabilities,
            )
            current = output.get(state.identity) if state is not None else None
            if state is not None and (
                current is None
                or (state.last_attempt_at, state.attempt_count)
                >= (current.last_attempt_at, current.attempt_count)
            ):
                output[state.identity] = state
        return output

    def record_scope_attempt(
        self,
        *,
        run_id: str,
        competition_id: int,
        source_season_key: str,
        plan_signature: str,
        outcome: str,
        reason: str,
        last_attempt_at: Optional[datetime] = None,
        next_retry_at: Optional[datetime] = None,
        attempt_identities: Iterable[str] = (),
    ) -> ScopeAttemptState:
        previous = self.scope_attempt_states(plan_signature).get(
            (int(competition_id), str(source_season_key))
        )
        previous_run_id = next(
            (
                str(commit.capabilities.get("run_id") or commit.run_id)
                for commit in reversed(self.commits)
                if commit.target_type == "scope_attempt"
                and commit.entity_id == str(plan_signature)
                and commit.competition_id == str(competition_id)
                and commit.source_season_key == str(source_season_key)
            ),
            None,
        )
        commit, state = _scope_attempt_commit(
            run_id=run_id,
            competition_id=competition_id,
            source_season_key=source_season_key,
            plan_signature=plan_signature,
            attempt_count=(
                previous.attempt_count
                if previous is not None and previous_run_id == str(run_id)
                else previous.attempt_count + 1
                if previous is not None
                else 1
            ),
            outcome=outcome,
            reason=reason,
            last_attempt_at=last_attempt_at,
            next_retry_at=next_retry_at,
            attempt_identities=attempt_identities,
        )
        self.commit(commit)
        return state

    def scope_completion_times(
        self,
        plan_signature: str,
        *,
        parser_version: str = PARSER_VERSION,
    ) -> dict[tuple[int, str], datetime]:
        output: dict[tuple[int, str], datetime] = {}
        for commit in self.commits:
            if (
                commit.target_type != "scope_completion"
                or commit.entity_id != str(plan_signature)
                or commit.status.value not in SUCCESS_STATES
                or commit.parser_version != parser_version
                or commit.competition_id is None
                or commit.source_season_key is None
            ):
                continue
            completed_at = commit.completed_at or commit.fetched_at
            if completed_at is None:
                continue
            key = (int(commit.competition_id), str(commit.source_season_key))
            if key not in output or completed_at > output[key]:
                output[key] = completed_at
        return output

    def completed_competition_ids(
        self,
        plan_signature: str,
        *,
        parser_version: str = PARSER_VERSION,
        run_id: Optional[str] = None,
    ) -> set[int]:
        normalized_run_id = str(run_id).strip() if run_id is not None else None
        if run_id is not None and not normalized_run_id:
            raise ValueError("run_id must not be empty")
        return {
            int(commit.competition_id)
            for commit in self.commits
            if commit.target_type == "competition_completion"
            and commit.entity_id == str(plan_signature)
            and commit.status.value in SUCCESS_STATES
            and commit.parser_version == parser_version
            and (normalized_run_id is None or commit.run_id == normalized_run_id)
            and commit.competition_id is not None
            and commit.source_season_key is None
        }

    def competition_completion_times(
        self,
        plan_signature: str,
        *,
        parser_version: str = PARSER_VERSION,
    ) -> dict[int, datetime]:
        output: dict[int, datetime] = {}
        for commit in self.commits:
            if (
                commit.target_type != "competition_completion"
                or commit.entity_id != str(plan_signature)
                or commit.status.value not in SUCCESS_STATES
                or commit.parser_version != parser_version
                or commit.competition_id is None
                or commit.source_season_key is not None
            ):
                continue
            completed_at = commit.completed_at or commit.fetched_at
            if completed_at is None:
                continue
            key = int(commit.competition_id)
            if key not in output or completed_at > output[key]:
                output[key] = completed_at
        return output

    def current_squad_player_ids(self, team_id: str | int) -> set[int]:
        latest = self.latest_entity_success("team", team_id)
        if latest is None:
            return set()
        batch_id = latest.get("batch_id")
        output: set[int] = set()
        for row in self.tables.get("fotmob_squad_snapshots", []):
            if (
                str(row.get("team_id")) != str(team_id)
                or row.get("member_type") != "player"
                or row.get("_target_batch_id") != batch_id
            ):
                continue
            try:
                output.add(int(row["member_id"]))
            except (KeyError, TypeError, ValueError):
                continue
        return output

    def current_squad_player_ids_for_teams(self, team_ids) -> set[int]:
        """Union the latest committed squad for each distinct team."""
        output: set[int] = set()
        for team_id in dict.fromkeys(str(team_id) for team_id in team_ids):
            output.update(self.current_squad_player_ids(team_id))
        return output

    def missing_current_squad_player_ids(self, limit: int) -> list[int]:
        if type(limit) is not int or limit < 1:
            raise ValueError("limit must be positive")
        team_ids = {
            str(commit.entity_id)
            for commit in self.commits
            if commit.target_type == "team" and commit.entity_id is not None
        }
        squad_ids: set[int] = set()
        for team_id in team_ids:
            squad_ids.update(
                player_id
                for player_id in self.current_squad_player_ids(team_id)
                if player_id > 0
            )
        existing_ids: set[int] = set()
        for row in self.tables.get("fotmob_player_snapshots", []):
            try:
                player_id = int(row.get("player_id"))
            except (TypeError, ValueError):
                continue
            if player_id > 0:
                existing_ids.add(player_id)
        last_attempt: dict[int, datetime] = {}
        last_unavailable: dict[int, datetime] = {}
        for commit in self.commits:
            if commit.target_type != "player" or commit.attempts <= 0:
                continue
            try:
                player_id = int(commit.entity_id)
            except (TypeError, ValueError):
                continue
            completed = _evidence_datetime(commit.completed_at)
            if completed is None:
                continue
            last_attempt[player_id] = max(
                last_attempt.get(player_id, datetime.min), completed
            )
            if commit.status == ManifestStatus.NOT_AVAILABLE:
                last_unavailable[player_id] = max(
                    last_unavailable.get(player_id, datetime.min), completed
                )
        cutoff = utc_now() - PLAYER_COLLECTOR_NOT_AVAILABLE_COOLDOWN
        eligible = [
            player_id for player_id in squad_ids - existing_ids
            if last_unavailable.get(player_id, datetime.min) <= cutoff
        ]
        eligible.sort(key=lambda player_id: (
            last_attempt.get(player_id, datetime.min), player_id
        ))
        return sorted(eligible[:limit])

    def missing_heatmap_matches(self, limit: int) -> list[dict[str, Any]]:
        if type(limit) is not int or limit < 1:
            raise ValueError("limit must be positive")
        from scrapers.fotmob.heatmap_service import (
            classify_terminal_heatmap_manifest,
            parse_manifest_capabilities,
        )
        from scrapers.fotmob.heatmaps import (
            HEATMAP_IDENTITY_RESOLVER_VERSION,
            HeatmapOutcome,
        )

        # 1. Included competitions from latest committed competition_profile observations.
        committed_profile_batches = {
            commit.batch_id
            for commit in self.commits
            if commit.target_type == "competition_profile"
            and commit.status in {ManifestStatus.SUCCESS, ManifestStatus.NOT_MODIFIED}
            and commit.parser_version in {PARSER_VERSION, LEGACY_PARSER_VERSION}
        }
        best_scope: dict[int, tuple[tuple[str, str, str], str]] = {}
        for row in self.tables.get(SCOPE_OBSERVATIONS_TABLE, []):
            bid = str(row.get("_target_batch_id") or "")
            if bid not in committed_profile_batches:
                continue
            try:
                cid = int(row["competition_id"])
            except (TypeError, ValueError, KeyError):
                continue
            decision_val = row.get("decision")
            decision = str(
                decision_val.value if isinstance(decision_val, Enum) else (decision_val or "")
            ).strip().lower()
            rank = (
                _canonical_time_key(row.get("observed_at")),
                _canonical_time_key(row.get("_ingested_at")),
                bid,
            )
            prev = best_scope.get(cid)
            if prev is None or rank >= prev[0]:
                best_scope[cid] = (rank, decision)
        included_competitions = {
            cid
            for cid, (_, decision) in best_scope.items()
            if cid > 0 and decision == ScopeDecision.INCLUDED.value
        }
        if not included_competitions:
            return []

        # 2. Committed v2 parent match manifests with raw provenance.
        best_match: dict[int, tuple[tuple[tuple[int, str, str, str, str], int], TargetCommit]] = {}
        for idx, commit in enumerate(self.commits):
            if commit.target_type != "match" or commit.entity_id is None:
                continue
            if (
                commit.parser_version != PARSER_VERSION
                or commit.status.value not in TERMINAL_OBSERVATION_STATES
            ):
                continue
            try:
                mid = int(commit.entity_id)
            except (TypeError, ValueError):
                continue
            rank = (_raw_entity_rank(commit.manifest_row()), idx)
            prev = best_match.get(mid)
            if prev is None or rank >= prev[0]:
                best_match[mid] = (rank, commit)
        committed_match_hash = {
            mid: str(commit.content_hash).strip()
            for mid, (_, commit) in best_match.items()
            if commit.status.value in SUCCESS_STATES
            and str(commit.content_hash or "").strip()
            and str(commit.raw_uri or "").strip()
        }
        if not committed_match_hash:
            return []

        # 3. Latest heatmap_identity and heatmap manifests.
        best_identity: dict[int, tuple[tuple[tuple[int, str, str, str, str], int], TargetCommit]] = {}
        best_hm_terminal: dict[int, tuple[tuple[tuple[int, str, str, str, str], int], dict[str, Any]]] = {}
        last_hm_failed: dict[int, datetime] = {}
        for idx, commit in enumerate(self.commits):
            if commit.entity_id is None or commit.parser_version != PARSER_VERSION:
                continue
            try:
                mid = int(commit.entity_id)
            except (TypeError, ValueError):
                continue
            if mid not in committed_match_hash:
                continue
            row = commit.manifest_row()
            rank = (_raw_entity_rank(row), idx)
            if commit.target_type == "heatmap_identity":
                if commit.status.value in TERMINAL_OBSERVATION_STATES:
                    prev_id = best_identity.get(mid)
                    if prev_id is None or rank >= prev_id[0]:
                        best_identity[mid] = (rank, commit)
            elif commit.target_type == "heatmap":
                if commit.status.value in TERMINAL_OBSERVATION_STATES:
                    prev_hm = best_hm_terminal.get(mid)
                    if prev_hm is None or rank >= prev_hm[0]:
                        best_hm_terminal[mid] = (rank, row)
                elif commit.attempts > 0:
                    ts = _evidence_datetime(commit.completed_at or commit.fetched_at)
                    if ts is not None:
                        prev_ts = last_hm_failed.get(mid)
                        if prev_ts is None or ts > prev_ts:
                            last_hm_failed[mid] = ts

        identity_map: dict[int, tuple[str, str, str]] = {}
        for mid, (_, commit) in best_identity.items():
            if commit.status.value in SUCCESS_STATES:
                caps = parse_manifest_capabilities(commit.manifest_row())
                identity_map[mid] = (
                    str(caps.get("heatmap_batch_id") or ""),
                    str(caps.get("parent_content_hash") or ""),
                    str(caps.get("resolver_version") or ""),
                )

        cooldown_cutoff = utc_now() - HEATMAP_COLLECTOR_RETRY_COOLDOWN
        settled_matches: set[int] = set()
        for mid in set(best_hm_terminal) | set(last_hm_failed):
            parent_hash = committed_match_hash[mid]
            win_row = best_hm_terminal[mid][1] if mid in best_hm_terminal else None
            kind = classify_terminal_heatmap_manifest(
                win_row, parent_content_hash=parent_hash
            )
            if kind in (
                HeatmapOutcome.RESOURCE_UNAVAILABLE.value,
                HeatmapOutcome.URL_MISSING.value,
            ):
                settled_matches.add(mid)
                continue
            if kind in (
                HeatmapOutcome.SUCCESS.value,
                HeatmapOutcome.NOT_APPLICABLE.value,
            ):
                assert win_row is not None
                hm_batch_id = str(win_row.get("batch_id") or "").strip()
                if not hm_batch_id:
                    hm_batch_id = deterministic_target_batch_id(
                        str(win_row["target_key"]),
                        str(win_row["content_hash"]),
                        PARSER_VERSION,
                    )
                if identity_map.get(mid) == (
                    hm_batch_id,
                    parent_hash,
                    HEATMAP_IDENTITY_RESOLVER_VERSION,
                ):
                    settled_matches.add(mid)
                    continue
            failed_ts = last_hm_failed.get(mid)
            if failed_ts is not None and failed_ts > cooldown_cutoff:
                win_ts = (
                    _evidence_datetime(
                        win_row.get("completed_at") or win_row.get("fetched_at")
                    )
                    if win_row is not None
                    else None
                )
                if win_ts is None or failed_ts >= win_ts:
                    settled_matches.add(mid)

        # 4. Committed league_season batches -> fotmob_matches newest-first.
        best_season: dict[str, tuple[tuple[tuple[int, str, str, str, str], int], TargetCommit]] = {}
        for idx, commit in enumerate(self.commits):
            if commit.target_type != "league_season":
                continue
            if commit.parser_version not in {PARSER_VERSION, LEGACY_PARSER_VERSION}:
                continue
            st = commit.status.value
            eligible = (
                commit.parser_version == PARSER_VERSION
                and st in TERMINAL_OBSERVATION_STATES
            ) or (
                commit.parser_version == LEGACY_PARSER_VERSION
                and st in SUCCESS_STATES
            )
            if not eligible:
                continue
            rank = (_raw_entity_rank(commit.manifest_row()), idx)
            prev_s = best_season.get(commit.target_key)
            if prev_s is None or rank >= prev_s[0]:
                best_season[commit.target_key] = (rank, commit)
        committed_season_batches = {
            commit.batch_id
            for _, commit in best_season.values()
            if commit.status.value in SUCCESS_STATES
        }

        candidates: dict[int, tuple[tuple[str, str], int, str, str]] = {}
        for row in self.tables.get("fotmob_matches", []):
            bid = str(row.get("_target_batch_id") or "")
            if bid not in committed_season_batches:
                continue
            if row.get("finished") is not True or bool(row.get("cancelled")):
                continue
            try:
                cid = int(row["competition_id"])
                mid = int(row["match_id"])
            except (TypeError, ValueError, KeyError):
                continue
            if (
                mid <= 0
                or cid not in included_competitions
                or mid not in committed_match_hash
                or mid in settled_matches
            ):
                continue
            ssk = str(row.get("source_season_key") or "").strip()
            if not ssk:
                continue
            ingested_rank = (_canonical_time_key(row.get("_ingested_at")), bid)
            prev_c = candidates.get(mid)
            if prev_c is None or ingested_rank >= prev_c[0]:
                utc_key = _canonical_time_key(row.get("utc_time"))
                candidates[mid] = (ingested_rank, cid, ssk, utc_key)

        ordered = sorted(
            candidates.items(),
            key=lambda item: (1 if item[1][3] else 0, item[1][3], item[0]),
            reverse=True,
        )
        return [
            {
                "match_id": mid,
                "competition_id": cid,
                "source_season_key": ssk,
            }
            for mid, (_, cid, ssk, _) in ordered[:limit]
        ]

    def previous_catalog_snapshots(self, limit: int = 2) -> list[set[int]]:
        # Match the production query: an offline raw replay is useful for
        # parser migration, but it is not a second source observation for the
        # two-absence tombstone policy. Rows without a corresponding commit
        # remain eligible so lightweight fixtures can seed historical state.
        non_authoritative_runs = {
            str(commit.run_id)
            for commit in self.commits
            if commit.target_type == "all_leagues"
            and (int(commit.attempts) <= 0 or bool(commit.stale))
        }
        rows = self.tables.get("fotmob_competitions", [])
        by_run: dict[str, set[int]] = {}
        order: list[str] = []
        for row in reversed(rows):
            run_id = str(row.get("discovery_run_id"))
            if run_id in non_authoritative_runs:
                continue
            if run_id not in by_run:
                by_run[run_id] = set()
                order.append(run_id)
            if not row.get("is_tombstoned"):
                by_run[run_id].add(int(row["competition_id"]))
        return [by_run[run_id] for run_id in order[:limit]]
