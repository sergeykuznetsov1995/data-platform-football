"""Fail-closed SofaScore coverage and data-quality contracts.

The capture engine owns transport; this module owns the boundary between an
observed JSON payload and data that is safe to publish.  It is intentionally
network-free and mostly pure so the same checks run after a live capture, an
offline raw replay and in unit tests.

The versioned source of truth is ``configs/sofascore/endpoint_coverage.yaml``.
No endpoint may be fetched without one of the four explicit coverage outcomes
and no normalized table may omit a grain or natural key.
"""

from __future__ import annotations

import hashlib
import inspect
import json
import math
import os
import re
from dataclasses import dataclass, field
from decimal import Decimal
from functools import lru_cache
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

import yaml


_REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_COVERAGE_FILE = _REPO_ROOT / "configs" / "sofascore" / "endpoint_coverage.yaml"

COVERAGE_STATUSES = frozenset(
    {"normalized", "raw-only", "unsupported", "intentionally-excluded"}
)
MANIFEST_STATES = frozenset(
    {
        "success",
        "legitimate_empty",
        "not_supported",
        "retryable_failure",
        "schema_error",
    }
)
# ``not_supported`` is terminal for required endpoints too: it is written only
# when the source genuinely does not publish the payload (a 404 under
# ``freshness='final'`` or an explicit ``supported=False`` spec), never for
# 403/429/5xx, which stay ``retryable_failure`` by the manifest invariant. A
# tournament whose lineups the source does not have is therefore complete "as
# available" rather than ``endpoint_incomplete``. Required/optional are kept as
# two names because ``required`` still drives the coverage contract and the
# committed-state SQL gate.
REQUIRED_ACCEPTABLE_STATES = frozenset({"success", "legitimate_empty", "not_supported"})
OPTIONAL_ACCEPTABLE_STATES = frozenset({"success", "legitimate_empty", "not_supported"})
RETRYABLE_HTTP_STATUSES = frozenset({403, 429, 500, 502, 503, 504})

_SAFE_SQL_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_.]*$")
_SAFE_SQL_COLUMN_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_SUPPORTED_INTEGER_SQL_TYPES = frozenset(
    {"bigint", "integer", "smallint", "tinyint"}
)


class SofaScoreContractError(ValueError):
    """The versioned endpoint/table declaration is internally inconsistent."""


class SofaScoreDQViolation(RuntimeError):
    """Publication must stop because a fail-closed SofaScore gate failed."""


@dataclass(frozen=True)
class DQFinding:
    code: str
    message: str
    count: int = 1
    examples: tuple[Any, ...] = ()


@dataclass(frozen=True)
class RejectedRow:
    """One row refused by a row-level check; the rest of its batch is kept (#1352)."""

    row: Mapping[str, Any]
    table: str
    code: str
    message: str
    natural_key: str


@dataclass
class DQReport:
    """A composable result for pre-commit and post-transform checks."""

    findings: list[DQFinding] = field(default_factory=list)
    metrics: dict[str, float | int] = field(default_factory=dict)
    # Row-level violations by row index (#1352): these rows can be refused
    # one by one instead of stopping the whole batch.
    rejected_indices: dict[int, list[DQFinding]] = field(default_factory=dict)
    table_name: str | None = None
    natural_key_fields: tuple[str, ...] = ()

    @property
    def passed(self) -> bool:
        return not self.findings

    def add(
        self,
        code: str,
        message: str,
        *,
        count: int = 1,
        examples: Iterable[Any] = (),
    ) -> None:
        self.findings.append(DQFinding(code, message, int(count), tuple(examples)))

    def extend(self, other: "DQReport") -> "DQReport":
        self.findings.extend(other.findings)
        self.metrics.update(other.metrics)
        return self

    def require(self) -> "DQReport":
        if self.findings:
            detail = "; ".join(f"{f.code}: {f.message}" for f in self.findings[:10])
            raise SofaScoreDQViolation(detail)
        return self

    def reject_row(self, index: int, code: str, message: str) -> None:
        self.rejected_indices.setdefault(index, []).append(DQFinding(code, message))

    def partition(
        self,
        rows: Sequence[Mapping[str, Any]],
        *,
        allow_all_rejected: bool = False,
    ) -> tuple[list[Mapping[str, Any]], list[RejectedRow]]:
        """Split ``rows`` into accepted rows and row-level rejects (#1352).

        When every row is refused the batch still fails: that is a parser or
        contract defect, not one bad record. ``allow_all_rejected`` leaves that
        verdict to a caller that can tell a quarantine replay from fresh data.
        """

        accepted: list[Mapping[str, Any]] = []
        rejected: list[RejectedRow] = []
        for index, row in enumerate(rows):
            reasons = self.rejected_indices.get(index)
            if not reasons:
                accepted.append(row)
                continue
            rejected.append(
                RejectedRow(
                    row=row,
                    table=str(self.table_name),
                    code=reasons[0].code,
                    message="; ".join(reason.message for reason in reasons),
                    natural_key="|".join(
                        str(value)
                        for value in _key_tuple(row, self.natural_key_fields)
                    ),
                )
            )
        if rows and not accepted and not allow_all_rejected:
            raise SofaScoreDQViolation(
                f"all {len(rows)} rows of {self.table_name} rejected: "
                f"{rejected[0].code}"
            )
        return accepted, rejected


@dataclass(frozen=True)
class CaptureExpectation:
    endpoint: str
    target_type: str
    target_id: str
    source_tournament_id: str | int | None = None
    source_season_id: str | int | None = None
    freshness_key: str | None = None


@dataclass(frozen=True)
class DQQuery:
    name: str
    sql: str
    expected_value: float | int
    comparator: str = "eq"


@dataclass(frozen=True)
class BatchedDQQuery:
    """One Trino SQL query returning one scalar column per logical DQQuery (#2127)."""

    name: str
    sql: str
    checks: tuple[DQQuery, ...]


@dataclass(frozen=True)
class ActiveRegistryPartition:
    league: str
    season: str
    source_tournament_id: int
    source_season_id: int
    # The other native source seasons the registry maps to the same canonical
    # season (#2468).  Empty for a season that owns its canonical season alone,
    # which is every registry partition of the daily ingest.
    shared_source_season_ids: tuple[int, ...] = ()


def _coverage_path(path: str | os.PathLike[str] | None = None) -> Path:
    if path is not None:
        return Path(path)
    override = os.environ.get("SOFASCORE_ENDPOINT_COVERAGE_FILE")
    return Path(override) if override else DEFAULT_COVERAGE_FILE


@lru_cache(maxsize=8)
def _load_coverage_cached(path: str) -> dict[str, Any]:
    with Path(path).open("r", encoding="utf-8") as fh:
        doc = yaml.safe_load(fh)
    validate_coverage_contract(doc)
    return doc


def load_coverage_contract(
    path: str | os.PathLike[str] | None = None,
) -> dict[str, Any]:
    """Load and validate the endpoint matrix.

    A shallow copy protects the cached top-level mapping from accidental key
    replacement.  Callers must treat nested declarations as immutable.
    """

    return dict(_load_coverage_cached(str(_coverage_path(path).resolve())))


def reset_coverage_cache() -> None:
    _load_coverage_cached.cache_clear()


def _require_non_empty_mapping(value: Any, label: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping) or not value:
        raise SofaScoreContractError(f"{label} must be a non-empty mapping")
    return value


def _require_string_list(
    value: Any, label: str, *, allow_empty: bool = False
) -> list[str]:
    if not isinstance(value, list) or (not value and not allow_empty):
        raise SofaScoreContractError(
            f"{label} must be {'a' if allow_empty else 'a non-empty'} list"
        )
    if any(not isinstance(item, str) or not item for item in value):
        raise SofaScoreContractError(f"{label} must contain non-empty strings")
    return value


def validate_coverage_contract(doc: Any) -> None:
    """Validate all endpoint/table declarations, not only the requested one."""

    root = _require_non_empty_mapping(doc, "coverage document")
    if root.get("schema_version") != 1:
        raise SofaScoreContractError("endpoint coverage schema_version must be 1")
    if root.get("source") != "sofascore":
        raise SofaScoreContractError("endpoint coverage source must be sofascore")

    declared_statuses = frozenset(
        _require_string_list(root.get("coverage_statuses"), "coverage_statuses")
    )
    if declared_statuses != COVERAGE_STATUSES:
        raise SofaScoreContractError(
            f"coverage statuses must be exactly {sorted(COVERAGE_STATUSES)}"
        )

    summary = _require_non_empty_mapping(
        root.get("coverage_summary"), "coverage_summary"
    )
    if set(summary) != COVERAGE_STATUSES:
        raise SofaScoreContractError(
            "coverage_summary must contain exactly the four coverage statuses"
        )
    if any(not isinstance(value, int) or value < 0 for value in summary.values()):
        raise SofaScoreContractError(
            "coverage_summary values must be non-negative integers"
        )

    manifest = _require_non_empty_mapping(root.get("manifest"), "manifest")
    states = frozenset(_require_string_list(manifest.get("states"), "manifest.states"))
    if states != MANIFEST_STATES:
        raise SofaScoreContractError(
            f"manifest states must be exactly {sorted(MANIFEST_STATES)}"
        )
    if (
        frozenset(manifest.get("acceptable_terminal_states", {}).get("required", []))
        != REQUIRED_ACCEPTABLE_STATES
    ):
        raise SofaScoreContractError("required terminal states changed")
    if (
        frozenset(manifest.get("acceptable_terminal_states", {}).get("optional", []))
        != OPTIONAL_ACCEPTABLE_STATES
    ):
        raise SofaScoreContractError("optional terminal states changed")
    if (
        frozenset(manifest.get("retryable_http_statuses", []))
        != RETRYABLE_HTTP_STATUSES
    ):
        raise SofaScoreContractError("retryable HTTP status contract changed")

    gates = _require_non_empty_mapping(root.get("quality_gates"), "quality_gates")
    for zero_gate in (
        "duplicate_natural_keys",
        "season_mismatches",
        "skeleton_schedule_rows",
        "partition_key_loss",
        "raw_array_loss",
        "required_field_loss",
    ):
        if gates.get(zero_gate) != 0:
            raise SofaScoreContractError(f"quality_gates.{zero_gate} must be 0")
    for full_gate in ("required_endpoint_completeness",):
        if float(gates.get(full_gate, -1)) != 1.0:
            raise SofaScoreContractError(f"quality_gates.{full_gate} must be 1.0")
    for coverage_gate in (
        "player_profile_coverage",
        "player_rating_coverage",
        "silver_gold_attach_rate",
    ):
        value = gates.get(coverage_gate)
        if not isinstance(value, (int, float)) or not 0.0 < float(value) <= 1.0:
            raise SofaScoreContractError(
                f"quality_gates.{coverage_gate} must be in (0, 1]"
            )

    tables = _require_non_empty_mapping(root.get("tables"), "tables")
    for table_name, table in tables.items():
        if not isinstance(table_name, str) or not _SAFE_SQL_IDENT_RE.fullmatch(
            table_name
        ):
            raise SofaScoreContractError(f"invalid table name: {table_name!r}")
        spec = _require_non_empty_mapping(table, f"tables.{table_name}")
        if not isinstance(spec.get("grain"), str) or not spec["grain"].strip():
            raise SofaScoreContractError(f"tables.{table_name}.grain is required")
        key = _require_string_list(
            spec.get("natural_key"), f"tables.{table_name}.natural_key"
        )
        cols = _require_string_list(
            spec.get("required_columns"), f"tables.{table_name}.required_columns"
        )
        missing_key_columns = sorted(set(key) - set(cols))
        if missing_key_columns:
            raise SofaScoreContractError(
                f"tables.{table_name} natural-key columns missing from required_columns: "
                + ", ".join(missing_key_columns)
            )
        column_types = spec.get("column_types")
        if column_types is not None:
            if not isinstance(column_types, Mapping):
                raise SofaScoreContractError(
                    f"tables.{table_name}.column_types must be a mapping"
                )
            for column, sql_type in column_types.items():
                if not isinstance(column, str) or not _SAFE_SQL_COLUMN_RE.fullmatch(
                    column
                ):
                    raise SofaScoreContractError(
                        f"tables.{table_name}.column_types has invalid column "
                        f"name: {column!r}"
                    )
                if (
                    not isinstance(sql_type, str)
                    or sql_type not in _SUPPORTED_INTEGER_SQL_TYPES
                ):
                    raise SofaScoreContractError(
                        f"tables.{table_name}.column_types.{column} must be one of "
                        f"{sorted(_SUPPORTED_INTEGER_SQL_TYPES)}, got {sql_type!r}"
                    )
        _require_string_list(
            spec.get("partition_columns"),
            f"tables.{table_name}.partition_columns",
            allow_empty=True,
        )
        _require_string_list(
            spec.get("downstream"),
            f"tables.{table_name}.downstream",
            allow_empty=True,
        )
        # One writer or several: ``bronze.sofascore_schedule`` gained a second
        # one when the refresh lane started writing it directly, and naming
        # only the older one made the provenance a lie (Sol round 20).
        materialized_by = spec.get("materialized_by")
        materializers = (
            [materialized_by] if isinstance(materialized_by, str)
            else materialized_by
        )
        if (
            not isinstance(materializers, list)
            or not materializers
            or not all(
                isinstance(item, str) and item.strip() for item in materializers
            )
        ):
            raise SofaScoreContractError(
                f"tables.{table_name}.materialized_by is required"
            )
        for materializer in materializers:
            materializer_path = materializer.split("#", 1)[0]
            if not (_REPO_ROOT / materializer_path).is_file():
                raise SofaScoreContractError(
                    f"tables.{table_name}.materialized_by path does not exist: "
                    f"{materializer_path}"
                )
        write_status = spec.get("production_write_status")
        if not isinstance(write_status, str) or not write_status.strip():
            raise SofaScoreContractError(
                f"tables.{table_name}.production_write_status is required"
            )

    committed_dq = _require_non_empty_mapping(
        root.get("committed_state_dq"), "committed_state_dq"
    )
    dq_tables = _require_string_list(
        committed_dq.get("duplicate_tables"),
        "committed_state_dq.duplicate_tables",
    )
    if len(dq_tables) != len(set(dq_tables)):
        raise SofaScoreContractError(
            "committed_state_dq.duplicate_tables contains duplicates"
        )
    unknown_dq_tables = set(dq_tables) - set(tables)
    if unknown_dq_tables:
        raise SofaScoreContractError(
            "committed-state DQ references unknown tables: "
            + ", ".join(sorted(unknown_dq_tables))
        )
    later_dq_tables = _require_string_list(
        committed_dq.get("later_stage_duplicate_tables"),
        "committed_state_dq.later_stage_duplicate_tables",
        allow_empty=True,
    )
    if len(later_dq_tables) != len(set(later_dq_tables)):
        raise SofaScoreContractError(
            "committed_state_dq.later_stage_duplicate_tables contains duplicates"
        )
    if set(dq_tables) & set(later_dq_tables):
        raise SofaScoreContractError(
            "committed-state and later-stage duplicate tables overlap"
        )
    unknown_later_tables = set(later_dq_tables) - set(tables)
    if unknown_later_tables:
        raise SofaScoreContractError(
            "later-stage DQ references unknown tables: "
            + ", ".join(sorted(unknown_later_tables))
        )
    required_event_endpoints = _require_string_list(
        committed_dq.get("required_event_endpoints"),
        "committed_state_dq.required_event_endpoints",
    )

    compat = _require_non_empty_mapping(
        root.get("bronze_compatibility_columns"), "bronze_compatibility_columns"
    )
    for table_name, groups in compat.items():
        if not isinstance(groups, list) or not groups:
            raise SofaScoreContractError(
                f"bronze_compatibility_columns.{table_name} must be non-empty"
            )
        for index, group in enumerate(groups):
            _require_string_list(
                group,
                f"bronze_compatibility_columns.{table_name}[{index}]",
            )

    endpoints = _require_non_empty_mapping(root.get("endpoints"), "endpoints")
    normalized_destinations: set[str] = set()
    for endpoint_name, endpoint in endpoints.items():
        if not isinstance(endpoint_name, str) or not endpoint_name:
            raise SofaScoreContractError("endpoint names must be non-empty strings")
        spec = _require_non_empty_mapping(endpoint, f"endpoints.{endpoint_name}")
        for required_field in (
            "path",
            "target_type",
            "status",
            "required",
            "raw_collection",
            "preserved_arrays",
            "destination",
            "grain",
            "natural_key",
            "empty_semantics",
            "dq",
        ):
            if required_field not in spec:
                raise SofaScoreContractError(
                    f"endpoints.{endpoint_name}.{required_field} is required"
                )
        status = spec["status"]
        if status not in COVERAGE_STATUSES:
            raise SofaScoreContractError(
                f"endpoints.{endpoint_name}.status invalid: {status!r}"
            )
        if not isinstance(spec["required"], bool):
            raise SofaScoreContractError(
                f"endpoints.{endpoint_name}.required must be boolean"
            )
        if spec["required"] and status in {"unsupported", "intentionally-excluded"}:
            raise SofaScoreContractError(
                f"required endpoint {endpoint_name} cannot be {status}"
            )
        _require_string_list(
            spec["preserved_arrays"],
            f"endpoints.{endpoint_name}.preserved_arrays",
            allow_empty=True,
        )
        destinations = _require_string_list(
            spec["destination"],
            f"endpoints.{endpoint_name}.destination",
            allow_empty=True,
        )
        _require_string_list(
            spec["natural_key"], f"endpoints.{endpoint_name}.natural_key"
        )
        _require_string_list(
            spec["dq"], f"endpoints.{endpoint_name}.dq", allow_empty=True
        )
        if status == "normalized":
            if not destinations:
                raise SofaScoreContractError(
                    f"normalized endpoint {endpoint_name} needs a destination"
                )
            normalized_destinations.update(
                d for d in destinations if d.startswith(("bronze.", "silver.", "gold."))
            )
        else:
            if not isinstance(spec.get("reason"), str) or not spec["reason"].strip():
                raise SofaScoreContractError(
                    f"non-normalized endpoint {endpoint_name} needs a reason"
                )
            if destinations:
                raise SofaScoreContractError(
                    f"non-normalized endpoint {endpoint_name} cannot claim a destination"
                )
            if (
                status == "raw-only"
                and not spec["preserved_arrays"]
                and not spec.get("required_json_paths")
            ):
                raise SofaScoreContractError(
                    f"raw-only endpoint {endpoint_name} must declare preserved "
                    "arrays or required JSON paths"
                )
            if (
                status in {"unsupported", "intentionally-excluded"}
                and spec["preserved_arrays"]
            ):
                raise SofaScoreContractError(
                    f"uncaptured endpoint {endpoint_name} cannot claim preserved arrays"
                )

    unknown_destinations = normalized_destinations - set(tables)
    if unknown_destinations:
        raise SofaScoreContractError(
            "normalized destinations have no table contract: "
            + ", ".join(sorted(unknown_destinations))
        )

    invalid_required_endpoints = [
        name
        for name in required_event_endpoints
        if name not in endpoints
        or endpoints[name].get("status") != "normalized"
        or endpoints[name].get("target_type") != "event"
        or not endpoints[name].get("required")
    ]
    if invalid_required_endpoints:
        raise SofaScoreContractError(
            "committed-state DQ event endpoints are not required normalized "
            "event endpoints: " + ", ".join(invalid_required_endpoints)
        )

    observed_summary = {
        status: sum(spec["status"] == status for spec in endpoints.values())
        for status in COVERAGE_STATUSES
    }
    if dict(summary) != observed_summary:
        raise SofaScoreContractError(
            f"coverage_summary drift: declared={dict(summary)}, "
            f"observed={observed_summary}"
        )


def manifest_state_for_response(
    http_status: int | None,
    *,
    parsed: bool,
    row_count: int | None,
    supported: bool = True,
) -> str:
    """Map an endpoint outcome to the only legal manifest state.

    In particular, 403/429/5xx can never become success or legitimate_empty.
    A 404/410 becomes ``not_supported`` only when the caller has positively
    classified the endpoint as optional for this competition format.
    """

    if http_status in RETRYABLE_HTTP_STATUSES or http_status is None:
        return "retryable_failure"
    if http_status in {404, 410}:
        return "not_supported" if not supported else "retryable_failure"
    if not 200 <= int(http_status) < 300:
        return "retryable_failure"
    if not parsed or row_count is None or row_count < 0:
        return "schema_error"
    return "success" if row_count > 0 else "legitimate_empty"


def _key_tuple(row: Mapping[str, Any], fields: Sequence[str]) -> tuple[Any, ...]:
    return tuple(row.get(field) for field in fields)


def _is_writer_compatible_integral(value: Any) -> bool:
    """Return whether ``value`` can be written to an integer SQL column.

    Pandas represents missing optional numeric fields as NaN, so numeric NaN
    follows ``None`` as a SQL null. Strings use the writer's ``int(value)``
    conversion, while non-string numerics must also be mathematically integral.
    """

    if value is None:
        return True
    if isinstance(value, bool):
        return False
    if not isinstance(value, (str, bytes)):
        try:
            if bool(math.isnan(value)):
                return True
        except (TypeError, ValueError, OverflowError):
            pass
    try:
        integral = int(value)
    except (TypeError, ValueError, OverflowError):
        return False
    if isinstance(value, str):
        return True
    try:
        return bool(value == integral)
    except (TypeError, ValueError):
        return False


def validate_table_rows(
    table_name: str,
    rows: Iterable[Mapping[str, Any]],
    *,
    contract: Mapping[str, Any] | None = None,
) -> DQReport:
    """Check required columns, non-null natural keys and duplicate keys."""

    doc = contract or load_coverage_contract()
    try:
        table = doc["tables"][table_name]
    except KeyError as exc:
        raise SofaScoreContractError(
            f"unknown normalized table {table_name!r}"
        ) from exc
    materialized = list(rows)
    required_columns = list(table["required_columns"])
    key_fields = list(table["natural_key"])
    report = DQReport(table_name=table_name, natural_key_fields=tuple(key_fields))

    missing_rows: list[tuple[int, tuple[str, ...]]] = []
    null_keys: list[tuple[int, tuple[Any, ...]]] = []
    seen: dict[tuple[Any, ...], int] = {}
    duplicates: list[tuple[Any, ...]] = []
    invalid_enums: list[tuple[int, str, Any]] = []
    physical_type_mismatches: list[tuple[int, str, Any, str]] = []
    allowed_values = {
        column: set(values)
        for column, values in (table.get("allowed_values") or {}).items()
    }
    column_types = dict(table.get("column_types") or {})
    for index, row in enumerate(materialized):
        missing = tuple(col for col in required_columns if col not in row)
        if missing:
            missing_rows.append((index, missing))
            report.reject_row(
                index, "required_field_loss", f"missing columns {list(missing)}"
            )
        key = _key_tuple(row, key_fields)
        if any(value is None or value == "" for value in key):
            null_keys.append((index, key))
            report.reject_row(index, "null_natural_key", f"empty natural key {key!r}")
        elif key in seen:
            # The first row of a duplicated key is kept; later ones are refused.
            duplicates.append(key)
            report.reject_row(
                index,
                "duplicate_natural_key",
                f"duplicate natural key {key!r} (first kept at row {seen[key]})",
            )
        else:
            seen[key] = index
        for column, allowed in allowed_values.items():
            value = row.get(column)
            if value is not None and value not in allowed:
                invalid_enums.append((index, column, value))
                report.reject_row(
                    index,
                    "invalid_enum_value",
                    f"{column}={value!r} not in {sorted(allowed)!r}",
                )
        for column, sql_type in column_types.items():
            value = row.get(column)
            if not _is_writer_compatible_integral(value):
                physical_type_mismatches.append(
                    (index, column, value, sql_type)
                )
                report.reject_row(
                    index,
                    "physical_type_mismatch",
                    f"{column}={value!r} is not compatible with {sql_type}",
                )

    if missing_rows:
        report.add(
            "required_field_loss",
            f"{len(missing_rows)} {table_name} rows omit required columns",
            count=len(missing_rows),
            examples=missing_rows[:5],
        )
    if null_keys:
        report.add(
            "null_natural_key",
            f"{len(null_keys)} {table_name} rows have an empty natural key",
            count=len(null_keys),
            examples=null_keys[:5],
        )
    if duplicates:
        unique_duplicates = list(dict.fromkeys(duplicates))
        report.add(
            "duplicate_natural_key",
            f"{len(unique_duplicates)} duplicate {table_name} natural keys",
            count=len(unique_duplicates),
            examples=unique_duplicates[:5],
        )
    if invalid_enums:
        report.add(
            "invalid_enum_value",
            f"{len(invalid_enums)} {table_name} rows violate an enum contract",
            count=len(invalid_enums),
            examples=invalid_enums[:5],
        )
    if physical_type_mismatches:
        report.add(
            "physical_type_mismatch",
            f"{len(physical_type_mismatches)} {table_name} values violate a "
            "physical type contract",
            count=len(physical_type_mismatches),
            examples=physical_type_mismatches[:5],
        )
    report.metrics[f"{table_name}.rows"] = len(materialized)
    report.metrics[f"{table_name}.duplicate_keys"] = len(set(duplicates))
    return report


def _first_non_empty(row: Mapping[str, Any], names: Sequence[str]) -> Any:
    for name in names:
        value = row.get(name)
        if isinstance(value, Mapping):
            value = value.get("id") or value.get("name")
        if value is not None and value != "":
            return value
    return None


def validate_schedule_rows(rows: Iterable[Mapping[str, Any]]) -> DQReport:
    """Reject issue-#900 skeletons while permitting unplayed scoreless games."""

    materialized = list(rows)
    report = DQReport()
    skeletons: list[tuple[int, str]] = []
    for index, row in enumerate(materialized):
        event_id = _first_non_empty(row, ("game_id", "event_id", "id"))
        home = _first_non_empty(row, ("home_team_id", "home_team", "home_team_name"))
        away = _first_non_empty(row, ("away_team_id", "away_team", "away_team_name"))
        kickoff = _first_non_empty(
            row, ("start_timestamp", "start_time", "date", "match_date")
        )
        if event_id is None:
            skeletons.append((index, "missing event id"))
        elif home is None or away is None:
            skeletons.append((index, "missing home or away team"))
        elif str(home) == str(away):
            skeletons.append((index, "home and away team are identical"))
        elif kickoff is None:
            skeletons.append((index, "missing kickoff"))
    if skeletons:
        report.add(
            "skeleton_schedule_row",
            f"{len(skeletons)} schedule rows are analytically empty or invalid",
            count=len(skeletons),
            examples=skeletons[:5],
        )
    report.metrics["schedule.rows"] = len(materialized)
    report.metrics["schedule.skeleton_rows"] = len(skeletons)
    return report


def validate_lineup_semantics(rows: Iterable[Mapping[str, Any]]) -> DQReport:
    """Prove starters, bench and unused substitutes are explicit and coherent."""

    materialized = list(rows)
    invalid: list[tuple[int, str]] = []
    for index, row in enumerate(materialized):
        starter = row.get("is_starter")
        bench = row.get("is_bench")
        unused = row.get("is_unused_substitute")
        status = row.get("participation_status")
        if not isinstance(starter, bool) or not isinstance(bench, bool):
            invalid.append((index, "starter/bench flags must be boolean"))
            continue
        if starter == bench:
            invalid.append((index, "exactly one of starter/bench must be true"))
        if unused is not False and unused is not True:
            invalid.append((index, "unused-substitute flag must be boolean"))
        elif unused and (not bench or starter):
            invalid.append((index, "unused substitute must be on the bench"))
        expected_status = (
            "starter"
            if starter
            else ("unused_substitute" if unused else "substitute_used")
        )
        if status != expected_status:
            invalid.append(
                (
                    index,
                    f"participation_status={status!r}, expected {expected_status!r}",
                )
            )
    report = DQReport()
    if invalid:
        report.add(
            "lineup_semantics",
            f"{len(invalid)} lineup rows have contradictory participation semantics",
            count=len(invalid),
            examples=invalid[:10],
        )
    report.metrics["lineup.rows"] = len(materialized)
    report.metrics["lineup.unused_substitutes"] = sum(
        row.get("is_unused_substitute") is True for row in materialized
    )
    return report


def validate_event_participants(rows: Iterable[Mapping[str, Any]]) -> DQReport:
    """Require exactly one home and one away team for every full event."""

    by_event: dict[Any, list[Mapping[str, Any]]] = {}
    for row in rows:
        by_event.setdefault(row.get("match_id") or row.get("event_id"), []).append(row)
    invalid: list[tuple[Any, tuple[Any, ...]]] = []
    for event_id, event_rows in by_event.items():
        sides = tuple(
            sorted(row.get("team_side") for row in event_rows if row.get("team_side"))
        )
        team_ids = {
            row.get("team_id") for row in event_rows if row.get("team_id") is not None
        }
        if event_id is None or sides != ("away", "home") or len(team_ids) != 2:
            invalid.append((event_id, sides))
    report = DQReport()
    if invalid:
        report.add(
            "event_participant_shape",
            f"{len(invalid)} events do not have exactly one distinct home and away team",
            count=len(invalid),
            examples=invalid[:10],
        )
    report.metrics["event_participants.events"] = len(by_event)
    return report


def validate_season_alignment(
    rows: Iterable[Mapping[str, Any]],
    *,
    expected_source_season_id: str | int,
    expected_canonical_season: str,
) -> DQReport:
    """Require both source and canonical season identities to match the run."""

    expected_source = str(expected_source_season_id)
    expected_canonical = str(expected_canonical_season)
    mismatches: list[tuple[int, Any, Any]] = []
    materialized = list(rows)
    for index, row in enumerate(materialized):
        # Do not let lineage metadata mask a conflicting season embedded in
        # the payload itself.  Every populated source/canonical identity on a
        # row must agree with the requested registry season.
        source_values = {
            str(row.get(field))
            for field in (
                "season_id",
                "sofascore_season_id",
                "source_season_id",
            )
            if row.get(field) not in (None, "")
        }
        canonical_values = {
            str(row.get(field))
            for field in ("canonical_season", "season")
            if row.get(field) not in (None, "")
        }
        if source_values != {expected_source} or canonical_values != {
            expected_canonical
        }:
            mismatches.append(
                (index, tuple(sorted(source_values)), tuple(sorted(canonical_values)))
            )
    report = DQReport()
    for index, source, canonical in mismatches:
        report.reject_row(
            index,
            "season_mismatch",
            f"season {source!r} / {canonical!r} is not "
            f"{expected_source!r} / {expected_canonical!r}",
        )
    if mismatches:
        report.add(
            "season_mismatch",
            f"{len(mismatches)} rows do not match source season "
            f"{expected_source!r} / canonical season {expected_canonical!r}",
            count=len(mismatches),
            examples=mismatches[:5],
        )
    report.metrics["season.rows"] = len(materialized)
    report.metrics["season.mismatches"] = len(mismatches)
    return report


def validate_partition_replacement(
    existing_keys: Iterable[Sequence[Any]],
    candidate_keys: Iterable[Sequence[Any]],
    *,
    allow_removed_keys: Iterable[Sequence[Any]] = (),
) -> DQReport:
    """Pre-commit partition-shrink gate.

    This validates the complete candidate snapshot, not an incremental MERGE
    batch.  A caller doing incremental upsert must union existing+staged keys
    first.  Explicit removals are allowed only when the operator passes their
    exact natural keys (for example a source-deleted duplicate).
    """

    old = {tuple(key) for key in existing_keys}
    new = {tuple(key) for key in candidate_keys}
    allowed = {tuple(key) for key in allow_removed_keys}
    lost = sorted(old - new - allowed, key=repr)
    report = DQReport()
    if lost:
        report.add(
            "partition_shrink",
            f"candidate partition loses {len(lost)} previously published keys",
            count=len(lost),
            examples=lost[:10],
        )
    report.metrics["partition.existing_keys"] = len(old)
    report.metrics["partition.candidate_keys"] = len(new)
    report.metrics["partition.lost_keys"] = len(lost)
    return report


def _observation_sort_key(row: Mapping[str, Any]) -> tuple[str, int]:
    timestamp = str(
        row.get("finished_at") or row.get("updated_at") or row.get("started_at") or ""
    )
    try:
        attempt = int(row.get("attempt") or row.get("attempt_no") or 0)
    except (TypeError, ValueError):
        attempt = 0
    return timestamp, attempt


def validate_manifest_completeness(
    expectations: Iterable[CaptureExpectation],
    observations: Iterable[Mapping[str, Any]],
    *,
    contract: Mapping[str, Any] | None = None,
) -> DQReport:
    """Require an acceptable latest state for every expected endpoint target."""

    doc = contract or load_coverage_contract()
    endpoints = doc["endpoints"]
    observed = list(observations)
    failures: list[tuple[str, str, str | None]] = []
    total = 0
    complete = 0

    for expected in expectations:
        total += 1
        spec = endpoints.get(expected.endpoint)
        if spec is None:
            raise SofaScoreContractError(
                f"manifest expectation references unknown endpoint {expected.endpoint!r}"
            )
        candidates = []
        for row in observed:
            if row.get("endpoint") != expected.endpoint:
                continue
            if row.get("target_type") != expected.target_type:
                continue
            if str(row.get("target_id")) != str(expected.target_id):
                continue
            if expected.source_tournament_id is not None and str(
                row.get("source_tournament_id")
            ) != str(expected.source_tournament_id):
                continue
            if expected.source_season_id is not None and str(
                row.get("source_season_id")
            ) != str(expected.source_season_id):
                continue
            if expected.freshness_key is not None and str(
                row.get("freshness_key")
            ) != str(expected.freshness_key):
                continue
            candidates.append(row)
        latest = max(candidates, key=_observation_sort_key) if candidates else None
        state = latest.get("state") if latest else None
        accepted = (
            REQUIRED_ACCEPTABLE_STATES
            if spec["required"]
            else OPTIONAL_ACCEPTABLE_STATES
        )
        if state in accepted:
            complete += 1
        else:
            failures.append((expected.endpoint, str(expected.target_id), state))

    report = DQReport()
    ratio = 1.0 if total == 0 else complete / total
    if failures:
        report.add(
            "endpoint_incomplete",
            f"{len(failures)}/{total} expected endpoint targets lack an acceptable terminal state",
            count=len(failures),
            examples=failures[:10],
        )
    report.metrics["manifest.expected"] = total
    report.metrics["manifest.complete"] = complete
    report.metrics["manifest.completeness"] = ratio
    return report


def validate_minimum_coverage(
    label: str,
    covered_ids: Iterable[Any],
    universe_ids: Iterable[Any],
    *,
    threshold: float = 0.95,
) -> DQReport:
    if not 0.0 < threshold <= 1.0:
        raise ValueError("threshold must be in (0, 1]")
    universe = {value for value in universe_ids if value is not None}
    covered = {value for value in covered_ids if value is not None} & universe
    # An empty denominator is missing evidence, not perfect coverage.  The
    # only defensible floor is semantic: at least one expected entity must
    # exist.  Competition-size guesses would make small valid tournaments fail.
    ratio = 0.0 if not universe else len(covered) / len(universe)
    missing = sorted(universe - covered, key=repr)
    report = DQReport(
        metrics={
            f"{label}.coverage": ratio,
            f"{label}.expected": len(universe),
            f"{label}.covered": len(covered),
        }
    )
    if not universe:
        report.add(
            f"{label}_coverage",
            f"{label} expected universe is empty; coverage is unproven",
        )
        return report
    if ratio < threshold:
        report.add(
            f"{label}_coverage",
            f"{label} coverage {ratio:.2%} ({len(covered)}/{len(universe)}) "
            f"is below {threshold:.2%}",
            count=len(missing),
            examples=missing[:10],
        )
    return report


def validate_player_coverage(
    *,
    squad_player_ids: Iterable[Any],
    lineup_player_ids: Iterable[Any],
    statistics_player_ids: Iterable[Any],
    incident_player_ids: Iterable[Any],
    profile_player_ids: Iterable[Any],
    rated_player_event_ids: Iterable[Any],
    appeared_player_event_ids: Iterable[Any],
    silver_player_event_ids: Iterable[Any],
    gold_player_event_ids: Iterable[Any],
    threshold: float = 0.95,
) -> DQReport:
    """Apply the 95% gates to the complete player universe (#724/#869)."""

    universe = (
        set(squad_player_ids)
        | set(lineup_player_ids)
        | set(statistics_player_ids)
        | set(incident_player_ids)
    )
    report = DQReport()
    report.extend(
        validate_minimum_coverage(
            "player_profile", profile_player_ids, universe, threshold=threshold
        )
    )
    report.extend(
        validate_minimum_coverage(
            "player_rating",
            rated_player_event_ids,
            appeared_player_event_ids,
            threshold=threshold,
        )
    )
    report.extend(
        validate_minimum_coverage(
            "silver_gold_attach",
            gold_player_event_ids,
            silver_player_event_ids,
            threshold=threshold,
        )
    )
    report.metrics["player_universe.size"] = len(
        {value for value in universe if value is not None}
    )
    return report


def _decode_json_pointer_segment(segment: str) -> str:
    return segment.replace("~1", "/").replace("~0", "~")


def resolve_json_pointer(payload: Any, pointer: str) -> list[Any]:
    """Resolve RFC-6901-like pointers with ``*`` fan-out for arrays/maps."""

    if pointer == "":
        return [payload]
    if not isinstance(pointer, str) or not pointer.startswith("/"):
        raise SofaScoreContractError(f"invalid JSON pointer {pointer!r}")
    values = [payload]
    for raw_segment in pointer[1:].split("/"):
        segment = _decode_json_pointer_segment(raw_segment)
        next_values: list[Any] = []
        for value in values:
            if segment == "*":
                if isinstance(value, Mapping):
                    next_values.extend(value.values())
                elif isinstance(value, list):
                    next_values.extend(value)
            elif isinstance(value, Mapping) and segment in value:
                next_values.append(value[segment])
            elif isinstance(value, list) and segment.isdigit():
                index = int(segment)
                if 0 <= index < len(value):
                    next_values.append(value[index])
        values = next_values
        if not values:
            break
    return values


def _pointer_is_vacuous_below_empty_collection(payload: Any, pointer: str) -> bool:
    """True when a wildcard path has no children because its parent is empty."""

    segments = pointer[1:].split("/") if pointer.startswith("/") else []
    for index, segment in enumerate(segments):
        if segment != "*":
            continue
        parent = "/" + "/".join(segments[:index])
        parents = resolve_json_pointer(payload, parent)
        if parents and all(
            isinstance(value, (list, Mapping)) and len(value) == 0 for value in parents
        ):
            return True
    return False


def validate_raw_payload(
    endpoint_name: str,
    payload: Any,
    *,
    normalized_row_count: int | None = None,
    contract: Mapping[str, Any] | None = None,
) -> DQReport:
    """Check required fields and prove declared arrays survived raw capture."""

    doc = contract or load_coverage_contract()
    try:
        endpoint = doc["endpoints"][endpoint_name]
    except KeyError as exc:
        raise SofaScoreContractError(f"unknown endpoint {endpoint_name!r}") from exc
    report = DQReport()
    missing_paths: list[str] = []
    for pointer in endpoint.get("required_json_paths", []):
        if not resolve_json_pointer(payload, pointer):
            missing_paths.append(pointer)
    if missing_paths:
        report.add(
            "schema_drift",
            f"{endpoint_name} is missing {len(missing_paths)} required JSON paths",
            count=len(missing_paths),
            examples=missing_paths,
        )

    lost_arrays: list[str] = []
    array_lengths: dict[str, int] = {}
    for pointer in endpoint.get("preserved_arrays", []):
        values = resolve_json_pointer(payload, pointer)
        if not values and _pointer_is_vacuous_below_empty_collection(payload, pointer):
            array_lengths[pointer] = 0
        elif not values or any(not isinstance(value, list) for value in values):
            lost_arrays.append(pointer)
        else:
            array_lengths[pointer] = sum(len(value) for value in values)
    if lost_arrays:
        report.add(
            "raw_array_loss",
            f"{endpoint_name} lost or changed {len(lost_arrays)} declared arrays",
            count=len(lost_arrays),
            examples=lost_arrays,
        )

    cardinality_paths = endpoint.get("normalized_cardinality_paths", [])
    if normalized_row_count is not None and cardinality_paths:
        raw_count = 0
        for pointer in cardinality_paths:
            values = resolve_json_pointer(payload, pointer)
            if not values and _pointer_is_vacuous_below_empty_collection(
                payload, pointer
            ):
                continue
            if not values or any(not isinstance(value, list) for value in values):
                report.add(
                    "raw_cardinality_unavailable",
                    f"cannot derive normalized cardinality from {pointer}",
                    examples=(pointer,),
                )
                continue
            raw_count += sum(len(value) for value in values)
        report.metrics[f"{endpoint_name}.raw_cardinality"] = raw_count
        report.metrics[f"{endpoint_name}.normalized_cardinality"] = normalized_row_count
        if raw_count != normalized_row_count:
            report.add(
                "normalized_cardinality_drift",
                f"{endpoint_name} normalized {normalized_row_count} rows from "
                f"{raw_count} raw array elements",
                count=abs(raw_count - normalized_row_count),
            )

    report.metrics[f"{endpoint_name}.declared_arrays"] = len(
        endpoint.get("preserved_arrays", [])
    )
    return report


def schema_fingerprint(payload: Any) -> dict[str, str]:
    """Return a deterministic JSON-path/type fingerprint (array values use *)."""

    result: dict[str, str] = {}

    def walk(value: Any, pointer: str) -> None:
        if value is None:
            kind = "null"
        elif isinstance(value, bool):
            kind = "boolean"
        elif isinstance(value, int):
            kind = "integer"
        elif isinstance(value, float):
            kind = "number"
        elif isinstance(value, str):
            kind = "string"
        elif isinstance(value, list):
            kind = "array"
        elif isinstance(value, Mapping):
            kind = "object"
        else:
            kind = type(value).__name__
        result[pointer or "/"] = kind
        if isinstance(value, Mapping):
            for key in sorted(value, key=str):
                escaped = str(key).replace("~", "~0").replace("/", "~1")
                walk(value[key], f"{pointer}/{escaped}")
        elif isinstance(value, list):
            for item in value:
                walk(item, f"{pointer}/*")

    walk(payload, "")
    return dict(sorted(result.items()))


def compare_schema_fingerprints(
    baseline: Mapping[str, str],
    observed: Mapping[str, str],
) -> DQReport:
    """Fail on removed fields/type changes; tolerate additive source fields."""

    missing = sorted(set(baseline) - set(observed))
    changed = sorted(
        path
        for path in set(baseline) & set(observed)
        if baseline[path] != observed[path]
        and "null" not in {baseline[path], observed[path]}
    )
    report = DQReport()
    if missing:
        report.add(
            "schema_field_removed",
            f"{len(missing)} baseline JSON paths disappeared",
            count=len(missing),
            examples=missing[:10],
        )
    if changed:
        report.add(
            "schema_type_changed",
            f"{len(changed)} baseline JSON paths changed type",
            count=len(changed),
            examples=[(p, baseline[p], observed[p]) for p in changed[:10]],
        )
    report.metrics["schema.baseline_paths"] = len(baseline)
    report.metrics["schema.observed_paths"] = len(observed)
    return report


def raw_payload_sha256(payload_bytes: bytes) -> str:
    if not isinstance(payload_bytes, bytes):
        raise TypeError("raw payload must be bytes")
    return hashlib.sha256(payload_bytes).hexdigest()


def validate_offline_replay(raw_bytes: bytes, replay_payload: Any) -> DQReport:
    """Prove replay parsed the exact stored JSON bytes, without a network fetch."""

    report = DQReport()
    try:
        original = json.loads(raw_bytes)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        report.add("raw_json_invalid", f"stored payload is not valid JSON: {exc}")
        return report
    if original != replay_payload:
        report.add(
            "replay_payload_mismatch",
            "offline replay object differs from the exact stored JSON payload",
        )
    report.metrics["raw.bytes"] = len(raw_bytes)
    return report


def validate_bronze_compatibility_columns(
    observed_columns: Mapping[str, Iterable[str]],
    *,
    contract: Mapping[str, Any] | None = None,
) -> DQReport:
    """Prevent fresh-bootstrap failures in legacy/new Silver COALESCE bridges."""

    doc = contract or load_coverage_contract()
    report = DQReport()
    missing: list[tuple[str, str]] = []
    for table, groups in doc["bronze_compatibility_columns"].items():
        columns = set(observed_columns.get(table, ()))
        for group in groups:
            for column in group:
                if column not in columns:
                    missing.append((table, column))
    if missing:
        report.add(
            "bronze_compatibility_column_missing",
            f"fresh Bronze schema omits {len(missing)} legacy/source-key compatibility columns",
            count=len(missing),
            examples=missing[:10],
        )
    return report


def active_registry_partitions(
    registry_path: str | os.PathLike[str] | None = None,
) -> tuple[ActiveRegistryPartition, ...]:
    """Return the scheduled production season for each active tournament.

    Discovery may add historical seasons to an already-enabled tournament.
    Those metadata rows are not implicitly activated for daily capture/DQ;
    otherwise a registry refresh would make E3 demand an unrequested backfill.
    Historical partitions are validated by the explicit backfill workflow.
    """

    from scrapers.sofascore.catalog import SofaScoreCatalog
    from utils.medallion_config import (
        get_active_season,
        is_single_year_competition,
    )

    catalog = SofaScoreCatalog.load(registry_path)
    partitions = []
    for tournament in catalog.tournaments:
        if not tournament.capture_allowed or tournament.canonical_id is None:
            continue
        scheduled = get_active_season(tournament.canonical_id)
        if scheduled is None:
            continue
        scheduled = int(scheduled)
        canonical = (
            str(scheduled)
            if is_single_year_competition(tournament.canonical_id)
            else f"{scheduled % 100:02d}{(scheduled + 1) % 100:02d}"
        )
        season = catalog.resolve_source_season(
            tournament.unique_tournament_id,
            canonical,
        )
        if season is None or not season.activatable or season.canonical_season is None:
            raise SofaScoreContractError(
                f"active {tournament.canonical_id} season {canonical!r} "
                "has no activatable SofaScore metadata"
            )
        partitions.append(
            ActiveRegistryPartition(
                league=tournament.canonical_id,
                season=str(season.canonical_season),
                source_tournament_id=tournament.unique_tournament_id,
                source_season_id=season.season_id,
            )
        )
    return tuple(
        sorted(
            partitions,
            key=lambda item: (
                item.league,
                item.season,
                item.source_tournament_id,
                item.source_season_id,
            ),
        )
    )


def _sql_literal(value: str) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError("SQL scope value must be a non-empty string")
    if any(token in value for token in (";", "--", "/*", "*/", "\x00", "\n", "\r")):
        raise ValueError(f"unsafe SQL scope value: {value!r}")
    return "'" + value.replace("'", "''") + "'"


def _source_id_number(expected: str | int) -> int:
    """A source id as the positive integer its text must spell out."""

    if isinstance(expected, bool):
        raise ValueError("expected source ID must be a positive integer")
    try:
        expected_id = int(expected)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError("expected source ID must be a positive integer") from exc
    if expected_id <= 0 or str(expected).strip() != str(expected_id):
        raise ValueError("expected source ID must be a positive integer")
    return expected_id


def _numeric_source_id_mismatch(column: str, expected: str | int) -> str:
    """Render a type-stable source-ID mismatch predicate.

    Historical Bronze tables inferred SofaScore IDs as ``DOUBLE``. Casting
    those values directly to varchar produces scientific notation in Trino
    (for example ``76986`` becomes ``7.6986E4``), which made every otherwise
    correct season fail DQ. Numeric comparison accepts bigint/varchar/double
    storage while still treating null, non-numeric and fractional IDs as a
    mismatch.
    """

    expected_id = _source_id_number(expected)
    if not re.fullmatch(
        r"[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)?", column
    ):
        raise ValueError(f"unsafe source-ID column: {column!r}")
    numeric = f"TRY_CAST({column} AS double)"
    return f"{numeric} IS NULL OR {numeric} <> CAST({expected_id} AS double)"


def _allowed_source_seasons(
    source_season_id: str | int, shared_source_season_ids: Sequence[str | int] = ()
) -> tuple[str, ...]:
    """The scope's own source season and the other native seasons of its
    canonical season, as positive integers, the scope's own first.

    #2468: one canonical season may be written by several native source
    seasons (Copa Paraguay 2026 is 98037 and 95576).  A row that names any of
    them belongs to the partition; a row under any other season is foreign.
    """

    own = _source_id_number(source_season_id)
    if not isinstance(shared_source_season_ids, (list, tuple)):
        raise ValueError("shared source season ids must be a sequence of positive integers")
    allowed = [own]
    for item in shared_source_season_ids:
        number = _source_id_number(item)
        if number == own:
            raise ValueError(
                "shared source season ids must not name the scope's own source season"
            )
        if number not in allowed:
            allowed.append(number)
    return tuple(str(number) for number in allowed)


def _source_id_outside_set(column: str, allowed: Sequence[str]) -> str:
    """A row's ``column`` names none of ``allowed``.

    One mismatch predicate per allowed id keeps the comparison numeric, so a
    legacy DOUBLE column never goes through its scientific-notation text.  For
    a single allowed id this is exactly the plain mismatch predicate.
    """

    mismatches = [_numeric_source_id_mismatch(column, item) for item in allowed]
    if len(mismatches) == 1:
        return mismatches[0]
    return " AND ".join(f"({mismatch})" for mismatch in mismatches)


# Bronze tables that say which native source season wrote each row through
# ``source_season_id``.  Schedule and events carry a season gate of their own;
# the capture status has no lineage column.
SOURCE_SEASON_LINEAGE_TABLES = (
    "bronze.sofascore_league_table",
    "bronze.sofascore_rounds",
    "bronze.sofascore_cup_trees",
    "bronze.sofascore_participants",
    "bronze.sofascore_referee_profile",
    "bronze.sofascore_event_participants",
    "bronze.sofascore_lineups",
    "bronze.sofascore_incidents",
    "bronze.sofascore_player_ratings",
    "bronze.sofascore_event_player_stats",
    "bronze.sofascore_match_stats",
    "bronze.sofascore_event_shotmap",
    "bronze.sofascore_venue",
    "bronze.sofascore_player_universe",
    "bronze.sofascore_player_profile",
    "bronze.sofascore_player_season_stats",
)


def _required_endpoint_completeness_parts(
    doc: Mapping[str, Any],
    league: str,
    season: str,
    source_tournament_id: str | int,
    source_season_id: str | int,
) -> dict[str, str]:
    """Shared SQL fragments for the required-endpoint completeness gates."""

    league_sql = _sql_literal(league)
    season_sql = _sql_literal(str(season))
    required_endpoints = doc["committed_state_dq"]["required_event_endpoints"]
    return {
        "league_sql": league_sql,
        "season_sql": season_sql,
        "source_tournament_sql": _sql_literal(str(source_tournament_id)),
        "source_season_sql": _sql_literal(str(source_season_id)),
        "schedule_scope": f"s.league = {league_sql} AND s.season = {season_sql}",
        # #2468: the matches whose schedule row names the scope's own source
        # season.  The partition may also hold the finished matches of another
        # native season of the same canonical season; they are that season's
        # scope to capture, and its manifest that proves them closed.
        "own_schedule_rows": f"NOT ({_numeric_source_id_mismatch('s.season_id', source_season_id)})",
        "endpoint_values": ", ".join(
            f"({_sql_literal(endpoint)})" for endpoint in required_endpoints
        ),
        "endpoint_names": ", ".join(
            _sql_literal(endpoint) for endpoint in required_endpoints
        ),
        "accepted_states": ", ".join(
            _sql_literal(state) for state in sorted(REQUIRED_ACCEPTABLE_STATES)
        ),
    }


def build_partition_dq_queries(
    league: str,
    season: str,
    source_tournament_id: str | int,
    source_season_id: str | int,
    *,
    contract: Mapping[str, Any] | None = None,
    shared_source_season_ids: Sequence[str | int] = (),
) -> list[DQQuery]:
    """Build Trino-ready gates for the production post-normalization callback.

    The engine executes each scalar query and compares the first value with the
    declared expectation.  The pure validators above remain the pre-write and
    replay path; these SQL checks protect the committed Iceberg state.

    ``shared_source_season_ids`` (#2468) names the other native source seasons
    the registry maps to the scope's canonical season.  With it the season
    gates and the partition-level ``unknown_source_season_rows`` gates accept a
    row under any of those seasons, while the required-endpoint completeness
    gate still speaks for the scope's own matches alone.  Without it the
    allowed set is the scope's own season and the gates read as they always did.
    """
    allowed_source_seasons = _allowed_source_seasons(
        source_season_id, shared_source_season_ids
    )

    doc = contract or load_coverage_contract()
    uncontracted = [
        table_name for table_name in SOURCE_SEASON_LINEAGE_TABLES
        if table_name not in doc["tables"]
    ]
    if uncontracted:
        raise SofaScoreContractError(
            "source-season lineage tables are missing from the contract: "
            f"{uncontracted}"
        )
    league_sql = _sql_literal(league)
    season_sql = _sql_literal(str(season))
    source_tournament_sql = _sql_literal(str(source_tournament_id))
    source_season_sql = _sql_literal(str(source_season_id))
    # A row under any season the registry maps to this canonical season belongs
    # to the partition (#2468); under any other season it is a mismatch.
    schedule_season_mismatch = _source_id_outside_set("season_id", allowed_source_seasons)
    event_lineage_season_mismatch = _source_id_outside_set(
        "source_season_id", allowed_source_seasons
    )
    event_payload_season_mismatch = _source_id_outside_set(
        "season_id", allowed_source_seasons
    )
    # With one allowed season the two halves forced lineage and payload to be
    # the same season.  With several that no longer follows, so it is stated.
    event_season_disagreement = (
        ""
        if len(allowed_source_seasons) == 1
        else " OR (TRY_CAST(source_season_id AS double) <> TRY_CAST(season_id AS double))"
    )
    scope = f"league = {league_sql} AND season = {season_sql}"
    schedule_scope = f"s.league = {league_sql} AND s.season = {season_sql}"
    queries: list[DQQuery] = []

    manifest_key_sql = ", ".join(
        f'"{column}"' for column in doc["manifest"]["natural_key"]
    )
    manifest_scope = (
        f"source_tournament_id = {source_tournament_sql} "
        f"AND source_season_id = {source_season_sql}"
    )
    queries.append(
        DQQuery(
            name="duplicate_natural_key[ops.sofascore_capture_manifest]",
            sql=(
                "SELECT COUNT(*) FROM ("
                f"SELECT {manifest_key_sql}, COUNT(*) AS n "
                f"FROM {doc['manifest']['table']} "
                f"WHERE {manifest_scope} "
                f"GROUP BY {manifest_key_sql} HAVING COUNT(*) > 1)"
            ),
            expected_value=0,
        )
    )

    for table_name in doc["committed_state_dq"]["duplicate_tables"]:
        spec = doc["tables"][table_name]
        if spec.get("partition_columns") != ["league", "season"]:
            raise SofaScoreContractError(
                "committed-state duplicate table is not league/season "
                f"partitioned: {table_name}"
            )
        compatibility = doc.get("bronze_compatibility_columns", {})
        if table_name.startswith("bronze."):
            compatibility = compatibility.get(table_name.rsplit(".", 1)[-1], [])
        else:
            compatibility = []
        fallbacks = [
            pair for pair in compatibility
            if len(pair) == 2 and pair[0] in spec["natural_key"]
        ]
        if len(fallbacks) > 1:
            raise SofaScoreContractError(
                "natural key has multiple compatibility fallbacks: "
                f"{table_name}"
            )
        if fallbacks:
            id_column, fallback_column = fallbacks[0]
            coalesce = f'COALESCE("{id_column}", "{fallback_column}")'
            key_sql = ", ".join(
                coalesce if column == id_column else f'"{column}"'
                for column in spec["natural_key"]
            )
            null_predicate = f"{coalesce} IS NULL OR trim({coalesce}) = ''"
        else:
            key_sql = ", ".join(f'"{column}"' for column in spec["natural_key"])
            null_predicate = " OR ".join(
                f'"{column}" IS NULL OR trim(CAST("{column}" AS varchar)) = \'\''
                for column in spec["natural_key"]
            )
        queries.append(
            DQQuery(
                name=f"duplicate_natural_key[{table_name}]",
                sql=(
                    "SELECT COUNT(*) FROM ("
                    f"SELECT {key_sql}, COUNT(*) AS n FROM iceberg.{table_name} "
                    f"WHERE {scope} GROUP BY {key_sql} HAVING COUNT(*) > 1)"
                ),
                expected_value=0,
            )
        )
        queries.append(
            DQQuery(
                name=f"null_natural_key[{table_name}]",
                sql=(
                    f"SELECT COUNT(*) FROM iceberg.{table_name} "
                    f"WHERE {scope} AND ({null_predicate})"
                ),
                expected_value=0,
            )
        )

    queries.extend(
        [
            # The registry is fail-closed on source gender, but a mislabelled
            # or re-pointed source season could still land women's or youth
            # rows in an "adult men" partition.  ``gender`` is a contract
            # column of the participants table; NULL only means the source
            # gave no evidence, so it is not treated as a contradiction.
            DQQuery(
                name="adult_men_gender_tripwire",
                sql=(
                    "SELECT COUNT(*) FROM "
                    "iceberg.bronze.sofascore_event_participants "
                    f"WHERE {scope} AND gender IS NOT NULL AND "
                    "TRIM(CAST(gender AS varchar)) <> 'M'"
                ),
                expected_value=0,
            ),
            DQQuery(
                name="skeleton_schedule_rows",
                sql=(
                    "SELECT COUNT(*) FROM iceberg.bronze.sofascore_schedule "
                    f"WHERE {scope} AND (game_id IS NULL OR "
                    "COALESCE(NULLIF(TRIM(CAST(home_team_name AS varchar)), ''), "
                    "NULLIF(TRIM(CAST(home_team AS varchar)), '')) IS NULL OR "
                    "COALESCE(NULLIF(TRIM(CAST(away_team_name AS varchar)), ''), "
                    "NULLIF(TRIM(CAST(away_team AS varchar)), '')) IS NULL OR "
                    "(start_timestamp IS NULL AND date IS NULL) OR "
                    "COALESCE(NULLIF(TRIM(CAST(home_team_name AS varchar)), ''), "
                    "NULLIF(TRIM(CAST(home_team AS varchar)), '')) = "
                    "COALESCE(NULLIF(TRIM(CAST(away_team_name AS varchar)), ''), "
                    "NULLIF(TRIM(CAST(away_team AS varchar)), '')))"
                ),
                expected_value=0,
            ),
            DQQuery(
                name="schedule_season_mismatches",
                sql=(
                    "SELECT COUNT(*) FROM iceberg.bronze.sofascore_schedule "
                    f"WHERE {scope} AND ({schedule_season_mismatch})"
                ),
                expected_value=0,
            ),
            DQQuery(
                name="event_season_mismatches",
                sql=(
                    "SELECT COUNT(*) FROM iceberg.bronze.sofascore_events "
                    f"WHERE {scope} AND (({event_lineage_season_mismatch}) OR "
                    f"({event_payload_season_mismatch}){event_season_disagreement})"
                ),
                expected_value=0,
            ),
            # #2468: the partition, not the scope.  Every row that states a
            # source season must name one the registry maps to this canonical
            # season.  A row with no lineage column filled predates it and is
            # no evidence of a foreign season: the spine gates above still
            # refuse a seasonless schedule or event row, as they always did.
            *[
                DQQuery(
                    name=f"unknown_source_season_rows[{table_name}]",
                    sql=(
                        f"SELECT COUNT(*) FROM iceberg.{table_name} "
                        f"WHERE {scope} AND source_season_id IS NOT NULL "
                        "AND trim(CAST(source_season_id AS varchar)) <> '' "
                        f"AND ({_source_id_outside_set('source_season_id', allowed_source_seasons)})"
                    ),
                    expected_value=0,
                )
                for table_name in SOURCE_SEASON_LINEAGE_TABLES
            ],
            *[
                DQQuery(
                    name=f"{check_name}_season_mismatches",
                    sql=(
                        f"SELECT COUNT(*) FROM iceberg.bronze.{table_name} c "
                        "LEFT JOIN ("
                        "SELECT DISTINCT CAST(game_id AS varchar) AS game_id "
                        "FROM iceberg.bronze.sofascore_schedule "
                        f"WHERE league = {league_sql} AND season = {season_sql}"
                        ") s ON s.game_id = CAST(c.match_id AS varchar) "
                        f"WHERE c.league = {league_sql} AND "
                        f"c.season = {season_sql} AND s.game_id IS NULL"
                    ),
                    expected_value=0,
                )
                for check_name, table_name in (
                    ("player_ratings", "sofascore_player_ratings"),
                    ("event_player_stats", "sofascore_event_player_stats"),
                    ("match_stats", "sofascore_match_stats"),
                    ("event_shotmap", "sofascore_event_shotmap"),
                )
            ],
            DQQuery(
                name="player_profile_expected_universe_nonempty",
                sql=(
                    "SELECT COUNT(DISTINCT player_id) FROM "
                    "iceberg.bronze.sofascore_player_universe "
                    f"WHERE {scope} AND player_id IS NOT NULL"
                ),
                expected_value=1,
                comparator="gte",
            ),
        ]
    )
    completeness = _required_endpoint_completeness_parts(
        doc, league, season, source_tournament_id, source_season_id
    )
    endpoint_values = completeness["endpoint_values"]
    endpoint_names = completeness["endpoint_names"]
    accepted_states = completeness["accepted_states"]
    own_schedule_rows = completeness["own_schedule_rows"]
    queries.append(
        DQQuery(
            name="required_endpoint_completeness",
            sql=(
                "WITH required_endpoints(endpoint) AS (VALUES "
                f"{endpoint_values}), expected AS (SELECT DISTINCT "
                "CAST(s.game_id AS varchar) AS target_id, e.endpoint FROM "
                "iceberg.bronze.sofascore_schedule s CROSS JOIN "
                f"required_endpoints e WHERE {schedule_scope} AND "
                f"s.status_type = 'finished' AND {own_schedule_rows}), "
                "ranked_manifest AS (SELECT "
                "target_id, endpoint, status, ROW_NUMBER() OVER (PARTITION BY "
                "target_id, endpoint ORDER BY updated_at DESC, attempts DESC) AS rn "
                "FROM iceberg.ops.sofascore_capture_manifest WHERE "
                f"source_tournament_id = {source_tournament_sql} AND "
                f"source_season_id = {source_season_sql} AND "
                "target_type = 'event' AND freshness_key = 'final' AND "
                f"endpoint IN ({endpoint_names})), latest_manifest AS (SELECT "
                "target_id, endpoint, status FROM ranked_manifest WHERE rn = 1) "
                "SELECT COUNT_IF(m.status IS NULL OR m.status NOT IN "
                f"({accepted_states})) FROM expected x LEFT JOIN "
                "latest_manifest m ON m.target_id = x.target_id AND "
                "m.endpoint = x.endpoint"
            ),
            expected_value=0,
        )
    )
    return queries


# Legacy ``bronze.sofascore_rejected_rows`` entries written before
# ``allow_nan=False`` can carry bare Python ``NaN``/``Infinity`` tokens.
# Normalising them with ANSI ``replace`` keeps ``json_extract_scalar`` working
# in both Trino and the SQLite test model without masking missing rows.
_REJECTED_ROW_JSON_SQL = (
    "replace(replace(replace(replace(replace(replace("
    "r.row_json, ': NaN,', ': null,'), ': NaN}', ': null}'), "
    "': Infinity,', ': null,'), ': Infinity}', ': null}'), "
    "': -Infinity,', ': null,'), ': -Infinity}', ': null}')"
)


def _bronze_required_endpoint_completeness_sql(parts: Mapping[str, str]) -> str:
    """Quarantine-aware twin of the generic required-endpoint completeness SQL."""

    return (
        "WITH required_endpoints(endpoint) AS (VALUES "
        f"{parts['endpoint_values']}), expected AS (SELECT DISTINCT s.league, "
        "s.season, CAST(s.game_id AS varchar) AS target_id, e.endpoint FROM "
        "iceberg.bronze.sofascore_schedule s CROSS JOIN required_endpoints e "
        f"WHERE {parts['schedule_scope']} AND s.status_type = 'finished' "
        f"AND {parts['own_schedule_rows']}), "
        "rejected_matches AS (SELECT DISTINCT r.league, r.season, "
        f"json_extract_scalar({_REJECTED_ROW_JSON_SQL}, '$.match_id') "
        "AS match_id FROM "
        "iceberg.bronze.sofascore_rejected_rows r WHERE r.league = "
        f"{parts['league_sql']} AND r.season = {parts['season_sql']}), "
        "ranked_manifest AS (SELECT target_id, endpoint, status, "
        "ROW_NUMBER() OVER (PARTITION BY target_id, endpoint ORDER BY "
        "updated_at DESC, attempts DESC) AS rn FROM "
        "iceberg.ops.sofascore_capture_manifest WHERE source_tournament_id = "
        f"{parts['source_tournament_sql']} AND source_season_id = "
        f"{parts['source_season_sql']} AND target_type = 'event' AND "
        f"freshness_key = 'final' AND endpoint IN ({parts['endpoint_names']})), "
        "latest_manifest AS (SELECT target_id, endpoint, status FROM "
        "ranked_manifest WHERE rn = 1) SELECT COUNT_IF(m.status IS NULL OR "
        f"(m.status NOT IN ({parts['accepted_states']}) AND NOT (m.status = "
        "'schema_error' AND EXISTS (SELECT 1 FROM rejected_matches r WHERE "
        "r.match_id = x.target_id AND r.league = x.league AND r.season = "
        "x.season)))) FROM expected x LEFT JOIN latest_manifest m ON "
        "m.target_id = x.target_id AND m.endpoint = x.endpoint"
    )


def build_bronze_partition_dq_queries(
    league: str,
    season: str,
    source_tournament_id: str | int,
    source_season_id: str | int,
    *,
    contract: Mapping[str, Any] | None = None,
    require_complete: bool = True,
    require_player_universe: bool = True,
    verify_unstarted_season: bool = False,
    verify_no_source_players: bool = False,
    shared_source_season_ids: Sequence[str | int] = (),
) -> list[DQQuery]:
    """Build the Bronze-readable committed-state gates for one partition.

    The generic committed-state queries are reused and filtered to the ones
    whose SQL reads only Bronze and the ops manifest, a game_id claimed by
    two schedule seasons is failed explicitly, and the required-endpoint
    completeness gate additionally accepts a ``schema_error`` manifest state
    only when a quarantined match in ``iceberg.bronze.sofascore_rejected_rows``
    proves the rejection.  ``require_complete=False`` omits the completeness
    gate for partial refreshes.  ``require_player_universe=False`` leaves the
    player-universe gate to the separate players lane.  ``shared_source_season_ids``
    is the allowed set of #2468 and reaches ``build_partition_dq_queries`` unchanged.
    """

    parts = _required_endpoint_completeness_parts(
        contract or load_coverage_contract(),
        league,
        season,
        source_tournament_id,
        source_season_id,
    )
    queries: list[DQQuery] = []
    for query in build_partition_dq_queries(
        league,
        season,
        source_tournament_id,
        source_season_id,
        contract=contract,
        shared_source_season_ids=shared_source_season_ids,
    ):
        lowered = query.sql.lower()
        if "iceberg.silver" in lowered or "iceberg.gold" in lowered:
            continue
        if query.name == "player_profile_expected_universe_nonempty" and not require_player_universe:
            continue
        if query.name == "required_endpoint_completeness":
            if require_complete:
                queries.append(
                    DQQuery(
                        name=query.name,
                        sql=_bronze_required_endpoint_completeness_sql(parts),
                        expected_value=query.expected_value,
                        comparator=query.comparator,
                    )
                )
            continue
        queries.append(query)
    queries.append(
        DQQuery(
            name="schedule_game_id_season_conflicts",
            sql=(
                "SELECT COUNT(*) FROM (SELECT league, game_id FROM "
                "iceberg.bronze.sofascore_schedule WHERE league = "
                f"{parts['league_sql']} GROUP BY league, game_id HAVING "
                "COUNT(DISTINCT season) > 1)"
            ),
            expected_value=0,
        )
    )
    if verify_unstarted_season:
        queries.append(
            DQQuery(
                name="unstarted_season_has_no_finished_matches",
                sql=(
                    "SELECT COUNT(*) FROM iceberg.bronze.sofascore_schedule s "
                    f"WHERE {parts['schedule_scope']} "
                    "AND LOWER(COALESCE(s.status_type, '')) = 'finished' "
                    f"AND {parts['own_schedule_rows']}"
                ),
                expected_value=0,
            )
        )
    if verify_no_source_players:
        def _nonempty_col(alias: str, col: str) -> str:
            return f"NULLIF(TRIM(CAST({alias}.{col} AS varchar)), '') IS NOT NULL"

        incident_actors = " OR ".join(
            _nonempty_col("ti", c)
            for c in ("player_id", "player_in_id", "player_out_id", "assist1_id")
        )
        single_player_terms = " + ".join(
            f"(SELECT COUNT(*) FROM iceberg.bronze.{tbl} {alias} "
            f"WHERE {alias}.league = {parts['league_sql']} AND {alias}.season = {parts['season_sql']} "
            f"AND {_nonempty_col(alias, 'player_id')})"
            for alias, tbl in (
                ("tl", "sofascore_lineups"),
                ("tp", "sofascore_event_player_stats"),
                ("tr", "sofascore_player_ratings"),
            )
        )
        queries.append(
            DQQuery(
                name="no_source_players_has_zero_bronze_players",
                sql=(
                    f"SELECT {single_player_terms} + "
                    f"(SELECT COUNT(*) FROM iceberg.bronze.sofascore_incidents ti "
                    f"WHERE ti.league = {parts['league_sql']} AND ti.season = {parts['season_sql']} "
                    f"AND ({incident_actors}))"
                ),
                expected_value=0,
            )
        )
    return queries


def _natural_key_sql_parts(
    doc: Mapping[str, Any], table_name: str
) -> tuple[str, str]:
    """Return ``(key_sql, null_predicate)`` for one league/season Bronze table."""

    spec = doc["tables"][table_name]
    if spec.get("partition_columns") != ["league", "season"]:
        raise SofaScoreContractError(
            "committed-state duplicate table is not league/season "
            f"partitioned: {table_name}"
        )
    compatibility = doc.get("bronze_compatibility_columns", {})
    if table_name.startswith("bronze."):
        compatibility = compatibility.get(table_name.rsplit(".", 1)[-1], [])
    else:
        compatibility = []
    fallbacks = [
        pair
        for pair in compatibility
        if len(pair) == 2 and pair[0] in spec["natural_key"]
    ]
    if len(fallbacks) > 1:
        raise SofaScoreContractError(
            "natural key has multiple compatibility fallbacks: "
            f"{table_name}"
        )
    if fallbacks:
        id_column, fallback_column = fallbacks[0]
        coalesce = f'COALESCE("{id_column}", "{fallback_column}")'
        key_sql = ", ".join(
            coalesce if column == id_column else f'"{column}"'
            for column in spec["natural_key"]
        )
        null_predicate = f"{coalesce} IS NULL OR trim({coalesce}) = ''"
    else:
        key_sql = ", ".join(f'"{column}"' for column in spec["natural_key"])
        null_predicate = " OR ".join(
            f'"{column}" IS NULL OR trim(CAST("{column}" AS varchar)) = \'\''
            for column in spec["natural_key"]
        )
    return key_sql, null_predicate


def build_batched_bronze_partition_dq_queries(
    league: str,
    season: str,
    source_tournament_id: str | int,
    source_season_id: str | int,
    *,
    contract: Mapping[str, Any] | None = None,
    require_complete: bool = True,
    require_player_universe: bool = True,
    verify_unstarted_season: bool = False,
    verify_no_source_players: bool = False,
    shared_source_season_ids: Sequence[str | int] = (),
) -> list[BatchedDQQuery]:
    """Consolidate Bronze DQ gates into minimal single-scan queries (#2127).

    Returns the exact same logical checks and scalar expectations as
    ``build_bronze_partition_dq_queries`` while collapsing multiple per-table
    scans (e.g. 10 scans of ``bronze.sofascore_schedule`` -> 1 scan, 2 scans
    of ``ops.sofascore_capture_manifest`` -> 1 scope-filtered scan, 3-4 scans
    of every other Bronze table -> 1-2 scans) so SofaScore stays well below
    the 1,440 scans/day Trino norm without weakening any DQ check.
    """

    doc = contract or load_coverage_contract()
    canonical_queries = build_bronze_partition_dq_queries(
        league,
        season,
        source_tournament_id,
        source_season_id,
        contract=doc,
        require_complete=require_complete,
        require_player_universe=require_player_universe,
        verify_unstarted_season=verify_unstarted_season,
        verify_no_source_players=verify_no_source_players,
        shared_source_season_ids=shared_source_season_ids,
    )
    by_name = {query.name: query for query in canonical_queries}
    allowed_source_seasons = _allowed_source_seasons(
        source_season_id, shared_source_season_ids
    )
    parts = _required_endpoint_completeness_parts(
        doc, league, season, source_tournament_id, source_season_id
    )
    league_sql = parts["league_sql"]
    season_sql = parts["season_sql"]
    scope = f"league = {league_sql} AND season = {season_sql}"

    schedule_season_mismatch = _source_id_outside_set(
        "season_id", allowed_source_seasons
    )
    event_lineage_season_mismatch = _source_id_outside_set(
        "source_season_id", allowed_source_seasons
    )
    event_payload_season_mismatch = _source_id_outside_set(
        "season_id", allowed_source_seasons
    )
    event_season_disagreement = (
        ""
        if len(allowed_source_seasons) == 1
        else " OR (TRY_CAST(source_season_id AS double) <> TRY_CAST(season_id AS double))"
    )
    unknown_source_season_pred = (
        "source_season_id IS NOT NULL "
        "AND trim(CAST(source_season_id AS varchar)) <> '' "
        f"AND ({_source_id_outside_set('source_season_id', allowed_source_seasons)})"
    )
    skeleton_schedule_pred = (
        "game_id IS NULL OR "
        "COALESCE(NULLIF(TRIM(CAST(home_team_name AS varchar)), ''), "
        "NULLIF(TRIM(CAST(home_team AS varchar)), '')) IS NULL OR "
        "COALESCE(NULLIF(TRIM(CAST(away_team_name AS varchar)), ''), "
        "NULLIF(TRIM(CAST(away_team AS varchar)), '')) IS NULL OR "
        "(start_timestamp IS NULL AND date IS NULL) OR "
        "COALESCE(NULLIF(TRIM(CAST(home_team_name AS varchar)), ''), "
        "NULLIF(TRIM(CAST(home_team AS varchar)), '')) = "
        "COALESCE(NULLIF(TRIM(CAST(away_team_name AS varchar)), ''), "
        "NULLIF(TRIM(CAST(away_team AS varchar)), ''))"
    )
    lineage_set = set(SOURCE_SEASON_LINEAGE_TABLES)
    batches: list[BatchedDQQuery] = []
    sched_bundle: tuple[str, list[DQQuery], list[str]] | None = None

    for table_name in doc["committed_state_dq"]["duplicate_tables"]:
        if not table_name.startswith("bronze."):
            continue
        key_sql, null_predicate = _natural_key_sql_parts(doc, table_name)

        if table_name == "bronze.sofascore_schedule":
            # One league-scoped CTE covers all single-table schedule checks,
            # the cross-season game_id conflict check, and the cross-table
            # schedule/children/manifest join in a single physical scan.
            sched_cols = [
                "league",
                "season",
                "game_id",
                "season_id",
                "home_team_name",
                "home_team",
                "away_team_name",
                "away_team",
                "start_timestamp",
                "date",
            ]
            if require_complete or verify_unstarted_season:
                sched_cols.append("status_type")
            sched_select_sql = ", ".join(f's."{c}"' for c in dict.fromkeys(sched_cols))
            checks: list[DQQuery] = [
                by_name["duplicate_natural_key[bronze.sofascore_schedule]"],
                by_name["null_natural_key[bronze.sofascore_schedule]"],
                by_name["skeleton_schedule_rows"],
                by_name["schedule_season_mismatches"],
                by_name["schedule_game_id_season_conflicts"],
            ]
            exprs = [
                f"COALESCE(SUM(CASE WHEN sub.season = {season_sql} AND sub._nk_rn = 2 THEN 1 ELSE 0 END), 0)",
                f"COALESCE(SUM(CASE WHEN sub.season = {season_sql} AND ({null_predicate}) THEN 1 ELSE 0 END), 0)",
                f"COALESCE(SUM(CASE WHEN sub.season = {season_sql} AND ({skeleton_schedule_pred}) THEN 1 ELSE 0 END), 0)",
                f"COALESCE(SUM(CASE WHEN sub.season = {season_sql} AND ({schedule_season_mismatch}) THEN 1 ELSE 0 END), 0)",
                "COALESCE(SUM(CASE WHEN sub._gid_rn = 1 AND sub._gid_min_season <> sub._gid_max_season THEN 1 ELSE 0 END), 0)",
            ]
            inner_extra = ""
            if verify_unstarted_season:
                checks.append(by_name["unstarted_season_has_no_finished_matches"])
                inner_extra = (
                    ", CASE WHEN LOWER(COALESCE(s.status_type, '')) = 'finished' "
                    f"AND ({parts['own_schedule_rows']}) THEN 1 ELSE 0 END AS _own_fin"
                )
                exprs.append(
                    f"COALESCE(SUM(CASE WHEN sub.season = {season_sql} AND sub._own_fin = 1 THEN 1 ELSE 0 END), 0)"
                )
            league_sched_cte = (
                "league_sched AS ("
                f"SELECT {sched_select_sql}, "
                f"ROW_NUMBER() OVER (PARTITION BY {key_sql} ORDER BY 1) AS _nk_rn, "
                "ROW_NUMBER() OVER (PARTITION BY s.league, s.game_id ORDER BY 1) AS _gid_rn, "
                "MIN(s.season) OVER (PARTITION BY s.league, s.game_id) AS _gid_min_season, "
                "MAX(s.season) OVER (PARTITION BY s.league, s.game_id) AS _gid_max_season"
                f"{inner_extra} "
                f"FROM iceberg.bronze.sofascore_schedule s WHERE s.league = {league_sql}"
                "), "
                "sched_metrics AS ("
                "SELECT "
                + ", ".join(f"{expr} AS _sm{idx}" for idx, expr in enumerate(exprs))
                + " FROM league_sched sub)"
            )
            sched_bundle = (league_sched_cte, checks, exprs)
            continue

        spec = doc["tables"][table_name]
        compat = doc.get("bronze_compatibility_columns", {}).get(
            table_name.rsplit(".", 1)[-1], []
        )
        proj_cols = list(spec["natural_key"])
        for pair in compat:
            if len(pair) == 2 and pair[0] in spec["natural_key"]:
                proj_cols.append(pair[1])
        checks = [
            by_name[f"duplicate_natural_key[{table_name}]"],
            by_name[f"null_natural_key[{table_name}]"],
        ]
        exprs = [
            "COALESCE(SUM(CASE WHEN sub._nk_rn = 2 THEN 1 ELSE 0 END), 0)",
            f"COALESCE(SUM(CASE WHEN ({null_predicate}) THEN 1 ELSE 0 END), 0)",
        ]
        if table_name == "bronze.sofascore_event_participants":
            proj_cols.append("gender")
            checks.append(by_name["adult_men_gender_tripwire"])
            exprs.append(
                "COALESCE(SUM(CASE WHEN sub.gender IS NOT NULL "
                "AND TRIM(CAST(sub.gender AS varchar)) <> 'M' THEN 1 ELSE 0 END), 0)"
            )
        if table_name == "bronze.sofascore_events":
            proj_cols.extend(("source_season_id", "season_id"))
            checks.append(by_name["event_season_mismatches"])
            exprs.append(
                f"COALESCE(SUM(CASE WHEN (({event_lineage_season_mismatch}) OR "
                f"({event_payload_season_mismatch}){event_season_disagreement}) "
                "THEN 1 ELSE 0 END), 0)"
            )
        if table_name in lineage_set:
            proj_cols.append("source_season_id")
            checks.append(by_name[f"unknown_source_season_rows[{table_name}]"])
            exprs.append(
                f"COALESCE(SUM(CASE WHEN ({unknown_source_season_pred}) THEN 1 ELSE 0 END), 0)"
            )
        if table_name == "bronze.sofascore_player_universe" and require_player_universe:
            proj_cols.append("player_id")
            checks.append(by_name["player_profile_expected_universe_nonempty"])
            exprs.append("COUNT(DISTINCT sub.player_id)")

        proj_select_sql = ", ".join(f't."{c}"' for c in dict.fromkeys(proj_cols))
        sql = (
            f"SELECT {', '.join(exprs)} FROM ("
            f"SELECT {proj_select_sql}, ROW_NUMBER() OVER (PARTITION BY {key_sql} ORDER BY 1) AS _nk_rn "
            f"FROM iceberg.{table_name} t WHERE {scope}"
            ") sub"
        )
        batches.append(
            BatchedDQQuery(
                name=f"batch[{table_name}]",
                sql=sql,
                checks=tuple(checks),
            )
        )

    child_tables = (
        ("player_ratings", "sofascore_player_ratings"),
        ("event_player_stats", "sofascore_event_player_stats"),
        ("match_stats", "sofascore_match_stats"),
        ("event_shotmap", "sofascore_event_shotmap"),
    )
    children_union = " UNION ALL ".join(
        f"SELECT '{label}' AS tbl, CAST(match_id AS varchar) AS match_id "
        f"FROM iceberg.bronze.{tbl} WHERE league = {league_sql} AND season = {season_sql}"
        for label, tbl in child_tables
    )
    children_cte = (
        "children AS ("
        "SELECT match_id, "
        + ", ".join(
            f"COALESCE(SUM(CASE WHEN tbl = '{label}' THEN 1 ELSE 0 END), 0) AS {label}_cnt"
            for label, _ in child_tables
        )
        + f" FROM ({children_union}) u GROUP BY match_id)"
    )

    if sched_bundle is None:
        raise SofaScoreContractError(
            "bronze.sofascore_schedule is missing from committed_state_dq.duplicate_tables"
        )
    league_sched_cte, sched_checks, sched_exprs = sched_bundle
    sched_metric_cols = ", ".join(f"sm._sm{idx}" for idx in range(len(sched_exprs)))

    if require_complete:
        manifest_table = doc["manifest"]["table"]
        manifest_key_cols = tuple(doc["manifest"]["natural_key"])
        manifest_key_sql = ", ".join(f'"{col}"' for col in manifest_key_cols)
        manifest_select_cols = tuple(
            dict.fromkeys(
                (
                    *manifest_key_cols,
                    "source_tournament_id",
                    "source_season_id",
                    "target_type",
                    "target_id",
                    "endpoint",
                    "freshness_key",
                    "status",
                )
            )
        )
        manifest_select_sql = ", ".join(f'"{col}"' for col in manifest_select_cols)
        manifest_scope = (
            f"source_tournament_id = {parts['source_tournament_sql']} "
            f"AND source_season_id = {parts['source_season_sql']}"
        )
        in_scope_manifest = (
            f"m.source_tournament_id = {parts['source_tournament_sql']} "
            f"AND m.source_season_id = {parts['source_season_sql']} "
            "AND m.target_type = 'event' AND m.freshness_key = 'final' "
            f"AND m.endpoint IN ({parts['endpoint_names']})"
        )
        required_endpoint_count = len(
            set(doc["committed_state_dq"]["required_event_endpoints"])
        )
        cross_exprs = [
            "COALESCE(SUM(mg.dup_nk_cnt), 0)",
            *(
                f"COALESCE(SUM(CASE WHEN sc._s_present IS NULL THEN ch.{label}_cnt ELSE 0 END), 0)"
                for label, _ in child_tables
            ),
            (
                f"COALESCE(SUM(CASE WHEN COALESCE(sc.is_own_finished, 0) = 1 "
                f"THEN {required_endpoint_count} - COALESCE(mg.satisfied_cnt, 0) ELSE 0 END), 0)"
            ),
        ]
        cross_metric_cols = ", ".join(f"cm._cm{idx}" for idx in range(len(cross_exprs)))
        cross_sql = (
            f"WITH {league_sched_cte}, "
            "sched AS ("
            "SELECT CAST(s.game_id AS varchar) AS game_id, 1 AS _s_present, "
            "MAX(CASE WHEN s.status_type = 'finished' "
            f"AND ({parts['own_schedule_rows']}) THEN 1 ELSE 0 END) AS is_own_finished "
            f"FROM league_sched s WHERE {parts['schedule_scope']} "
            "GROUP BY CAST(s.game_id AS varchar)), "
            f"{children_cte}, "
            "rejected_matches AS ("
            f"SELECT DISTINCT json_extract_scalar({_REJECTED_ROW_JSON_SQL}, '$.match_id') AS match_id "
            f"FROM iceberg.bronze.sofascore_rejected_rows r "
            f"WHERE r.league = {league_sql} AND r.season = {season_sql}), "
            "manifest_grouped AS ("
            f"SELECT CASE WHEN {in_scope_manifest} THEN CAST(m.target_id AS varchar) ELSE NULL END AS target_id, "
            "COALESCE(SUM(CASE WHEN m._nk_rn = 2 THEN 1 ELSE 0 END), 0) AS dup_nk_cnt, "
            f"COALESCE(SUM(CASE WHEN m._nk_rn = 1 AND {in_scope_manifest} AND ("
            f"m.status IN ({parts['accepted_states']}) "
            "OR (m.status = 'schema_error' AND r.match_id IS NOT NULL)"
            ") THEN 1 ELSE 0 END), 0) AS satisfied_cnt "
            "FROM ("
            f"SELECT {manifest_select_sql}, "
            f"ROW_NUMBER() OVER (PARTITION BY {manifest_key_sql} "
            "ORDER BY updated_at DESC, attempts DESC) AS _nk_rn "
            f"FROM {manifest_table} WHERE {manifest_scope}"
            ") m LEFT JOIN rejected_matches r ON r.match_id = CAST(m.target_id AS varchar) "
            "GROUP BY 1), "
            "cross_metrics AS ("
            "SELECT "
            + ", ".join(f"{expr} AS _cm{idx}" for idx, expr in enumerate(cross_exprs))
            + " FROM sched sc "
            "FULL OUTER JOIN children ch ON ch.match_id = sc.game_id "
            "FULL OUTER JOIN manifest_grouped mg ON mg.target_id = COALESCE(sc.game_id, ch.match_id)) "
            f"SELECT {sched_metric_cols}, {cross_metric_cols} "
            "FROM sched_metrics sm CROSS JOIN cross_metrics cm"
        )
        batches.append(
            BatchedDQQuery(
                name="batch[cross_table_schedule_children_manifest]",
                sql=cross_sql,
                checks=(
                    *sched_checks,
                    by_name["duplicate_natural_key[ops.sofascore_capture_manifest]"],
                    *(by_name[f"{label}_season_mismatches"] for label, _ in child_tables),
                    by_name["required_endpoint_completeness"],
                ),
            )
        )
    else:
        manifest_q = by_name["duplicate_natural_key[ops.sofascore_capture_manifest]"]
        batches.append(
            BatchedDQQuery(
                name="batch[ops.sofascore_capture_manifest]",
                sql=manifest_q.sql,
                checks=(manifest_q,),
            )
        )
        cross_exprs = [
            f"COALESCE(SUM(CASE WHEN sc._s_present IS NULL THEN ch.{label}_cnt ELSE 0 END), 0)"
            for label, _ in child_tables
        ]
        cross_metric_cols = ", ".join(f"cm._cm{idx}" for idx in range(len(cross_exprs)))
        child_sql = (
            f"WITH {league_sched_cte}, "
            "sched AS ("
            "SELECT DISTINCT CAST(s.game_id AS varchar) AS game_id, 1 AS _s_present "
            f"FROM league_sched s WHERE {parts['schedule_scope']}), "
            f"{children_cte}, "
            "cross_metrics AS ("
            "SELECT "
            + ", ".join(f"{expr} AS _cm{idx}" for idx, expr in enumerate(cross_exprs))
            + " FROM children ch LEFT JOIN sched sc ON sc.game_id = ch.match_id) "
            f"SELECT {sched_metric_cols}, {cross_metric_cols} "
            "FROM sched_metrics sm CROSS JOIN cross_metrics cm"
        )
        batches.append(
            BatchedDQQuery(
                name="batch[cross_table_schedule_children]",
                sql=child_sql,
                checks=(
                    *sched_checks,
                    *(by_name[f"{label}_season_mismatches"] for label, _ in child_tables),
                ),
            )
        )

    if verify_no_source_players:
        zero_q = by_name["no_source_players_has_zero_bronze_players"]
        batches.append(
            BatchedDQQuery(
                name=f"batch[{zero_q.name}]",
                sql=zero_q.sql,
                checks=(zero_q,),
            )
        )

    batched_names = [check.name for batch in batches for check in batch.checks]
    canonical_names = [query.name for query in canonical_queries]
    if len(batched_names) != len(set(batched_names)) or set(batched_names) != set(
        canonical_names
    ):
        raise SofaScoreContractError(
            "batched Bronze DQ check set drifted from canonical checks: "
            f"missing={sorted(set(canonical_names) - set(batched_names))} "
            f"extra={sorted(set(batched_names) - set(canonical_names))}"
        )
    return batches


def _dq_query_passed(query: DQQuery, observed: Any) -> bool:
    if observed is None or isinstance(observed, bool):
        return False
    try:
        actual = float(observed)
        expected = float(query.expected_value)
    except (TypeError, ValueError):
        return False
    if not math.isfinite(actual):
        return False
    if query.comparator == "eq":
        return actual == expected
    if query.comparator == "gte":
        return actual >= expected
    raise SofaScoreContractError(
        f"unknown DQ comparator {query.comparator!r} for {query.name}"
    )


def run_committed_partition_dq(
    partition: ActiveRegistryPartition,
    connection: Any,
    *,
    contract: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Execute every committed-state gate for one active registry partition.

    The allowed source seasons of #2468 travel inside ``partition``: every
    caller that has a scope hands its ``shared_source_season_ids`` in it.
    """

    if not isinstance(partition, ActiveRegistryPartition):
        raise TypeError("partition must be ActiveRegistryPartition")
    queries = build_partition_dq_queries(
        partition.league,
        partition.season,
        partition.source_tournament_id,
        partition.source_season_id,
        contract=contract,
        shared_source_season_ids=partition.shared_source_season_ids,
    )
    results = []
    violations = []
    for query in queries:
        cursor = connection.cursor()
        try:
            cursor.execute(query.sql)
            row = cursor.fetchone()
        except Exception as exc:
            raise SofaScoreDQViolation(
                f"{partition.league}/{partition.season} {query.name} query "
                f"failed: {exc}"
            ) from exc
        finally:
            cursor.close()
        observed = row[0] if row else None
        passed = _dq_query_passed(query, observed)
        result = {
            "name": query.name,
            "observed": observed,
            "expected": query.expected_value,
            "comparator": query.comparator,
            "passed": passed,
        }
        results.append(result)
        if not passed:
            violations.append(result)

    if violations:
        detail = "; ".join(
            f"{item['name']} observed={item['observed']!r} "
            f"expected {item['comparator']} {item['expected']!r}"
            for item in violations[:10]
        )
        raise SofaScoreDQViolation(
            f"{partition.league}/{partition.season} committed-state DQ "
            f"failed {len(violations)}/{len(results)} checks: {detail}"
        )
    return {
        "league": partition.league,
        "season": partition.season,
        "source_tournament_id": partition.source_tournament_id,
        "source_season_id": partition.source_season_id,
        "shared_source_season_ids": list(partition.shared_source_season_ids),
        "checks": len(results),
        "results": results,
    }


def _json_safe_scalar(value: Any) -> Any:
    """Coerce one observed scalar to a value ``json.dumps`` can serialize."""

    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else repr(value)
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    return str(value)


def run_bronze_partition_dq(
    partition: ActiveRegistryPartition,
    connection: Any,
    *,
    contract: Mapping[str, Any] | None = None,
    require_complete: bool = True,
    require_player_universe: bool = True,
    verify_unstarted_season: bool = False,
    verify_no_source_players: bool = False,
    batched: bool = False,
) -> dict[str, Any]:
    """Execute the Bronze-only gates for one partition and report, not raise.

    Unlike ``run_committed_partition_dq`` a failed gate does not raise: the
    partition report carries violations and errors so a caller can aggregate
    a complete picture.  A SQL exception still stops the remaining queries
    because their results could no longer be trusted, while scalar
    mismatches keep accumulating for the full report.  The allowed source
    seasons of #2468 travel inside ``partition``.  Setting ``batched=True``
    (#2127) executes consolidated single-scan queries while returning the
    exact same logical check results and ordering.
    """

    if not isinstance(partition, ActiveRegistryPartition):
        raise TypeError("partition must be ActiveRegistryPartition")
    queries = build_bronze_partition_dq_queries(
        partition.league,
        partition.season,
        partition.source_tournament_id,
        partition.source_season_id,
        contract=contract,
        require_complete=require_complete,
        require_player_universe=require_player_universe,
        verify_unstarted_season=verify_unstarted_season,
        verify_no_source_players=verify_no_source_players,
        shared_source_season_ids=partition.shared_source_season_ids,
    )
    results: list[dict[str, Any]] = []
    violations: list[dict[str, Any]] = []
    errors: list[dict[str, Any]] = []
    if batched:
        batches = build_batched_bronze_partition_dq_queries(
            partition.league,
            partition.season,
            partition.source_tournament_id,
            partition.source_season_id,
            contract=contract,
            require_complete=require_complete,
            require_player_universe=require_player_universe,
            verify_unstarted_season=verify_unstarted_season,
            verify_no_source_players=verify_no_source_players,
            shared_source_season_ids=partition.shared_source_season_ids,
        )
        results_by_name: dict[str, dict[str, Any]] = {}
        for batch in batches:
            cursor = connection.cursor()
            try:
                cursor.execute(batch.sql)
                if hasattr(cursor, "fetchall"):
                    rows = cursor.fetchall()
                    row = rows[0] if rows else None
                else:
                    row = cursor.fetchone()
            except Exception as exc:
                errors.append(
                    {
                        "league": partition.league,
                        "season": partition.season,
                        "source_tournament_id": partition.source_tournament_id,
                        "source_season_id": partition.source_season_id,
                        "query": batch.name,
                        "error": str(exc),
                        "message": (
                            f"{partition.league}/{partition.season} {batch.name} "
                            f"query failed: {exc}"
                        ),
                    }
                )
                break
            finally:
                cursor.close()
            if row is None or len(row) != len(batch.checks):
                errors.append(
                    {
                        "league": partition.league,
                        "season": partition.season,
                        "source_tournament_id": partition.source_tournament_id,
                        "source_season_id": partition.source_season_id,
                        "query": batch.name,
                        "error": (
                            f"expected {len(batch.checks)} scalar columns, "
                            f"got {0 if row is None else len(row)}"
                        ),
                        "message": (
                            f"{partition.league}/{partition.season} {batch.name} "
                            "returned unexpected column count"
                        ),
                    }
                )
                break
            for query, observed in zip(batch.checks, row):
                passed = _dq_query_passed(query, observed)
                results_by_name[query.name] = {
                    "name": query.name,
                    "observed": _json_safe_scalar(observed),
                    "expected": query.expected_value,
                    "comparator": query.comparator,
                    "passed": passed,
                }
        for query in queries:
            result = results_by_name.get(query.name)
            if result is None:
                continue
            results.append(result)
            if not result["passed"]:
                violations.append(result)
    else:
        for query in queries:
            cursor = connection.cursor()
            try:
                cursor.execute(query.sql)
                row = cursor.fetchone()
            except Exception as exc:
                errors.append(
                    {
                        "league": partition.league,
                        "season": partition.season,
                        "source_tournament_id": partition.source_tournament_id,
                        "source_season_id": partition.source_season_id,
                        "query": query.name,
                        "error": str(exc),
                        "message": (
                            f"{partition.league}/{partition.season} {query.name} "
                            f"query failed: {exc}"
                        ),
                    }
                )
                break
            finally:
                cursor.close()
            observed = row[0] if row else None
            passed = _dq_query_passed(query, observed)
            result = {
                "name": query.name,
                "observed": _json_safe_scalar(observed),
                "expected": query.expected_value,
                "comparator": query.comparator,
                "passed": passed,
            }
            results.append(result)
            if not passed:
                violations.append(result)
    return {
        "league": partition.league,
        "season": partition.season,
        "source_tournament_id": partition.source_tournament_id,
        "source_season_id": partition.source_season_id,
        "shared_source_season_ids": list(partition.shared_source_season_ids),
        "status": "failed" if violations or errors else "success",
        "checks": len(queries),
        "results": results,
        "violations": violations,
        "errors": errors,
    }


def run_active_registry_committed_dq(
    *,
    registry_path: str | os.PathLike[str] | None = None,
    connection: Any | None = None,
    contract: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Run committed-state DQ for all capture-allowed registry partitions."""

    partitions = active_registry_partitions(registry_path)
    owns_connection = connection is None
    if owns_connection:
        from utils.data_quality import _get_conn

        connection = _get_conn()
    results = []
    try:
        for partition in partitions:
            results.append(
                run_committed_partition_dq(
                    partition,
                    connection,
                    contract=contract,
                )
            )
    finally:
        if owns_connection and connection is not None:
            connection.close()
    return {
        "status": "success",
        "partitions": len(results),
        "checks": sum(result["checks"] for result in results),
        "results": results,
    }


_SCOPE_COUNTER_FIELDS = (
    "planned_endpoints",
    "terminal_endpoints",
    "rejected_endpoints",
)


def _json_safe_value(value: Any) -> Any:
    """Deeply coerce a report fragment to a value ``json.dumps`` accepts."""

    if isinstance(value, Mapping):
        return {str(key): _json_safe_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe_value(item) for item in value]
    return _json_safe_scalar(value)


def _scope_identity_value(scope: Any, key: str) -> Any:
    if not isinstance(scope, Mapping):
        raise SofaScoreContractError("scope must be a mapping")
    if key not in scope:
        raise SofaScoreContractError(f"scope.{key} is required")
    value = scope[key]
    if value is None or isinstance(value, bool):
        raise SofaScoreContractError(f"scope.{key} must not be empty")
    if isinstance(value, str) and not value.strip():
        raise SofaScoreContractError(f"scope.{key} must not be empty")
    return value


def _scope_positive_int(scope: Mapping[str, Any], key: str) -> int:
    value = _scope_identity_value(scope, key)
    try:
        number = int(value)
    except (TypeError, ValueError, OverflowError) as exc:
        raise SofaScoreContractError(f"scope.{key} must be a positive integer") from exc
    if number <= 0 or str(value).strip() != str(number):
        raise SofaScoreContractError(f"scope.{key} must be a positive integer")
    return number


def _scope_active_registry_partition(scope: Any) -> ActiveRegistryPartition:
    """Validate one capture-scope mapping and derive its partition identity.

    ``shared_source_season_ids`` is what ``load_exact_scope`` read out of the
    campaign snapshot: the other native seasons of the scope's canonical
    season (#2468).  It is absent for a season that owns its canonical season
    alone and for every scope built before #2468.
    """

    league = str(_scope_identity_value(scope, "capture_key"))
    season = str(_scope_identity_value(scope, "canonical_season"))
    source_tournament_id = _scope_positive_int(scope, "tournament_id")
    source_season_id = _scope_positive_int(scope, "source_season_id")
    shared = scope.get("shared_source_season_ids")
    if shared is None:
        shared = ()
    if not isinstance(shared, (list, tuple)):
        raise SofaScoreContractError(
            "scope.shared_source_season_ids must be a sequence of positive integers"
        )
    shared_ids = []
    for item in shared:
        number = _scope_positive_int({"shared": item}, "shared")
        if number == source_season_id:
            raise SofaScoreContractError(
                "scope.shared_source_season_ids must not name the scope's own source season"
            )
        if number not in shared_ids:
            shared_ids.append(number)
    return ActiveRegistryPartition(
        league=league,
        season=season,
        source_tournament_id=source_tournament_id,
        source_season_id=source_season_id,
        shared_source_season_ids=tuple(shared_ids),
    )


def _phase_label(phase: Any, index: int) -> str:
    label = phase.get("phase") if isinstance(phase, Mapping) else None
    if isinstance(label, str) and label.strip():
        return label
    return f"#{index}"


def _scope_counter_violation(
    name: str,
    message: str,
    *,
    observed: Any,
    expected: Any,
    comparator: str,
    phase: str | None = None,
) -> dict[str, Any]:
    return {
        "name": name,
        "phase": phase,
        "observed": _json_safe_value(observed),
        "expected": _json_safe_value(expected),
        "comparator": comparator,
        "passed": False,
        "message": message,
    }


def _merge_rejected_row_counts(
    target: dict[str, Any], incoming: Mapping[str, Any]
) -> None:
    """Merge flat ``code -> count`` and nested ``table -> code -> count`` rows.

    Counts under the same key are summed; the table/code nesting survives the
    merge so no evidence is flattened away.
    """

    for key, value in incoming.items():
        name = str(key)
        if isinstance(value, Mapping):
            nested = target.get(name)
            if not isinstance(nested, Mapping):
                nested = (
                    {"_count": nested}
                    if isinstance(nested, int) and not isinstance(nested, bool)
                    else {}
                )
                target[name] = nested
            _merge_rejected_row_counts(nested, value)
        elif isinstance(value, int) and not isinstance(value, bool):
            existing = target.get(name)
            if isinstance(existing, Mapping):
                existing["_count"] = existing.get("_count", 0) + value
            elif isinstance(existing, int) and not isinstance(existing, bool):
                target[name] = existing + value
            elif existing is None:
                target[name] = value
        else:
            target.setdefault(name, _json_safe_value(value))


def _is_clean_all_skipped_matches_phase(phase: Mapping[str, Any]) -> bool:
    """True when a ``matches`` phase resolved >= 1 match and skipped all as existing.

    Incremental refresh runs can re-enter a season whose finished matches are
    already terminal in the manifest (#842, #1957).  Such a pass legitimately
    plans 0 endpoints while Bronze partition DQ still enforces completeness
    across all stored rows.
    """

    if (
        phase.get("phase") != "matches"
        or phase.get("status") != "success"
        or phase.get("fallback")
        or phase.get("partial")
        or phase.get("errors")
    ):
        return False
    total = phase.get("matches_total")
    skipped = phase.get("matches_skipped_existing")
    if (
        isinstance(total, bool)
        or not isinstance(total, int)
        or total <= 0
        or isinstance(skipped, bool)
        or not isinstance(skipped, int)
        or skipped != total
    ):
        return False
    complete = phase.get("matches_complete", 0)
    if isinstance(complete, bool) or not isinstance(complete, int) or complete != 0:
        return False
    planned = phase.get("planned_endpoints", 0)
    return not isinstance(planned, bool) and isinstance(planned, int) and planned == 0


def _aggregate_scope_counters(
    phases: Iterable[Mapping[str, Any]] | None,
    *,
    require_complete: bool,
) -> tuple[dict[str, int], dict[str, Any], list[dict[str, Any]]]:
    """Sum the integer endpoint counters and rejected rows across phases.

    ``require_complete`` additionally demands the reconciliation a finished
    capture must show (positive planned, terminal + rejected == planned);
    partial runs tolerate remaining work but never invalid, negative or
    overplanned counters.  An incremental ``matches`` no-op that resolved a
    positive number of finished matches and skipped all of them as already
    terminal is allowed to plan 0 endpoints while partition DQ still verifies
    stored completeness.
    """

    counters = {field: 0 for field in _SCOPE_COUNTER_FIELDS}
    rejected_rows: dict[str, Any] = {}
    violations: list[dict[str, Any]] = []
    valid_phases: list[Mapping[str, Any]] = []
    for index, phase in enumerate(phases if phases is not None else ()):
        label = _phase_label(phase, index)
        if not isinstance(phase, Mapping):
            violations.append(
                _scope_counter_violation(
                    "scope_phase_contract",
                    f"phase entry {label!r} is not a mapping",
                    observed=phase,
                    expected="mapping",
                    comparator="valid",
                    phase=label,
                )
            )
            continue
        valid_phases.append(phase)
        for counter_field in _SCOPE_COUNTER_FIELDS:
            if counter_field not in phase:
                continue
            value = phase[counter_field]
            if isinstance(value, bool) or not isinstance(value, int):
                violations.append(
                    _scope_counter_violation(
                        f"scope_counter[{counter_field}]",
                        f"phase {label!r} reports {counter_field}={value!r}, "
                        "which is not an integer",
                        observed=value,
                        expected="integer",
                        comparator="valid",
                        phase=label,
                    )
                )
            elif value < 0:
                violations.append(
                    _scope_counter_violation(
                        f"scope_counter[{counter_field}]",
                        f"phase {label!r} reports negative {counter_field}={value}",
                        observed=value,
                        expected=0,
                        comparator="gte",
                        phase=label,
                    )
                )
            else:
                counters[counter_field] += value
        rows = phase.get("rejected_rows")
        if isinstance(rows, Mapping):
            _merge_rejected_row_counts(rejected_rows, rows)
    planned = counters["planned_endpoints"]
    terminal = counters["terminal_endpoints"]
    rejected = counters["rejected_endpoints"]
    all_skipped_matches = (
        planned == 0
        and terminal == 0
        and rejected == 0
        and not violations
        and bool(valid_phases)
        and all(_is_clean_all_skipped_matches_phase(phase) for phase in valid_phases)
    )
    if require_complete and planned <= 0 and not all_skipped_matches:
        violations.append(
            _scope_counter_violation(
                "scope_planned_endpoints",
                f"capture planned {planned} endpoints; a complete capture "
                "must plan a positive number",
                observed=planned,
                expected=1,
                comparator="gte",
            )
        )
    if terminal > planned or terminal + rejected > planned:
        violations.append(
            _scope_counter_violation(
                "scope_endpoint_overplan",
                f"capture accounted {terminal} terminal and {rejected} "
                f"rejected endpoints against {planned} planned",
                observed={
                    "planned_endpoints": planned,
                    "terminal_endpoints": terminal,
                    "rejected_endpoints": rejected,
                },
                expected="terminal_endpoints + rejected_endpoints <= planned_endpoints",
                comparator="lte",
            )
        )
    if require_complete and terminal + rejected != planned:
        violations.append(
            _scope_counter_violation(
                "scope_endpoint_accounting",
                f"capture accounted {terminal} terminal and {rejected} "
                f"rejected of {planned} planned endpoints",
                observed=terminal + rejected,
                expected=planned,
                comparator="eq",
            )
        )
    return counters, rejected_rows, violations


NO_PLAYERS_IN_SOURCE_REASON = "no_players_in_source"


def _is_unstarted_players_phase(phase: Mapping[str, Any]) -> bool:
    """True when a players phase cleanly verified an unstarted season (#1374)."""

    return (
        isinstance(phase, Mapping)
        and phase.get("status") == "success"
        and not phase.get("errors")
        and phase.get("fallback") is False
        and phase.get("fallback_reason") == "season_has_no_finished_matches"
    )


def _is_no_players_in_source_phase(phase: Mapping[str, Any]) -> bool:
    """True when finished matches in source cleanly have 0 lineup/squad players."""

    return (
        isinstance(phase, Mapping)
        and phase.get("status") == "success"
        and not phase.get("errors")
        and phase.get("fallback") is True
        and phase.get("fallback_reason") == NO_PLAYERS_IN_SOURCE_REASON
    )


def run_scope_bronze_dq(
    scope: Mapping[str, Any],
    phases: Iterable[Mapping[str, Any]] | None,
    *,
    require_complete: bool,
    connection: Any | None = None,
    contract: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Run Bronze DQ for one capture scope and reconcile its phase counters.

    The partition report from ``run_bronze_partition_dq`` keeps its status,
    results, violations and errors; scope accounting violations are added on
    top instead of masking SQL findings (nor being masked by them).  The
    player-universe gate runs only for the separate players phase; when that
    phase cleanly reports ``fallback_reason="season_has_no_finished_matches"`` or
    ``"no_players_in_source"``, Bronze DQ swaps the non-empty universe gate for
    a fail-closed SQL check proving zero finished matches or zero Bronze
    player rows respectively.  An injected connection stays open, while a lazily
    created ``utils.data_quality._get_conn()`` connection is closed in ``finally``.
    """

    partition = _scope_active_registry_partition(scope)
    phase_list = list(phases or ())
    players_phases = [
        phase
        for index, phase in enumerate(phase_list)
        if _phase_label(phase, index) == "players"
    ]
    unstarted_players = bool(players_phases) and all(
        _is_unstarted_players_phase(phase) for phase in players_phases
    )
    no_source_players = bool(players_phases) and all(
        _is_no_players_in_source_phase(phase) for phase in players_phases
    )
    require_player_universe = (
        bool(players_phases) and not unstarted_players and not no_source_players
    )
    counters, rejected_rows, counter_violations = _aggregate_scope_counters(
        phase_list, require_complete=require_complete
    )
    owns_connection = connection is None
    if owns_connection:
        from utils.data_quality import _get_conn

        connection = _get_conn()
    try:
        dq_kwargs: dict[str, Any] = {
            "contract": contract,
            "require_complete": require_complete,
            "require_player_universe": require_player_universe,
        }
        if unstarted_players:
            dq_kwargs["verify_unstarted_season"] = True
        if no_source_players:
            dq_kwargs["verify_no_source_players"] = True
        if "batched" in inspect.signature(run_bronze_partition_dq).parameters:
            dq_kwargs["batched"] = True
        partition_report = run_bronze_partition_dq(
            partition,
            connection,
            **dq_kwargs,
        )
    finally:
        if owns_connection and connection is not None:
            connection.close()
    report: dict[str, Any] = dict(partition_report)
    report.update(
        {
            "league": partition.league,
            "season": partition.season,
            "source_tournament_id": partition.source_tournament_id,
            "source_season_id": partition.source_season_id,
            "planned_endpoints": counters["planned_endpoints"],
            "terminal_endpoints": counters["terminal_endpoints"],
            "rejected_endpoints": counters["rejected_endpoints"],
            "rejected_rows": rejected_rows,
            "violations": list(partition_report.get("violations") or [])
            + counter_violations,
            "errors": list(partition_report.get("errors") or []),
        }
    )
    if counter_violations:
        report["status"] = "failed"
    return report


def summarize_bronze_dq_reports(
    reports: Iterable[Mapping[str, Any]] | None,
) -> dict[str, Any]:
    """Merge scope-level Bronze DQ reports into one JSON-safe summary."""

    materialized = list(reports) if reports is not None else []
    counters = {field: 0 for field in _SCOPE_COUNTER_FIELDS}
    rejected_rows: dict[str, Any] = {}
    violations: list[Any] = []
    errors: list[Any] = []
    checks = 0
    failed = 0
    for report in materialized:
        if not isinstance(report, Mapping):
            failed += 1
            errors.append(
                {
                    "message": "bronze DQ summary received a non-mapping report",
                    "report": str(report),
                }
            )
            continue
        if report.get("status") != "success":
            failed += 1
        report_checks = report.get("checks")
        if isinstance(report_checks, (int, float)) and not isinstance(
            report_checks, bool
        ):
            checks += report_checks
        for counter_field in _SCOPE_COUNTER_FIELDS:
            value = report.get(counter_field)
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                continue
            counters[counter_field] += value
        report_violations = report.get("violations")
        if isinstance(report_violations, (list, tuple)):
            violations.extend(report_violations)
        report_errors = report.get("errors")
        if isinstance(report_errors, (list, tuple)):
            errors.extend(report_errors)
        rows = report.get("rejected_rows")
        if isinstance(rows, Mapping):
            _merge_rejected_row_counts(rejected_rows, rows)
    return {
        "scopes": len(materialized),
        "checks": checks,
        "violations": [_json_safe_value(item) for item in violations],
        "errors": [_json_safe_value(item) for item in errors],
        "planned_endpoints": counters["planned_endpoints"],
        "terminal_endpoints": counters["terminal_endpoints"],
        "rejected_endpoints": counters["rejected_endpoints"],
        "rejected_rows": _json_safe_value(rejected_rows),
        "failed": failed,
        "status": "empty" if not materialized else ("failed" if failed else "success"),
    }


__all__ = [
    "COVERAGE_STATUSES",
    "MANIFEST_STATES",
    "REQUIRED_ACCEPTABLE_STATES",
    "OPTIONAL_ACCEPTABLE_STATES",
    "RETRYABLE_HTTP_STATUSES",
    "ActiveRegistryPartition",
    "BatchedDQQuery",
    "CaptureExpectation",
    "DQFinding",
    "DQQuery",
    "DQReport",
    "SofaScoreContractError",
    "SofaScoreDQViolation",
    "active_registry_partitions",
    "build_batched_bronze_partition_dq_queries",
    "build_bronze_partition_dq_queries",
    "build_partition_dq_queries",
    "compare_schema_fingerprints",
    "load_coverage_contract",
    "manifest_state_for_response",
    "raw_payload_sha256",
    "run_active_registry_committed_dq",
    "run_bronze_partition_dq",
    "run_committed_partition_dq",
    "run_scope_bronze_dq",
    "reset_coverage_cache",
    "resolve_json_pointer",
    "schema_fingerprint",
    "summarize_bronze_dq_reports",
    "validate_bronze_compatibility_columns",
    "validate_coverage_contract",
    "validate_event_participants",
    "validate_lineup_semantics",
    "validate_manifest_completeness",
    "validate_minimum_coverage",
    "validate_offline_replay",
    "validate_partition_replacement",
    "validate_player_coverage",
    "validate_raw_payload",
    "validate_schedule_rows",
    "validate_season_alignment",
    "validate_table_rows",
]
