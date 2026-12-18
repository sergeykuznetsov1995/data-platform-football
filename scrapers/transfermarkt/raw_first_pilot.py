"""Transfermarkt attendance_observations pilot on the unified raw-first PyIceberg framework."""

from __future__ import annotations

import hashlib
import json
import os
import re
from collections import Counter
from contextlib import AbstractContextManager, nullcontext
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence
from urllib.parse import urlsplit

from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter, WriteSpec
from scrapers.base.raw_pipeline import (
    FetchedResponse,
    PlanItem,
    RawRecord,
    TableBatch,
)
from scrapers.base.resource_guards import managed_resource
from scrapers.transfermarkt import attendance, core, orchestrator, registry, sections
from scrapers.transfermarkt.denominator import load_denominator
from scrapers.transfermarkt.models import FetchOutcome, FetchStatus
from scrapers.transfermarkt.raw_store import RawResponseStore

BRONZE_DB = "bronze"
OPS_DB = "ops"
ATTENDANCE_TABLE = "transfermarkt_attendance_observations"
CORE_PAGES_TABLE = "transfermarkt_core_pages_v1"
CORE_RECEIPTS_TABLE = "transfermarkt_core_receipts_v1"

ATTENDANCE_FULL_TABLE = f"iceberg.{BRONZE_DB}.{ATTENDANCE_TABLE}"
ATTENDANCE_NATURAL_KEY: tuple[str, ...] = (
    "competition_id",
    "edition_id",
    "club_id",
    "observed_at",
)
CORE_PAGES_NATURAL_KEY: tuple[str, ...] = ("receipt_id", "page_number")
CORE_RECEIPTS_NATURAL_KEY: tuple[str, ...] = ("receipt_id",)
CORE_REPLACE_KEY: tuple[str, ...] = ("competition_id", "edition_id")

CONCLUSIVE_ATTENDANCE_STATUSES = frozenset(
    {"observed_present", "explicit_none", "observed_empty", "not_applicable"}
)
_SLUG_RE = re.compile(r"[^a-z0-9]+")


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def _canonical_season_from_edition(edition_id: str) -> str:
    """Derive canonical season slug (e.g. '2026' -> '2627') for ScopeContext."""
    year = int(edition_id)
    return f"{year % 100:02d}{(year + 1) % 100:02d}"


def _competition_slug(name: str, competition_id: str) -> str:
    slug = _SLUG_RE.sub("-", name.lower()).strip("-")
    return slug or competition_id.lower()


def canonical_scope_values_json(competition_id: str, edition_id: str) -> str:
    """Encode scope key pairs in the exact JSON layout expected by coverage_report.py."""
    return json.dumps(
        [["competition_id", str(competition_id)], ["edition_id", str(edition_id)]],
        separators=(",", ":"),
        ensure_ascii=False,
    )


def _canonical_rows_digest(
    rows: Sequence[Mapping[str, Any]],
    *,
    sort_keys_cols: Sequence[str] = (),
) -> str:
    if sort_keys_cols and rows:
        ordered = sorted(
            (dict(r) for r in rows),
            key=lambda r: tuple(str(r.get(col, "")) for col in sort_keys_cols),
        )
    else:
        ordered = [dict(r) for r in rows]
    encoded = json.dumps(
        ordered,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def parse_covered_editions_from_core_pages(
    table,
    *,
    target_table: str = ATTENDANCE_FULL_TABLE,
) -> set[tuple[str, str]]:
    """Extract covered (competition_id, edition_id) pairs from ops.transfermarkt_core_pages_v1."""
    if table.num_rows == 0:
        return set()
    targets = (
        table["target_table"].to_pylist()
        if "target_table" in table.column_names
        else [None] * table.num_rows
    )
    scopes = table["scope_values_json"].to_pylist()
    captures = table["source_capture_id"].to_pylist()
    acks = table["acknowledged_at"].to_pylist()
    covered: set[tuple[str, str]] = set()
    for row_target, scope_json, cap_id, ack in zip(targets, scopes, captures, acks):
        if row_target != target_table or not scope_json or not cap_id or ack is None:
            continue
        try:
            pairs = dict(json.loads(scope_json))
        except (TypeError, ValueError):
            continue
        comp = pairs.get("competition_id")
        edition = pairs.get("edition_id")
        if comp and edition:
            covered.add((str(comp), str(edition)))
    return covered


def plan_attendance_editions(
    *,
    editions: Sequence[tuple[str, str]] | None = None,
    limit: int | None = None,
    denominator_path: Path | None = None,
    existing_editions: set[tuple[str, str]] | None = None,
    writer: PyIcebergBronzeWriter | None = None,
    slug_overrides: Mapping[str, str] | None = None,
) -> list[PlanItem]:
    """Build bounded PlanItems for live-core Transfermarkt attendance editions."""
    denom = load_denominator(denominator_path)
    valid_targets: dict[tuple[str, str], Any] = {}
    ordered_targets: list[tuple[str, str]] = []
    for comp_id in sorted(denom.denominator_ids()):
        row = denom.row(comp_id)
        for saison in (row.current_saison_id, *row.step2_saison_ids):
            key = (comp_id, str(saison))
            if key not in valid_targets:
                valid_targets[key] = row
                ordered_targets.append(key)

    if existing_editions is None and editions is None and writer is not None:
        pages_arrow = writer.scan_table(
            OPS_DB,
            CORE_PAGES_TABLE,
            selected_fields=(
                "target_table",
                "scope_values_json",
                "source_capture_id",
                "acknowledged_at",
            ),
        )
        existing_editions = parse_covered_editions_from_core_pages(
            pages_arrow, target_table=ATTENDANCE_FULL_TABLE
        )
    covered = existing_editions or set()

    selected: list[tuple[str, str]] = []
    if editions is not None:
        for comp_id, edition_id in editions:
            key = (str(comp_id), str(edition_id))
            if key not in valid_targets:
                raise ValueError(
                    f"Edition {key} is not in live-core denominator.tsv"
                )
            selected.append(key)
    else:
        # Prioritize current editions first, then historical step2 editions.
        current_first = sorted(
            ordered_targets,
            key=lambda key: (
                0 if int(key[1]) == valid_targets[key].current_saison_id else 1,
                -int(key[1]),
                key[0],
            ),
        )
        for key in current_first:
            if key in covered:
                continue
            selected.append(key)
            if limit is not None and len(selected) >= limit:
                break

    if limit is not None:
        selected = selected[:limit]

    overrides = slug_overrides or {}
    items: list[PlanItem] = []
    for comp_id, edition_id in selected:
        row = valid_targets[(comp_id, edition_id)]
        slug = overrides.get(comp_id) or _competition_slug(row.name, comp_id)
        url = orchestrator.attendance_url(slug, comp_id, int(edition_id))
        scope_id = registry.deterministic_scope_id(comp_id, edition_id)
        items.append(
            PlanItem(
                item_id=f"{comp_id}:{edition_id}",
                endpoint="attendance",
                url=url,
                scope={
                    "competition_id": comp_id,
                    "edition_id": edition_id,
                    "season": _canonical_season_from_edition(edition_id),
                    "scope_id": scope_id,
                },
                metadata={"competition_name": row.name, "slug": slug},
            )
        )
    return items


class TransfermarktRawStoreAdapter:
    """RawStoreProtocol adapter backed by Transfermarkt's S3/local RawResponseStore."""

    def __init__(self, store: RawResponseStore, *, cycle_id: str) -> None:
        if not cycle_id or not cycle_id.strip():
            raise ValueError("cycle_id must not be empty")
        self.store = store
        self.cycle_id = cycle_id

    def save(
        self, item: PlanItem, response: FetchedResponse, *, attempt: int = 0
    ) -> RawRecord:
        record = self.store.store_attempt(
            url=response.url,
            body=response.body,
            status_code=response.status_code,
            headers=response.headers,
            fetched_at=response.fetched_at,
            cycle_id=self.cycle_id,
            scope_id=item.scope["scope_id"],
            endpoint=item.endpoint,
            attempt=attempt,
        )
        return RawRecord(
            capture_id=record.capture_id,
            endpoint=record.endpoint,
            url=record.url,
            status_code=record.status_code,
            body_sha256=record.content_hash,
            fetched_at=record.fetched_at,
            raw_uri=record.raw_uri,
            body=response.body,
        )

    def load(
        self, capture_id: str, *, expected_url: str | None = None
    ) -> RawRecord:
        body, record = self.store.load_capture(capture_id)
        if expected_url is not None and record.url != expected_url:
            raise ValueError(
                f"Capture {capture_id} URL mismatch: expected {expected_url}, got {record.url}"
            )
        return RawRecord(
            capture_id=record.capture_id,
            endpoint=record.endpoint,
            url=record.url,
            status_code=record.status_code,
            body_sha256=record.content_hash,
            fetched_at=record.fetched_at,
            raw_uri=record.raw_uri,
            body=body,
        )


class TransfermarktAttendanceTransport:
    """TransportProtocol adapter walking paginated Transfermarkt attendance pages."""

    def __init__(
        self,
        fetch_fn: Callable[..., FetchOutcome[Any]],
        *,
        max_pages: int = 100,
    ) -> None:
        self._fetch_fn = fetch_fn
        self._max_pages = max_pages

    def fetch(self, item: PlanItem) -> tuple[FetchedResponse, ...]:
        responses: list[FetchedResponse] = []
        visited: set[str] = set()
        current_url: str | None = item.url

        while current_url is not None:
            if current_url in visited:
                raise ValueError(f"Pagination cycle detected at {current_url}")
            if len(responses) >= self._max_pages:
                raise ValueError(
                    f"Attendance pagination exceeded {self._max_pages} pages for {item.item_id}"
                )
            visited.add(current_url)
            outcome = self._fetch_fn(
                current_url,
                as_json=False,
                label="attendance",
                context={
                    "scope_id": item.scope["scope_id"],
                    "competition_id": item.scope["competition_id"],
                    "edition_id": item.scope["edition_id"],
                },
            )
            if outcome.status is not FetchStatus.OK or outcome.status_code != 200:
                raise RuntimeError(
                    f"Attendance fetch failed for {current_url}: "
                    f"status={outcome.status.value} http={outcome.status_code} err={outcome.error}"
                )
            body = (
                outcome.value
                if isinstance(outcome.value, bytes)
                else str(outcome.value).encode("utf-8")
            )
            fetched_at = orchestrator._normalise_ts(
                outcome.raw_fetched_at or _utc_now_iso()
            )
            responses.append(
                FetchedResponse(
                    url=current_url,
                    status_code=int(outcome.status_code or 200),
                    body=body,
                    headers={},
                    fetched_at=fetched_at,
                    content_type="text/html; charset=utf-8",
                )
            )
            next_url = attendance.next_attendance_url(body, current_url)
            if next_url is not None:
                next_url = attendance._validate_attendance_url(
                    next_url,
                    host=core.TRANSFERMARKT_HOST,
                    path=urlsplit(item.url).path,
                    competition=str(item.scope["competition_id"]),
                    edition=str(item.scope["edition_id"]),
                )
            current_url = next_url

        return tuple(responses)


class TransfermarktAttendanceParser:
    """Pure ReplayParserProtocol implementation for Transfermarkt attendance_observations."""

    def __init__(
        self,
        *,
        cycle_id: str,
        universe_version: str = "pyiceberg-pilot-v1",
        extracted_at: str | None = None,
        min_replace_ratio: float = 0.9,
    ) -> None:
        self.cycle_id = cycle_id
        self.universe_version = universe_version
        self.extracted_at = orchestrator._normalise_ts(extracted_at or _utc_now_iso())
        self.min_replace_ratio = min_replace_ratio

    def parse(
        self, item: PlanItem, raw_records: Sequence[RawRecord]
    ) -> tuple[TableBatch, ...]:
        if not raw_records:
            raise ValueError(f"No raw records provided for {item.item_id}")

        comp_id = str(item.scope["competition_id"])
        edition_id = str(item.scope["edition_id"])
        season = str(
            item.scope.get("season") or _canonical_season_from_edition(edition_id)
        )
        scope_id = str(
            item.scope.get("scope_id")
            or registry.deterministic_scope_id(comp_id, edition_id)
        )

        scope = core.ScopeContext(
            league=comp_id,
            season=season,
            scope_id=scope_id,
            cycle_id=self.cycle_id,
        )
        captures = tuple(
            core.SourceCapture(
                url=rec.url,
                endpoint="attendance",
                body=rec.body,
                capture_id=rec.capture_id,
                body_hash=rec.body_sha256,
                captured_at=orchestrator._normalise_ts(rec.fetched_at),
                status_code=rec.status_code,
            )
            for rec in raw_records
        )
        start_url = raw_records[0].url
        outcomes = sections.extract_attendance_observations(
            captures,
            scope,
            start_url=start_url,
            competition_id=comp_id,
            edition_id=edition_id,
            extracted_at=self.extracted_at,
            universe_version=self.universe_version,
        )
        if len(outcomes) != 1:
            raise ValueError(f"Expected 1 attendance outcome for {item.item_id}, got {len(outcomes)}")
        outcome = outcomes[0]
        if outcome.status not in CONCLUSIVE_ATTENDANCE_STATUSES:
            raise ValueError(
                f"Attendance parse failed for {item.item_id}: "
                f"status={outcome.status} reason={outcome.status_reason}"
            )
        if outcome.status == "observed_present" and not outcome.rows:
            raise ValueError(f"observed_present returned zero rows for {item.item_id}")

        scope_values_json = canonical_scope_values_json(comp_id, edition_id)
        rows = tuple(dict(r) for r in outcome.rows)
        rows_by_capture: dict[str, list[dict[str, Any]]] = {}
        for row in rows:
            rows_by_capture.setdefault(str(row["source_capture_id"]), []).append(row)

        receipt_material = json.dumps(
            {
                "target": ATTENDANCE_FULL_TABLE,
                "scope": scope_values_json,
                "captures": [c.capture_id for c in captures],
                "parser_revision": attendance.ATTENDANCE_PARSER_REVISION,
                "schema_revision": attendance.ATTENDANCE_SCHEMA_REVISION,
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        receipt_id = "tm-core-receipt-" + hashlib.sha256(receipt_material).hexdigest()[:32]
        acknowledged_at = self.extracted_at
        pages_count = len(outcome.pages)
        physical_hash = _canonical_rows_digest(rows, sort_keys_cols=ATTENDANCE_NATURAL_KEY)
        status_counts = dict(Counter(str(r["observation_status"]) for r in rows))
        plan_sha256 = hashlib.sha256(
            json.dumps(
                {
                    "receipt_id": receipt_id,
                    "physical_hash": physical_hash,
                    "scope": scope_values_json,
                },
                sort_keys=True,
                separators=(",", ":"),
            ).encode("utf-8")
        ).hexdigest()

        batches: list[TableBatch] = []
        if rows:
            batches.append(
                TableBatch(
                    spec=WriteSpec(
                        database=BRONZE_DB,
                        table=ATTENDANCE_TABLE,
                        mode="replace_scope",
                        natural_key=ATTENDANCE_NATURAL_KEY,
                        scope_filter={
                            "competition_id": comp_id,
                            "edition_id": edition_id,
                        },
                        source="transfermarkt",
                        batch_id=receipt_id,
                        min_replace_ratio=self.min_replace_ratio,
                        allow_empty_replace=False,
                    ),
                    rows=rows,
                )
            )

        page_rows = tuple(
            {
                "receipt_id": receipt_id,
                "target_table": ATTENDANCE_FULL_TABLE,
                "scope_values_json": scope_values_json,
                "page_number": page_number,
                "pages_count": pages_count,
                "source_url": page_url,
                "source_capture_id": cap_id,
                "captured_at": cap_clock,
                "source_body_hash": cap_hash,
                "row_count": len(rows_by_capture.get(cap_id, ())),
                "rows_sha256": _canonical_rows_digest(
                    rows_by_capture.get(cap_id, ()),
                    sort_keys_cols=ATTENDANCE_NATURAL_KEY,
                ),
                "acknowledged_at": acknowledged_at,
            }
            for page_number, (page_url, cap_id, cap_clock, cap_hash, _next) in enumerate(
                outcome.pages, start=1
            )
        )
        batches.append(
            TableBatch(
                spec=WriteSpec(
                    database=OPS_DB,
                    table=CORE_PAGES_TABLE,
                    mode="append",
                    natural_key=CORE_PAGES_NATURAL_KEY,
                    scope_filter={
                        "target_table": ATTENDANCE_FULL_TABLE,
                        "scope_values_json": scope_values_json,
                    },
                    source="transfermarkt",
                    batch_id=receipt_id,
                ),
                rows=page_rows,
            )
        )

        receipt_row = {
            "receipt_id": receipt_id,
            "target_table": ATTENDANCE_FULL_TABLE,
            "entity": "attendance_observations",
            "scope_id": outcome.scope.scope_id,
            "cycle_id": outcome.scope.cycle_id,
            "run_id": outcome.run_id,
            "universe_version": outcome.universe_version,
            "source_capture_id": outcome.capture.capture_id,
            "source_body_hash": outcome.capture.body_hash,
            "parser_revision": attendance.ATTENDANCE_PARSER_REVISION,
            "schema_revision": attendance.ATTENDANCE_SCHEMA_REVISION,
            "natural_key_columns_json": json.dumps(
                list(ATTENDANCE_NATURAL_KEY), separators=(",", ":")
            ),
            "replace_key_columns_json": json.dumps(
                list(CORE_REPLACE_KEY), separators=(",", ":")
            ),
            "scope_values_json": scope_values_json,
            "expected_rows": len(rows),
            "row_count": len(rows),
            "status_counts_json": json.dumps(
                status_counts, sort_keys=True, separators=(",", ":")
            ),
            "observation_status": outcome.status,
            "status_reason": outcome.status_reason,
            "status_proof": outcome.proof,
            "plan_sha256": plan_sha256,
            "physical_hash": physical_hash,
            "committed_batch": receipt_id,
            "committed_at": acknowledged_at,
            "captured_at": outcome.capture.captured_at,
        }
        batches.append(
            TableBatch(
                spec=WriteSpec(
                    database=OPS_DB,
                    table=CORE_RECEIPTS_TABLE,
                    mode="append",
                    natural_key=CORE_RECEIPTS_NATURAL_KEY,
                    scope_filter={"receipt_id": receipt_id},
                    source="transfermarkt",
                    batch_id=receipt_id,
                ),
                rows=(receipt_row,),
            )
        )
        return tuple(batches)


def transfermarkt_write_lock_context() -> Callable[[], AbstractContextManager[Any]]:
    """Return writer_lock factory when TM_WRITER_LOCK_PATH is configured, else nullcontext."""
    if os.environ.get("TM_WRITER_LOCK_PATH", "").strip():
        from scrapers.transfermarkt.native_writer import writer_lock

        return writer_lock
    return nullcontext


def build_live_client(*, cycle_id: str, scope_id: str = "attendance-pilot"):
    """Construct TransfermarktHttpClient wired to the official paid proxy gateway."""
    from scrapers.transfermarkt.client import (
        ProxyFilterLeaseProvider,
        TransfermarktHttpClient,
    )

    control_url = os.getenv("TM_PROXY_CONTROL_URL", "").strip()
    kwargs: dict[str, Any] = {}
    if control_url:
        kwargs["lease_provider"] = ProxyFilterLeaseProvider(control_url)
        kwargs["lease_metadata"] = {
            "dag_id": os.getenv("TM_DAG_ID", "").strip() or "dag_ingest_transfermarkt",
            "run_id": cycle_id,
            "task_id": os.getenv("AIRFLOW_CTX_TASK_ID", "").strip()
            or "run_transfermarkt_raw_first",
            "scope": scope_id,
        }
    return managed_resource(TransfermarktHttpClient(**kwargs))
