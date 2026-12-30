"""Unified raw-first Bronze ingestion framework: plan -> fetch -> raw -> replay -> writer."""

from __future__ import annotations

import gzip
import hashlib
import json
import logging
from contextlib import AbstractContextManager, nullcontext
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Callable, Literal, Mapping, Protocol, Sequence

from scrapers.base.atomic_state import atomic_write_bytes, atomic_write_json
from scrapers.base.pyiceberg_writer import (
    PyIcebergBronzeWriter,
    WriteResult,
    WriteSpec,
    _normalize_key_tuple,
    deduplicate_rows,
)
from scrapers.base.safe_raw import (
    safe_gzip_decompress,
    safe_join_under,
    validate_path_segment,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class PlanItem:
    """Single source target unit produced by a source planner."""

    item_id: str
    endpoint: str
    url: str
    scope: Mapping[str, str]
    metadata: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not self.item_id or not self.item_id.strip():
            raise ValueError("item_id must not be empty")
        if not self.endpoint or not self.endpoint.strip():
            raise ValueError("endpoint must not be empty")
        if not self.url or not self.url.strip():
            raise ValueError("url must not be empty")


@dataclass(frozen=True)
class FetchedResponse:
    """Raw HTTP/transport response before persistence."""

    url: str
    status_code: int
    body: bytes
    headers: Mapping[str, str]
    fetched_at: str
    content_type: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.body, bytes):
            raise TypeError("FetchedResponse.body must be bytes")
        if isinstance(self.status_code, bool) or not isinstance(self.status_code, int):
            raise TypeError("FetchedResponse.status_code must be an integer")


@dataclass(frozen=True)
class RawRecord:
    """Immutable persisted raw capture verified against its SHA-256."""

    capture_id: str
    endpoint: str
    url: str
    status_code: int
    body_sha256: str
    fetched_at: str
    raw_uri: str
    body: bytes

    def __post_init__(self) -> None:
        if not self.capture_id or not self.capture_id.strip():
            raise ValueError("capture_id must not be empty")
        if not isinstance(self.body, bytes):
            raise TypeError("RawRecord.body must be bytes")
        actual = hashlib.sha256(self.body).hexdigest()
        if actual != self.body_sha256:
            raise ValueError(
                f"RawRecord SHA-256 mismatch for {self.capture_id}: "
                f"expected {self.body_sha256}, got {actual}"
            )


@dataclass(frozen=True)
class TableBatch:
    """Pure parser output ready for PyIcebergBronzeWriter."""

    spec: WriteSpec
    rows: tuple[Mapping[str, Any], ...]


@dataclass(frozen=True)
class ReplayEntry:
    """Offline replay unit referencing already-stored raw capture IDs."""

    item: PlanItem
    capture_ids: tuple[str, ...]


@dataclass(frozen=True)
class ItemOutcome:
    """Per-item execution summary."""

    item_id: str
    status: Literal[
        "committed",
        "skipped_idempotent",
        "raw_only_error",
        "raw_store_error",
        "fetch_error",
    ]
    capture_ids: tuple[str, ...]
    write_results: tuple[WriteResult, ...]
    error: str | None = None


@dataclass(frozen=True)
class PipelineReport:
    """Aggregate report of a collect or replay run."""

    mode: Literal["collect", "replay"]
    planned: int
    fetched: int
    raw_saved: int
    parsed: int
    committed_tables: int
    skipped_idempotent_tables: int
    failed: int
    items: tuple[ItemOutcome, ...]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class TransportProtocol(Protocol):
    """Source-owned HTTP/browser fetch adapter."""

    def fetch(self, item: PlanItem) -> Sequence[FetchedResponse]: ...


class RawStoreProtocol(Protocol):
    """Immutable raw capture storage adapter."""

    def save(
        self, item: PlanItem, response: FetchedResponse, *, attempt: int = 0
    ) -> RawRecord: ...

    def load(
        self, capture_id: str, *, expected_url: str | None = None
    ) -> RawRecord: ...


class ReplayParserProtocol(Protocol):
    """Pure raw-to-rows parser without network or warehouse I/O."""

    def parse(
        self, item: PlanItem, raw_records: Sequence[RawRecord]
    ) -> Sequence[TableBatch]: ...


class LocalRawStore:
    """Content-addressed local gzip + JSON manifest store implementing RawStoreProtocol."""

    def __init__(self, root: str | Path, *, max_gzip_bytes: int = 64 * 1024 * 1024) -> None:
        self.root = Path(root).resolve()
        self.root.mkdir(parents=True, exist_ok=True)
        self.max_gzip_bytes = max_gzip_bytes

    def save(
        self, item: PlanItem, response: FetchedResponse, *, attempt: int = 0
    ) -> RawRecord:
        body_hash = hashlib.sha256(response.body).hexdigest()
        material = json.dumps(
            {
                "item_id": item.item_id,
                "endpoint": item.endpoint,
                "url": response.url,
                "status_code": response.status_code,
                "body_hash": body_hash,
                "fetched_at": response.fetched_at,
                "attempt": attempt,
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        capture_id = hashlib.sha256(material).hexdigest()
        blob_path = safe_join_under(self.root, "blobs", f"{body_hash}.gz")
        manifest_path = safe_join_under(self.root, "manifests", f"{capture_id}.json")

        compressed = gzip.compress(response.body, compresslevel=6, mtime=0)
        if not blob_path.exists():
            atomic_write_bytes(blob_path, compressed, fsync_dir=True)

        manifest_payload = {
            "capture_id": capture_id,
            "endpoint": item.endpoint,
            "url": response.url,
            "status_code": response.status_code,
            "body_sha256": body_hash,
            "fetched_at": response.fetched_at,
            "blob_rel": f"blobs/{body_hash}.gz",
            "headers": dict(response.headers),
            "content_type": response.content_type,
        }
        if not manifest_path.exists():
            atomic_write_json(manifest_path, manifest_payload, fsync_dir=True)

        return RawRecord(
            capture_id=capture_id,
            endpoint=item.endpoint,
            url=response.url,
            status_code=response.status_code,
            body_sha256=body_hash,
            fetched_at=response.fetched_at,
            raw_uri=blob_path.as_uri(),
            body=response.body,
        )

    def load(
        self, capture_id: str, *, expected_url: str | None = None
    ) -> RawRecord:
        safe_id = validate_path_segment(capture_id, name="capture_id")
        manifest_path = safe_join_under(self.root, "manifests", f"{safe_id}.json")
        if not manifest_path.exists():
            raise FileNotFoundError(f"Raw manifest not found: {safe_id}")
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        if expected_url is not None and manifest["url"] != expected_url:
            raise ValueError(
                f"Raw capture {safe_id} URL mismatch: expected {expected_url}, got {manifest['url']}"
            )
        body_hash = validate_path_segment(manifest["body_sha256"], name="body_sha256")
        blob_path = safe_join_under(self.root, "blobs", f"{body_hash}.gz")
        if not blob_path.exists():
            raise FileNotFoundError(f"Raw blob not found: {body_hash}")
        body = safe_gzip_decompress(
            blob_path.read_bytes(), max_bytes=self.max_gzip_bytes
        )
        return RawRecord(
            capture_id=manifest["capture_id"],
            endpoint=manifest["endpoint"],
            url=manifest["url"],
            status_code=int(manifest["status_code"]),
            body_sha256=manifest["body_sha256"],
            fetched_at=manifest["fetched_at"],
            raw_uri=blob_path.as_uri(),
            body=body,
        )


def _commit_batches(
    batches: Sequence[TableBatch],
    writer: PyIcebergBronzeWriter,
    write_lock: Callable[[], AbstractContextManager[Any]] | None,
) -> tuple[WriteResult, ...]:
    if not batches:
        return ()
    lock_cm = write_lock() if write_lock is not None else nullcontext()
    with lock_cm:
        return tuple(
            writer.commit_batch(batch.rows, batch.spec) for batch in batches
        )


def _build_report(
    mode: Literal["collect", "replay"],
    *,
    planned: int,
    fetched: int,
    raw_saved: int,
    parsed: int,
    outcomes: Sequence[ItemOutcome],
) -> PipelineReport:
    committed_tables = 0
    skipped_tables = 0
    failed = 0
    for outcome in outcomes:
        if outcome.status in {"raw_only_error", "raw_store_error", "fetch_error"}:
            failed += 1
        for res in outcome.write_results:
            if res.skipped_idempotent:
                skipped_tables += 1
            else:
                committed_tables += 1
    return PipelineReport(
        mode=mode,
        planned=planned,
        fetched=fetched,
        raw_saved=raw_saved,
        parsed=parsed,
        committed_tables=committed_tables,
        skipped_idempotent_tables=skipped_tables,
        failed=failed,
        items=tuple(outcomes),
    )


def run_collect(
    plan: Sequence[PlanItem],
    *,
    transport: TransportProtocol,
    raw_store: RawStoreProtocol,
    parser: ReplayParserProtocol,
    writer: PyIcebergBronzeWriter,
    write_lock: Callable[[], AbstractContextManager[Any]] | None = None,
    report_path: str | Path | None = None,
) -> PipelineReport:
    """Execute plan -> fetch -> raw store -> replay-parser -> PyIceberg writer."""
    outcomes: list[ItemOutcome] = []
    fetched_count = 0
    raw_saved_count = 0
    parsed_count = 0

    for item in plan:
        try:
            responses = tuple(transport.fetch(item))
            if not responses:
                raise ValueError(f"Transport returned no responses for {item.item_id}")
        except Exception as exc:
            logger.exception("Fetch failed for %s", item.item_id)
            outcomes.append(
                ItemOutcome(
                    item_id=item.item_id,
                    status="fetch_error",
                    capture_ids=(),
                    write_results=(),
                    error=f"{type(exc).__name__}: {exc}",
                )
            )
            continue
        fetched_count += len(responses)

        saved_records: list[RawRecord] = []
        try:
            for attempt_idx, resp in enumerate(responses):
                saved_records.append(raw_store.save(item, resp, attempt=attempt_idx))
        except Exception as exc:
            logger.exception("Raw store failed for %s", item.item_id)
            outcomes.append(
                ItemOutcome(
                    item_id=item.item_id,
                    status="raw_store_error",
                    capture_ids=tuple(rec.capture_id for rec in saved_records),
                    write_results=(),
                    error=f"{type(exc).__name__}: {exc}",
                )
            )
            continue
        raw_saved_count += len(saved_records)
        capture_ids = tuple(rec.capture_id for rec in saved_records)

        try:
            batches = tuple(parser.parse(item, tuple(saved_records)))
        except Exception as exc:
            logger.exception("Parse failed after raw save for %s", item.item_id)
            outcomes.append(
                ItemOutcome(
                    item_id=item.item_id,
                    status="raw_only_error",
                    capture_ids=capture_ids,
                    write_results=(),
                    error=f"{type(exc).__name__}: {exc}",
                )
            )
            continue
        parsed_count += 1

        try:
            write_results = _commit_batches(batches, writer, write_lock)
        except Exception as exc:
            logger.exception("Commit failed after raw save for %s", item.item_id)
            outcomes.append(
                ItemOutcome(
                    item_id=item.item_id,
                    status="raw_only_error",
                    capture_ids=capture_ids,
                    write_results=(),
                    error=f"{type(exc).__name__}: {exc}",
                )
            )
            continue

        all_skipped = not write_results or all(
            res.skipped_idempotent for res in write_results
        )
        outcomes.append(
            ItemOutcome(
                item_id=item.item_id,
                status="skipped_idempotent" if all_skipped else "committed",
                capture_ids=capture_ids,
                write_results=write_results,
            )
        )

    report = _build_report(
        "collect",
        planned=len(plan),
        fetched=fetched_count,
        raw_saved=raw_saved_count,
        parsed=parsed_count,
        outcomes=outcomes,
    )
    if report_path is not None:
        atomic_write_json(report_path, report.to_dict())
    return report


def run_replay(
    entries: Sequence[ReplayEntry],
    *,
    raw_store: RawStoreProtocol,
    parser: ReplayParserProtocol,
    writer: PyIcebergBronzeWriter,
    write_lock: Callable[[], AbstractContextManager[Any]] | None = None,
    report_path: str | Path | None = None,
) -> PipelineReport:
    """Replay saved raw captures through the pure parser and PyIceberg writer."""
    outcomes: list[ItemOutcome] = []
    parsed_count = 0

    for entry in entries:
        capture_ids = tuple(entry.capture_ids)
        try:
            raw_records = tuple(raw_store.load(cid) for cid in capture_ids)
            batches = tuple(parser.parse(entry.item, raw_records))
        except Exception as exc:
            logger.exception("Replay load/parse failed for %s", entry.item.item_id)
            outcomes.append(
                ItemOutcome(
                    item_id=entry.item.item_id,
                    status="raw_only_error",
                    capture_ids=capture_ids,
                    write_results=(),
                    error=f"{type(exc).__name__}: {exc}",
                )
            )
            continue
        parsed_count += 1

        try:
            write_results = _commit_batches(batches, writer, write_lock)
        except Exception as exc:
            logger.exception("Replay commit failed for %s", entry.item.item_id)
            outcomes.append(
                ItemOutcome(
                    item_id=entry.item.item_id,
                    status="raw_only_error",
                    capture_ids=capture_ids,
                    write_results=(),
                    error=f"{type(exc).__name__}: {exc}",
                )
            )
            continue

        all_skipped = not write_results or all(
            res.skipped_idempotent for res in write_results
        )
        outcomes.append(
            ItemOutcome(
                item_id=entry.item.item_id,
                status="skipped_idempotent" if all_skipped else "committed",
                capture_ids=capture_ids,
                write_results=write_results,
            )
        )

    report = _build_report(
        "replay",
        planned=len(entries),
        fetched=0,
        raw_saved=0,
        parsed=parsed_count,
        outcomes=outcomes,
    )
    if report_path is not None:
        atomic_write_json(report_path, report.to_dict())
    return report


def verify_replay_parity(
    live_batches: Sequence[TableBatch],
    replay_batches: Sequence[TableBatch],
) -> dict[str, dict[str, int]]:
    """Verify 100% count and natural-key parity between live and replay parses."""

    def group(batches: Sequence[TableBatch]) -> dict[str, tuple[tuple[str, ...], list[dict[str, Any]]]]:
        grouped: dict[str, list[TableBatch]] = {}
        for batch in batches:
            fqn = f"iceberg.{batch.spec.database}.{batch.spec.table}"
            grouped.setdefault(fqn, []).append(batch)
        out: dict[str, tuple[tuple[str, ...], list[dict[str, Any]]]] = {}
        for fqn, items in grouped.items():
            nk = items[0].spec.natural_key
            combined: list[dict[str, Any]] = []
            for item in items:
                if item.spec.natural_key != nk:
                    raise ValueError(f"Mismatched natural_key within {fqn}")
                combined.extend(dict(r) for r in item.rows)
            deduped = deduplicate_rows(combined, nk, policy="keep_last")
            out[fqn] = (nk, deduped)
        return out

    live_grouped = group(live_batches)
    replay_grouped = group(replay_batches)
    if set(live_grouped) != set(replay_grouped):
        raise ValueError(
            f"Table set mismatch: live={sorted(live_grouped)}, replay={sorted(replay_grouped)}"
        )

    summary: dict[str, dict[str, int]] = {}
    for fqn in sorted(live_grouped):
        nk, live_rows = live_grouped[fqn]
        _, replay_rows = replay_grouped[fqn]
        if len(live_rows) != len(replay_rows):
            raise ValueError(
                f"Row count mismatch for {fqn}: live={len(live_rows)}, replay={len(replay_rows)}"
            )
        live_keys = {_normalize_key_tuple(row, nk) for row in live_rows} if nk else set()
        replay_keys = {_normalize_key_tuple(row, nk) for row in replay_rows} if nk else set()
        if live_keys != replay_keys:
            raise ValueError(
                f"Natural key mismatch for {fqn}: "
                f"missing={len(live_keys - replay_keys)}, extra={len(replay_keys - live_keys)}"
            )
        summary[fqn] = {"count": len(replay_rows), "natural_keys": len(replay_keys)}
    return summary
