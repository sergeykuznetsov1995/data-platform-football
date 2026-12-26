"""Atomic checkpoint persistence for resumable SoFIFA v2 collection."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence

from scrapers.base.atomic_state import atomic_write_json
from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter
from scrapers.base.raw_pipeline import (
    ItemOutcome,
    PipelineReport,
    PlanItem,
    RawStoreProtocol,
    ReplayEntry,
    ReplayParserProtocol,
    TransportProtocol,
    run_collect,
)
from scrapers.base.safe_raw import safe_join_under, validate_path_segment


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


@dataclass
class CheckpointRecord:
    """In-memory snapshot of a run checkpoint."""

    run_id: str
    roster_id: str
    completed: dict[str, tuple[str, ...]] = field(default_factory=dict)
    completed_items: dict[str, dict[str, Any]] = field(default_factory=dict)
    failed: dict[str, str] = field(default_factory=dict)
    updated_at: str = field(default_factory=_utc_now_iso)

    @property
    def completed_count(self) -> int:
        return len(self.completed)

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "roster_id": self.roster_id,
            "completed_count": self.completed_count,
            "completed": {k: list(v) for k, v in sorted(self.completed.items())},
            "completed_items": {k: dict(v) for k, v in sorted(self.completed_items.items())},
            "failed": dict(sorted(self.failed.items())),
            "updated_at": self.updated_at,
        }


class SoFIFACheckpointStore:
    """Atomic JSON checkpoint store keyed by (run_id, roster_id)."""

    def __init__(
        self,
        root: str | Path,
        *,
        run_id: str,
        roster_id: str,
        flush_every: int = 1,
    ) -> None:
        if isinstance(flush_every, bool) or int(flush_every) < 1:
            raise ValueError("flush_every must be >= 1")
        self.root = Path(root).resolve()
        self.root.mkdir(parents=True, exist_ok=True)
        self.run_id = validate_path_segment(str(run_id).strip(), name="run_id")
        self.roster_id = validate_path_segment(str(roster_id).strip(), name="roster_id")
        self.flush_every = int(flush_every)
        self.path = safe_join_under(self.root, self.roster_id, f"{self.run_id}.json")
        self._dirty_ops = 0
        self._record = self._load_or_init()

    def _load_or_init(self) -> CheckpointRecord:
        if not self.path.exists():
            return CheckpointRecord(run_id=self.run_id, roster_id=self.roster_id)
        payload = json.loads(self.path.read_text(encoding="utf-8"))
        completed = {
            str(k): tuple(str(cid) for cid in v)
            for k, v in dict(payload.get("completed") or {}).items()
        }
        completed_items = {
            str(k): dict(v)
            for k, v in dict(payload.get("completed_items") or {}).items()
        }
        failed = {str(k): str(v) for k, v in dict(payload.get("failed") or {}).items()}
        return CheckpointRecord(
            run_id=str(payload.get("run_id") or self.run_id),
            roster_id=str(payload.get("roster_id") or self.roster_id),
            completed=completed,
            completed_items=completed_items,
            failed=failed,
            updated_at=str(payload.get("updated_at") or _utc_now_iso()),
        )

    @property
    def record(self) -> CheckpointRecord:
        return self._record

    def completed_item_ids(self) -> frozenset[str]:
        return frozenset(self._record.completed.keys())

    def is_completed(self, item_id: str) -> bool:
        return item_id in self._record.completed

    def save(self) -> Path:
        self._record.updated_at = _utc_now_iso()
        atomic_write_json(self.path, self._record.to_dict())
        self._dirty_ops = 0
        return self.path

    def flush(self) -> Path | None:
        if self._dirty_ops <= 0:
            return None
        return self.save()

    def mark_completed(self, item: PlanItem, capture_ids: Sequence[str]) -> None:
        ids = tuple(str(cid) for cid in capture_ids)
        self._record.completed[item.item_id] = ids
        self._record.completed_items[item.item_id] = {
            "item_id": item.item_id,
            "endpoint": item.endpoint,
            "url": item.url,
            "scope": dict(item.scope),
            "metadata": dict(item.metadata),
        }
        self._record.failed.pop(item.item_id, None)
        self._dirty_ops += 1
        if self._dirty_ops >= self.flush_every:
            self.save()

    def mark_failed(self, item_id: str, error: str) -> None:
        self._record.failed[item_id] = str(error)
        self._dirty_ops += 1
        self.save()

    def to_replay_entries(self) -> tuple[ReplayEntry, ...]:
        entries: list[ReplayEntry] = []
        for item_id in sorted(self._record.completed):
            meta = self._record.completed_items.get(item_id)
            if not meta:
                continue
            item = PlanItem(
                item_id=str(meta["item_id"]),
                endpoint=str(meta["endpoint"]),
                url=str(meta["url"]),
                scope=dict(meta.get("scope") or {}),
                metadata=dict(meta.get("metadata") or {}),
            )
            entries.append(
                ReplayEntry(item=item, capture_ids=self._record.completed[item_id])
            )
        return tuple(entries)


def run_collect_with_checkpoints(
    plan: Sequence[PlanItem],
    *,
    checkpoint_store: SoFIFACheckpointStore,
    transport: TransportProtocol,
    raw_store: RawStoreProtocol,
    parser: ReplayParserProtocol,
    writer: PyIcebergBronzeWriter,
    write_lock: Callable[[], Any] | None = None,
    report_path: str | Path | None = None,
) -> PipelineReport:
    """Run raw-first collection item-by-item, skipping completed checkpointed items."""
    item_by_id = {item.item_id: item for item in plan}
    pending = [item for item in plan if not checkpoint_store.is_completed(item.item_id)]

    all_outcomes: list[ItemOutcome] = []
    fetched = 0
    raw_saved = 0
    parsed = 0
    committed_tables = 0
    skipped_tables = 0
    failed = 0

    try:
        for item in pending:
            sub_report = run_collect(
                (item,),
                transport=transport,
                raw_store=raw_store,
                parser=parser,
                writer=writer,
                write_lock=write_lock,
            )
            fetched += sub_report.fetched
            raw_saved += sub_report.raw_saved
            parsed += sub_report.parsed
            committed_tables += sub_report.committed_tables
            skipped_tables += sub_report.skipped_idempotent_tables
            failed += sub_report.failed
            all_outcomes.extend(sub_report.items)

            for outcome in sub_report.items:
                if outcome.status in {"committed", "skipped_idempotent"}:
                    checkpoint_store.mark_completed(item_by_id[outcome.item_id], outcome.capture_ids)
                else:
                    checkpoint_store.mark_failed(outcome.item_id, outcome.error or outcome.status)
    finally:
        checkpoint_store.flush()

    report = PipelineReport(
        mode="collect",
        planned=len(pending),
        fetched=fetched,
        raw_saved=raw_saved,
        parsed=parsed,
        committed_tables=committed_tables,
        skipped_idempotent_tables=skipped_tables,
        failed=failed,
        items=tuple(all_outcomes),
    )
    if report_path is not None:
        atomic_write_json(report_path, report.to_dict())
    return report
