"""Serialized single-writer incremental pipeline for iceberg.identity.* (P4b #2888).

Orchestrates:
  1. Single-writer flock + Iceberg maintenance blackout check + Silver rebuild lock check.
  2. Staging DuckDB copy (or hydration from Iceberg) with DuckDB memory/threads/spill budget.
  3. Input completeness guard (> max_row_drop_share aborts before any mutation or publish).
  4. Incremental resolution callback + disappeared source_id -> stale (never deletes entities).
  5. Idempotent manual_override enforcement (model cannot overwrite human decisions).
  6. Circuit breaker + Trino views invariant verification on staging DB before commit.
  7. Atomic publish via IdentityIcebergWriter (0 changes & 0 snapshots on identical replay).
  8. Atomic DuckDB state swap + raw human-decision JSONL archive + monitoring report.
"""

from __future__ import annotations

import fcntl
import os
import shutil
from dataclasses import dataclass
from datetime import datetime, time as dt_time, timezone
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, Sequence

from ulid import ULID

from identity.lifecycle import (
    CircuitBreakerReport,
    _next_monotonic_ts,
    enforce_manual_overrides,
    evaluate_run_circuit_breaker,
)
from identity.monitoring import compute_monitoring_report, save_monitoring_report
from identity.review_cli import export_human_decisions_archive
from identity.schemas import IDENTITY_TABLES
from identity.snapshot import (
    InputSliceManifest,
    TableSliceEntry,
    check_silver_rebuild_lock,
    record_manifest,
    verify_input_completeness,
)
from identity.store import IdentityStore, compute_full_store_fingerprint
from identity.views import apply_trino_views_duckdb, verify_trino_views_invariants
from identity.writer import IdentityIcebergWriter, PublishSummary

# Aligned with dags/utils/silver_core_runner.py maintenance windows (read-only constants).
DAILY_BLACKOUT_START_UTC = dt_time(2, 45)
DAILY_BLACKOUT_END_UTC = dt_time(5, 0)
WEEKLY_BLACKOUT_WEEKDAY = 6  # Sunday
WEEKLY_BLACKOUT_START_UTC = dt_time(19, 15)
WEEKLY_BLACKOUT_END_UTC = dt_time(22, 30)


class ConcurrentWriterError(RuntimeError):
    """Raised when another identity single-writer process already holds the lock."""


class MaintenanceWindowError(RuntimeError):
    """Raised when the pipeline is invoked during an Iceberg maintenance blackout."""


class SingleWriterLock:
    """Non-blocking flock ensuring only one identity writer runs at a time."""

    def __init__(self, lock_path: Path) -> None:
        self.lock_path = Path(lock_path)
        self._fd: int | None = None

    def __enter__(self) -> "SingleWriterLock":
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(str(self.lock_path), os.O_CREAT | os.O_RDWR, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            os.close(fd)
            raise ConcurrentWriterError(
                f"Another identity writer holds lock {self.lock_path}"
            ) from exc
        self._fd = fd
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        if self._fd is not None:
            try:
                fcntl.flock(self._fd, fcntl.LOCK_UN)
            finally:
                os.close(self._fd)
                self._fd = None


def check_maintenance_window(now_utc: datetime | None = None) -> None:
    """Refuse to start during daily (02:45-05:00 UTC) or Sunday (19:15-22:30 UTC) blackouts."""
    now = now_utc or datetime.now(timezone.utc)
    if now.tzinfo is None:
        raise ValueError("now_utc must be timezone-aware")
    utc = now.astimezone(timezone.utc)
    t = utc.time()
    if DAILY_BLACKOUT_START_UTC <= t < DAILY_BLACKOUT_END_UTC:
        raise MaintenanceWindowError(
            "Identity pipeline blocked during daily maintenance window 02:45-05:00 UTC"
        )
    if utc.weekday() == WEEKLY_BLACKOUT_WEEKDAY and WEEKLY_BLACKOUT_START_UTC <= t < WEEKLY_BLACKOUT_END_UTC:
        raise MaintenanceWindowError(
            "Identity pipeline blocked during weekly maintenance window Sun 19:15-22:30 UTC"
        )


@dataclass(frozen=True)
class IncrementalPipelineConfig:
    state_db_path: Path
    spill_dir: Path
    human_backup_dir: Path
    monitoring_out_path: Path | None = None
    stability_snapshot_path: Path | None = None
    lock_path: Path | None = None
    policy_version: str = "2026-12-26.1"
    algorithm_version: str = "identity-p4b-0.4.0"
    memory_limit: str = "4GB"
    threads: int = 4
    max_row_drop_share: float = 0.05
    max_existing_merge_share: float = 0.005
    max_upgrade_merge_share: float = 0.02
    enforce_window: bool = False
    mark_missing_stale: bool = True


@dataclass(frozen=True)
class PipelineRunResult:
    run_id: str
    identity_version: str
    zero_diff: bool
    store_diff: dict[str, int]
    staled_missing_refs: int
    overrides_reapplied: int
    input_manifest_changed: bool
    circuit_breaker: CircuitBreakerReport
    view_invariants: dict[str, Any]
    publish_summary: PublishSummary | None
    monitoring: dict[str, Any]
    human_backup_manifest: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "identity_version": self.identity_version,
            "zero_diff": self.zero_diff,
            "store_diff": self.store_diff,
            "staled_missing_refs": self.staled_missing_refs,
            "overrides_reapplied": self.overrides_reapplied,
            "input_manifest_changed": self.input_manifest_changed,
            "circuit_breaker": self.circuit_breaker.to_dict(),
            "view_invariants": self.view_invariants,
            "publish_summary": self.publish_summary.to_dict() if self.publish_summary else None,
            "monitoring": self.monitoring,
            "human_backup_files": self.human_backup_manifest.get("files", {}),
        }


def _read_latest_store_input_manifest(store: IdentityStore) -> dict[str, TableSliceEntry]:
    rows = store.con.execute(
        """
        SELECT identity_version, table_name, snapshot_id, row_count, key_hash, parquet_path,
               created_at, manifest_id
        FROM identity_manifest
        WHERE table_role = 'input_silver'
        ORDER BY created_at ASC, manifest_id ASC
        """
    ).fetchall()
    if not rows:
        return {}
    latest_ver = str(rows[-1][0])
    out: dict[str, TableSliceEntry] = {}
    for r in rows:
        if str(r[0]) != latest_ver:
            continue
        tname = str(r[1])
        out[tname] = TableSliceEntry(
            table_name=tname,
            snapshot_id=str(r[2]) if r[2] is not None else None,
            row_count=int(r[3]),
            key_hash=str(r[4]),
            parquet_path=str(r[5]) if r[5] is not None else None,
        )
    return out


def _latest_store_algorithm_version(store: IdentityStore) -> str | None:
    row = store.con.execute(
        """
        SELECT algorithm_version
        FROM identity_manifest
        WHERE table_role = 'input_silver'
        ORDER BY created_at DESC, manifest_id DESC
        LIMIT 1
        """
    ).fetchone()
    return str(row[0]) if row and row[0] is not None else None


def _input_manifest_differs(
    prev: Mapping[str, TableSliceEntry],
    curr: InputSliceManifest,
    *,
    prev_algorithm_version: str | None = None,
) -> bool:
    if prev_algorithm_version is not None and prev_algorithm_version != curr.algorithm_version:
        return True
    if set(prev.keys()) != set(curr.tables.keys()):
        return True
    for name, c in curr.tables.items():
        p = prev[name]
        if (p.snapshot_id, p.row_count, p.key_hash) != (c.snapshot_id, c.row_count, c.key_hash):
            return True
    return False


def _mark_missing_refs_stale(
    store: IdentityStore,
    *,
    run_id: str,
    covered_namespaces_keys: Mapping[tuple[str, str, str], set[str]],
    policy_version: str,
    algorithm_version: str,
) -> int:
    """Mark active source_ids absent from covered namespaces as status='stale' (never delete)."""
    if not covered_namespaces_keys:
        return 0
    latest_rows = store.con.execute(
        """
        SELECT source_system, source_id_type, source_scope, source_id,
               assertion_id, entity_id, entity_type, status
        FROM (
            SELECT *,
                   ROW_NUMBER() OVER (
                       PARTITION BY source_system, source_id_type, source_scope, source_id
                       ORDER BY asserted_at DESC, assertion_id DESC
                   ) AS rn
            FROM source_ref_assertion
        )
        WHERE rn = 1 AND status = 'active'
        ORDER BY source_system, source_id_type, source_scope, source_id
        """
    ).fetchall()

    staled = 0
    for r in latest_rows:
        src_sys, src_type, src_scope, src_id = str(r[0]), str(r[1]), str(r[2]), str(r[3])
        ns = (src_sys, src_type, src_scope)
        if ns not in covered_namespaces_keys:
            continue
        if src_id in covered_namespaces_keys[ns]:
            continue
        from identity.ids import SourceRefKey

        key = SourceRefKey(src_sys, src_type, src_scope, src_id)
        target_eid = store.resolve_redirect(str(r[5]))
        ts = _next_monotonic_ts(
            store,
            "source_ref_assertion",
            "asserted_at",
            "source_system = ? AND source_id_type = ? AND source_scope = ? AND source_id = ?",
            [src_sys, src_type, src_scope, src_id],
        )
        dec_id = store._append_decision(
            action="mark_stale",
            entity_type=str(r[6]),
            reason_code="source_id_missing_in_snapshot",
            policy_version=policy_version,
            algorithm_version=algorithm_version,
            run_id=run_id,
            subject_entity_id=target_eid,
            key=key,
            decided_at=ts,
        )
        store._append_assertion(
            key=key,
            entity_id=target_eid,
            entity_type=str(r[6]),
            status="stale",
            confidence_tier="D",
            link_method="missing_in_snapshot",
            calibrated_probability=None,
            decision_id=dec_id,
            supersedes_assertion_id=str(r[4]),
            run_id=run_id,
            asserted_at=ts,
        )
        staled += 1
    return staled


def run_incremental_pipeline(
    config: IncrementalPipelineConfig,
    *,
    run_id: str,
    identity_version: str,
    input_manifest: InputSliceManifest,
    resolve_fn: Callable[[IdentityStore, str], Any],
    active_silver_rebuilds: Mapping[str, bool] | None = None,
    covered_sources: Iterable[str] = (),
    covered_namespaces_keys: Mapping[tuple[str, str, str], set[str]] | None = None,
    iceberg_writer: IdentityIcebergWriter | None = None,
    extra_veto_counts_fn: Callable[[IdentityStore, str], tuple[int, int]] | None = None,
    now_utc: datetime | None = None,
) -> PipelineRunResult:
    """Execute one serialized, fail-closed incremental identity pipeline run."""
    lock_path = config.lock_path or config.state_db_path.with_suffix(".writer.lock")

    with SingleWriterLock(lock_path):
        if config.enforce_window:
            check_maintenance_window(now_utc)
        if covered_sources:
            check_silver_rebuild_lock(covered_sources, active_silver_rebuilds or {})

        config.state_db_path.parent.mkdir(parents=True, exist_ok=True)
        staging_db = config.state_db_path.with_name(
            f".{config.state_db_path.stem}.staging.{str(ULID()).lower()}.duckdb"
        )
        had_live_state = config.state_db_path.is_file()
        if had_live_state:
            shutil.copy2(config.state_db_path, staging_db)

        try:
            with IdentityStore(
                db_path=staging_db,
                memory_limit=config.memory_limit,
                threads=config.threads,
                spill_dir=config.spill_dir,
                circuit_breaker_max_merge_share=1.0,  # run-level breaker evaluates strictly before publish
            ) as store:
                # Hydrate from Iceberg when local DuckDB bootstrap file does not exist yet.
                if not had_live_state and iceberg_writer is not None:
                    iceberg_writer.hydrate_store(store)

                prev_manifest = _read_latest_store_input_manifest(store)
                if not prev_manifest and iceberg_writer is not None:
                    prev_manifest = iceberg_writer.read_latest_input_manifest()

                if prev_manifest:
                    verify_input_completeness(
                        prev_manifest,
                        input_manifest.tables,
                        max_drop_share=config.max_row_drop_share,
                    )
                prev_algo = _latest_store_algorithm_version(store)
                input_changed = _input_manifest_differs(
                    prev_manifest,
                    input_manifest,
                    prev_algorithm_version=prev_algo,
                )
                is_algo_upgrade = (
                    prev_algo is not None and prev_algo != input_manifest.algorithm_version
                )
                effective_max_merge_share = (
                    max(config.max_existing_merge_share, config.max_upgrade_merge_share)
                    if is_algo_upgrade
                    else config.max_existing_merge_share
                )

                pre_fp = compute_full_store_fingerprint(store)
                pre_existing_active = int(
                    store.con.execute(
                        "SELECT COUNT(*) FROM entity WHERE status IN ('active', 'provisional')"
                    ).fetchone()[0]
                )

                resolve_fn(store, run_id)
                store.trim_memory()

                staled_count = 0
                if config.mark_missing_stale and covered_namespaces_keys:
                    staled_count = _mark_missing_refs_stale(
                        store,
                        run_id=run_id,
                        covered_namespaces_keys=covered_namespaces_keys,
                        policy_version=config.policy_version,
                        algorithm_version=config.algorithm_version,
                    )

                ovr_res = enforce_manual_overrides(
                    store,
                    run_id=run_id,
                    policy_version=config.policy_version,
                    algorithm_version=config.algorithm_version,
                )

                cannot_link_v = 0
                dob_conflict_v = 0
                if extra_veto_counts_fn is not None:
                    cannot_link_v, dob_conflict_v = extra_veto_counts_fn(store, run_id)

                cb_report = evaluate_run_circuit_breaker(
                    store,
                    run_id,
                    pre_existing_active_entities=pre_existing_active,
                    max_existing_merge_share=effective_max_merge_share,
                    cannot_link_violations=cannot_link_v,
                    dob_conflict_violations=dob_conflict_v,
                    raise_on_trip=True,
                )

                apply_trino_views_duckdb(store.con)
                view_inv = verify_trino_views_invariants(store.con)
                if not view_inv["all_ok"]:
                    raise RuntimeError(f"Identity view invariant check failed: {view_inv}")

                post_fp = compute_full_store_fingerprint(store)
                store_diff = {
                    t: post_fp[t] - pre_fp[t]
                    for t in IDENTITY_TABLES
                    if t != "identity_manifest" and post_fp[t] != pre_fp[t]
                }
                zero_diff = (len(store_diff) == 0 and staled_count == 0 and ovr_res["reapplied"] == 0)

                publish_summary: PublishSummary | None = None
                if iceberg_writer is not None:
                    store.trim_memory()
                    publish_summary = iceberg_writer.publish_store(
                        store,
                        run_id=run_id,
                        identity_version=identity_version,
                        input_manifest=input_manifest,
                        policy_version=config.policy_version,
                        algorithm_version=config.algorithm_version,
                    )
                    zero_diff = (
                        zero_diff
                        and publish_summary.total_rows_written == 0
                        and publish_summary.snapshots_created == 0
                    )
                elif not zero_diff or input_changed:
                    record_manifest(store.con, input_manifest)

                # Always export human-decision backup and monitoring metrics on success.
                human_backup_manifest = export_human_decisions_archive(store, config.human_backup_dir)
                monitoring = compute_monitoring_report(
                    store,
                    run_id=run_id,
                    pre_existing_active_entities=pre_existing_active,
                    prev_stability_snapshot=config.stability_snapshot_path,
                )
                if config.monitoring_out_path is not None:
                    save_monitoring_report(monitoring, config.monitoring_out_path)

            # Commit staging DuckDB atomically only if bootstrap or state/manifest changed.
            should_swap = (
                not had_live_state
                or not zero_diff
                or input_changed
                or (publish_summary is not None and publish_summary.snapshots_created > 0)
            )
            if should_swap:
                os.replace(staging_db, config.state_db_path)
            elif staging_db.exists():
                staging_db.unlink()

            return PipelineRunResult(
                run_id=run_id,
                identity_version=identity_version,
                zero_diff=zero_diff,
                store_diff=store_diff,
                staled_missing_refs=staled_count,
                overrides_reapplied=ovr_res["reapplied"],
                input_manifest_changed=input_changed,
                circuit_breaker=cb_report,
                view_invariants=view_inv,
                publish_summary=publish_summary,
                monitoring=monitoring,
                human_backup_manifest=human_backup_manifest,
            )
        except Exception:
            if staging_db.exists():
                staging_db.unlink()
            raise
