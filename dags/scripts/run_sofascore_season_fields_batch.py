#!/usr/bin/env python3
"""Batched season-fields capture & single-lock publication for SofaScore (#2728).

Captures the 4 normalized season-field endpoints per due scope into the durable
raw store without holding ``bronze_writer_lock``, then acquires
``bronze_writer_lock`` ONCE and commits all succeeded scopes together via
multi-scope PyIceberg ``commit_upsert_scopes`` / ``_commit_replace_scopes``
(at most 1 snapshot per table instead of N scopes x 5 overwrites).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import sys
import time
from contextlib import contextmanager
from datetime import datetime, timezone
import importlib
from pathlib import Path
from typing import Any, Iterable, Iterator, Mapping, Optional, Sequence

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "dags") not in sys.path:
    sys.path.insert(0, str(ROOT / "dags"))

from dags.scripts.prepare_sofascore_workload import (  # noqa: E402
    CompetitionSeason,
    prepare_workload_plan,
)
from dags.scripts.run_sofascore_scope_cycle import (  # noqa: E402
    SCOPE_DEADLINE_ENV,
    _atomic_json,
    _phase_report,
    load_exact_scope,
    render_scope_overlays,
    run_scope_bronze_dq,
)
from dags.scripts.run_sofascore_scraper import (  # noqa: E402
    REPLACE_GUARD_MARKER,
    main as run_capture,
)
from scrapers.base.pyiceberg_writer import (  # noqa: E402
    _normalize_scalar,
    _or_expressions,
    scope_filter_expression,
)
from scrapers.sofascore import trino_accounting  # noqa: E402
from scrapers.sofascore.iceberg_writer import SofaScoreIcebergWriter  # noqa: E402
from scrapers.sofascore.manifest import (  # noqa: E402
    EndpointManifest,
    ManifestKey,
    ManifestStore,
)
from scrapers.sofascore.pipeline import build_manifest_store  # noqa: E402
from scrapers.sofascore.writer_lock import (  # noqa: E402
    optional_manifest_writer_lock,
    scoped_bronze_writer_lock,
)


def _season_writer_lock():
    return scoped_bronze_writer_lock("season")

logger = logging.getLogger(__name__)


class _ScopedStagingManifestStore(ManifestStore):
    """In-memory scope manifest overlay that stages dirty records for one batch flush."""

    def __init__(self, backing: ManifestStore) -> None:
        self._backing = backing
        self._records: dict[ManifestKey, EndpointManifest] = {}
        self._loaded_scopes: set[tuple[str, str]] = set()
        self.dirty_records: dict[ManifestKey, EndpointManifest] = {}

    def _ensure_scope(
        self, source_tournament_id: str | int, source_season_id: str | int
    ) -> tuple[str, str]:
        scope = (str(source_tournament_id).strip(), str(source_season_id).strip())
        if scope not in self._loaded_scopes:
            for rec in self._backing.list_for_scope(*scope):
                if rec.key not in self.dirty_records:
                    self._records[rec.key] = rec
            self._loaded_scopes.add(scope)
        return scope

    def preload_scope(
        self, source_tournament_id: str | int, source_season_id: str | int
    ) -> int:
        scope = self._ensure_scope(source_tournament_id, source_season_id)
        return sum(1 for k in self._records if k.as_tuple()[:2] == scope)

    def refresh_scope(
        self, source_tournament_id: str | int, source_season_id: str | int
    ) -> int:
        scope = (str(source_tournament_id).strip(), str(source_season_id).strip())
        refresh = getattr(self._backing, "refresh_scope", None)
        if callable(refresh):
            refresh(*scope)
        self._loaded_scopes.discard(scope)
        for k in [k for k in self._records if k.as_tuple()[:2] == scope and k not in self.dirty_records]:
            del self._records[k]
        return self.preload_scope(*scope)

    def list_for_scope(
        self, source_tournament_id: str | int, source_season_id: str | int
    ) -> list[EndpointManifest]:
        scope = self._ensure_scope(source_tournament_id, source_season_id)
        return [r for k, r in self._records.items() if k.as_tuple()[:2] == scope]

    def get(self, key: ManifestKey) -> Optional[EndpointManifest]:
        self._ensure_scope(key.source_tournament_id, key.source_season_id)
        return self._records.get(key)

    def upsert(self, record: EndpointManifest) -> None:
        self._records[record.key] = record
        self.dirty_records[record.key] = record

    def upsert_many(self, records: Iterable[EndpointManifest]) -> None:
        for record in records:
            self.upsert(record)

    def list_for_run(self, run_id: str) -> list[EndpointManifest]:
        target = str(run_id).strip()
        return [r for r in self._records.values() if r.run_id == target]

    def flush(self) -> None:
        # Staged in memory until batch commit under bronze_writer_lock.
        return None


def _unwrap_manifest_store(store: ManifestStore) -> ManifestStore:
    inner = getattr(store, "inner", None)
    if inner is not None and hasattr(inner, "get") and hasattr(inner, "upsert"):
        return inner
    return store


def _build_outcome_from_result(
    env: Mapping[str, str],
    result: Mapping[str, Any],
    *,
    exit_code: Optional[int],
    elapsed_s: float,
    stderr_tail: Optional[list[str]] = None,
) -> dict[str, Any]:
    outcome: dict[str, Any] = {
        "scope_key": env["SOFASCORE_SCOPE_KEY"],
        "run_id": env["SOFASCORE_SCOPE_RUN_ID"],
        "exit_code": exit_code,
        "elapsed_s": round(elapsed_s, 1),
    }
    for field in ("status", "errors", "bytes"):
        if field in result:
            outcome[field] = result[field]
    phases = result.get("phases") or []
    if phases and isinstance(phases[0], Mapping):
        for field in (
            "league_table_rows",
            "rounds_rows",
            "cup_trees_rows",
            "participants_rows",
            "source_request_count",
        ):
            if field in phases[0]:
                outcome[field] = phases[0][field]
    if exit_code != 0 and stderr_tail:
        outcome["stderr_tail"] = stderr_tail[-5:]
    return outcome


def _persist_scope_result(output_path: Path, result: dict[str, Any]) -> None:
    _atomic_json(output_path, result)
    directory = os.environ.get("SOFASCORE_REFRESH_EVIDENCE_DIR", "").strip()
    if directory:
        from scrapers.sofascore.refresh_evidence import write_immutable

        attempt = hashlib.sha256(
            (str(result.get("run_id")) + str(result.get("started_at"))).encode()
        ).hexdigest()[:24]
        write_immutable(Path(directory) / "scope-attempts" / f"{attempt}.json", result)


@contextmanager
def _bind_scope_overlays(paths: Any) -> Iterator[None]:
    """Rebind import-time medallion_config and SofaScoreCatalog globals for one scope overlay."""
    from scrapers.sofascore import scraper as scraper_module
    from scrapers.sofascore.catalog import SofaScoreCatalog

    med_modules: list[tuple[Any, Any]] = []
    for mod_name in ("dags.utils.medallion_config", "utils.medallion_config"):
        try:
            mod = importlib.import_module(mod_name)
        except ImportError:
            continue
        if all(mod is not existing for existing, _ in med_modules):
            med_modules.append((mod, getattr(mod, "CONFIG_DIR", None)))

    prev_catalog = scraper_module._SOFASCORE_CATALOG
    prev_tmap = dict(scraper_module.SOFASCORE_TOURNAMENT_MAP)
    prev_smap = dict(scraper_module.SOFASCORE_TOURNAMENT_SLUG)
    medallion_dir = Path(paths.competitions_path).parent

    try:
        for mod, _ in med_modules:
            mod.CONFIG_DIR = medallion_dir
            reset = getattr(mod, "reset_cache", None)
            if callable(reset):
                reset()
        try:
            overlay_catalog = SofaScoreCatalog.load(paths.registry_path)
        except Exception:
            overlay_catalog = None
        if overlay_catalog is not None:
            scraper_module._SOFASCORE_CATALOG = overlay_catalog
            scraper_module.SOFASCORE_TOURNAMENT_MAP.clear()
            scraper_module.SOFASCORE_TOURNAMENT_MAP.update(
                overlay_catalog.tournament_map(enabled_only=False)
            )
            scraper_module.SOFASCORE_TOURNAMENT_SLUG.clear()
            scraper_module.SOFASCORE_TOURNAMENT_SLUG.update(
                overlay_catalog.slug_map(enabled_only=False)
            )
        yield
    finally:
        for mod, prev_dir in med_modules:
            if prev_dir is not None:
                mod.CONFIG_DIR = prev_dir
            reset = getattr(mod, "reset_cache", None)
            if callable(reset):
                reset()
        scraper_module._SOFASCORE_CATALOG = prev_catalog
        scraper_module.SOFASCORE_TOURNAMENT_MAP.clear()
        scraper_module.SOFASCORE_TOURNAMENT_MAP.update(prev_tmap)
        scraper_module.SOFASCORE_TOURNAMENT_SLUG.clear()
        scraper_module.SOFASCORE_TOURNAMENT_SLUG.update(prev_smap)


def _summarize_bronze_dq_failure(report: Any) -> str:
    details: list[str] = []
    if isinstance(report, Mapping):
        for key in ("violations", "errors"):
            for item in report.get(key) or []:
                if isinstance(item, Mapping):
                    details.append(
                        f"{item.get('check') or item.get('table') or key}: "
                        f"{item.get('message') or item.get('detail') or item}"
                    )
                else:
                    details.append(str(item))
    if details:
        return "; ".join(details[:5])
    if isinstance(report, Mapping):
        return f"status={report.get('status')!r}"
    return f"unexpected report {type(report).__name__}"


def _isolate_replace_guard_failures(
    writer: SofaScoreIcebergWriter,
    staged: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], list[tuple[dict[str, Any], str]]]:
    """Pre-check replace_partitions min_replace_ratio per scope so one bad scope cannot fail the batch."""
    from pyiceberg.exceptions import NoSuchTableError
    from scrapers.sofascore.iceberg_writer import _is_null_like, _normalize_compare_value

    if not writer.uses_pyiceberg(database="bronze", table="sofascore_rounds"):
        return staged, []

    rejected_indices: dict[int, str] = {}
    seen_table_scopes: set[tuple[str, str, tuple[Any, ...]]] = set()
    replace_checks: list[tuple[int, dict[str, Any], dict[str, Any]]] = []
    for idx, item in enumerate(staged):
        for w in item["writes"]:
            if w.get("replace_partitions") and w.get("min_replace_ratio") is not None:
                df: pd.DataFrame = w["df"]
                pcols = tuple(w["replace_partitions"])
                sf = {col: str(df.iloc[0][col]) for col in pcols}
                dedup_key = (
                    str(w["database"]),
                    str(w["table"]),
                    tuple(_normalize_scalar(sf[c]) for c in pcols),
                )
                if dedup_key in seen_table_scopes:
                    rejected_indices[idx] = (
                        f"{REPLACE_GUARD_MARKER}: duplicate replace_partitions scope {sf} "
                        f"for iceberg.{w['database']}.{w['table']}"
                    )
                    continue
                seen_table_scopes.add(dedup_key)
                replace_checks.append((idx, w, sf))

    if not replace_checks and not rejected_indices:
        return staged, []

    pywriter = writer._get_pyiceberg_writer()
    by_table: dict[
        tuple[str, str, tuple[str, ...]],
        list[tuple[int, dict[str, Any], dict[str, Any]]],
    ] = {}
    for idx, w, sf in replace_checks:
        if idx in rejected_indices:
            continue
        key = (w["database"], w["table"], tuple(w["replace_partitions"]))
        by_table.setdefault(key, []).append((idx, w, sf))

    for (database, table, pcols), entries in by_table.items():
        try:
            target = pywriter.load_table(database, table)
        except NoSuchTableError:
            continue
        guard_keys = {
            str(w["replace_guard_key"])
            for _, w, _ in entries
            if w.get("replace_guard_key") is not None
        }
        select_cols = tuple(dict.fromkeys((*pcols, *sorted(guard_keys))))
        or_expr = _or_expressions([scope_filter_expression(sf) for _, _, sf in entries])
        existing_arrow = target.scan(
            row_filter=or_expr, selected_fields=select_cols
        ).to_arrow()
        counts_by_scope: dict[tuple[Any, ...], int] = {}
        distinct_by_scope_key: dict[tuple[tuple[Any, ...], str], set[Any]] = {}
        if existing_arrow.num_rows > 0:
            cols = {c: existing_arrow[c].to_pylist() for c in select_cols}
            for r_i in range(existing_arrow.num_rows):
                sk = tuple(_normalize_scalar(cols[c][r_i]) for c in pcols)
                counts_by_scope[sk] = counts_by_scope.get(sk, 0) + 1
                for gk in guard_keys:
                    val = cols[gk][r_i]
                    if not _is_null_like(val):
                        distinct_by_scope_key.setdefault((sk, gk), set()).add(
                            _normalize_compare_value(val)
                        )

        for idx, w, sf in entries:
            sk = tuple(_normalize_scalar(sf[c]) for c in pcols)
            ratio = float(w["min_replace_ratio"])
            gk = w.get("replace_guard_key")
            if gk is not None:
                ext_vals = distinct_by_scope_key.get((sk, str(gk)), set())
                ext_cnt = len(ext_vals)
                new_cnt = len(
                    {
                        _normalize_compare_value(v)
                        for v in w["df"][str(gk)].tolist()
                        if not _is_null_like(v)
                    }
                )
            else:
                ext_cnt = counts_by_scope.get(sk, 0)
                new_cnt = len(w["df"])
            if ext_cnt > 0 and new_cnt < ratio * ext_cnt:
                rejected_indices[idx] = (
                    f"{REPLACE_GUARD_MARKER}: iceberg.{database}.{table}: "
                    f"replacement has {new_cnt} rows < {ratio:.0%} of existing {ext_cnt} rows "
                    f"for scope {sf}"
                )

    valid = [item for idx, item in enumerate(staged) if idx not in rejected_indices]
    rejected = [(staged[idx], reason) for idx, reason in sorted(rejected_indices.items())]
    return valid, rejected


def execute_season_fields_batch(
    envs: Sequence[Mapping[str, str]],
    *,
    deadline_epoch: float,
    commit_deadline_epoch: Optional[float] = None,
    manifest_store: Optional[ManifestStore] = None,
    iceberg_writer: Optional[SofaScoreIcebergWriter] = None,
    lock_factory=_season_writer_lock,
    dq_runner=run_scope_bronze_dq,
) -> dict[str, Any]:
    """Capture due season_fields scopes to raw, commit Bronze+manifest in one lock, then run Bronze DQ."""
    backing_store = _unwrap_manifest_store(
        manifest_store if manifest_store is not None else build_manifest_store("trino")
    )
    writer = iceberg_writer if iceberg_writer is not None else SofaScoreIcebergWriter()
    use_deferred = bool(
        writer.uses_pyiceberg(database="bronze", table="sofascore_rounds")
    )

    outcomes_by_idx: dict[int, dict[str, Any]] = {}
    staged: list[dict[str, Any]] = []
    stop_reason = "completed"

    saved_env_keys = (
        "SOFASCORE_REGISTRY_PATH",
        "MEDALLION_CONFIG_DIR",
        "SOFASCORE_RUN_ID",
        SCOPE_DEADLINE_ENV,
        "SOFASCORE_PROXY_CONTROL_URL",
        "SOFASCORE_RATE_LIMIT_PER_MINUTE",
        "AIRFLOW_CTX_DAG_ID",
        "AIRFLOW_CTX_TASK_ID",
    )

    for idx, env in enumerate(envs):
        if time.time() >= deadline_epoch:
            stop_reason = "time_budget"
            break

        scope_started = time.monotonic()
        started_iso = datetime.now(timezone.utc).isoformat()
        output_dir = Path(env["SOFASCORE_SCOPE_OUTPUT_DIR"]).resolve()
        output_path = Path(env["SOFASCORE_SCOPE_RESULT_PATH"]).resolve()
        output_dir.mkdir(parents=True, exist_ok=True)
        timeout_s = max(60, int(env.get("SOFASCORE_SCOPE_TIMEOUT_S", "600")))
        scope_deadline = time.time() + float(timeout_s)
        if commit_deadline_epoch is not None:
            scope_deadline = min(scope_deadline, float(commit_deadline_epoch))

        previous_env = {k: os.environ.get(k) for k in (*saved_env_keys, *env.keys())}
        result: dict[str, Any] = {
            "status": "running",
            "phases": [],
            "errors": [],
            "started_at": started_iso,
        }

        try:
            for k, v in env.items():
                os.environ[k] = str(v)
            os.environ["AIRFLOW_CTX_DAG_ID"] = "dag_refresh_sofascore_all_mens"
            os.environ["AIRFLOW_CTX_TASK_ID"] = "refresh_season_fields"
            os.environ[SCOPE_DEADLINE_ENV] = str(scope_deadline)

            scope = load_exact_scope(
                env["SOFASCORE_CAMPAIGN_SNAPSHOT"],
                tournament_id=int(env["SOFASCORE_TOURNAMENT_ID"]),
                source_season_id=int(env["SOFASCORE_SOURCE_SEASON_ID"]),
                expected_snapshot_id=env["SOFASCORE_EXPECTED_SNAPSHOT_ID"],
                expected_campaign_id=env["SOFASCORE_EXPECTED_CAMPAIGN_ID"],
                allow_pending_season=True,
                registry_overlay=True,
            )
            paths = render_scope_overlays(scope, output_dir / "scope")
            run_id = env["SOFASCORE_SCOPE_RUN_ID"]
            scope.update(
                {
                    "run_id": run_id,
                    "raw_store_uri": env.get("SOFASCORE_RAW_STORE_URI"),
                    "manifest_backend": "trino",
                    "force_replace": False,
                    "season_evidence": "pages",
                    "dag_id": "dag_refresh_sofascore_all_mens",
                }
            )
            os.environ["SOFASCORE_REGISTRY_PATH"] = str(paths.registry_path)
            os.environ["MEDALLION_CONFIG_DIR"] = str(paths.competitions_path.parent)
            os.environ["SOFASCORE_RUN_ID"] = run_id

            result.update(
                {
                    "snapshot_id": scope["snapshot_id"],
                    "campaign_id": scope["campaign_id"],
                    "scope_digest": scope["scope_digest"],
                    "tournament_id": scope.get(
                        "tournament_id", int(env["SOFASCORE_TOURNAMENT_ID"])
                    ),
                    "source_season_id": scope.get(
                        "source_season_id", int(env["SOFASCORE_SOURCE_SEASON_ID"])
                    ),
                    "capture_key": scope["capture_key"],
                    "canonical_season": scope["canonical_season"],
                    "run_id": run_id,
                }
            )

            trino_accounting.reset()
            staging_store = (
                _ScopedStagingManifestStore(backing_store)
                if use_deferred
                else backing_store
            )
            with _bind_scope_overlays(paths):
                plan_path = prepare_workload_plan(
                    dag_id="dag_refresh_sofascore_all_mens",
                    base_run_id=run_id,
                    phase="season_fields",
                    competition_seasons=[
                        CompetitionSeason(
                            str(scope["capture_key"]), str(scope["canonical_season"])
                        )
                    ],
                    artifact_path=env["SOFASCORE_WORKLOAD_ARTIFACT"],
                    output_path=output_dir / "season_fields-plan.json",
                    raw_store_uri=scope.get("raw_store_uri"),
                    manifest_backend="trino",
                    manifest_store=staging_store,
                    force_replace=False,
                    allow_inactive_season=True,
                    season_freshness_key=None,
                    season_evidence="pages",
                    players_force=True,
                )

                report_path = output_dir / "season_fields.json"
                report_path.unlink(missing_ok=True)
                argv = [
                    "--entity",
                    "season_fields",
                    "--league",
                    str(scope["capture_key"]),
                    "--canonical-season",
                    str(scope["canonical_season"]),
                    "--allow-inactive-season",
                    "--manifest-backend",
                    "trino",
                    "--workload-plan",
                    str(plan_path),
                    "--output",
                    str(report_path),
                ]
                if scope.get("raw_store_uri"):
                    argv.extend(["--raw-store-uri", str(scope["raw_store_uri"])])

                scope_writes: list[dict[str, Any]] = []
                code = int(
                    run_capture(
                        argv,
                        manifest_store=staging_store,
                        deferred_writes=scope_writes if use_deferred else None,
                    )
                )
            report = _phase_report(report_path)
            report.setdefault("trino_queries", trino_accounting.snapshot())
            phase_status = "success" if code == 0 else "failed"
            if code == 0 and isinstance(report.get("partial"), dict):
                phase_status = "partial"
            phase_result = {
                "phase": "season_fields",
                "status": phase_status,
                "exit_code": code,
                "plan": str(plan_path),
                **report,
            }
            result["phases"].append(phase_result)
            for msg in phase_result.get("errors") or []:
                result["errors"].append(f"season_fields: {msg}")

            if phase_status != "success":
                result["status"] = "failed"
                result["elapsed_s"] = round(time.monotonic() - scope_started, 1)
                result["finished_at"] = datetime.now(timezone.utc).isoformat()
                result["bytes"] = int(phase_result.get("paid_proxy_bytes") or 0)
                _persist_scope_result(output_path, result)
                outcomes_by_idx[idx] = _build_outcome_from_result(
                    env,
                    result,
                    exit_code=code if code != 0 else 1,
                    elapsed_s=result["elapsed_s"],
                )
                continue

            staged.append(
                {
                    "idx": idx,
                    "env": env,
                    "scope": scope,
                    "result": result,
                    "output_path": output_path,
                    "scope_started": scope_started,
                    "writes": scope_writes,
                    "dirty_manifests": (
                        list(staging_store.dirty_records.values())
                        if isinstance(staging_store, _ScopedStagingManifestStore)
                        else []
                    ),
                }
            )
        except Exception as exc:
            result["status"] = "failed"
            result["errors"].append(f"{type(exc).__name__}: {exc}")
            result["elapsed_s"] = round(time.monotonic() - scope_started, 1)
            result["finished_at"] = datetime.now(timezone.utc).isoformat()
            result["bytes"] = 0
            _persist_scope_result(output_path, result)
            outcomes_by_idx[idx] = _build_outcome_from_result(
                env,
                result,
                exit_code=1,
                elapsed_s=result["elapsed_s"],
            )
        finally:
            for k, prev in previous_env.items():
                if prev is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = prev

    # Phase 2: Single atomic Bronze + manifest batch commit under ONE writer lock
    committed_items: list[dict[str, Any]] = []
    if staged:
        has_any_mutation = any(
            item["writes"] or item["dirty_manifests"] for item in staged
        )
        if has_any_mutation:
            prev_lock_deadline = os.environ.get(SCOPE_DEADLINE_ENV)
            if commit_deadline_epoch is not None:
                os.environ[SCOPE_DEADLINE_ENV] = str(float(commit_deadline_epoch))
            try:
                with lock_factory():
                    valid_staged, guard_rejected = _isolate_replace_guard_failures(
                        writer, staged
                    )
                    for bad_item, reason in guard_rejected:
                        res = bad_item["result"]
                        res["status"] = "failed"
                        res["errors"].append(f"season_fields: {reason}")
                        res["elapsed_s"] = round(
                            time.monotonic() - bad_item["scope_started"], 1
                        )
                        res["finished_at"] = datetime.now(timezone.utc).isoformat()
                        res["bytes"] = sum(
                            int(p.get("paid_proxy_bytes") or 0) for p in res["phases"]
                        )
                        _persist_scope_result(bad_item["output_path"], res)
                        outcomes_by_idx[bad_item["idx"]] = _build_outcome_from_result(
                            bad_item["env"],
                            res,
                            exit_code=3,
                            elapsed_s=res["elapsed_s"],
                        )

                    grouped_writes: dict[tuple[Any, ...], list[dict[str, Any]]] = {}
                    ordered_keys: list[tuple[Any, ...]] = []
                    for item in valid_staged:
                        for w in item["writes"]:
                            gkey = (
                                w["database"],
                                w["table"],
                                tuple(w["partition_spec"] or ()),
                                w["mode"],
                                w["add_metadata"],
                                w["source"],
                                w["delete_filter"],
                                w["merge_keys"],
                                w["bulk_arrow"],
                                w["replace_partitions"],
                                w["min_replace_ratio"],
                                w["replace_guard_key"],
                            )
                            if gkey not in grouped_writes:
                                ordered_keys.append(gkey)
                                grouped_writes[gkey] = []
                            grouped_writes[gkey].append(w)

                    for gkey in ordered_keys:
                        batch_list = grouped_writes[gkey]
                        first = batch_list[0]
                        combined_df = (
                            batch_list[0]["df"]
                            if len(batch_list) == 1
                            else pd.concat(
                                [entry["df"] for entry in batch_list], ignore_index=True
                            )
                        )
                        writer.write_dataframe(
                            df=combined_df,
                            database=first["database"],
                            table=first["table"],
                            partition_spec=first["partition_spec"],
                            mode=first["mode"],
                            add_metadata=first["add_metadata"],
                            source=first["source"],
                            delete_filter=first["delete_filter"],
                            merge_keys=first["merge_keys"],
                            bulk_arrow=first["bulk_arrow"],
                            replace_partitions=first["replace_partitions"],
                            min_replace_ratio=first["min_replace_ratio"],
                            replace_guard_key=first["replace_guard_key"],
                        )

                    all_dirty_manifests: list[EndpointManifest] = []
                    for item in valid_staged:
                        all_dirty_manifests.extend(item["dirty_manifests"])
                    if all_dirty_manifests:
                        with optional_manifest_writer_lock():
                            upsert_many = getattr(backing_store, "upsert_many", None)
                            if callable(upsert_many):
                                upsert_many(all_dirty_manifests)
                            else:
                                for rec in all_dirty_manifests:
                                    backing_store.upsert(rec)

                    committed_items = valid_staged
            except Exception as exc:
                for item in staged:
                    if item["idx"] in outcomes_by_idx:
                        continue
                    res = item["result"]
                    res["status"] = "failed"
                    res["errors"].append(f"season_fields: batch_commit: {exc}")
                    res["elapsed_s"] = round(
                        time.monotonic() - item["scope_started"], 1
                    )
                    res["finished_at"] = datetime.now(timezone.utc).isoformat()
                    res["bytes"] = sum(
                        int(p.get("paid_proxy_bytes") or 0) for p in res["phases"]
                    )
                    _persist_scope_result(item["output_path"], res)
                    outcomes_by_idx[item["idx"]] = _build_outcome_from_result(
                        item["env"],
                        res,
                        exit_code=1,
                        elapsed_s=res["elapsed_s"],
                    )
                committed_items = []
            finally:
                if prev_lock_deadline is None:
                    os.environ.pop(SCOPE_DEADLINE_ENV, None)
                else:
                    os.environ[SCOPE_DEADLINE_ENV] = prev_lock_deadline
        else:
            committed_items = staged

    # Phase 3: Post-commit Bronze DQ & result persistence (outside writer lock)
    for item in committed_items:
        res = item["result"]
        res["status"] = "success"
        res["elapsed_s"] = round(time.monotonic() - item["scope_started"], 1)
        res["finished_at"] = datetime.now(timezone.utc).isoformat()
        res["bytes"] = sum(int(p.get("paid_proxy_bytes") or 0) for p in res["phases"])

        exit_code = 0
        try:
            dq_report = dq_runner(
                item["scope"], res["phases"], require_complete=False
            )
        except Exception as exc:
            dq_report = {"status": "failed", "errors": [f"{type(exc).__name__}: {exc}"]}

        if dq_report is not None:
            res["bronze_dq"] = dq_report
        if not (isinstance(dq_report, Mapping) and dq_report.get("status") == "success"):
            res["status"] = "failed"
            res["errors"].append(
                f"Bronze DQ failed: {_summarize_bronze_dq_failure(dq_report)}"
            )
            exit_code = 1

        _persist_scope_result(item["output_path"], res)
        outcomes_by_idx[item["idx"]] = _build_outcome_from_result(
            item["env"],
            res,
            exit_code=exit_code,
            elapsed_s=res["elapsed_s"],
        )

    ordered_outcomes = [outcomes_by_idx[i] for i in sorted(outcomes_by_idx)]
    return {"outcomes": ordered_outcomes, "stop_reason": stop_reason}


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Execute batched SofaScore season_fields renewals under a single writer lock."
    )
    parser.add_argument("--batch-spec", required=True, help="JSON file containing envs list.")
    parser.add_argument("--output", required=True, help="Output JSON path for batch outcomes.")
    parser.add_argument(
        "--deadline-epoch",
        required=True,
        type=float,
        help="Wall-clock epoch seconds after which no new scopes are started.",
    )
    parser.add_argument(
        "--commit-deadline-epoch",
        required=False,
        default=None,
        type=float,
        help="Optional hard wall-clock epoch seconds bounding Phase 2 writer lock wait.",
    )
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = _parser().parse_args(argv)
    spec_payload = json.loads(Path(args.batch_spec).read_text(encoding="utf-8"))
    envs = spec_payload.get("envs") or []
    summary = execute_season_fields_batch(
        envs,
        deadline_epoch=float(args.deadline_epoch),
        commit_deadline_epoch=(
            float(args.commit_deadline_epoch)
            if args.commit_deadline_epoch is not None
            else None
        ),
    )
    _atomic_json(Path(args.output), summary)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
