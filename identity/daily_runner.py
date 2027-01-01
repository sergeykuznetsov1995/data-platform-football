"""Production & dry-run CLI entrypoint for dag_identity_daily (Epic #2883, P4b #2888).

Subcommands:
  - preflight: verifies maintenance blackout window, live Trino HTTPS 8443 connectivity
               and Silver rebuild locks (unless --dry-run / --skip-trino-check), and
               writable durable runtime dirs.
  - run: executes one serialized incremental run via identity.pipeline.run_incremental_pipeline
         with live Silver slice extraction over Trino HTTPS 8443 and incremental
         P1 -> P2 -> P3 -> P4a resolution (or offline Parquet / manifest-only dry-run).
  - sync-views: renders configs/identity/ddl/trino_views.sql and applies/verifies views in Trino
                over HTTPS 8443 with password authentication (or validates locally in DuckDB
                when --dry-run).
"""

from __future__ import annotations

import argparse
import json
import math
import os
import re
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from identity.daily_extract import (
    DailySliceConfig,
    capture_live_input_manifest,
)
from identity.daily_resolver import (
    build_incremental_resolve_fn,
    commit_p2_cache_dir,
    slice_dir_has_parquet_data,
)
from identity.pipeline import (
    IncrementalPipelineConfig,
    check_maintenance_window,
    run_incremental_pipeline,
)
from identity.snapshot import (
    InputSliceManifest,
    TableSliceEntry,
    check_silver_rebuild_lock,
)
from identity.trino_client import (
    SILVER_SOURCES,
    TrinoQueryClient,
    open_identity_trino_connection,
)
from identity.views import (
    ALL_TRINO_VIEWS,
    apply_trino_views_duckdb,
    render_trino_views_sql,
    verify_trino_views_invariants,
)
from scrapers.base.safe_raw import safe_join_under

DEFAULT_DATABASE = "identity"
DEFAULT_MEMORY_LIMIT = "4GB"
DEFAULT_THREADS = 4
DEFAULT_SINCE_DATE = "2025-03-01"
DEFAULT_LOOKBACK_DAYS = 14
_RUN_ID_SAFE_RE = re.compile(r"[^a-zA-Z0-9_.\-]+")


def _env_path(name: str, default: str) -> Path:
    return Path(os.environ.get(name, default))


def _env_bool(name: str, default: bool = False) -> bool:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


def _load_active_rebuilds() -> dict[str, bool]:
    raw = os.environ.get("IDENTITY_ACTIVE_SILVER_REBUILDS", "").strip()
    if not raw:
        return {}
    parsed = json.loads(raw)
    if not isinstance(parsed, dict):
        raise ValueError("IDENTITY_ACTIVE_SILVER_REBUILDS must be a JSON object")
    return {str(k): bool(v) for k, v in parsed.items()}


def _merge_active_rebuilds(
    env_rebuilds: dict[str, bool],
    live_rebuilds: dict[str, bool],
) -> dict[str, bool]:
    merged: dict[str, bool] = {src: False for src in SILVER_SOURCES}
    for k, v in live_rebuilds.items():
        merged[k] = bool(v)
    for k, v in env_rebuilds.items():
        merged[k] = bool(merged.get(k, False) or v)
    return merged


def _sanitize_run_subdir(run_id: str) -> str:
    cleaned = _RUN_ID_SAFE_RE.sub("_", str(run_id).strip()).strip("._-")
    if not cleaned:
        cleaned = "manual"
    return cleaned[:120]


def _split_sql_statements(sql_text: str) -> list[str]:
    """Split SQL DDL text on semicolons while ignoring comment-only fragments."""
    statements: list[str] = []
    for raw_stmt in sql_text.split(";"):
        lines = [
            ln for ln in raw_stmt.splitlines() if ln.strip() and not ln.strip().startswith("--")
        ]
        if lines:
            cleaned = raw_stmt.strip()
            if cleaned:
                statements.append(cleaned)
    return statements


def _load_input_manifest(path: Path) -> InputSliceManifest:
    data = json.loads(path.read_text(encoding="utf-8"))
    tables: dict[str, TableSliceEntry] = {}
    for name, entry in (data.get("tables") or {}).items():
        tables[name] = TableSliceEntry(
            table_name=str(entry.get("table_name") or name),
            snapshot_id=str(entry["snapshot_id"]) if entry.get("snapshot_id") is not None else None,
            row_count=int(entry["row_count"]),
            key_hash=str(entry["key_hash"]),
            parquet_path=str(entry["parquet_path"]) if entry.get("parquet_path") is not None else None,
        )
    return InputSliceManifest(
        identity_version=str(data.get("identity_version") or "dev"),
        run_id=str(data.get("run_id") or "manual"),
        policy_version=str(data.get("policy_version") or "2026-12-26.1"),
        algorithm_version=str(data.get("algorithm_version") or "identity-p4b-0.4.0"),
        created_at=str(data.get("created_at") or datetime.now(timezone.utc).isoformat()),
        tables=tables,
    )


def _check_dir_writable(path: Path) -> bool:
    path.mkdir(parents=True, exist_ok=True)
    probe = path / ".dpf_write_probe"
    try:
        probe.write_text("ok", encoding="utf-8")
        probe.unlink()
        return True
    except OSError:
        return False


def cmd_preflight(args: argparse.Namespace) -> int:
    if not args.skip_window_check:
        check_maintenance_window()

    active_rebuilds = _load_active_rebuilds()
    trino_checked = False
    if not args.dry_run and not args.skip_trino_check:
        conn = open_identity_trino_connection(catalog=args.trino_catalog)
        try:
            with TrinoQueryClient(conn, close_on_exit=False) as client:
                ping = client.query_scalar("SELECT 1")
                if int(ping or 0) != 1:
                    raise RuntimeError(f"Unexpected Trino preflight ping result: {ping!r}")
                live_rebuilds = client.probe_active_silver_rebuilds()
                active_rebuilds = _merge_active_rebuilds(active_rebuilds, live_rebuilds)
                trino_checked = True
        finally:
            conn.close()

    if active_rebuilds:
        check_silver_rebuild_lock(sorted(active_rebuilds.keys()), active_rebuilds)

    dirs = {
        "state_dir": Path(args.state_db).parent,
        "spill_dir": Path(args.spill_dir),
        "human_backup_dir": Path(args.human_backup_dir),
        "monitoring_dir": Path(args.monitoring_out).parent,
        "slices_dir": Path(args.slices_dir),
    }
    writable = {k: _check_dir_writable(p) for k, p in dirs.items()}
    if not all(writable.values()):
        raise RuntimeError(f"Runtime directories not writable: {writable}")

    out = {
        "status": "ok",
        "checked_at_utc": datetime.now(timezone.utc).isoformat(),
        "window_checked": not args.skip_window_check,
        "trino_checked": trino_checked,
        "active_rebuilds_checked": sorted(active_rebuilds.keys()),
        "writable_dirs": writable,
    }
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0


def _build_writer(args: argparse.Namespace):
    from identity.writer import IdentityIcebergWriter
    from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter

    if args.dry_run or args.local_warehouse:
        from pyiceberg.catalog.sql import SqlCatalog

        wh_root = Path(args.local_warehouse or (Path(args.state_db).parent / "local_warehouse"))
        wh_root.mkdir(parents=True, exist_ok=True)
        wh_data = wh_root / "warehouse"
        wh_data.mkdir(parents=True, exist_ok=True)
        cat_db = wh_root / "catalog.db"

        def factory():
            return SqlCatalog(
                "identity_local",
                **{"uri": f"sqlite:///{cat_db}", "warehouse": wh_data.as_uri()},
            )

        return IdentityIcebergWriter(PyIcebergBronzeWriter(catalog_factory=factory), database=args.database)

    return IdentityIcebergWriter(PyIcebergBronzeWriter(), database=args.database)


def _slice_config_from_args(args: argparse.Namespace) -> DailySliceConfig:
    return DailySliceConfig(
        since_date=str(args.since_date or DEFAULT_SINCE_DATE).strip(),
        date_cutoff=str(args.date_cutoff).strip() or None,
        incremental_lookback_days=int(args.lookback_days),
        full_window=bool(args.full_window),
        include_clubelo=not bool(args.skip_clubelo),
        include_tm_players=not bool(args.skip_tm_players),
        include_p4a=not bool(args.skip_p4a),
        enable_splink_tail=not bool(args.disable_splink_tail),
        use_reep_evidence=bool(args.use_reep_evidence),
    )


def cmd_run(args: argparse.Namespace) -> int:
    max_merge_share = float(args.max_existing_merge_share)
    if not math.isfinite(max_merge_share) or not (0.0 <= max_merge_share <= 1.0):
        raise ValueError(
            f"--max-existing-merge-share must be between 0.0 and 1.0, got {args.max_existing_merge_share!r}"
        )
    run_id = args.run_id or f"identity_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    identity_version = args.identity_version or run_id
    slice_cfg = _slice_config_from_args(args)
    env_rebuilds = _load_active_rebuilds()
    resolver_summary_holder: dict[str, Any] = {}

    cfg = IncrementalPipelineConfig(
        state_db_path=Path(args.state_db),
        spill_dir=Path(args.spill_dir),
        human_backup_dir=Path(args.human_backup_dir),
        monitoring_out_path=Path(args.monitoring_out),
        stability_snapshot_path=Path(args.stability_snapshot) if args.stability_snapshot else None,
        memory_limit=args.memory_limit,
        threads=args.threads,
        max_existing_merge_share=max_merge_share,
        enforce_window=args.enforce_window,
    )

    trino_conn = None
    try:
        covered_sources: tuple[str, ...] = tuple(sorted(env_rebuilds.keys()))
        active_rebuilds: dict[str, bool] = dict(env_rebuilds)
        covered_namespaces_keys: dict[tuple[str, str, str], set[str]] | None = None
        p2_cache_dir: Path | None = None

        if args.slice_dir:
            # Case A: offline pre-built slice directory
            slice_dir = Path(args.slice_dir)
            manifest_file = slice_dir / "input_manifest.json"
            if not manifest_file.is_file():
                raise FileNotFoundError(f"Missing input_manifest.json in --slice-dir: {manifest_file}")
            input_manifest = _load_input_manifest(manifest_file)
            if slice_dir_has_parquet_data(slice_dir):
                resolve_fn = build_incremental_resolve_fn(
                    client=None,
                    slice_dir=slice_dir,
                    input_manifest=input_manifest,
                    config=slice_cfg,
                    spill_dir=Path(args.spill_dir),
                    force_resolve=args.force_resolve,
                    summary_holder=resolver_summary_holder,
                )
            else:
                resolve_fn = lambda store, rid: None
                resolver_summary_holder["summary"] = {"mode": "manifest_only", "skipped_unchanged": False}
        elif args.input_manifest:
            # Case B: explicit manifest file (optionally paired with sibling Parquet files)
            manifest_file = Path(args.input_manifest)
            if not manifest_file.is_file():
                raise FileNotFoundError(f"Input manifest not found: {manifest_file}")
            input_manifest = _load_input_manifest(manifest_file)
            sibling_dir = manifest_file.parent
            if not args.allow_empty_manifest and slice_dir_has_parquet_data(sibling_dir):
                resolve_fn = build_incremental_resolve_fn(
                    client=None,
                    slice_dir=sibling_dir,
                    input_manifest=input_manifest,
                    config=slice_cfg,
                    spill_dir=Path(args.spill_dir),
                    force_resolve=args.force_resolve,
                    summary_holder=resolver_summary_holder,
                )
            else:
                resolve_fn = lambda store, rid: None
                resolver_summary_holder["summary"] = {"mode": "manifest_only", "skipped_unchanged": False}
        elif args.allow_empty_manifest or (args.dry_run and not args.live_extract):
            # Case C: explicit empty manifest or offline dry-run without Trino
            input_manifest = InputSliceManifest(
                identity_version=identity_version,
                run_id=run_id,
                policy_version="2026-12-26.1",
                algorithm_version="identity-p4b-0.4.0",
                created_at=datetime.now(timezone.utc).isoformat(),
                tables={},
            )
            resolve_fn = lambda store, rid: None
            resolver_summary_holder["summary"] = {"mode": "empty_manifest", "skipped_unchanged": False}
        else:
            # Case D: live scheduled run (or explicit --live-extract) via Trino HTTPS 8443
            trino_conn = open_identity_trino_connection(catalog=args.trino_catalog)
            client = TrinoQueryClient(trino_conn, close_on_exit=False)
            live_rebuilds = client.probe_active_silver_rebuilds()
            active_rebuilds = _merge_active_rebuilds(env_rebuilds, live_rebuilds)
            covered_sources = tuple(sorted(set(SILVER_SOURCES) | set(env_rebuilds.keys())))
            check_silver_rebuild_lock(covered_sources, active_rebuilds)

            slices_root = Path(args.slices_dir)
            slices_root.mkdir(parents=True, exist_ok=True)
            run_slice_dir = safe_join_under(slices_root, _sanitize_run_subdir(run_id))
            p2_cache_dir = safe_join_under(slices_root, "_p2_cache")

            bundle = capture_live_input_manifest(
                client,
                slice_dir=run_slice_dir,
                run_id=run_id,
                identity_version=identity_version,
                config=slice_cfg,
            )
            input_manifest = bundle.manifest
            covered_namespaces_keys = bundle.covered_namespaces_keys
            resolve_fn = build_incremental_resolve_fn(
                client=client,
                slice_dir=run_slice_dir,
                input_manifest=input_manifest,
                config=slice_cfg,
                spill_dir=Path(args.spill_dir),
                p2_cache_dir=p2_cache_dir,
                force_resolve=args.force_resolve,
                summary_holder=resolver_summary_holder,
            )

        writer = _build_writer(args)
        result = run_incremental_pipeline(
            cfg,
            run_id=run_id,
            identity_version=identity_version,
            input_manifest=input_manifest,
            resolve_fn=resolve_fn,
            active_silver_rebuilds=active_rebuilds,
            covered_sources=covered_sources,
            covered_namespaces_keys=covered_namespaces_keys,
            iceberg_writer=writer,
        )
        # Promote rolling P2 profile/lineup cache strictly AFTER pipeline commit succeeded.
        p2_merged_raw = resolver_summary_holder.get("p2_merged_dir")
        if p2_cache_dir is not None and p2_merged_raw:
            commit_p2_cache_dir(Path(str(p2_merged_raw)), p2_cache_dir)
    finally:
        if trino_conn is not None:
            trino_conn.close()

    payload = result.to_dict()
    if "summary" in resolver_summary_holder:
        payload["resolver"] = resolver_summary_holder["summary"]
    print(json.dumps(payload, ensure_ascii=False, indent=2))
    return 0


def _validate_database_ident(database: str) -> str:
    if not re.fullmatch(r"[a-zA-Z_][a-zA-Z0-9_]*", database):
        raise ValueError(f"Invalid Iceberg database identifier: {database!r}")
    return database


def _run_trino_view_sync(
    *,
    database: str,
    catalog: str,
    cursor: Any,
) -> dict[str, Any]:
    db = _validate_database_ident(database)
    cat = _validate_database_ident(catalog)
    prefix = f"{cat}.{db}."
    sql_text = render_trino_views_sql(schema_prefix=prefix)
    statements = _split_sql_statements(sql_text)
    if len(statements) != len(ALL_TRINO_VIEWS):
        raise RuntimeError(
            f"Expected {len(ALL_TRINO_VIEWS)} view DDL statements, got {len(statements)}"
        )

    for stmt in statements:
        cursor.execute(stmt)
        cursor.fetchall()

    # Post-sync readback invariants
    cursor.execute(
        f"""
        SELECT COUNT(*) FROM (
            SELECT source_system, source_id_type, source_scope, source_id
            FROM {prefix}current_source_ref
            GROUP BY 1, 2, 3, 4
            HAVING COUNT(*) > 1
        )
        """
    )
    dup_refs = int(cursor.fetchone()[0])

    cursor.execute(f"SELECT COUNT(*) FROM {prefix}v_player_cross_source")
    players_cnt = int(cursor.fetchone()[0])

    cursor.execute(f"SELECT COUNT(*) FROM {prefix}v_match_cross_source")
    matches_cnt = int(cursor.fetchone()[0])

    if dup_refs != 0:
        raise RuntimeError(f"Trino view invariant failed: duplicate current_source_ref={dup_refs}")

    return {
        "status": "ok",
        "catalog": cat,
        "database": db,
        "views_synced": len(statements),
        "duplicate_source_refs": dup_refs,
        "v_player_cross_source_rows": players_cnt,
        "v_match_cross_source_rows": matches_cnt,
    }


def cmd_sync_views(args: argparse.Namespace) -> int:
    if args.dry_run:
        import shutil
        import tempfile

        from identity.store import IdentityStore

        prefix = f"{_validate_database_ident(args.catalog)}.{_validate_database_ident(args.database)}."
        stmts = _split_sql_statements(render_trino_views_sql(schema_prefix=prefix))
        with tempfile.TemporaryDirectory(prefix="dpf-id-views-dryrun-") as tmp_dir:
            db_arg: str | Path = ":memory:"
            if args.state_db and Path(args.state_db).is_file():
                tmp_db = Path(tmp_dir) / "state_copy.duckdb"
                shutil.copy2(args.state_db, tmp_db)
                db_arg = tmp_db
            with IdentityStore(db_arg) as st:
                apply_trino_views_duckdb(st.con)
                inv = verify_trino_views_invariants(st.con)
        if not inv["all_ok"]:
            raise RuntimeError(f"Dry-run view validation failed: {inv}")
        print(
            json.dumps(
                {
                    "status": "dry_run_ok",
                    "views_rendered": len(stmts),
                    "expected_views": len(ALL_TRINO_VIEWS),
                    "invariants": inv,
                },
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0

    conn = open_identity_trino_connection(catalog=args.catalog, schema=args.database)
    try:
        cur = conn.cursor()
        res = _run_trino_view_sync(database=args.database, catalog=args.catalog, cursor=cur)
        print(json.dumps(res, ensure_ascii=False, indent=2))
    finally:
        conn.close()
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Daily runner CLI for iceberg.identity.*")
    sub = parser.add_subparsers(dest="command", required=True)

    p_pre = sub.add_parser("preflight", help="Check maintenance window, Trino/Silver locks, and dirs")
    p_pre.add_argument("--state-db", default=str(_env_path("IDENTITY_STATE_DB", "/var/lib/dpf/identity/state/identity.duckdb")))
    p_pre.add_argument("--spill-dir", default=str(_env_path("IDENTITY_SPILL_DIR", "/var/lib/dpf/identity/spill")))
    p_pre.add_argument("--human-backup-dir", default=str(_env_path("IDENTITY_HUMAN_BACKUP_DIR", "/var/lib/dpf/identity/human_backup")))
    p_pre.add_argument("--monitoring-out", default=str(_env_path("IDENTITY_MONITORING_PATH", "/var/lib/dpf/identity/monitoring/latest.json")))
    p_pre.add_argument("--slices-dir", default=str(_env_path("IDENTITY_SLICES_DIR", "/var/lib/dpf/identity/slices")))
    p_pre.add_argument("--trino-catalog", default=os.environ.get("TRINO_CATALOG", "iceberg"))
    p_pre.add_argument("--skip-window-check", action="store_true")
    p_pre.add_argument("--skip-trino-check", action="store_true")
    p_pre.add_argument("--dry-run", action="store_true")

    p_run = sub.add_parser("run", help="Run one serialized incremental identity publish")
    p_run.add_argument("--run-id", default="")
    p_run.add_argument("--identity-version", default="")
    p_run.add_argument("--input-manifest", default="")
    p_run.add_argument("--slice-dir", default="")
    p_run.add_argument("--slices-dir", default=str(_env_path("IDENTITY_SLICES_DIR", "/var/lib/dpf/identity/slices")))
    p_run.add_argument("--trino-catalog", default=os.environ.get("TRINO_CATALOG", "iceberg"))
    p_run.add_argument("--state-db", default=str(_env_path("IDENTITY_STATE_DB", "/var/lib/dpf/identity/state/identity.duckdb")))
    p_run.add_argument("--spill-dir", default=str(_env_path("IDENTITY_SPILL_DIR", "/var/lib/dpf/identity/spill")))
    p_run.add_argument("--human-backup-dir", default=str(_env_path("IDENTITY_HUMAN_BACKUP_DIR", "/var/lib/dpf/identity/human_backup")))
    p_run.add_argument("--monitoring-out", default=str(_env_path("IDENTITY_MONITORING_PATH", "/var/lib/dpf/identity/monitoring/latest.json")))
    p_run.add_argument("--stability-snapshot", default=os.environ.get("IDENTITY_STABILITY_SNAPSHOT", ""))
    p_run.add_argument("--database", default=os.environ.get("IDENTITY_DATABASE", DEFAULT_DATABASE))
    p_run.add_argument("--memory-limit", default=os.environ.get("IDENTITY_DUCKDB_MEMORY_LIMIT", DEFAULT_MEMORY_LIMIT))
    p_run.add_argument("--threads", type=int, default=int(os.environ.get("IDENTITY_DUCKDB_THREADS", str(DEFAULT_THREADS))))
    p_run.add_argument("--since-date", default=os.environ.get("IDENTITY_SLICE_SINCE_DATE", DEFAULT_SINCE_DATE))
    p_run.add_argument("--date-cutoff", default="")
    p_run.add_argument("--lookback-days", type=int, default=int(os.environ.get("IDENTITY_INCREMENTAL_LOOKBACK_DAYS", str(DEFAULT_LOOKBACK_DAYS))))
    p_run.add_argument("--full-window", action="store_true", default=_env_bool("IDENTITY_FULL_WINDOW", False))
    p_run.add_argument("--force-resolve", action="store_true")
    p_run.add_argument("--use-reep-evidence", action="store_true", default=_env_bool("IDENTITY_USE_REEP_EVIDENCE", False))
    p_run.add_argument("--skip-clubelo", action="store_true")
    p_run.add_argument("--skip-tm-players", action="store_true")
    p_run.add_argument("--skip-p4a", action="store_true")
    p_run.add_argument("--disable-splink-tail", action="store_true")
    p_run.add_argument("--live-extract", action="store_true")
    p_run.add_argument("--local-warehouse", default="")
    p_run.add_argument("--dry-run", action="store_true")
    p_run.add_argument("--allow-empty-manifest", action="store_true")
    p_run.add_argument("--max-existing-merge-share", type=float, default=0.005)
    p_run.add_argument("--enforce-window", action="store_true")

    p_views = sub.add_parser("sync-views", help="Apply and verify identity Trino views")
    p_views.add_argument("--catalog", default=os.environ.get("TRINO_CATALOG", "iceberg"))
    p_views.add_argument("--database", default=os.environ.get("IDENTITY_DATABASE", DEFAULT_DATABASE))
    p_views.add_argument("--state-db", default=os.environ.get("IDENTITY_STATE_DB", ""))
    p_views.add_argument("--dry-run", action="store_true")

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command == "preflight":
        return cmd_preflight(args)
    if args.command == "run":
        return cmd_run(args)
    if args.command == "sync-views":
        return cmd_sync_views(args)
    raise ValueError(f"Unknown command: {args.command}")


if __name__ == "__main__":
    raise SystemExit(main())
