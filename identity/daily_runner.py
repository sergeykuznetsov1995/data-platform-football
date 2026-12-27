"""Production & dry-run CLI entrypoint for dag_identity_daily (Epic #2883, P4b #2888).

Subcommands:
  - preflight: verifies maintenance blackout window, Silver rebuild locks, and writable runtime dirs.
  - run: executes one serialized incremental run via identity.pipeline.run_incremental_pipeline
         (local SqlCatalog when --dry-run / --local-warehouse, else REST Lakekeeper PyIcebergBronzeWriter).
  - sync-views: renders configs/identity/ddl/trino_views.sql and applies/verifies views in Trino
                (or validates locally in DuckDB when --dry-run).
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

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
from identity.views import (
    ALL_TRINO_VIEWS,
    apply_trino_views_duckdb,
    render_trino_views_sql,
    verify_trino_views_invariants,
)

DEFAULT_DATABASE = "identity"
DEFAULT_MEMORY_LIMIT = "4GB"
DEFAULT_THREADS = 4


def _env_path(name: str, default: str) -> Path:
    return Path(os.environ.get(name, default))


def _load_active_rebuilds() -> dict[str, bool]:
    raw = os.environ.get("IDENTITY_ACTIVE_SILVER_REBUILDS", "").strip()
    if not raw:
        return {}
    parsed = json.loads(raw)
    if not isinstance(parsed, dict):
        raise ValueError("IDENTITY_ACTIVE_SILVER_REBUILDS must be a JSON object")
    return {str(k): bool(v) for k, v in parsed.items()}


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
        algorithm_version=str(data.get("algorithm_version") or "identity-p4b-0.1.0"),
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
    if active_rebuilds:
        check_silver_rebuild_lock(sorted(active_rebuilds.keys()), active_rebuilds)

    dirs = {
        "state_dir": Path(args.state_db).parent,
        "spill_dir": Path(args.spill_dir),
        "human_backup_dir": Path(args.human_backup_dir),
        "monitoring_dir": Path(args.monitoring_out).parent,
    }
    writable = {k: _check_dir_writable(p) for k, p in dirs.items()}
    if not all(writable.values()):
        raise RuntimeError(f"Runtime directories not writable: {writable}")

    out = {
        "status": "ok",
        "checked_at_utc": datetime.now(timezone.utc).isoformat(),
        "window_checked": not args.skip_window_check,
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


def cmd_run(args: argparse.Namespace) -> int:
    run_id = args.run_id or f"identity_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    identity_version = args.identity_version or run_id

    if args.input_manifest:
        manifest_file = Path(args.input_manifest)
        if not manifest_file.is_file():
            raise FileNotFoundError(f"Input manifest not found: {manifest_file}")
        input_manifest = _load_input_manifest(manifest_file)
    elif args.slice_dir:
        manifest_file = Path(args.slice_dir) / "input_manifest.json"
        if not manifest_file.is_file():
            raise FileNotFoundError(f"Missing input_manifest.json in --slice-dir: {manifest_file}")
        input_manifest = _load_input_manifest(manifest_file)
    else:
        if not args.dry_run and not args.allow_empty_manifest:
            raise ValueError(
                "Live run requires --input-manifest or --slice-dir (or explicit --allow-empty-manifest)"
            )
        input_manifest = InputSliceManifest(
            identity_version=identity_version,
            run_id=run_id,
            policy_version="2026-12-26.1",
            algorithm_version="identity-p4b-0.1.0",
            created_at=datetime.now(timezone.utc).isoformat(),
            tables={},
        )

    cfg = IncrementalPipelineConfig(
        state_db_path=Path(args.state_db),
        spill_dir=Path(args.spill_dir),
        human_backup_dir=Path(args.human_backup_dir),
        monitoring_out_path=Path(args.monitoring_out),
        stability_snapshot_path=Path(args.stability_snapshot) if args.stability_snapshot else None,
        memory_limit=args.memory_limit,
        threads=args.threads,
        enforce_window=args.enforce_window,
    )
    writer = _build_writer(args)
    active_rebuilds = _load_active_rebuilds()

    result = run_incremental_pipeline(
        cfg,
        run_id=run_id,
        identity_version=identity_version,
        input_manifest=input_manifest,
        resolve_fn=lambda store, rid: None,
        active_silver_rebuilds=active_rebuilds,
        covered_sources=tuple(sorted(active_rebuilds.keys())),
        iceberg_writer=writer,
    )
    print(json.dumps(result.to_dict(), ensure_ascii=False, indent=2))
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

    import trino

    conn = trino.dbapi.connect(
        host=os.environ.get("TRINO_HOST", "trino"),
        port=int(os.environ.get("TRINO_PORT", "8080")),
        user=os.environ.get("TRINO_USER", "airflow"),
        catalog=args.catalog,
        schema=args.database,
    )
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

    p_pre = sub.add_parser("preflight", help="Check maintenance window, Silver locks, and dirs")
    p_pre.add_argument("--state-db", default=str(_env_path("IDENTITY_STATE_DB", "/var/lib/dpf/identity/state/identity.duckdb")))
    p_pre.add_argument("--spill-dir", default=str(_env_path("IDENTITY_SPILL_DIR", "/var/lib/dpf/identity/spill")))
    p_pre.add_argument("--human-backup-dir", default=str(_env_path("IDENTITY_HUMAN_BACKUP_DIR", "/var/lib/dpf/identity/human_backup")))
    p_pre.add_argument("--monitoring-out", default=str(_env_path("IDENTITY_MONITORING_PATH", "/var/lib/dpf/identity/monitoring/latest.json")))
    p_pre.add_argument("--skip-window-check", action="store_true")

    p_run = sub.add_parser("run", help="Run one serialized incremental identity publish")
    p_run.add_argument("--run-id", default="")
    p_run.add_argument("--identity-version", default="")
    p_run.add_argument("--input-manifest", default="")
    p_run.add_argument("--slice-dir", default="")
    p_run.add_argument("--state-db", default=str(_env_path("IDENTITY_STATE_DB", "/var/lib/dpf/identity/state/identity.duckdb")))
    p_run.add_argument("--spill-dir", default=str(_env_path("IDENTITY_SPILL_DIR", "/var/lib/dpf/identity/spill")))
    p_run.add_argument("--human-backup-dir", default=str(_env_path("IDENTITY_HUMAN_BACKUP_DIR", "/var/lib/dpf/identity/human_backup")))
    p_run.add_argument("--monitoring-out", default=str(_env_path("IDENTITY_MONITORING_PATH", "/var/lib/dpf/identity/monitoring/latest.json")))
    p_run.add_argument("--stability-snapshot", default=os.environ.get("IDENTITY_STABILITY_SNAPSHOT", ""))
    p_run.add_argument("--database", default=os.environ.get("IDENTITY_DATABASE", DEFAULT_DATABASE))
    p_run.add_argument("--memory-limit", default=os.environ.get("IDENTITY_DUCKDB_MEMORY_LIMIT", DEFAULT_MEMORY_LIMIT))
    p_run.add_argument("--threads", type=int, default=int(os.environ.get("IDENTITY_DUCKDB_THREADS", str(DEFAULT_THREADS))))
    p_run.add_argument("--local-warehouse", default="")
    p_run.add_argument("--dry-run", action="store_true")
    p_run.add_argument("--allow-empty-manifest", action="store_true")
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
