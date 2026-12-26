"""Spike benchmark: PyIceberg -> Arrow -> DuckDB vs DuckDB iceberg extension (B5 / #2884)."""

from __future__ import annotations

import json
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog

from identity.schemas import pyiceberg_schemas
from scrapers.base.atomic_state import atomic_write_json


def run_iceberg_duckdb_spike(work_dir: Path | None = None, row_count: int = 5000) -> dict[str, Any]:
    """Benchmark local PyIceberg -> PyArrow -> DuckDB zero-copy scan and check DuckDB iceberg ext."""
    ctx_dir = Path(work_dir) if work_dir is not None else None
    temp_ctx = tempfile.TemporaryDirectory(prefix="dpf-id-spike-") if ctx_dir is None else None
    base = Path(temp_ctx.name) if temp_ctx is not None else ctx_dir
    try:
        base.mkdir(parents=True, exist_ok=True)
        wh = base / "warehouse"
        wh.mkdir(parents=True, exist_ok=True)
        cat_db = base / "catalog.db"

        t0 = time.perf_counter()
        catalog = SqlCatalog(
            "identity_spike",
            **{
                "uri": f"sqlite:///{cat_db}",
                "warehouse": f"file://{wh}",
            },
        )
        catalog.create_namespace_if_not_exists("identity")
        schema = pyiceberg_schemas()["entity"]
        table = catalog.create_table_if_not_exists("identity.entity", schema=schema)

        now = datetime.now(timezone.utc).replace(tzinfo=None)
        batch = pa.table(
            {
                "entity_id": [f"plr_{i:026d}" for i in range(row_count)],
                "entity_type": ["player"] * row_count,
                "status": ["active"] * row_count,
                "merged_into_id": [None] * row_count,
                "canonical_name": [f"Player {i}" for i in range(row_count)],
                "gender": ["male"] * row_count,
                "age_group": ["senior"] * row_count,
                "country_code": ["ENG"] * row_count,
                "is_provisional": [False] * row_count,
                "created_run_id": ["spike_run"] * row_count,
                "created_at": [now] * row_count,
                "updated_at": [now] * row_count,
            },
            schema=schema.as_arrow(),
        )
        table.append(batch)
        write_ms = (time.perf_counter() - t0) * 1000.0

        t1 = time.perf_counter()
        arrow_tbl = table.scan().to_arrow()
        con = duckdb.connect(":memory:")
        con.register("entity_arrow", arrow_tbl)
        cnt = con.execute("SELECT COUNT(*) FROM entity_arrow WHERE status = 'active'").fetchone()[0]
        ext_info = con.execute(
            """
            SELECT extension_name, installed, loaded
            FROM duckdb_extensions()
            WHERE extension_name IN ('iceberg', 'httpfs', 'parquet')
            ORDER BY extension_name
            """
        ).fetchall()
        con.close()
        read_ms = (time.perf_counter() - t1) * 1000.0

        ext_map = {name: {"installed": bool(inst), "loaded": bool(loaded)} for name, inst, loaded in ext_info}
        return {
            "checked_at_utc": datetime.now(timezone.utc).isoformat(),
            "duckdb_version": duckdb.__version__,
            "pyarrow_version": pa.__version__,
            "row_count": int(cnt),
            "path_b_pyiceberg_to_arrow_to_duckdb": {
                "status": "OK",
                "write_ms": round(write_ms, 2),
                "scan_and_query_ms": round(read_ms, 2),
                "snapshot_id": str(table.current_snapshot().snapshot_id),
            },
            "path_a_duckdb_extensions": ext_map,
            "recommendation": "pyiceberg_scan_to_arrow_to_duckdb",
            "rationale": (
                "PyIceberg 0.11.1 is already installed in the Airflow image and shares "
                "Lakekeeper/SeaweedFS FileIO semantics with scrapers/base/pyiceberg_writer.py; "
                "DuckDB iceberg extension is not pre-installed in the offline test/runtime image."
            ),
        }
    finally:
        if temp_ctx is not None:
            temp_ctx.cleanup()


def main() -> int:
    import sys

    out_path = Path(sys.argv[1]) if len(sys.argv) > 1 else None
    result = run_iceberg_duckdb_spike()
    if out_path is not None:
        atomic_write_json(out_path, result)
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
