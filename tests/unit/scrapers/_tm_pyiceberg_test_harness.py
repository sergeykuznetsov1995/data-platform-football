"""Offline SqlCatalog + PyIcebergBronzeWriter test harness for Transfermarkt unit tests."""

from __future__ import annotations

import datetime as dt
import sqlite3
import tempfile
from pathlib import Path
from typing import Any, Sequence

from pyiceberg.catalog.sql import SqlCatalog

from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter
from scrapers.transfermarkt import writer as tm_writer


def _sqlite_scalar(value: Any) -> Any:
    if value is None or isinstance(value, (int, float, str, bytes)):
        return value
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, dt.datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=dt.timezone.utc)
        return value.astimezone(dt.timezone.utc).isoformat(timespec="microseconds")
    if isinstance(value, dt.date):
        return value.isoformat()
    return str(value)


class _IcebergSqlMirror:
    """Ephemeral SQLite view materialized from committed Iceberg tables in SqlCatalog."""

    def __init__(self, catalog_factory: Any) -> None:
        self._catalog_factory = catalog_factory

    def _materialize(self) -> sqlite3.Connection:
        conn = sqlite3.connect(":memory:")
        catalog = self._catalog_factory()
        for ns in ("bronze", "ops"):
            try:
                tables = catalog.list_tables(ns)
            except Exception:
                continue
            for ident in tables:
                table_name = ident[-1]
                tbl = catalog.load_table(ident)
                arrow = tbl.scan().to_arrow()
                cols = arrow.column_names
                if not cols:
                    continue
                col_defs = ", ".join(f'"{c}"' for c in cols)
                conn.execute(f'CREATE TABLE "{table_name}" ({col_defs})')
                if arrow.num_rows:
                    placeholders = ", ".join("?" for _ in cols)
                    rows = [
                        tuple(_sqlite_scalar(row[c]) for c in cols)
                        for row in arrow.to_pylist()
                    ]
                    conn.executemany(
                        f'INSERT INTO "{table_name}" VALUES ({placeholders})', rows
                    )
        return conn

    def execute(self, sql: str, params: Sequence[Any] = ()) -> sqlite3.Cursor:
        conn = self._materialize()
        return conn.execute(sql, tuple(params))


class PyIcebergTestHarness:
    """Isolated offline PyIceberg warehouse matching the old CoreDB test ergonomics."""

    def __init__(self, root: Path | None = None, *, name: str = "tm_test") -> None:
        self._tmpdir: tempfile.TemporaryDirectory[str] | None = None
        if root is None:
            self._tmpdir = tempfile.TemporaryDirectory(prefix="tm-pyiceberg-test-")
            root = Path(self._tmpdir.name)
        warehouse = root / name / "warehouse"
        warehouse.mkdir(parents=True, exist_ok=True)
        db_path = root / name / "catalog.db"

        def _factory() -> SqlCatalog:
            return SqlCatalog(
                name,
                **{"uri": f"sqlite:///{db_path}", "warehouse": warehouse.as_uri()},
            )

        self._catalog_factory = _factory
        self.writer = PyIcebergBronzeWriter(catalog_factory=_factory)
        self.sql = _IcebergSqlMirror(_factory)

    def write_bundle(
        self,
        plans: Sequence[Any],
        *,
        run_id: str,
        universe_version: str = "core-universe-v1",
        committed_at: str,
        min_replace_ratio: float = 0.9,
    ) -> dict[str, Any]:
        return tm_writer.write_core_bundle_pyiceberg(
            self.writer,
            plans,
            run_id=run_id,
            universe_version=universe_version,
            committed_at=committed_at,
            min_replace_ratio=min_replace_ratio,
        )

    def mutate_table(self, namespace: str, table_name: str, transform: Any) -> None:
        import pyarrow as pa

        catalog = self._catalog_factory()
        tbl = catalog.load_table((namespace, table_name))
        rows = tbl.scan().to_arrow().to_pylist()
        updated = transform(rows)
        arrow = pa.Table.from_pylist(updated, schema=tbl.schema().as_arrow())
        tbl.overwrite(arrow)

    def close(self) -> None:
        if self._tmpdir is not None:
            self._tmpdir.cleanup()
            self._tmpdir = None


def make_pyiceberg_writer(root: Path, name: str = "tm_test") -> PyIcebergBronzeWriter:
    return PyIcebergTestHarness(root, name=name).writer
