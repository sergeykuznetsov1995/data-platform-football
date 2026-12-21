"""Pure-PyIceberg Bronze writer for ClubElo (#2732, zero Trino dependencies)."""

from __future__ import annotations

import time
from typing import Any, Callable, Optional

from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter

SNAPSHOT_SOURCE = "clubelo"


class ClubEloIcebergWriter(PyIcebergBronzeWriter):
    """Zero-Trino Bronze Iceberg writer for ClubElo (#2732)."""

    source: str = SNAPSHOT_SOURCE

    def __init__(
        self,
        *,
        catalog_factory: Optional[Callable[[], Any]] = None,
        catalog_name: str = "clubelo_pyiceberg_writer",
        max_commit_retries: int = 5,
        retry_base_seconds: float = 0.5,
        retry_cap_seconds: float = 8.0,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        super().__init__(
            catalog_factory=catalog_factory,
            catalog_name=catalog_name,
            max_commit_retries=max_commit_retries,
            retry_base_seconds=retry_base_seconds,
            retry_cap_seconds=retry_cap_seconds,
            sleep=sleep,
        )

    def close(self) -> None:
        """No-op lifecycle hook (PyIceberg REST catalog uses stateless requests)."""
