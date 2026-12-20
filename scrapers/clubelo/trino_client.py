"""Trino manager and backward-compatible ClubElo Iceberg writer exports."""

import os

from scrapers.base.trino_manager import TrinoTableManager
from scrapers.clubelo.iceberg_writer import (
    SNAPSHOT_SOURCE,
    SNAPSHOT_STAMP,
    ClubEloIcebergWriter,
)
from scrapers.clubelo.trino_auth import connect, source_password


class ClubEloTrinoTableManager(TrinoTableManager):
    """Trino manager authenticated as ``src_clubelo`` for read-only/admin scripts."""

    def __init__(self, *, host=None, port=None, catalog="iceberg"):
        password = source_password()
        super().__init__(
            host=host or os.environ.get("TRINO_HOST", "trino"),
            port=port or int(os.environ.get("TRINO_PORT", "8443")),
            user="src_clubelo",
            catalog=catalog,
        )
        self._password = password

    def _connect_with_retry(self):
        # A missing credential on reopen must not trip the shared unreachable flag.
        source_password()
        return super()._connect_with_retry()

    def _create_connection(self):
        return connect(host=self.host, port=self.port, catalog=self.catalog)


__all__ = [
    "ClubEloIcebergWriter",
    "ClubEloTrinoTableManager",
    "SNAPSHOT_SOURCE",
    "SNAPSHOT_STAMP",
]
