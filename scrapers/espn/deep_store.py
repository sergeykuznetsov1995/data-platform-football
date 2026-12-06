"""Season depth registry and edition publication lock (#1513)."""
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
import fcntl
import hashlib
import os
from pathlib import Path

from threading import RLock
from .journal import _execute, _literal

DEPTH_TABLE = "iceberg.ops.espn_depth_v1"
RETRY_TABLE = "iceberg.ops.espn_deep_retry_v1"
PLAYER_RETRY_TABLE = "iceberg.ops.espn_deep_player_retry_v1"
DEPTH_COLUMNS = (
    ("competition_slug", "varchar"), ("source_season_year", "integer"),
    ("plays_count", "integer"), ("deep_level", "varchar"), ("has_xg", "boolean"),
    ("sample_event_id", "bigint"), ("checked_at", "timestamp(6)"),
    ("manifest_json", "varchar"), ("error", "varchar"),
)


@dataclass(frozen=True)
class Depth:
    competition_slug: str
    source_season_year: int
    plays_count: int | None = None
    deep_level: str | None = None
    has_xg: bool | None = None
    sample_event_id: int | None = None
    checked_at: datetime | None = None
    manifest_json: str | None = None
    error: str | None = None


def ensure_depth_table(conn):
    _execute(conn, "CREATE SCHEMA IF NOT EXISTS iceberg.ops")
    columns = ", ".join(f"{name} {kind}" for name, kind in DEPTH_COLUMNS)
    _execute(conn, f"CREATE TABLE IF NOT EXISTS {DEPTH_TABLE} ({columns})")
    for table in (RETRY_TABLE, PLAYER_RETRY_TABLE):
        _execute(conn, f"CREATE TABLE IF NOT EXISTS {table} (competition_slug varchar, "
                 "source_season_year integer, event_id bigint, retry_after timestamp(6))")


def load_retries(trino, slug, year, table=RETRY_TABLE):
    return dict(trino.execute_query(
        f"SELECT event_id, retry_after FROM {table} "
        "WHERE competition_slug = ? AND source_season_year = ?", (slug, year)))


def save_retry(conn, slug, year, event_id, retry_after, table=RETRY_TABLE):
    scope = (f"competition_slug = {_literal(slug, 'varchar')} "
             f"AND source_season_year = {int(year)} AND event_id = {int(event_id)}")
    if retry_after is None:
        _execute(conn, f"DELETE FROM {table} WHERE {scope}")
        return
    values = (f"{_literal(slug, 'varchar')}, {int(year)}, {int(event_id)}, "
              f"{_literal(retry_after, 'timestamp(6)')}")
    _execute(conn, f"MERGE INTO {table} t USING (VALUES ({values})) "
             "s (competition_slug, source_season_year, event_id, retry_after) "
             "ON t.competition_slug = s.competition_slug "
             "AND t.source_season_year = s.source_season_year AND t.event_id = s.event_id "
             "WHEN MATCHED THEN UPDATE SET retry_after = s.retry_after "
             "WHEN NOT MATCHED THEN INSERT (competition_slug, source_season_year, event_id, retry_after) "
             "VALUES (s.competition_slug, s.source_season_year, s.event_id, s.retry_after)")


def load_depth(trino, slug, year):
    names = ", ".join(name for name, _ in DEPTH_COLUMNS)
    rows = trino.execute_query(
        f"SELECT {names} FROM {DEPTH_TABLE} WHERE competition_slug = ? AND source_season_year = ?",
        (slug, year),
    )
    if len(rows) > 1:
        raise ValueError("duplicate depth registry key")
    return Depth(*rows[0]) if rows else None


def load_depths(trino, editions):
    """Depths for initial probe ordering, keyed by the requested edition."""
    depths = {(slug, year): None for slug, year in editions if year is not None}
    if not depths:
        return depths

    names = ", ".join(name for name, _ in DEPTH_COLUMNS)
    values = ", ".join("(?, ?)" for _ in depths)
    rows = trino.execute_query(
        f"SELECT {names} FROM {DEPTH_TABLE} "
        f"WHERE (competition_slug, source_season_year) IN (VALUES {values})",
        tuple(value for edition in depths for value in edition),
    )
    for row in rows:
        depth = Depth(*row)
        key = (depth.competition_slug, depth.source_season_year)
        if depths[key] is not None:
            raise ValueError("duplicate depth registry key")
        depths[key] = depth
    return depths


def save_depth(conn, depth):
    names = [name for name, _ in DEPTH_COLUMNS]
    values = ", ".join(("true" if depth.has_xg else "false")
                       if kind == "boolean" and depth.has_xg is not None
                       else _literal(getattr(depth, name), kind)
                       for name, kind in DEPTH_COLUMNS)
    updates = ", ".join(f"{name} = s.{name}" for name in names[2:])
    _execute(conn, f"MERGE INTO {DEPTH_TABLE} t USING (VALUES ({values})) s ({', '.join(names)}) "
             "ON t.competition_slug = s.competition_slug AND t.source_season_year = s.source_season_year "
             f"WHEN MATCHED THEN UPDATE SET {updates} WHEN NOT MATCHED THEN INSERT "
             f"({', '.join(names)}) VALUES ({', '.join('s.' + name for name in names)})")


_offline_lock = RLock()


def client_state_dir(client):
    path = getattr(getattr(client, "gate", None), "state_path", None)
    return Path(path).parent if path is not None else None


@contextmanager
def edition_lock(slug, year, state_dir=None):
    """Use the caller's shared state volume; offline calls stay in-process."""
    if state_dir is None:
        with _offline_lock:
            yield
        return
    root = Path(state_dir) / "edition-locks"
    root.mkdir(parents=True, exist_ok=True)
    key = hashlib.sha256(f"{slug}:{year}".encode()).hexdigest()
    descriptor = os.open(root / f"{key}.lock", os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX)
        yield
    finally:
        try:
            fcntl.flock(descriptor, fcntl.LOCK_UN)
        finally:
            os.close(descriptor)
