"""Computed history queue and local atomic scope leases; never stores completion.

Coverage and candidate availability always come from the Bronze journal. The
SQLite file belongs in the existing persistent Airflow logs volume.
"""
from __future__ import annotations

from contextlib import contextmanager
import hashlib
import json
import math
import re
import sqlite3
import uuid
from datetime import date
from pathlib import Path
from typing import Any, Iterable

from .catalog import CLASS_A_TOURNAMENT_IDS, PROBE_SCOPE_SPECS, CatalogSeason
from .domain import SeasonFormat, base_season_id

CHUNK_SIZE = 25
FIRST_HISTORY_YEAR = 2015  # Earlier seasons belong to the separate deep backfill (#1494).
COOLDOWN_SECONDS = 3600
# Schedule sync covers the entire season; historical lineups rarely change.
DEFERRED_REFRESH_SECONDS = 24 * 3600
# Longer than the task's 45-minute execution timeout, including kill grace.
LEASE_SECONDS = 3600
# After unsolved browser-level Cloudflare evidence only worker 0 keeps working (#1481, #1488).
DEGRADED_SECONDS = 900
# Warm cookie reuse TTL per opaque proxy member hash.
PROXY_COOKIE_TTL_SECONDS = 1800.0
PROXY_COOKIE_MAX_TTL_SECONDS = 3600.0
PROXY_COOKIE_EXPIRY_MARGIN_SECONDS = 30.0
# Content-addressed roster cache fallback TTL, staggered across scopes (24-25h).
ROSTER_CACHE_SECONDS = 24 * 3600
ROSTER_CACHE_JITTER_SECONDS = 3600
# Closed cup/stage feed redirect & defer cooldowns (#1488).
FEEDS_REDIRECT_COOLDOWN_SECONDS = 24 * 3600
FEEDS_REDIRECT_LONG_COOLDOWN_SECONDS = 72 * 3600
FEEDS_REDIRECT_LONG_STREAK = 3
# Persistent proxy quarantine TTLs keyed strictly by opaque member hash.
PROXY_HEALTH_FIRST_TTL_SECONDS = 1800.0
PROXY_HEALTH_REPEAT_TTL_SECONDS = 3600.0
PROXY_HEALTH_MAX_TTL_SECONDS = 7200.0
TOP_FIVE = {2, 3, 4, 5, 22}


def roster_cache_ttl(key: str) -> float:
    """Staggered 2-3h fallback TTL so unchanged scopes never refresh in lockstep."""
    jitter = int(hashlib.sha256(key.encode("utf-8")).hexdigest()[:8], 16) % ROSTER_CACHE_JITTER_SECONDS
    return float(ROSTER_CACHE_SECONDS + jitter)

def current_running() -> bool:
    from airflow.models.dagrun import DagRun
    from airflow.utils.session import create_session

    with create_session() as session:
        return session.query(DagRun).filter(
            DagRun.dag_id == "dag_ingest_whoscored", DagRun.state == "running",
        ).first() is not None


def share(key: str, workers: int) -> int:
    """Stable worker index of a scope; Python's hash() differs per process."""
    return int(hashlib.sha256(key.encode("utf-8")).hexdigest()[:16], 16) % workers


def _history_start_year(season: CatalogSeason, base: str, today: date) -> int | None:
    """Resolve the nominal start year, including the century omitted by YY pairs."""
    if season.scope.season_format is SeasonFormat.SINGLE_YEAR:
        return int(base)
    short_year = int(base[:2])
    compact_label = "".join((season.source_label or "").split())
    label = re.fullmatch(r"([0-9]{4})[-/]([0-9]{2}|[0-9]{4})", compact_label)
    # A qualifier may start in December of the preceding year. Dates resolve
    # the century, while the canonical season determines the year within it.
    reference_year = None
    if season.start:
        reference_year = season.start.year
    elif season.end:
        span = (int(base[2:]) - short_year) % 100
        reference_year = season.end.year - span
    if reference_year is not None:
        century = (reference_year - short_year + 50) // 100
        dated_year = century * 100 + short_year
    else:
        dated_year = None
    if label:
        year = int(label[1])
        if label[1][-2:] + label[2][-2:] != base or (dated_year is not None and dated_year != year):
            return None
        return year
    if dated_year is not None:
        return dated_year
    # A legacy YY pair alone identifies the most recent such season that could have started.
    return today.year - (today.year - short_year) % 100


def queue(catalog, *, today: date) -> list[dict]:
    """Current seasons and probes first, then authorized history through 2015/16."""
    grouped = {}
    for season in catalog.enabled_scopes():
        if season.start is not None and season.start > today:
            continue
        grouped.setdefault(season.scope.competition_id, []).append(season)
    result = []
    for league, seasons in grouped.items():
        tid = catalog.competition(league).tournament_id
        if tid not in CLASS_A_TOURNAMENT_IDS:
            seasons = [s for s in seasons if s.scope.spec in PROBE_SCOPE_SPECS]
        seasons.sort(key=lambda s: s.source_season_id or 0, reverse=True)
        admitted = 0
        for season in seasons:
            label = base_season_id(season.scope.season_id)
            start_year = _history_start_year(season, label, today)
            if start_year is None or not FIRST_HISTORY_YEAR <= start_year <= today.year:
                continue
            if season.source_season_id is None:
                raise ValueError(f"history requires source_season_id: {season.scope.spec}")
            if (admitted < 2 or label in {"2025", "2026", "2526"}
                    or season.scope.spec in PROBE_SCOPE_SPECS):
                wave = 1
            elif start_year <= 2024:
                wave = 2
            else:
                continue
            admitted += 1
            result.append({"season": season, "wave": wave, "top": tid in TOP_FIVE,
                           "key": season.scope.spec})
    return sorted(result, key=lambda s: (
        s["wave"], 0 if s["top"] else 1,
        -(s["season"].source_season_id or 0), s["key"],
    ))


def first_wave_ready(scopes: list[dict]) -> bool:
    first = [s["coverage"] for s in scopes if s["wave"] == 1]
    return bool(first) and all(c["schedule_ready"] and not c["unknown_stages"] for c in first) and (
        sum(c["closed"] for c in first) * 100 >=
        sum(c["closeable"] for c in first) * 99
    )


def pace(scopes: list[dict], *, parked: int) -> dict:
    closed = sum(s["coverage"]["closed_day"] for s in scopes)
    remaining = sum(s["coverage"]["closeable"] - s["coverage"]["closed"] for s in scopes)
    unresolved = sum(not s["coverage"]["schedule_ready"] or bool(s["coverage"]["unknown_stages"])
                     for s in scopes)
    return {"closed_day": closed, "remaining": remaining, "parked": parked,
            "unresolved_scopes": unresolved,
            "alert": closed == 0 and (remaining > 0 or unresolved > 0),
            "text": f"темп истории: {closed} матчей/сутки; остаток {remaining}; парковки {parked}"}


def _decode_proxy_cookies(raw_json: Any) -> list[dict[str, Any]] | None:
    try:
        decoded = json.loads(raw_json)
    except Exception:
        return None
    if not isinstance(decoded, list):
        return None
    cookies = [dict(c) for c in decoded if isinstance(c, dict) and c.get("name")]
    return cookies or None


def _cookies_still_valid(
    cookies: list[dict[str, Any]],
    updated_at: float,
    *,
    now: float,
    ttl_seconds: float,
) -> bool:
    """Return True while cached cookies are fresh and within cf_clearance expiry."""
    now_f = float(now)
    updated_f = float(updated_at)
    if updated_f > now_f + 60.0 or now_f - updated_f >= PROXY_COOKIE_MAX_TTL_SECONDS:
        return False
    for cookie in cookies:
        if cookie.get("name") == "cf_clearance":
            expiry = cookie.get("expiry")
            if (
                not isinstance(expiry, bool)
                and isinstance(expiry, (int, float))
                and math.isfinite(float(expiry))
                and float(expiry) > 0.0
            ):
                return now_f < float(expiry) - PROXY_COOKIE_EXPIRY_MARGIN_SECONDS
    return now_f - updated_f < float(ttl_seconds)


class HistoryState:
    def __init__(self, path: str | Path):
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        self.path = path
        with self._connect() as con:
            con.execute("BEGIN IMMEDIATE")
            con.execute("CREATE TABLE IF NOT EXISTS scopes (scope TEXT PRIMARY KEY, "
                        "token TEXT, lease_until REAL NOT NULL, next_at REAL NOT NULL, "
                        "duration REAL NOT NULL DEFAULT 0, failed INTEGER NOT NULL DEFAULT 0)")
            columns = {row[1] for row in con.execute("PRAGMA table_info(scopes)")}
            if "schedule_next_at" not in columns:
                con.execute("ALTER TABLE scopes ADD COLUMN schedule_next_at REAL NOT NULL DEFAULT 0")
            if "feeds_next_at" not in columns:
                con.execute("ALTER TABLE scopes ADD COLUMN feeds_next_at REAL NOT NULL DEFAULT 0")
            if "feeds_redirect_streak" not in columns:
                con.execute(
                    "ALTER TABLE scopes ADD COLUMN feeds_redirect_streak INTEGER NOT NULL DEFAULT 0"
                )
            con.execute("CREATE TABLE IF NOT EXISTS circuit (name TEXT PRIMARY KEY, "
                        "until REAL NOT NULL)")
            con.execute(
                "CREATE TABLE IF NOT EXISTS scope_rosters ("
                "scope TEXT PRIMARY KEY, "
                "fingerprint TEXT NOT NULL, "
                "player_ids_json TEXT NOT NULL, "
                "updated_at REAL NOT NULL)"
            )
            con.execute(
                "CREATE TABLE IF NOT EXISTS proxy_health ("
                "member_hash TEXT PRIMARY KEY, "
                "bad_until REAL NOT NULL, "
                "failures INTEGER NOT NULL DEFAULT 0, "
                "last_error TEXT NOT NULL DEFAULT '')"
            )
            con.execute(
                "CREATE TABLE IF NOT EXISTS proxy_cookies ("
                "member_hash TEXT PRIMARY KEY, "
                "cookies_json TEXT NOT NULL, "
                "user_agent TEXT NOT NULL DEFAULT '', "
                "updated_at REAL NOT NULL)"
            )
            con.execute(
                "CREATE TABLE IF NOT EXISTS runtime_kv ("
                "key TEXT PRIMARY KEY, "
                "value_json TEXT NOT NULL, "
                "expires_at REAL NOT NULL)"
            )

    @contextmanager
    def _connect(self):
        connection = sqlite3.connect(self.path, timeout=30)
        try:
            with connection:
                yield connection
        finally:
            connection.close()

    def reserve(self, scopes: list[dict], *, now: float):
        with self._connect() as con:
            con.execute("BEGIN IMMEDIATE")
            # A crashed process is parked once its lease expires, rather than
            # immediately monopolising the next run again.
            con.execute("UPDATE scopes SET token=NULL, next_at=?, failed=1 "
                        "WHERE token IS NOT NULL AND lease_until<=?",
                        (now + COOLDOWN_SECONDS, now))
            for scope in scopes:
                row = con.execute("SELECT token, next_at FROM scopes WHERE scope=?",
                                  (scope["key"],)).fetchone()
                if row and (row[0] is not None or row[1] > now):
                    continue
                token = uuid.uuid4().hex
                con.execute("INSERT INTO scopes(scope,token,lease_until,next_at) VALUES(?,?,?,0) "
                            "ON CONFLICT(scope) DO UPDATE SET token=excluded.token, "
                            "lease_until=excluded.lease_until",
                            (scope["key"], token, now + LEASE_SECONDS))
                return scope, token
        return None

    def deferred_refresh_due(self, key: str, token: str, *, now: float) -> bool:
        """Check the cooldown without spending an attempt before the egress probe."""
        with self._connect() as con:
            row = con.execute("SELECT schedule_next_at FROM scopes "
                              "WHERE scope=? AND token=? AND lease_until>?",
                              (key, token, now)).fetchone()
            if row is None:
                raise RuntimeError("history scope lease was lost")
            return row[0] <= now

    def reserve_deferred_refresh(self, key: str, token: str, *, now: float) -> bool:
        """Persist the attempt before schedule sync, even if the worker crashes."""
        with self._connect() as con:
            con.execute("BEGIN IMMEDIATE")
            row = con.execute("SELECT schedule_next_at FROM scopes "
                              "WHERE scope=? AND token=? AND lease_until>?",
                              (key, token, now)).fetchone()
            if row is None:
                raise RuntimeError("history scope lease was lost")
            if row[0] > now:
                return False
            con.execute("UPDATE scopes SET schedule_next_at=? WHERE scope=? AND token=?",
                        (now + DEFERRED_REFRESH_SECONDS, key, token))
            return True

    def release(self, key: str, token: str, *, now: float, failed: bool, duration: float, idle=False):
        with self._connect() as con:
            changed = con.execute("UPDATE scopes SET token=NULL, next_at=?, duration=?, failed=? "
                                  "WHERE scope=? AND token=?",
                                  (now + (COOLDOWN_SECONDS if failed or idle else 30), duration, int(failed), key, token))
            if changed.rowcount != 1:
                raise RuntimeError("history scope lease was lost")

    def parked(self, *, now: float) -> int:
        with self._connect() as con:
            return con.execute("SELECT COUNT(*) FROM scopes WHERE failed=1 AND next_at>?", (now,)).fetchone()[0]

    def trip_degraded(self, *, now: float) -> None:
        """Shared flag: every worker but 0 stops at its next scope boundary."""
        with self._connect() as con:
            con.execute("INSERT INTO circuit(name, until) VALUES('degraded', ?) "
                        "ON CONFLICT(name) DO UPDATE SET until=MAX(until, excluded.until)",
                        (now + DEGRADED_SECONDS,))

    def degraded(self, *, now: float) -> bool:
        with self._connect() as con:
            row = con.execute("SELECT until FROM circuit WHERE name='degraded'").fetchone()
            return row is not None and row[0] > now

    def get_scope_roster(
        self,
        key: str,
        *,
        fingerprint: str,
        now: float,
        max_age_seconds: float | None = None,
    ) -> set[int] | None:
        ttl = roster_cache_ttl(key) if max_age_seconds is None else float(max_age_seconds)
        if ttl <= 0:
            return None
        with self._connect() as con:
            row = con.execute(
                "SELECT fingerprint, player_ids_json, updated_at "
                "FROM scope_rosters WHERE scope=?",
                (key,),
            ).fetchone()
        if row is None or row[0] != fingerprint:
            return None
        age = float(now) - float(row[2])
        if age < 0 or age >= ttl:
            return None
        try:
            values = json.loads(row[1])
        except (TypeError, ValueError):
            return None
        if not isinstance(values, list):
            return None
        return {
            int(v)
            for v in values
            if isinstance(v, int) and not isinstance(v, bool)
        }

    def put_scope_roster(
        self,
        key: str,
        *,
        fingerprint: str,
        player_ids: Iterable[int],
        now: float,
    ) -> None:
        payload = json.dumps(
            sorted({int(v) for v in player_ids}),
            separators=(",", ":"),
        )
        with self._connect() as con:
            con.execute(
                "INSERT INTO scope_rosters(scope, fingerprint, player_ids_json, updated_at) "
                "VALUES(?, ?, ?, ?) "
                "ON CONFLICT(scope) DO UPDATE SET "
                "fingerprint=excluded.fingerprint, "
                "player_ids_json=excluded.player_ids_json, "
                "updated_at=excluded.updated_at",
                (key, fingerprint, payload, float(now)),
            )

    def feeds_due_allowed(self, key: str, *, now: float) -> bool:
        with self._connect() as con:
            row = con.execute(
                "SELECT feeds_next_at FROM scopes WHERE scope=?",
                (key,),
            ).fetchone()
            return row is None or float(row[0]) <= float(now)

    def defer_feeds(
        self,
        key: str,
        token: str,
        *,
        now: float,
        until: float | None = None,
        redirected: bool = False,
    ) -> float:
        with self._connect() as con:
            con.execute("BEGIN IMMEDIATE")
            row = con.execute(
                "SELECT feeds_next_at, feeds_redirect_streak FROM scopes "
                "WHERE scope=? AND token=?",
                (key, token),
            ).fetchone()
            if row is None:
                return float(now)
            current_until = float(row[0])
            streak = int(row[1])
            if redirected:
                streak += 1
                cooldown = (
                    FEEDS_REDIRECT_LONG_COOLDOWN_SECONDS
                    if streak >= FEEDS_REDIRECT_LONG_STREAK
                    else FEEDS_REDIRECT_COOLDOWN_SECONDS
                )
                target_until = max(current_until, float(now) + cooldown)
                con.execute(
                    "UPDATE scopes SET feeds_next_at=?, feeds_redirect_streak=? "
                    "WHERE scope=? AND token=?",
                    (target_until, streak, key, token),
                )
            else:
                target_until = max(
                    current_until,
                    float(until) if until is not None else float(now) + COOLDOWN_SECONDS,
                )
                con.execute(
                    "UPDATE scopes SET feeds_next_at=? WHERE scope=? AND token=?",
                    (target_until, key, token),
                )
            return target_until

    def clear_feeds_redirect(self, key: str, token: str) -> None:
        with self._connect() as con:
            con.execute(
                "UPDATE scopes SET feeds_next_at=0, feeds_redirect_streak=0 "
                "WHERE scope=? AND token=?",
                (key, token),
            )

    def record_proxy_failure(
        self,
        member_hash: str,
        *,
        now: float,
        error: str = "",
    ) -> float:
        with self._connect() as con:
            con.execute("BEGIN IMMEDIATE")
            row = con.execute(
                "SELECT bad_until, failures FROM proxy_health WHERE member_hash=?",
                (member_hash,),
            ).fetchone()
            if row is not None and float(row[0]) > float(now) - PROXY_HEALTH_MAX_TTL_SECONDS:
                failures = int(row[1]) + 1
            else:
                failures = 1
            if failures <= 1:
                ttl = PROXY_HEALTH_FIRST_TTL_SECONDS
            elif failures <= 3:
                ttl = PROXY_HEALTH_REPEAT_TTL_SECONDS
            else:
                ttl = PROXY_HEALTH_MAX_TTL_SECONDS
            bad_until = float(now) + ttl
            con.execute(
                "INSERT INTO proxy_health(member_hash, bad_until, failures, last_error) "
                "VALUES(?, ?, ?, ?) "
                "ON CONFLICT(member_hash) DO UPDATE SET "
                "bad_until=excluded.bad_until, "
                "failures=excluded.failures, "
                "last_error=excluded.last_error",
                (member_hash, bad_until, failures, str(error)[:200]),
            )
            return bad_until

    def record_proxy_success(self, member_hash: str) -> None:
        with self._connect() as con:
            con.execute("DELETE FROM proxy_health WHERE member_hash=?", (member_hash,))

    def bad_proxy_members(self, *, now: float) -> set[str]:
        with self._connect() as con:
            rows = con.execute(
                "SELECT member_hash FROM proxy_health "
                "WHERE bad_until > ? AND last_error NOT IN ('direct_http_403', 'direct_http_403_after_replay')",
                (float(now),),
            ).fetchall()
        return {str(r[0]) for r in rows}

    def get_coverage_cache(
        self, snaps_key: str, *, now: float
    ) -> dict[tuple[str, str], dict[str, Any]] | None:
        cache_key = f"coverage:{snaps_key}"
        with self._connect() as con:
            row = con.execute(
                "SELECT value_json FROM runtime_kv WHERE key=? AND expires_at>?",
                (cache_key, float(now)),
            ).fetchone()
        if row is None:
            return None
        try:
            decoded = json.loads(row[0])
        except (TypeError, ValueError):
            return None
        if not isinstance(decoded, list):
            return None
        restored: dict[tuple[str, str], dict[str, Any]] = {}
        for item in decoded:
            if not isinstance(item, list) or len(item) != 3 or not isinstance(item[2], dict):
                return None
            entry = dict(item[2])
            for tuple_key in ("stage_ids", "checked_stage_ids"):
                if tuple_key in entry and isinstance(entry[tuple_key], list):
                    entry[tuple_key] = tuple(int(x) for x in entry[tuple_key])
            restored[(str(item[0]), str(item[1]))] = entry
        return restored

    def put_coverage_cache(
        self,
        snaps_key: str,
        coverage: dict[tuple[str, str], dict[str, Any]] | Any,
        *,
        now: float,
        ttl_seconds: float = 55.0,
    ) -> None:
        cache_key = f"coverage:{snaps_key}"
        payload = json.dumps(
            [[str(lg), str(sn), dict(row)] for (lg, sn), row in coverage.items()],
            separators=(",", ":"),
        )
        expires_at = float(now) + float(ttl_seconds)
        with self._connect() as con:
            con.execute(
                "DELETE FROM runtime_kv WHERE key LIKE 'coverage:%' AND key != ? AND expires_at <= ?",
                (cache_key, float(now)),
            )
            con.execute(
                "INSERT INTO runtime_kv(key, value_json, expires_at) VALUES(?, ?, ?) "
                "ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json, "
                "expires_at=excluded.expires_at",
                (cache_key, payload, expires_at),
            )

    def schema_ready(self, signature: str, *, now: float) -> bool:
        with self._connect() as con:
            row = con.execute(
                "SELECT 1 FROM runtime_kv WHERE key=? AND expires_at>?",
                (f"schema:{signature}", float(now)),
            ).fetchone()
        return row is not None

    def mark_schema_ready(
        self, signature: str, *, now: float, ttl_seconds: float = 21600.0
    ) -> None:
        with self._connect() as con:
            con.execute(
                "INSERT INTO runtime_kv(key, value_json, expires_at) VALUES(?, '1', ?) "
                "ON CONFLICT(key) DO UPDATE SET value_json='1', expires_at=excluded.expires_at",
                (f"schema:{signature}", float(now) + float(ttl_seconds)),
            )

    def get_proxy_cookies(
        self,
        member_hash: str,
        *,
        now: float,
        ttl_seconds: float = PROXY_COOKIE_TTL_SECONDS,
    ) -> tuple[list[dict[str, Any]], str] | None:
        with self._connect() as con:
            row = con.execute(
                "SELECT cookies_json, user_agent, updated_at FROM proxy_cookies "
                "WHERE member_hash=?",
                (member_hash,),
            ).fetchone()
        if row is None:
            return None
        cookies = _decode_proxy_cookies(row[0])
        if not cookies:
            return None
        if not _cookies_still_valid(
            cookies, float(row[2]), now=now, ttl_seconds=ttl_seconds
        ):
            return None
        return cookies, str(row[1] or "")

    def warm_proxy_members(
        self,
        *,
        now: float,
        ttl_seconds: float = PROXY_COOKIE_TTL_SECONDS,
    ) -> list[str]:
        """Return non-quarantined warm member hashes ordered freshest-first."""
        bad = self.bad_proxy_members(now=now)
        with self._connect() as con:
            rows = con.execute(
                "SELECT member_hash, cookies_json, updated_at "
                "FROM proxy_cookies ORDER BY updated_at DESC"
            ).fetchall()
        warm: list[str] = []
        for member_hash, cookies_json, updated_at in rows:
            member = str(member_hash)
            if member in bad:
                continue
            cookies = _decode_proxy_cookies(cookies_json)
            if not cookies:
                continue
            if _cookies_still_valid(
                cookies, float(updated_at), now=now, ttl_seconds=ttl_seconds
            ):
                warm.append(member)
        return warm

    def put_proxy_cookies(
        self,
        member_hash: str,
        cookies: Any,
        *,
        user_agent: str = "",
        now: float,
    ) -> None:
        sanitized: list[dict[str, Any]] = []
        for item in cookies or ():
            if not isinstance(item, dict) and not hasattr(item, "get"):
                continue
            name = str(item.get("name") or "").strip()
            if not name:
                continue
            entry: dict[str, Any] = {
                "name": name,
                "value": str(item.get("value", "")),
            }
            if item.get("domain"):
                entry["domain"] = str(item["domain"])
            if item.get("path"):
                entry["path"] = str(item["path"])
            raw_expiry = item.get("expiry")
            if raw_expiry is None:
                raw_expiry = item.get("expires")
            if (
                not isinstance(raw_expiry, bool)
                and isinstance(raw_expiry, (int, float))
                and math.isfinite(float(raw_expiry))
                and float(raw_expiry) > 0.0
            ):
                entry["expiry"] = float(raw_expiry)
            sanitized.append(entry)
        if not sanitized:
            return
        with self._connect() as con:
            con.execute(
                "INSERT INTO proxy_cookies(member_hash, cookies_json, user_agent, updated_at) "
                "VALUES(?, ?, ?, ?) "
                "ON CONFLICT(member_hash) DO UPDATE SET "
                "cookies_json=excluded.cookies_json, "
                "user_agent=excluded.user_agent, "
                "updated_at=excluded.updated_at",
                (member_hash, json.dumps(sanitized), str(user_agent or "").strip(), float(now)),
            )

    def clear_proxy_cookies(self, member_hash: str) -> None:
        with self._connect() as con:
            con.execute("DELETE FROM proxy_cookies WHERE member_hash=?", (member_hash,))
