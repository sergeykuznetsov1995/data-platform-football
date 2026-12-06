"""Open editions of the live tournaments between waves (#1504).

A small file cache next to the gate state (``$AIRFLOW_HOME/state/espn/
editions.json``, env ``ESPN_EDITIONS_STATE_PATH``).  It is derived entirely
from ESPN core: when it is missing, unreadable or older than 24 hours the wave
planner reads ``leagues/{slug}`` of every live target and moves the editions
through ``plan_editions`` (season transition, #1501).  Losing the file is
harmless — the next wave recomputes it (~161 requests a day).  A league core
did not answer is remembered in ``failed`` and read again by every wave until
it answers; until then a league without any known edition is red in the wave.
"""

from __future__ import annotations

import fcntl
import json
import logging
import os
import uuid
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Callable, Iterable, Iterator, Mapping, Sequence

from . import urls
from .core_lists import parse_league_current_season
from .denominator import DenominatorRow
from .editions import EditionState, plan_editions
from .models import SeasonType
from .parser_common import EspnParseError
from .transport_contracts import (
    AllOriginsBlocked,
    DirectTransportError,
    OriginBlocked,
    HttpStatusError,
    InvalidJsonError,
    ResponseTooLarge,
    RetryExhausted,
)

logger = logging.getLogger(__name__)

EDITIONS_STATE_ENV = "ESPN_EDITIONS_STATE_PATH"
MAX_AGE = timedelta(hours=24)
STATE_VERSION = 1
# One league failing is not a wave failure: its known editions stay; a single
# 403 (OriginBlocked) is one of them.  Gate closures (AllOriginsBlocked — a
# subclass, re-raised first —, LaneClosed, DailyCapExceeded) propagate.
_LEAGUE_ERRORS = (
    DirectTransportError,
    OriginBlocked,
    EspnParseError,
    HttpStatusError,
    InvalidJsonError,
    ResponseTooLarge,
    RetryExhausted,
)


def default_state_path() -> Path:
    configured = os.environ.get(EDITIONS_STATE_ENV, "").strip()
    if configured:
        return Path(configured)
    home = os.environ.get("AIRFLOW_HOME", "").strip() or "/opt/airflow"
    return Path(home) / "state" / "espn" / "editions.json"


@dataclass(frozen=True, slots=True)
class EditionsSnapshot:
    refreshed_at: datetime
    editions: tuple[EditionState, ...]
    # slug -> "<Type>: <message>" of the last failed core read.
    failed: Mapping[str, str] = field(default_factory=dict)

    def of(self, slug: str) -> tuple[EditionState, ...]:
        return tuple(state for state in self.editions if state.competition_slug == slug)

    def open_of(self, slug: str) -> tuple[EditionState, ...]:
        return tuple(state for state in self.of(slug) if state.open)

    def edition(self, slug: str, year: int) -> EditionState | None:
        return next((state for state in self.of(slug) if state.year == year), None)


def _encode_type(item: SeasonType) -> dict:
    return {
        "id": item.id,
        "name": item.name,
        "start_date": item.start_date.isoformat() if item.start_date else None,
        "end_date": item.end_date.isoformat() if item.end_date else None,
        "source_type_id": item.source_type_id,
        "slug": item.slug,
    }


def _decode_type(raw: Mapping) -> SeasonType:
    if not isinstance(raw, Mapping):
        raise ValueError("editions state type entry must be an object")
    raw_id = raw["id"]
    if isinstance(raw_id, bool):
        raise ValueError("editions state type id must be an integer")
    start, end = raw.get("start_date"), raw.get("end_date")
    source_type_id = raw.get("source_type_id")
    if isinstance(source_type_id, bool):
        raise ValueError("editions state source_type_id must be an integer")
    return SeasonType(
        id=int(raw_id),
        name=raw.get("name"),
        start_date=date.fromisoformat(start) if start else None,
        end_date=date.fromisoformat(end) if end else None,
        source_type_id=int(source_type_id) if source_type_id is not None else None,
        slug=raw.get("slug"),
    )


def _encode(snapshot: EditionsSnapshot) -> str:
    return json.dumps(
        {
            "version": STATE_VERSION,
            "refreshed_at": snapshot.refreshed_at.isoformat(),
            "editions": [
                {
                    "slug": state.competition_slug,
                    "year": state.year,
                    "display_name": state.display_name,
                    "start": state.start.isoformat(),
                    "end": state.end.isoformat(),
                    "open": state.open,
                    "types": [_encode_type(item) for item in state.types],
                }
                for state in snapshot.editions
            ],
            "failed": dict(sorted(snapshot.failed.items())),
        },
        sort_keys=True,
        separators=(",", ":"),
    )


def _decode(text: str) -> EditionsSnapshot:
    document = json.loads(text)
    if not isinstance(document, dict) or document.get("version") != STATE_VERSION:
        raise ValueError("unknown editions state format")
    refreshed_raw = document["refreshed_at"]
    if not isinstance(refreshed_raw, str):
        raise ValueError("editions state refreshed_at must be an ISO string")
    refreshed_at = datetime.fromisoformat(refreshed_raw)
    if refreshed_at.tzinfo is None:
        raise ValueError("editions state refreshed_at must be timezone-aware")
    raw_editions = document["editions"]
    if not isinstance(raw_editions, list):
        raise ValueError("editions state editions must be a list")
    raw_failed = document.get("failed", {})
    if not isinstance(raw_failed, Mapping):
        raise ValueError("editions state failed must be an object")
    editions_out: list[EditionState] = []
    for item in raw_editions:
        if not isinstance(item, Mapping):
            raise ValueError("editions state entry must be an object")
        raw_year = item["year"]
        raw_open = item["open"]
        raw_types = item.get("types", ())
        if isinstance(raw_year, bool) or not isinstance(raw_open, bool):
            raise ValueError("editions state year/open has invalid type")
        if not isinstance(raw_types, (list, tuple)):
            raise ValueError("editions state types must be a list")
        if not isinstance(item["slug"], str) or not isinstance(item["display_name"], str):
            raise ValueError("editions state slug/display_name must be strings")
        editions_out.append(
            EditionState(
                item["slug"],
                int(raw_year),
                item["display_name"],
                date.fromisoformat(item["start"]),
                date.fromisoformat(item["end"]),
                # A file written before the types were kept has no such key.
                types=tuple(_decode_type(raw) for raw in raw_types),
                open=raw_open,
            )
        )
    return EditionsSnapshot(
        refreshed_at,
        tuple(editions_out),
        {str(key): str(value) for key, value in raw_failed.items()},
    )


def load(path: Path) -> EditionsSnapshot | None:
    """The cached snapshot; None when missing or unreadable (recomputed)."""

    try:
        return _decode(Path(path).read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None
    except (ValueError, KeyError, TypeError) as exc:
        logger.warning("ESPN editions state %s is unreadable, recomputing: %s", path, exc)
        return None


def save(path: Path, snapshot: EditionsSnapshot) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f"{path.name}.tmp-{os.getpid()}-{uuid.uuid4().hex}")
    payload = _encode(snapshot)
    try:
        with temporary.open("w", encoding="utf-8") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise


@contextmanager
def _locked(path: Path) -> Iterator[None]:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor = os.open(path.with_name(path.name + ".lock"), os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX)
        yield
    finally:
        try:
            fcntl.flock(descriptor, fcntl.LOCK_UN)
        finally:
            os.close(descriptor)


def refresh(
    client,
    rows: Iterable[DenominatorRow],
    known: Sequence[EditionState],
    schedule_terminal: Mapping[str, Mapping[int, bool]],
    *,
    now: datetime,
) -> EditionsSnapshot:
    """Read every live target's current season from core and plan its editions.

    ``schedule_terminal[slug][year]`` is True when every bronze match of that
    edition is terminal (an older edition closes only then).
    """

    editions: list[EditionState] = []
    failed: dict[str, str] = {}
    for row in sorted(rows, key=lambda item: item.slug):
        previous = [state for state in known if state.competition_slug == row.slug]
        request = urls.league_detail(row.slug)
        try:
            result = client.fetch_json(
                request.url, request.endpoint, request.params, force_refresh=True
            )
            current = parse_league_current_season(result.json_data)
            plan = plan_editions(
                current,
                previous,
                schedule_terminal.get(row.slug, {}),
                competition_slug=row.slug,
            )
        except AllOriginsBlocked:
            raise
        except _LEAGUE_ERRORS as exc:
            logger.warning(
                "ESPN editions of %s not refreshed, %d known kept: %s: %s",
                row.slug,
                len(previous),
                type(exc).__name__,
                exc,
            )
            editions.extend(previous)
            failed[row.slug] = f"{type(exc).__name__}: {exc}"
            continue
        editions.extend(plan.open_now + plan.close_now + plan.keep)
    return EditionsSnapshot(now, tuple(editions), failed)


def load_or_refresh(
    path: Path,
    *,
    client,
    rows: Sequence[DenominatorRow],
    schedule_terminal: Callable[[], Mapping[str, Mapping[int, bool]]],
    now: datetime,
) -> EditionsSnapshot:
    """Cached snapshot when younger than 24 h, else a refreshed and saved one.

    Leagues that failed last time are read again even in a fresh snapshot.
    """

    if now.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    with _locked(path):
        snapshot = load(path)
        if snapshot is not None and now - snapshot.refreshed_at < MAX_AGE:
            retry = [row for row in rows if row.slug in snapshot.failed]
            if not retry:
                return snapshot
            again = refresh(client, retry, snapshot.editions, schedule_terminal(), now=now)
            slugs = {row.slug for row in retry}
            merged = EditionsSnapshot(
                snapshot.refreshed_at,
                tuple(s for s in snapshot.editions if s.competition_slug not in slugs)
                + again.editions,
                again.failed,
            )
            save(path, merged)
            return merged
        known = snapshot.editions if snapshot is not None else ()
        fresh = refresh(client, rows, known, schedule_terminal(), now=now)
        save(path, fresh)
        return fresh


__all__ = [
    "EDITIONS_STATE_ENV",
    "EditionsSnapshot",
    "MAX_AGE",
    "default_state_path",
    "load",
    "load_or_refresh",
    "refresh",
    "save",
]
