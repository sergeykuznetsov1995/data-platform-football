"""Validated cache envelopes and shared daily HTTP accounting for Understat."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import date, timedelta
import fcntl
import hashlib
import json
import logging
import os
from pathlib import Path
import tempfile
from typing import Any, Iterator


logger = logging.getLogger(__name__)
CACHE_VERSION = 2
DAILY_LIMIT = 500
ROTATION_LIMIT = 72
HTML_RESERVE = 60
# Leave room for later leagues, weekly probes and retries. Mandatory work is
# never dropped; the ledger warns if it alone exhausts the daily allowance.
ROTATION_RESERVE = 178


def _reject_nonfinite_constant(token: str) -> Any:
    raise ValueError(f"Non-finite JSON constant is not allowed: {token}")


def digest(value: Any) -> str:
    return hashlib.sha256(json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode()).hexdigest()


def read_json(path: Path) -> Any:
    try:
        return json.loads(
            path.read_text(encoding="utf-8"),
            parse_constant=_reject_nonfinite_constant,
        )
    except (OSError, ValueError):
        return None


def atomic_json(path: Path, value: Any) -> None:
    if path.exists() and path.is_dir():
        raise IsADirectoryError(f"JSON target path is a directory: {path}")
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary_raw = tempfile.mkstemp(
        prefix=f".{path.name}.", suffix=".tmp", dir=path.parent
    )
    temporary = Path(temporary_raw)
    fd_open = True
    replaced = False
    try:
        handle = os.fdopen(fd, "w", encoding="utf-8")
        fd_open = False
        with handle:
            json.dump(value, handle, ensure_ascii=False, allow_nan=False)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
        replaced = True
    finally:
        if fd_open:
            try:
                os.close(fd)
            except OSError:
                pass
        if not replaced:
            try:
                temporary.unlink(missing_ok=True)
            except OSError:
                pass


class CacheState:
    def __init__(self, cache_dir: Path | str | None):
        self.root = Path(cache_dir) if cache_dir is not None else None
        self.pending: dict[str, dict[str, Any]] = {}

    def invalidate(self, name: str) -> None:
        # Do this before HTTP, including refreshes returning identical payloads.
        if self.root is not None:
            (self.root / "validated" / name).unlink(missing_ok=True)

    def confirm(self) -> None:
        """Persist staged envelopes only after the scope has been published."""
        if self.root is not None:
            for name, record in self.pending.items():
                atomic_json(self.root / "validated" / name, record)
        self.pending.clear()

    def load(self, name: str, identity: list[Any]) -> dict[str, Any] | None:
        if self.root is None:
            return None
        record = read_json(self.root / "validated" / name)
        payload = read_json(self.root / name)
        if (not isinstance(record, dict) or record.get("version") != CACHE_VERSION
                or record.get("identity") != identity or not isinstance(payload, dict)
                or record.get("payload_hash") != digest(payload)
                or not isinstance(record.get("checked_on"), str)):
            return None
        return {**record, "payload": payload}

    def save(self, name: str, identity: list[Any], fingerprint: str,
             payload: dict[str, Any], today: date, *, match_date: str | None = None,
             staged: bool = False) -> None:
        if self.root is None:
            return
        # The response hash binds this state to the exact validated payload.
        # A crash or concurrent replacement can only cause a cache miss.
        record = {
            "version": CACHE_VERSION, "identity": identity,
            "fingerprint": fingerprint, "payload_hash": digest(payload),
            "checked_on": today.isoformat(), "match_date": match_date,
        }
        if staged:
            self.pending[name] = record
        else:
            atomic_json(self.root / "validated" / name, record)

    @contextmanager
    def ledger(self, today: date) -> Iterator[dict[str, Any]]:
        if self.root is None:
            yield {"requests": 0, "rotated": []}
            return
        self.root.mkdir(parents=True, exist_ok=True)
        with (self.root / "daily-http.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            target = self.root / f"daily-http-{today.isoformat()}.json"
            state = read_json(target)
            valid_ledger = (
                isinstance(state, dict)
                and bool(state)
                and type(state.get("requests")) is int
                and state["requests"] >= 0
                and isinstance(state.get("rotated", []), list)
                and all(isinstance(item, str) for item in state.get("rotated", []))
            )
            if not valid_ledger:
                state = {"requests": 0, "rotated": []}
                if target.exists():
                    state["accounting_unreliable"] = True
            else:
                state.setdefault("rotated", [])
            yield state
            atomic_json(target, state)

    def count_request(self, today: date) -> None:
        with self.ledger(today) as state:
            state["requests"] += 1
            if state["requests"] > DAILY_LIMIT:
                logger.warning("Understat daily HTTP budget exceeded: %s > %s; "
                               "mandatory data retained", state["requests"], DAILY_LIMIT)

    def claim_html(self, today: date, match_id: int | str | None = None) -> bool:
        """Reserve one optional GET atomically; untrustworthy accounting waits."""
        if self.root is None:
            return False
        self.root.mkdir(parents=True, exist_ok=True)
        with (self.root / "daily-http.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            target = self.root / f"daily-http-{today.isoformat()}.json"
            state = read_json(target)
            if not isinstance(state, dict) or state.get("accounting_unreliable"):
                return False
            requests = state.get("requests")
            html = state.get("html_requests", 0)
            matches = state.get("html_matches", [])
            if (not isinstance(matches, list) or (match_id is not None and str(match_id) in matches)):
                return False
            if (type(requests) is not int or type(html) is not int
                    or requests < 0 or html < 0
                    or requests >= DAILY_LIMIT or html >= HTML_RESERVE):
                return False
            state["requests"] += 1
            state["html_requests"] = html + 1
            if match_id is not None:
                state["html_matches"] = [*matches, str(match_id)]
            atomic_json(target, state)
            return True

    def rotation(self, today: date, mandatory: int) -> set[str]:
        if self.root is None:
            return set()
        with self.ledger(today) as state:
            existing_candidates = state.get("rotation_candidates")
            if not isinstance(existing_candidates, list) or not all(
                isinstance(item, str) for item in existing_candidates
            ):
                candidates = []
                from .catalog import LEAGUE_BY_CANONICAL
                for path in (self.root / "validated").glob("match_*.json"):
                    record = read_json(path)
                    if not isinstance(record, dict):
                        continue
                    identity = record.get("identity")
                    checked_on = record.get("checked_on")
                    if (
                        not isinstance(identity, list)
                        or len(identity) != 3
                        or not isinstance(checked_on, str)
                        or checked_on >= today.isoformat()
                    ):
                        continue
                    match_date = record.get("match_date")
                    if match_date is not None and (
                        not isinstance(match_date, str)
                        or match_date >= (today - timedelta(days=2)).isoformat()
                    ):
                        continue
                    league, year, _game = identity
                    if not isinstance(league, str) or type(year) is not int:
                        continue
                    definition = LEAGUE_BY_CANONICAL.get(league)
                    if definition is None:
                        continue
                    raw_confirmed = read_json(
                        self.root / "confirmed" / f"{definition.source_league}_{year}.json"
                    )
                    confirmed = raw_confirmed if isinstance(raw_confirmed, dict) else {}
                    if bool(confirmed.get("is_closed", year < today.year - 1)):
                        continue
                    candidates.append((checked_on, path.name))
                state["rotation_candidates"] = [name for _, name in sorted(candidates)[:ROTATION_LIMIT]]
            available = max(0, DAILY_LIMIT - state["requests"] - mandatory - ROTATION_RESERVE - HTML_RESERVE)
            names = [name for name in state["rotation_candidates"] if name not in state["rotated"]]
            return set(names[:available])

    def claim_rotation(self, name: str, today: date) -> bool:
        with self.ledger(today) as state:
            if (name in state["rotated"] or len(state["rotated"]) >= ROTATION_LIMIT
                    or state["requests"] >= DAILY_LIMIT - ROTATION_RESERVE - HTML_RESERVE):
                return False
            state["rotated"].append(name)
            return True
