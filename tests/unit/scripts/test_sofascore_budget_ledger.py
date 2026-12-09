"""#1349: stale zero-byte reservations are reaped, paid ones never are."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from scripts.proxy_filter.budget import (
    RESERVATION_TTL_SECONDS,
    ProxyBudgetExceeded,
    SharedBudgetLedger,
)

pytestmark = pytest.mark.unit

RUN = "scheduled__2026-09-22--T-S::season::alloc-1"


def _ledger(tmp_path, *, limit=1000, measured_max=1000):
    policy = SimpleNamespace(
        artifact_id="a" * 64,
        hard_run_bytes=limit,
        reservation_for=lambda endpoint: measured_max,
    )
    return SharedBudgetLedger(tmp_path / "proxy-budget-ledger.json", policy)


def _age(ledger, **created_ago_seconds):
    """Backdate the named reservations (by endpoint) in the ledger file."""
    payload = json.loads(ledger.path.read_text())
    now = datetime.now(timezone.utc)
    for item in payload["runs"][RUN]["reservations"].values():
        seconds = created_ago_seconds.get(item["endpoint"])
        if seconds is None:
            continue
        if seconds == "missing":
            item.pop("created_at", None)
        else:
            item["created_at"] = (now - timedelta(seconds=seconds)).isoformat()
    ledger.path.write_text(json.dumps(payload))


def test_leaked_zero_byte_reservation_blocks_the_run_until_reaped(tmp_path):
    ledger = _ledger(tmp_path)
    ledger.reserve(RUN, "season_events")  # the leaked attempt's reservation
    with pytest.raises(ProxyBudgetExceeded, match="budget exhausted before endpoint"):
        ledger.reserve(RUN, "season_events")

    _age(ledger, season_events=RESERVATION_TTL_SECONDS + 1)
    token, amount = ledger.reserve(RUN, "season_events")

    assert amount == 1000
    snapshot = ledger.snapshot(RUN)
    assert len(snapshot["reservations"]) == 1
    [reaped] = snapshot["reaped"]
    assert reaped["endpoint"] == "season_events"
    assert reaped["reserved_bytes"] == 1000
    assert reaped["created_at"]
    assert reaped["reaped_at"]
    assert snapshot["spent_provider_bytes"] == 0
    assert ledger.finish(RUN, token, reported_provider_bytes=0) == 0


def test_paid_and_fresh_reservations_are_never_reaped(tmp_path):
    ledger = _ledger(tmp_path, limit=1000, measured_max=300)
    paid, _ = ledger.reserve(RUN, "paid")
    ledger.consume(RUN, paid, 10)
    ledger.reserve(RUN, "fresh")
    _age(ledger, paid=RESERVATION_TTL_SECONDS * 4, fresh=100)

    ledger.reserve(RUN, "next")

    snapshot = ledger.snapshot(RUN)
    assert snapshot["reaped"] == []
    assert sorted(item["endpoint"] for item in snapshot["reservations"].values()) == [
        "fresh",
        "next",
        "paid",
    ]
    assert snapshot["spent_provider_bytes"] == 10


def test_reservation_without_created_at_counts_as_expired(tmp_path):
    ledger = _ledger(tmp_path)
    ledger.reserve(RUN, "legacy")
    _age(ledger, legacy="missing")

    ledger.reserve(RUN, "next")

    snapshot = ledger.snapshot(RUN)
    assert [item["endpoint"] for item in snapshot["reaped"]] == ["legacy"]
    assert snapshot["reaped"][0]["created_at"] is None


def test_atomic_writes_do_not_double_close_wrapped_fd(tmp_path, monkeypatch):
    from scripts.proxy_filter import budget as budget_mod

    ledger = _ledger(tmp_path)
    closed_fds = []
    real_close = budget_mod.os.close

    def track_close(fd):
        closed_fds.append(fd)
        real_close(fd)

    class _ExplodingStream:
        def __init__(self, stream):
            self._stream = stream

        def __enter__(self):
            self._stream.__enter__()
            return self

        def __exit__(self, *args):
            return self._stream.__exit__(*args)

        def write(self, _text):
            raise OSError("injected stream write failure")

        def flush(self):
            pass

        def fileno(self):
            return self._stream.fileno()

    real_fdopen = budget_mod.os.fdopen
    monkeypatch.setattr(budget_mod.os, "close", track_close)
    monkeypatch.setattr(
        budget_mod.os,
        "fdopen",
        lambda fd, mode, encoding=None: _ExplodingStream(real_fdopen(fd, mode, encoding=encoding)),
    )

    closed_fds.clear()
    with pytest.raises(OSError, match="injected stream write failure"):
        ledger._write({"schema_version": 1, "runs": {}})
    # os.fdopen owns and closes the FD once; the except block must NOT call os.close(fd).
    assert closed_fds == []

    with pytest.raises(OSError, match="injected stream write failure"):
        budget_mod._write_artifact_atomic(tmp_path / "artifact.json", {"ok": True})
    assert closed_fds == []


def test_reaped_history_is_bounded_by_max_reaped_history(tmp_path):
    from scripts.proxy_filter import budget as budget_mod

    ledger = _ledger(tmp_path, limit=10_000, measured_max=100)
    payload = ledger._read()
    run = ledger._run(payload, RUN)
    now = datetime.now(timezone.utc)
    stale_iso = (now - timedelta(seconds=RESERVATION_TTL_SECONDS + 10)).isoformat()
    for i in range(budget_mod.MAX_REAPED_HISTORY + 15):
        run["reservations"][f"tok-{i}"] = {
            "endpoint": f"ep-{i}",
            "reserved_bytes": 100,
            "consumed_bytes": 0,
            "created_at": stale_iso,
        }
    ledger._reap_stale_reservations(run, RUN)
    assert len(run["reaped"]) == budget_mod.MAX_REAPED_HISTORY
    assert run["reaped"][-1]["endpoint"] == f"ep-{budget_mod.MAX_REAPED_HISTORY + 14}"
