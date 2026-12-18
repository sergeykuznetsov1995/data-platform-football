"""Offline checks for durable daily transfer accounting and freshness."""

from datetime import datetime, timedelta, timezone
import sqlite3

import pytest

from scrapers.fotmob.transfers import (
    TRANSFER_MAX_DIRECT_MIB,
    TRANSFER_MAX_REQUESTS,
    TransferState,
    read_transfer_status,
)

NOW = datetime(2026, 10, 10, 0, 30, tzinfo=timezone.utc)


def test_missing_status_is_red_and_does_not_create_state(tmp_path):
    path = tmp_path / "absent" / "transfers.sqlite3"
    status = read_transfer_status(NOW, path=path)
    assert not status["daily_complete"]
    assert not status["budget_exhausted"]
    assert status["family_summary"]["status"] == "red"
    assert not path.parent.exists()


def test_each_competition_controls_freshness_and_exact_48h_boundary(tmp_path):
    path = tmp_path / "transfers.sqlite3"
    state = TransferState(path)
    state.record_catalog([47, 48], NOW, complete=True)
    state.record_completion(47, NOW)
    state.record_completion(48, NOW - timedelta(hours=48))
    assert read_transfer_status(NOW, path=path)["family_summary"]["status"] == "green"
    status = read_transfer_status(NOW + timedelta(seconds=1), path=path)
    assert status["family_summary"]["fresh_count"] == 1
    assert status["family_summary"]["stale_count"] == 1
    assert status["family_summary"]["status"] == "red"
    assert not status["daily_complete"]


def test_catalogue_change_and_stale_catalogue_cannot_be_green(tmp_path):
    path = tmp_path / "transfers.sqlite3"
    state = TransferState(path)
    state.record_catalog([47], NOW, complete=True)
    state.record_completion(47, NOW)
    assert read_transfer_status(NOW, path=path)["daily_complete"]
    state.record_catalog([47, 48], NOW, complete=True)
    assert read_transfer_status(NOW, path=path)["family_summary"]["unknown_count"] == 1
    state.record_completion(48, NOW)
    state.record_catalog([47, 48], NOW - timedelta(hours=49), complete=True)
    assert read_transfer_status(NOW, path=path)["family_summary"]["status"] == "red"
    state.record_catalog([47, 48], NOW, complete=False)
    assert not read_transfer_status(NOW, path=path)["daily_complete"]


def test_budget_retry_uses_only_remaining_daily_capacity(tmp_path):
    path = tmp_path / "transfers.sqlite3"
    first = TransferState(path)
    lease = first.reserve(NOW)
    assert lease["requests"] == TRANSFER_MAX_REQUESTS
    assert TransferState(path).reserve(NOW) is None
    first.finalize(lease, requests=123, direct_bytes=2048)
    retry = TransferState(path)
    next_lease = retry.reserve(NOW + timedelta(minutes=30))
    assert next_lease["requests"] == TRANSFER_MAX_REQUESTS - 123
    assert next_lease["direct_bytes"] == TRANSFER_MAX_DIRECT_MIB * 1024 * 1024 - 2048
    retry.finalize(next_lease, requests=10, direct_bytes=512)
    budget = read_transfer_status(NOW, path=path)["daily_budget"]
    assert budget["requests"] == 133
    assert budget["direct_bytes"] == 2560
    assert not budget["reserved"]


def test_crash_reservation_is_fail_closed_until_next_day(tmp_path):
    path = tmp_path / "transfers.sqlite3"
    state = TransferState(path)
    state.reserve(NOW)
    restarted = TransferState(path)
    assert restarted.reserve(NOW) is None
    assert read_transfer_status(NOW, path=path)["budget_exhausted"]
    assert (
        restarted.reserve(NOW + timedelta(days=1))["requests"] == TRANSFER_MAX_REQUESTS
    )


def test_byte_overrun_is_visible_and_never_refunded(tmp_path):
    path = tmp_path / "transfers.sqlite3"
    state = TransferState(path)
    lease = state.reserve(NOW)
    state.finalize(lease, requests=10, direct_bytes=lease["direct_bytes"] + 3)
    status = read_transfer_status(NOW, path=path)
    assert status["daily_budget"]["direct_bytes"] == lease["direct_bytes"] + 3
    assert status["budget_exhausted"]
    assert state.reserve(NOW) is None


def test_corrupt_state_is_not_reset(tmp_path):
    path = tmp_path / "transfers.sqlite3"
    path.write_bytes(b"not sqlite")
    with pytest.raises(sqlite3.DatabaseError):
        read_transfer_status(NOW, path=path)
    with pytest.raises(sqlite3.DatabaseError):
        TransferState(path)
    assert path.read_bytes() == b"not sqlite"


def test_less_than_retry_bound_remaining_means_exhausted(tmp_path):
    path = tmp_path / "transfers.sqlite3"
    state = TransferState(path)
    lease = state.reserve(NOW)
    state.finalize(lease, requests=TRANSFER_MAX_REQUESTS - 3, direct_bytes=0)
    assert read_transfer_status(NOW, path=path)["budget_exhausted"]
    assert state.reserve(NOW) is None


def test_batch_completions_and_stale_budget_pruning(tmp_path):
    import json

    path = tmp_path / "transfers.sqlite3"
    state = TransferState(path)
    old_day = NOW - timedelta(days=45)
    old_lease = state.reserve(old_day)
    state.finalize(old_lease, requests=5, direct_bytes=128)

    lease = state.reserve(NOW)
    state.finalize(lease, requests=1, direct_bytes=64)
    state.record_completions([47, 55, 87], NOW)

    with sqlite3.connect(path) as conn:
        raw = json.loads(conn.execute("SELECT payload FROM transfer_state WHERE id = 1").fetchone()[0])
    assert old_day.date().isoformat() not in raw["budgets"]
    assert NOW.date().isoformat() in raw["budgets"]
    assert set(raw["completions"]) == {"47", "55", "87"}


def test_sqlite_handles_close_on_exit_and_stable_json_sanitizes_nonfinite(
    tmp_path, monkeypatch
):
    import json
    import scrapers.fotmob.transfers as transfers_mod
    from scrapers.fotmob.repository import stable_json

    real_connect = sqlite3.connect
    close_count = 0

    class TrackingConn:
        def __init__(self, inner):
            self._inner = inner

        def __enter__(self):
            self._inner.__enter__()
            return self

        def __exit__(self, *exc):
            return self._inner.__exit__(*exc)

        def execute(self, *args, **kwargs):
            return self._inner.execute(*args, **kwargs)

        def close(self):
            nonlocal close_count
            close_count += 1
            return self._inner.close()

    monkeypatch.setattr(
        transfers_mod.sqlite3,
        "connect",
        lambda *a, **kw: TrackingConn(real_connect(*a, **kw)),
    )
    path = tmp_path / "transfers.sqlite3"
    state = TransferState(path)
    state.reserve(NOW)
    read_transfer_status(NOW, path=path)
    assert close_count == 3

    encoded = stable_json({"xg": float("nan"), "inf": float("inf"), "ok": 1.25})
    parsed = json.loads(
        encoded,
        parse_constant=lambda token: (_ for _ in ()).throw(ValueError(token)),
    )
    assert parsed == {"inf": None, "ok": 1.25, "xg": None}
