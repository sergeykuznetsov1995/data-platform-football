"""Offline C1 entrypoint contract through the Zero-Trino PyIceberg writer."""

from contextlib import contextmanager
from types import SimpleNamespace

import pytest

from scrapers.base import trino_manager as base
from scrapers.fotmob import c1_inputs as c1
from scrapers.fotmob import trino_instrumentation
from scrapers.fotmob.writer_lock import WriterLockBusy, WriterLockLost


@pytest.mark.unit
@pytest.mark.parametrize("refresh_fails", [False, True])
def test_run_refresh_connection_contract(monkeypatch, refresh_fails):
    monkeypatch.setattr(
        base.TrinoTableManager,
        "_create_connection",
        lambda self: pytest.fail("run_refresh must not open any Trino connection"),
    )

    events = []
    result = {"generation": "synthetic-generation", "seasons": 0, "rows": 1}
    failure = RuntimeError("synthetic refresh failure")

    def check_authority():
        assert authority.held
        events.append("check")

    authority = SimpleNamespace(held=False, check=check_authority)

    @contextmanager
    def writer_lock():
        assert not authority.held
        authority.held = True
        events.append("acquire")
        try:
            yield authority
        finally:
            authority.held = False
            events.append("release")

    writer_init = trino_instrumentation.FotMobIcebergWriter.__init__

    def construct(self, **kwargs):
        events.append("construct")
        writer_init(self, **kwargs)

    def build_writer_lock():
        events.append("build_lock")
        return writer_lock

    monkeypatch.setattr(c1, "wait_for_wave", lambda: events.append("wave"))
    monkeypatch.setattr(
        trino_instrumentation.FotMobIcebergWriter, "__init__", construct
    )
    monkeypatch.setattr(c1, "build_writer_lock", build_writer_lock)

    def refresh(writer, *, writer_lock, stage_manager=None, defer_large_during_wave=False):
        assert type(writer) is trino_instrumentation.FotMobIcebergWriter
        assert stage_manager is None
        # The hourly run defers a large rebuild while a wave is running.
        assert defer_large_during_wave is True
        assert writer.run_id == "c1-inputs"
        assert writer.source == "fotmob:current:c1-inputs"
        assert not authority.held
        assert writer._write_authority is None
        events.append("refresh")
        # Pre-lease reads succeed without requiring an active writer lease.
        writer.check_write_authority(mutation=False)
        with writer_lock() as lease:
            writer.set_write_authority(lease)
            assert writer._authority_required is True
            writer.check_write_authority(mutation=True)
            writer.set_write_authority(None)
        # After a leased publication, unleased reads still work while unleased mutations fail.
        writer.check_write_authority(mutation=False)
        with pytest.raises(WriterLockBusy):
            writer.check_write_authority(mutation=True)
        if refresh_fails:
            raise failure
        return result

    monkeypatch.setattr(c1, "refresh", refresh)

    if refresh_fails:
        with pytest.raises(RuntimeError) as caught:
            c1.run_refresh(dag_run=SimpleNamespace(conf={}))
        assert caught.value is failure
    else:
        assert c1.run_refresh(dag_run=SimpleNamespace(conf={})) is result

    assert authority.held is False
    assert events == [
        "wave",
        "construct",
        "build_lock",
        "refresh",
        "acquire",
        "check",
        "release",
    ]


@pytest.mark.unit
@pytest.mark.parametrize(
    "conf",
    [
        {"first_day": "2026-11-01", "last_day": "2026-11-02"},
        {"unexpected": False},
    ],
)
def test_run_refresh_rejects_conf_before_construction_or_lock(monkeypatch, conf):
    def unexpected(*args, **kwargs):
        pytest.fail(
            "C1 conf must be rejected before wave wait, construction, lock or refresh"
        )

    monkeypatch.setattr(c1, "wait_for_wave", unexpected)
    monkeypatch.setattr(trino_instrumentation, "FotMobIcebergWriter", unexpected)
    monkeypatch.setattr(c1, "build_writer_lock", unexpected)
    monkeypatch.setattr(c1, "refresh", unexpected)

    with pytest.raises(
        ValueError, match="C1 bootstrap is manual and requires an approved window"
    ):
        c1.run_refresh(dag_run=SimpleNamespace(conf=conf))


@pytest.mark.unit
@pytest.mark.parametrize(
    "message",
    [
        "C1 source snapshots changed during refresh",
        "C1 checkpoint changed during refresh",
    ],
)
def test_run_refresh_retries_snapshot_invalidation(monkeypatch, message):
    monkeypatch.setattr(c1, "wait_for_wave", lambda: None)
    calls = []
    writers = []

    def refresh(writer, *, writer_lock, stage_manager=None, defer_large_during_wave=False):
        calls.append(None)
        writers.append(id(writer))
        if len(calls) < c1.C1_REFRESH_ATTEMPTS:
            raise RuntimeError(message)
        return {"generation": "g", "seasons": 0, "rows": 1}

    monkeypatch.setattr(c1, "refresh", refresh)
    result = c1.run_refresh(dag_run=SimpleNamespace(conf={}))
    assert result == {"generation": "g", "seasons": 0, "rows": 1}
    assert len(calls) == c1.C1_REFRESH_ATTEMPTS
    assert len(set(writers)) == 1

    # The retry budget stays bounded: the last transient failure propagates.
    exhausted = RuntimeError(message)
    calls.clear()

    def refresh_exhausted(writer, *, writer_lock, stage_manager=None, defer_large_during_wave=False):
        calls.append(None)
        raise exhausted

    monkeypatch.setattr(c1, "refresh", refresh_exhausted)
    with pytest.raises(RuntimeError) as caught:
        c1.run_refresh(dag_run=SimpleNamespace(conf={}))
    assert caught.value is exhausted
    assert len(calls) == c1.C1_REFRESH_ATTEMPTS

    fatal = RuntimeError("C1 requires an approved bootstrap")
    calls.clear()

    def refresh_fatal(writer, *, writer_lock, stage_manager=None, defer_large_during_wave=False):
        calls.append(None)
        raise fatal

    monkeypatch.setattr(c1, "refresh", refresh_fatal)
    with pytest.raises(RuntimeError) as caught:
        c1.run_refresh(dag_run=SimpleNamespace(conf={}))
    assert caught.value is fatal
    assert len(calls) == 1

    # WriterLockLost / WriterLockBusy are never retried even if message mentions checkpoint.
    lost = WriterLockLost("C1 checkpoint changed during refresh after lease loss")
    calls.clear()

    def refresh_lost(writer, *, writer_lock, stage_manager=None, defer_large_during_wave=False):
        calls.append(None)
        raise lost

    monkeypatch.setattr(c1, "refresh", refresh_lost)
    with pytest.raises(WriterLockLost) as caught_lost:
        c1.run_refresh(dag_run=SimpleNamespace(conf={}))
    assert caught_lost.value is lost
    assert len(calls) == 1
