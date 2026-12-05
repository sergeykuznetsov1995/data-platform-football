"""Offline regressions for the bounded FotMob writer lease."""
import sys
import threading
from types import ModuleType, SimpleNamespace

import pytest

from scrapers.fotmob import writer_lock as locks


class Connection:
    def __init__(self, acquired=True):
        self.closed = False
        self.acquired = acquired
        self.owns = True
        self.sql = []

    def close(self):
        self.closed = True


def fake_pg(monkeypatch, connection):
    monkeypatch.setattr(locks, "_connect", lambda env, timeout: connection)
    def query(conn, sql, params, timeout):
        conn.sql.append((sql, params))
        if conn.closed:
            raise OSError("connection closed")
        return (conn.acquired if "pg_try_advisory_lock" in sql else conn.owns,)
    def owned(conn, sql, params):
        return query(conn, sql, params, None)
    monkeypatch.setattr(locks, "_query", query)
    monkeypatch.setattr(locks, "_query_owned", owned)


def test_live_check_never_reacquires_and_loss_is_irreversible(monkeypatch):
    conn = Connection()
    fake_pg(monkeypatch, conn)
    with locks.writer_lock({}, key=12, wait_seconds=0, poll_seconds=.01) as lease:
        lease.check()
        conn.owns = False
        with pytest.raises(locks.WriterLockLost):
            lease.check()

        with pytest.raises(locks.WriterLockLost):
            lease.check()
        before = len(conn.sql)
        conn.owns = True
        with pytest.raises(locks.WriterLockLost):
            lease.check()
        assert len(conn.sql) == before
    assert conn.closed
    assert sum("pg_try_advisory_lock" in sql for sql, _ in conn.sql) == 1
    assert "pg_backend_pid()" in conn.sql[1][0]


def test_busy_wait_is_bounded_and_closes_connection(monkeypatch):
    conn = Connection(acquired=False)
    fake_pg(monkeypatch, conn)
    ticks = iter([0., 0., 2.])
    monkeypatch.setattr(locks.time, "monotonic", lambda: next(ticks))
    monkeypatch.setattr(locks.time, "sleep", lambda duration: None)
    with pytest.raises(locks.WriterLockBusy):
        with locks.writer_lock({}, key=12, wait_seconds=1, poll_seconds=.1):
            pytest.fail("busy lock entered")
    assert conn.closed


@pytest.mark.parametrize("value", ["0", "false", "no"])
def test_explicit_offline_aliases_disable_lock(monkeypatch, value):
    monkeypatch.setattr(locks, "_connect", lambda *args: pytest.fail("opened DB"))
    with locks.writer_lock({"FOTMOB_WRITER_LOCK": value}, key=12,
                           wait_seconds=0, poll_seconds=.01) as lease:
        assert lease is False


def test_heartbeat_cancels_active_query_on_lost_owner(monkeypatch):
    conn = Connection()
    fake_pg(monkeypatch, conn)
    canceled = threading.Event()
    with locks.writer_lock({}, key=12, wait_seconds=0, poll_seconds=.01) as lease:
        with pytest.raises(locks.WriterLockLost):
            with lease.watch(canceled.set):
                conn.owns = False
                assert canceled.wait(1), "heartbeat did not cancel active SQL"


def test_failed_probe_loses_authority_forever(monkeypatch):
    conn = Connection()
    fake_pg(monkeypatch, conn)
    with locks.writer_lock({}, key=12, wait_seconds=0, poll_seconds=.01) as lease:
        monkeypatch.setattr(locks, "_query_owned", lambda *args: (_ for _ in ()).throw(TimeoutError()))
        with pytest.raises(locks.WriterLockLost):
            lease.check()


class SlowSession:
    """Protocol-level session: the acquisition answers at once, ownership polls answer slowly."""

    def __init__(self, slow_polls, owns=True, error=None):
        self.slow_polls = slow_polls
        self.owns = owns
        self.error = error
        self.sql_text = ""
        self.acquisition_polls = 0
        self.ownership_polls = 0
        self._phase = None
        self.closed = False

    def close(self):
        self.closed = True

    def cursor(self):
        session = self

        class Cursor:
            def execute(self, sql, params):
                session.sql_text = sql
                session._phase = "acquire" if "pg_try_advisory_lock" in sql else "own"

            def fetchone(self):
                return (session.owns,)

            def close(self):
                pass

        return Cursor()


def fake_slow_poll(monkeypatch, session):
    def poll(connection, timeout):
        assert connection is session and timeout == locks.PROBE_SECONDS
        if session._phase == "acquire":
            session.acquisition_polls += 1
            return
        session.ownership_polls += 1
        if session.error is not None:
            raise session.error
        if session.ownership_polls <= session.slow_polls:
            raise TimeoutError("FotMob writer lock IO deadline exceeded")
    monkeypatch.setattr(locks, "_poll", poll)


@pytest.mark.parametrize("slow_polls", [1, 2])
def test_slow_control_database_answer_keeps_the_lease(monkeypatch, slow_polls):
    session = SlowSession(slow_polls)
    monkeypatch.setattr(locks, "_connect", lambda env, timeout: session)
    fake_slow_poll(monkeypatch, session)
    with locks.writer_lock({}, key=12, wait_seconds=0, poll_seconds=.01) as lease:
        lease.check()
        assert session.ownership_polls == 1 + slow_polls and "pg_backend_pid()" in session.sql_text


def test_ownership_probe_that_never_answers_loses_the_lease(monkeypatch):
    session = SlowSession(slow_polls=locks.PROBE_POLLS)
    monkeypatch.setattr(locks, "_connect", lambda env, timeout: session)
    fake_slow_poll(monkeypatch, session)
    with locks.writer_lock({}, key=12, wait_seconds=0, poll_seconds=.01) as lease:
        with pytest.raises(locks.WriterLockLost):
            lease.check()
        assert session.ownership_polls == locks.PROBE_POLLS
        with pytest.raises(locks.WriterLockLost):
            lease.check()
        assert session.ownership_polls == locks.PROBE_POLLS


def test_dead_session_loses_the_lease_without_retrying(monkeypatch):
    session = SlowSession(slow_polls=0, error=OSError("connection closed"))
    monkeypatch.setattr(locks, "_connect", lambda env, timeout: session)
    fake_slow_poll(monkeypatch, session)
    with locks.writer_lock({}, key=12, wait_seconds=0, poll_seconds=.01) as lease:
        with pytest.raises(locks.WriterLockLost):
            lease.check()
        assert session.ownership_polls == 1


def test_statement_waits_for_a_slow_heartbeat_probe_of_the_same_session(monkeypatch):
    conn = Connection()
    fake_pg(monkeypatch, conn)
    # Held longer than one poll but shorter than the whole probe deadline: a
    # caller that only waited for a single poll would give up here.
    monkeypatch.setattr(locks, "PROBE_SECONDS", 0.1)
    monkeypatch.setattr(locks, "PROBE_POLLS", 10)
    with locks.writer_lock({}, key=12, wait_seconds=0, poll_seconds=.01) as lease:
        assert lease._probe_lock.acquire(timeout=1)
        outcome = []
        waiting = threading.Event()
        original_acquire = lease._probe_lock.acquire

        def tracked_acquire(*args, **kwargs):
            waiting.set()
            return original_acquire(*args, **kwargs)

        monkeypatch.setattr(lease, "_probe_lock", SimpleNamespace(
            acquire=tracked_acquire,
            release=lease._probe_lock.release,
        ))

        def statement():
            try:
                lease.check()
            except locks.WriterLockLost as error:
                outcome.append(error)

        worker = threading.Thread(target=statement)
        worker.start()
        assert waiting.wait(2), "worker never reached _probe_lock.acquire"
        lease._probe_lock.release()
        worker.join(2)
        assert outcome == [] and not worker.is_alive()


def test_socket_poll_obeys_explicit_deadline(monkeypatch):
    # The unit runtime intentionally omits PostgreSQL drivers. Exercise the
    # real polling loop with the driver's protocol, without opening a socket.
    extensions = ModuleType("psycopg2.extensions")
    extensions.POLL_OK, extensions.POLL_READ, extensions.POLL_WRITE = 0, 1, 2
    driver = ModuleType("psycopg2")
    driver.extensions = extensions
    monkeypatch.setitem(sys.modules, "psycopg2", driver)
    monkeypatch.setitem(sys.modules, "psycopg2.extensions", extensions)
    connection = SimpleNamespace(poll=lambda: extensions.POLL_READ, fileno=lambda: 42)
    waits = []
    def select(read, write, errors, timeout):
        waits.append(timeout)
        return [], [], []
    monkeypatch.setattr(locks.select, "select", select)
    with pytest.raises(TimeoutError):
        locks._poll(connection, .05)
    assert 0 < waits[0] <= .05


@pytest.mark.parametrize("value", ["1", "", "true"])
def test_other_values_do_not_disable_production_authority(monkeypatch, value):
    conn = Connection()
    fake_pg(monkeypatch, conn)
    with locks.writer_lock({"FOTMOB_WRITER_LOCK": value}, key=12,
                           wait_seconds=0, poll_seconds=.01) as lease:
        assert isinstance(lease, locks.WriterLease)


@pytest.mark.parametrize("wait,poll", [(float("inf"), 1), (1, float("nan")), (-1, 1), (1, 0)])
def test_invalid_or_unbounded_wait_rejected_before_connect(monkeypatch, wait, poll):
    monkeypatch.setattr(locks, "_connect", lambda *args: pytest.fail("opened DB"))
    with pytest.raises(ValueError):
        with locks.writer_lock({}, key=12, wait_seconds=wait, poll_seconds=poll):
            pass


def test_released_session_cannot_be_used_again(monkeypatch):
    conn = Connection()
    fake_pg(monkeypatch, conn)
    with locks.writer_lock({}, key=12, wait_seconds=0, poll_seconds=.01) as lease:
        lease.check()
    before = list(conn.sql)
    with pytest.raises(locks.WriterLockLost):
        lease.check()
    assert conn.sql == before


def test_zero_wait_still_gives_the_single_acquisition_probe_a_bounded_io_budget(monkeypatch):
    connection = SimpleNamespace(close=lambda: None)
    monkeypatch.setattr(locks, '_connect', lambda env, timeout: connection)
    deadlines = []
    def query(conn, sql, params, timeout):
        deadlines.append(timeout)
        return (True,)
    monkeypatch.setattr(locks, '_query', query)
    with locks.writer_lock({}, key=1, wait_seconds=0, poll_seconds=2) as lease:
        assert isinstance(lease, locks.WriterLease)
    assert deadlines == [locks.PROBE_SECONDS]


def test_connect_enables_tcp_keepalives(monkeypatch):
    seen = {}
    conn = SimpleNamespace(close=lambda: None)
    driver = ModuleType("psycopg2")
    driver.connect = lambda dsn, **kwargs: seen.update(dsn=dsn, **kwargs) or conn
    store = ModuleType("scrapers.fbref.control.store")
    store.resolve_control_db_uri = lambda _env: "postgresql://control/airflow"
    monkeypatch.setitem(sys.modules, "psycopg2", driver)
    monkeypatch.setitem(sys.modules, "scrapers.fbref.control.store", store)
    monkeypatch.setattr(locks, "_poll", lambda _c, _t: None)

    assert locks._connect({}, 2.5) is conn
    assert seen["keepalives"] == 1
    assert seen["keepalives_idle"] == 15
    assert seen["keepalives_interval"] == 5
    assert seen["keepalives_count"] == 3
