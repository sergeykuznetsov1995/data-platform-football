"""Offline control-plane contract; no sockets or real token files."""

import pytest
import requests

from scrapers.clubelo.proxy_lease import ClubEloLease


@pytest.fixture
def control(monkeypatch):
    calls = []

    class Response:
        status_code = 201
        data = {"id": "lease-id", "token": "lease-token",
                "proxy_url": "http://clubelo_proxy_filter:8900",
                "upstream_fingerprint": "0123456789abcdef"}

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        def json(self):
            return self.data

        def raise_for_status(self):
            pass

    class Session:
        def __init__(self):
            self.headers = {}

        def post(self, url, **kwargs):
            calls.append(("post", url, kwargs))
            return Response()

        def delete(self, url, **kwargs):
            calls.append(("delete", url, kwargs))
            return Response()

        def close(self):
            calls.append(("close",))

    monkeypatch.setattr(requests, "Session", Session)
    monkeypatch.setenv("CLUBELO_PROXY_CONTROL_TOKEN", "t" * 32)
    monkeypatch.delenv("CLUBELO_PROXY_CONTROL_URL", raising=False)
    monkeypatch.setenv("AIRFLOW_CTX_DAG_ID", "dag_ingest_clubelo")
    monkeypatch.delenv("AIRFLOW_CTX_RUN_ID", raising=False)
    monkeypatch.setenv("AIRFLOW_CTX_DAG_RUN_ID", "scheduled__real_run")
    monkeypatch.setenv("AIRFLOW_CTX_TASK_ID", "scrape_daily")
    return calls, Response


def test_acquire_and_release_contract(control):
    calls, _ = control
    lease = ClubEloLease().acquire()
    assert lease.session.trust_env is False
    assert lease.proxy_url == "http://lease:lease-token@clubelo_proxy_filter:8900"
    assert lease.upstream_fingerprint == "0123456789abcdef"
    lease.close()
    assert calls[0][0:2] == ("post", "http://clubelo_proxy_filter:8899/v1/leases")
    assert calls[0][2]["json"] == {
        "source": "clubelo", "dag_id": "dag_ingest_clubelo",
        "run_id": "scheduled__real_run", "task_id": "scrape_daily",
        "canonical_url": "https://clubelo.com/Ranking", "max_bytes": 33554432,
        "ttl_seconds": 3600,
    }
    assert calls[0][2]["timeout"] == 15
    assert calls[0][2]["allow_redirects"] is False
    assert calls[1][0:2] == ("delete", "http://clubelo_proxy_filter:8899/v1/leases/lease-id")
    assert calls[1][2]["headers"] == {"Authorization": "Bearer lease-token"}
    lease.close()
    assert sum(call[0] == "delete" for call in calls) == 1


def test_token_file_fallback(control, monkeypatch, tmp_path):
    monkeypatch.delenv("CLUBELO_PROXY_CONTROL_TOKEN")
    token_file = tmp_path / "token"
    token_file.write_text("f" * 32 + "\n")
    monkeypatch.setenv("CLUBELO_PROXY_CONTROL_TOKEN_FILE", str(token_file))
    lease = ClubEloLease().acquire()
    assert lease.session.headers["X-Proxy-Control-Token"] == "f" * 32
    lease.close()


def test_missing_token_has_clear_reason_without_network(control, monkeypatch, tmp_path):
    calls, _ = control
    monkeypatch.delenv("CLUBELO_PROXY_CONTROL_TOKEN")
    monkeypatch.setenv("CLUBELO_PROXY_CONTROL_TOKEN_FILE", str(tmp_path / "missing"))
    with pytest.raises(ValueError, match="control token is unavailable"):
        ClubEloLease().acquire()
    assert calls == []


def test_missing_real_context_fails_before_network(control, monkeypatch):
    calls, _ = control
    monkeypatch.delenv("AIRFLOW_CTX_DAG_RUN_ID")
    monkeypatch.setenv("AIRFLOW_CTX_RUN_ID", "legacy__invalid")
    with pytest.raises(ValueError, match="real Airflow"):
        ClubEloLease().acquire()
    assert calls == []


def test_history_requests_full_session_budget(control, monkeypatch):
    calls, _ = control
    monkeypatch.setenv("AIRFLOW_CTX_TASK_ID", "scrape_history")
    lease = ClubEloLease().acquire()
    assert calls[0][2]["json"]["max_bytes"] == 134217728
    lease.close()


def test_refusal_is_not_retried(control):
    calls, Response = control
    Response.status_code = 429
    with pytest.raises(ValueError, match="refused"):
        ClubEloLease().acquire()
    assert len(calls) == 1


def test_bad_proxy_response_retains_identity_for_cleanup(control):
    calls, Response = control
    Response.data = {**Response.data, "proxy_url": "https://invalid"}
    lease = ClubEloLease()
    with pytest.raises(ValueError, match="invalid proxy"):
        lease.acquire()
    lease.close()
    assert calls[1][0] == "delete"


def test_missing_fingerprint_is_none_for_rollout(control):
    calls, Response = control
    Response.data = {key: value for key, value in Response.data.items()
                     if key != "upstream_fingerprint"}
    lease = ClubEloLease().acquire()
    assert lease.upstream_fingerprint is None
    lease.close()
    assert calls[0][0] == "post"


@pytest.mark.parametrize("fingerprint", [
    "0123456789ABCDEF",
    "0123456789abc",
    "0123456789abcdef0",
    "g" * 16,
    16,
])
def test_invalid_fingerprint_fails_closed_and_keeps_cleanup(control, fingerprint):
    calls, Response = control
    Response.data = {**Response.data, "upstream_fingerprint": fingerprint}
    lease = ClubEloLease()
    with pytest.raises(ValueError, match="invalid upstream fingerprint") as error:
        lease.acquire()
    assert str(error.value) == (
        "ClubElo gateway returned an invalid upstream fingerprint"
    )
    lease.close()
    assert calls[1][0] == "delete"


def test_close_retries_409_lease_close_pending_until_200(control):
    calls, Response = control
    clock = {"t": 0.0}
    sleeps = []

    class SequenceSession:
        def __init__(self):
            self.headers = {}
            self.delete_calls = 0

        def post(self, url, **kwargs):
            calls.append(("post", url, kwargs))
            return Response()

        def delete(self, url, **kwargs):
            self.delete_calls += 1
            calls.append(("delete", url, kwargs))

            class Resp:
                status_code = 409 if self.delete_calls < 3 else 200

                def __enter__(self):
                    return self

                def __exit__(self, *args):
                    pass

                def raise_for_status(self):
                    if self.status_code >= 400:
                        raise RuntimeError(f"HTTP {self.status_code}")

            return Resp()

        def close(self):
            calls.append(("close",))

    def fake_sleep(dt):
        sleeps.append(dt)
        clock["t"] += dt

    import requests as _req
    _orig = _req.Session
    _req.Session = SequenceSession
    try:
        lease = ClubEloLease(
            close_timeout_seconds=5.0,
            close_poll_interval_seconds=0.25,
            _sleep=fake_sleep,
            _monotonic=lambda: clock["t"],
        ).acquire()
        lease.close()
    finally:
        _req.Session = _orig

    assert sum(1 for c in calls if c[0] == "delete") == 3
    assert sleeps == [0.25, 0.25]
    assert lease.lease_id is None


def test_close_409_past_deadline_raises_and_preserves_lease_id(control):
    calls, Response = control
    clock = {"t": 0.0}

    class Always409Session:
        def __init__(self):
            self.headers = {}

        def post(self, url, **kwargs):
            calls.append(("post", url, kwargs))
            return Response()

        def delete(self, url, **kwargs):
            calls.append(("delete", url, kwargs))

            class Resp:
                status_code = 409

                def __enter__(self):
                    return self

                def __exit__(self, *args):
                    pass

                def raise_for_status(self):
                    raise RuntimeError("409 lease_close_pending")

            return Resp()

        def close(self):
            calls.append(("close",))

    def fake_sleep(dt):
        clock["t"] += dt

    import requests as _req
    _orig = _req.Session
    _req.Session = Always409Session
    try:
        lease = ClubEloLease(
            close_timeout_seconds=0.5,
            close_poll_interval_seconds=0.25,
            _sleep=fake_sleep,
            _monotonic=lambda: clock["t"],
        ).acquire()
        with pytest.raises(RuntimeError, match="409 lease_close_pending"):
            lease.close()
    finally:
        _req.Session = _orig

    assert lease.lease_id == "lease-id"
