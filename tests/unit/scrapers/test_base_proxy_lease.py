"""Unit tests for shared control-plane proxy lease primitives."""

from __future__ import annotations

import pytest
import requests

from scrapers.base.proxy_lease import (
    BaseLeaseClient,
    build_authenticated_proxy_url,
    close_lease_with_polling,
    new_control_session,
    validate_control_url,
    validate_lease_proxy_url,
)


def test_validate_control_url_normalizes_and_rejects_credentials():
    base, scheme, hostname = validate_control_url("HTTPS://Proxy-Filter:8899/")
    assert base == "HTTPS://Proxy-Filter:8899"
    assert scheme == "https"
    assert hostname == "proxy-filter"

    for bad in (
        "ftp://proxy:8899",
        "http://user:pass@proxy:8899",
        "http://proxy:8899?token=1",
        "http://proxy:8899#frag",
        "http://proxy:badport",
        "/relative/path",
    ):
        with pytest.raises(ValueError):
            validate_control_url(bad)


def test_validate_and_build_authenticated_proxy_url_ipv6_and_validation():
    scheme, netloc, path = validate_lease_proxy_url("http://[2001:db8::1]:8900/")
    assert scheme == "http"
    assert netloc == "[2001:db8::1]:8900"
    assert path == "/"

    built = build_authenticated_proxy_url("http://gw.internal:8900", "tok/+=1")
    assert built == "http://lease:tok%2F%2B%3D1@gw.internal:8900"

    with pytest.raises(ValueError):
        build_authenticated_proxy_url("http://u:p@gw.internal:8900", "tok")
    with pytest.raises(ValueError):
        build_authenticated_proxy_url("https://gw.internal:8900", "tok", allowed_schemes=("http",))
    with pytest.raises(ValueError):
        build_authenticated_proxy_url("http://gw.internal", "tok", require_port=True)
    with pytest.raises(ValueError):
        build_authenticated_proxy_url("http://gw.internal:8900/sub", "tok", require_clean_path=True)
    with pytest.raises(ValueError):
        build_authenticated_proxy_url("http://gw.internal:8900", "")


def test_new_control_session_disables_trust_env(monkeypatch):
    class FakeSession:
        def __init__(self):
            self.trust_env = True

    monkeypatch.setattr(requests, "Session", FakeSession)
    session = new_control_session()
    assert session.trust_env is False


def test_close_lease_with_polling_retries_409_and_disables_redirects():
    calls = []
    sleeps = []
    clock = {"now": 0.0}

    class Response:
        def __init__(self, status_code):
            self.status_code = status_code

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        def raise_for_status(self):
            if self.status_code >= 400:
                raise RuntimeError(f"HTTP {self.status_code}")

    responses = [Response(409), Response(409), Response(200)]

    class FakeSession:
        def delete(self, url, **kwargs):
            calls.append((url, kwargs))
            return responses.pop(0)

    def fake_sleep(dt):
        sleeps.append(dt)
        clock["now"] += dt

    status = close_lease_with_polling(
        FakeSession(),
        "http://gw:8899/v1/leases/l-1",
        headers={"Authorization": "Bearer tok"},
        close_timeout_seconds=2.0,
        poll_interval_seconds=0.3,
        sleep=fake_sleep,
        monotonic=lambda: clock["now"],
    )
    assert status == 200
    assert len(calls) == 3
    assert all(call[1]["allow_redirects"] is False for call in calls)
    assert sleeps == [0.3, 0.3]


def test_base_lease_client_context_manager_and_injected_session():
    calls = []

    class FakeSession:
        def __init__(self):
            self.trust_env = True
            self.closed = False

        def request(self, method, url, **kwargs):
            calls.append((method, url, kwargs))
            return "ok"

        def close(self):
            self.closed = True

    injected = FakeSession()
    with BaseLeaseClient("http://gw:8899/", session=injected) as client:
        assert injected.trust_env is False
        assert client.request_control("GET", "/v1/leases/1", headers={"A": "B"}) == "ok"
    assert injected.closed is False
    assert calls[0][2]["allow_redirects"] is False

    owned = FakeSession()
    with BaseLeaseClient("http://gw:8899/") as owned_client:
        owned_client._session = owned
        owned_client._owns_session = True
    assert owned.closed is True
