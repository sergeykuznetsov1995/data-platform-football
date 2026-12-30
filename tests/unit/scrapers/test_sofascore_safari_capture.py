"""Unit tests for light curl_cffi (safari184) transport and Camoufox fallback."""

from __future__ import annotations

import json
from contextlib import nullcontext
from types import SimpleNamespace

import pytest

from scrapers.sofascore import safari_capture
from scrapers.sofascore.discovery import LeaseSafariFallbackSofaScoreClient
from scrapers.sofascore.manifest import BatchingManifestStore, EndpointManifest, InMemoryManifestStore, ManifestKey, ManifestStatus

pytestmark = pytest.mark.unit


@pytest.fixture(autouse=True)
def _reset_latch():
    safari_capture.reset_safari_challenged_for_tests()
    yield
    safari_capture.reset_safari_challenged_for_tests()


class _FakeResponse:
    def __init__(self, status_code: int, payload: object, headers=None):
        self.status_code = status_code
        self.content = (
            payload if isinstance(payload, bytes) else json.dumps(payload).encode("utf-8")
        )
        self.headers = dict(headers or {"content-type": "application/json"})


class _FakeSession:
    def __init__(self, responses):
        self._responses = list(responses)
        self.calls = []
        self.trust_env = True
        self.closed = False

    def get(self, url, *, headers, proxies, timeout, allow_redirects):
        self.calls.append(
            {
                "url": url,
                "headers": headers,
                "proxies": proxies,
                "timeout": timeout,
                "allow_redirects": allow_redirects,
            }
        )
        item = self._responses.pop(0)
        if isinstance(item, BaseException):
            raise item
        return item

    def close(self):
        self.closed = True


class _FakeCapture:
    def __init__(self, responses, *, used_browser: bool):
        self._responses = list(responses)
        self.used_browser = used_browser
        self._source_request_count = 0
        self._navigation_count = 0
        self.warm_calls = []
        self.fetch_calls = []
        self.exited = False

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.exited = True
        return False

    def warm_exact_json(self, nav_url: str):
        self.warm_calls.append(nav_url)
        if self.used_browser:
            self._navigation_count += 1
            self._source_request_count += 1

    def fetch_api_json(self, path: str):
        self.fetch_calls.append(path)
        self._source_request_count += 1
        if self.used_browser:
            self._navigation_count += 1
        return self._responses.pop(0)

    def probe_proxy_exit(self):
        return "203.0.113.10"


def test_env_parsers_and_rate_limiter_validation():
    assert safari_capture.capture_transport_mode({}) == "safari_with_fallback"
    assert safari_capture.discovery_transport_mode({}) == "safari_with_fallback"
    assert safari_capture.capture_transport_mode(
        {safari_capture.CAPTURE_TRANSPORT_ENV: "camoufox"}
    ) == "camoufox"
    with pytest.raises(ValueError, match="SOFASCORE_CAPTURE_TRANSPORT"):
        safari_capture.capture_transport_mode({safari_capture.CAPTURE_TRANSPORT_ENV: "invalid"})

    limiter = safari_capture.safari_rate_limiter({})
    assert limiter.config.max_requests == 120
    assert limiter.config.burst_size == 1
    assert limiter.fell_back is False
    assert limiter.fallback() is True
    assert limiter.config.max_requests == 20
    assert limiter.fell_back is True
    assert limiter.fallback() is False

    with pytest.raises(ValueError, match="SOFASCORE_SAFARI_RATE_LIMIT_PER_MINUTE"):
        safari_capture.safari_rate_limiter({safari_capture.SAFARI_RATE_LIMIT_ENV: "241"})


def test_build_proxy_url_encodes_credentials():
    url = safari_capture._build_proxy_url(
        {"server": "http://gw:8080", "username": "u@1", "password": "p:2/3"}
    )
    assert url == "http://u%401:p%3A2%2F3@gw:8080"
    assert safari_capture._build_proxy_url(None) is None


def test_safari_capture_uses_zero_warmup_and_returns_exact_bytes():
    session = _FakeSession([_FakeResponse(200, {"event": {"id": 42}})])
    cap = safari_capture.SofascoreSafariCapture(
        proxy={"server": "http://gw:8080", "username": "u", "password": "p"},
        session_factory=lambda imp, timeout: session,
    )
    with cap:
        cap.warm_exact_json("https://www.sofascore.com/")
        assert cap._navigation_count == 0
        assert cap._source_request_count == 0
        rec = cap.fetch_api_json("/api/v1/event/42")
    assert session.closed is True
    assert session.trust_env is False
    assert rec["status"] == 200
    assert rec["challenge"] is False
    assert rec["json"] == {"event": {"id": 42}}
    assert json.loads(rec["body"].decode("utf-8")) == {"event": {"id": 42}}
    assert session.calls[0]["allow_redirects"] is False
    assert session.calls[0]["proxies"]["https"] == "http://u:p@gw:8080"
    assert cap._navigation_count == 0
    assert cap._source_request_count == 1
    assert cap.used_browser is False


def test_adaptive_capture_stays_on_safari_for_200_and_steps_down_on_429():
    limiter = safari_capture.SafariAdaptiveRateLimiter(120)
    safari = _FakeCapture(
        [
            {"status": 200, "json": {"ok": True}, "challenge": False, "body": b"{}", "headers": {}},
            {"status": 429, "json": None, "challenge": False, "body": b"", "headers": {}},
        ],
        used_browser=False,
    )
    camoufox_started = []

    adaptive = safari_capture.SofascoreAdaptiveCapture(
        proxy={"server": "http://gw:8080"},
        rate_limiter_obj=limiter,
        safari_factory=lambda **kw: safari,
        camoufox_factory=lambda **kw: camoufox_started.append(True),
    )
    with adaptive:
        adaptive.warm_exact_json("https://www.sofascore.com/")
        assert adaptive.fetch_api_json("/api/v1/event/1")["status"] == 200
        assert adaptive.fetch_api_json("/api/v1/event/2")["status"] == 429
        assert adaptive.used_browser is False
        assert adaptive._navigation_count == 0
        assert adaptive._source_request_count == 2
    assert camoufox_started == []
    assert limiter.config.max_requests == 20
    assert safari_capture.is_safari_challenged() is False


@pytest.mark.parametrize(
    "bad_record",
    [
        {"status": 403, "json": None, "challenge": False, "body": b"forbidden", "headers": {}},
        {
            "status": 200,
            "json": {"error": {"reason": "challenge"}},
            "challenge": True,
            "body": b'{"error":{"reason":"challenge"}}',
            "headers": {},
        },
    ],
)
def test_adaptive_capture_falls_back_to_camoufox_and_latches_process(bad_record):
    limiter = safari_capture.SafariAdaptiveRateLimiter(120)
    safari = _FakeCapture([bad_record], used_browser=False)
    camoufox = _FakeCapture(
        [{"status": 200, "json": {"ok": 1}, "challenge": False, "body": b'{"ok":1}', "headers": {}}],
        used_browser=True,
    )
    adaptive = safari_capture.SofascoreAdaptiveCapture(
        proxy={"server": "http://gw:8080"},
        rate_limiter_obj=limiter,
        safari_factory=lambda **kw: safari,
        camoufox_factory=lambda **kw: camoufox,
    )
    with adaptive:
        adaptive.warm_exact_json("https://www.sofascore.com/")
        rec = adaptive.fetch_api_json("/api/v1/event/9")
        assert rec["status"] == 200
        assert adaptive.used_browser is True
        assert adaptive._navigation_count == 2  # warm + fetch
        assert adaptive._source_request_count == 3  # 1 safari + 1 warm + 1 fetch
    assert safari.exited is True
    assert camoufox.exited is True
    assert limiter.config.max_requests == 20
    assert safari_capture.is_safari_challenged() is True

    # Next session in same process skips Safari completely.
    safari2_calls = []
    camoufox2 = _FakeCapture([], used_browser=True)
    adaptive2 = safari_capture.SofascoreAdaptiveCapture(
        proxy={"server": "http://gw:8080"},
        rate_limiter_obj=limiter,
        safari_factory=lambda **kw: safari2_calls.append(True),
        camoufox_factory=lambda **kw: camoufox2,
    )
    with adaptive2:
        assert adaptive2.used_browser is True
    assert safari2_calls == []


def test_lease_safari_fallback_discovery_client_tracks_zero_browser_until_fallback():
    class _FakeProvider:
        _control_token = "tok"

        def acquire(self, **kwargs):
            return SimpleNamespace(
                lease_id="l1",
                token="secret",
                proxy_url="http://gw:8080",
                max_bytes=1024 * 1024,
                expires_at=9999999999.0,
            )

        def playwright_proxy(self, lease):
            return {"server": lease.proxy_url, "username": "lease", "password": lease.token}

        def stats(self, lease):
            return SimpleNamespace(provider_bytes=100, upstream_repins=0)

        def close(self, lease):
            return SimpleNamespace(provider_bytes=100, upstream_repins=0)

    safari = _FakeCapture(
        [{"status": 200, "json": {"events": []}, "challenge": False, "body": b'{"events":[]}', "headers": {}}],
        used_browser=False,
    )
    client = LeaseSafariFallbackSofaScoreClient(
        control_url="http://control:8899",
        budget_cap_bytes=1024 * 1024,
        run_id="r1",
        lease_provider=_FakeProvider(),
        capture_factory=lambda proxy, request_limiter: safari,
    )
    with client:
        payload = client.get_json("/unique-tournament/1/season/2/events/last/0")
    assert payload == {"events": []}
    assert client.stats["browser_sessions"] == 0
    assert client.stats["browser_navigations"] == 0
    assert client.stats["requests"] == 1


def test_batching_manifest_store_uses_commit_lock_around_flush():
    events = []

    class _Inner(InMemoryManifestStore):
        def upsert_many(self, records):
            events.append(("upsert_many", len(records)))
            for rec in records:
                self.upsert(rec)

    def _lock():
        events.append(("lock_enter", 0))
        return nullcontext()

    store = BatchingManifestStore(_Inner(), max_pending=10, commit_lock=_lock)
    rec = EndpointManifest(
        key=ManifestKey("1", "2", "event", "3", "event", "final"),
        status=ManifestStatus.NOT_SUPPORTED,
        run_id="r1",
        task_id="t1",
        attempts=1,
        row_count=0,
        http_status=404,
    )
    store.upsert(rec)
    store.flush()
    assert events == [("lock_enter", 0), ("upsert_many", 1)]


def test_adaptive_capture_retries_camoufox_after_failed_fallback_warm():
    from scrapers.sofascore.camoufox_capture import ProxyConnectivityError

    limiter = safari_capture.SafariAdaptiveRateLimiter(120)
    safari = _FakeCapture(
        [{"status": 403, "json": None, "challenge": False, "body": b"forbidden", "headers": {}}],
        used_browser=False,
    )
    attempts = []

    class _FlakyCamoufox(_FakeCapture):
        def warm_exact_json(self, nav_url: str):
            attempts.append(nav_url)
            if len(attempts) == 1:
                raise ProxyConnectivityError("dead exit")
            super().warm_exact_json(nav_url)

    def _camoufox_factory(**kw):
        return _FlakyCamoufox(
            [{"status": 200, "json": {"ok": 2}, "challenge": False, "body": b'{"ok":2}', "headers": {}}],
            used_browser=True,
        )

    adaptive = safari_capture.SofascoreAdaptiveCapture(
        proxy={"server": "http://gw:8080"},
        rate_limiter_obj=limiter,
        safari_factory=lambda **kw: safari,
        camoufox_factory=_camoufox_factory,
    )
    with adaptive:
        adaptive.warm_exact_json("https://www.sofascore.com/")
        with pytest.raises(ProxyConnectivityError):
            adaptive.fetch_api_json("/api/v1/event/7")
        rec = adaptive.fetch_api_json("/api/v1/event/7")
    assert rec["status"] == 200
    assert len(attempts) == 2
    assert adaptive.used_browser is True
    assert safari.exited is True
