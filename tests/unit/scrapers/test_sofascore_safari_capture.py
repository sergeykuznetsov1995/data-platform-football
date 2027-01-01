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
    assert safari_capture.safari_challenge_streak() == 1
    assert safari_capture.is_safari_challenged() is False

    # Next lease with a clean exit still tries zero-warmup Safari and resets the streak.
    safari2 = _FakeCapture(
        [{"status": 200, "json": {"ok": 2}, "challenge": False, "body": b'{"ok":2}', "headers": {}}],
        used_browser=False,
    )
    adaptive2 = safari_capture.SofascoreAdaptiveCapture(
        proxy={"server": "http://gw:8080"},
        rate_limiter_obj=limiter,
        safari_factory=lambda **kw: safari2,
        camoufox_factory=lambda **kw: pytest.fail("clean lease must stay on Safari"),
    )
    with adaptive2:
        rec2 = adaptive2.fetch_api_json("/api/v1/event/10")
        assert rec2["status"] == 200
        assert adaptive2.used_browser is False
    assert safari_capture.safari_challenge_streak() == 0
    assert safari_capture.is_safari_challenged() is False

    # SAFARI_PROCESS_LATCH_STREAK consecutive challenged leases latch process-wide.
    for expected_streak in range(1, safari_capture.SAFARI_PROCESS_LATCH_STREAK + 1):
        sf_bad = _FakeCapture([bad_record], used_browser=False)
        cf_ok = _FakeCapture(
            [{"status": 200, "json": {"ok": expected_streak}, "challenge": False, "body": b"{}", "headers": {}}],
            used_browser=True,
        )
        ad = safari_capture.SofascoreAdaptiveCapture(
            proxy={"server": "http://gw:8080"},
            rate_limiter_obj=limiter,
            safari_factory=lambda _sf=sf_bad, **kw: _sf,
            camoufox_factory=lambda _cf=cf_ok, **kw: _cf,
        )
        with ad:
            ad.warm_exact_json("https://www.sofascore.com/")
            assert ad.fetch_api_json(f"/api/v1/event/{100 + expected_streak}")["status"] == 200
        assert safari_capture.safari_challenge_streak() == expected_streak
        assert safari_capture.is_safari_challenged() is (
            expected_streak >= safari_capture.SAFARI_PROCESS_LATCH_STREAK
        )

    # Once latched, the next lease skips Safari completely on __enter__.
    safari_skipped = []
    camoufox_latched = _FakeCapture([], used_browser=True)
    adaptive_latched = safari_capture.SofascoreAdaptiveCapture(
        proxy={"server": "http://gw:8080"},
        rate_limiter_obj=limiter,
        safari_factory=lambda **kw: safari_skipped.append(True),
        camoufox_factory=lambda **kw: camoufox_latched,
    )
    with adaptive_latched:
        assert adaptive_latched.used_browser is True
    assert safari_skipped == []


def test_adaptive_capture_validates_process_latch_streak():
    for bad in (0, -1, True, False):
        with pytest.raises(ValueError, match="process_latch_streak"):
            safari_capture.SofascoreAdaptiveCapture(
                proxy={"server": "http://gw:8080"},
                process_latch_streak=bad,
            )


def test_adaptive_capture_single_challenge_does_not_affect_explicit_mark():
    assert safari_capture.safari_challenge_streak() == 0
    safari_capture.mark_safari_challenged()
    assert safari_capture.is_safari_challenged() is True
    assert safari_capture.safari_challenge_streak() == safari_capture.SAFARI_PROCESS_LATCH_STREAK
    safari_capture.record_safari_clean_response()
    assert safari_capture.is_safari_challenged() is True
    assert safari_capture.safari_challenge_streak() == safari_capture.SAFARI_PROCESS_LATCH_STREAK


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
    assert adaptive._browser_session_count == 2
    assert safari.exited is True


def test_adaptive_capture_treats_captcha_redirect_as_challenge():
    limiter = safari_capture.SafariAdaptiveRateLimiter(120)
    safari = _FakeCapture(
        [
            {
                "status": 302,
                "json": None,
                "challenge": False,
                "body": b"",
                "headers": {"Location": "https://www.sofascore.com/captcha.html"},
            }
        ],
        used_browser=False,
    )
    camoufox = _FakeCapture(
        [{"status": 200, "json": {"ok": 3}, "challenge": False, "body": b'{"ok":3}', "headers": {}}],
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
        rec = adaptive.fetch_api_json("/api/v1/event/12")
    assert rec["status"] == 200
    assert adaptive._browser_session_count == 1
    assert safari_capture.safari_challenge_streak() == 1
    assert safari_capture.is_safari_challenged() is False

    # Explicit process_latch_streak=1 latches immediately on the first challenged lease.
    safari2 = _FakeCapture(
        [
            {
                "status": 302,
                "json": None,
                "challenge": False,
                "body": b"",
                "headers": {"Location": "https://www.sofascore.com/captcha.html"},
            }
        ],
        used_browser=False,
    )
    camoufox2 = _FakeCapture(
        [{"status": 200, "json": {"ok": 4}, "challenge": False, "body": b'{"ok":4}', "headers": {}}],
        used_browser=True,
    )
    adaptive2 = safari_capture.SofascoreAdaptiveCapture(
        proxy={"server": "http://gw:8080"},
        rate_limiter_obj=limiter,
        process_latch_streak=1,
        safari_factory=lambda **kw: safari2,
        camoufox_factory=lambda **kw: camoufox2,
    )
    with adaptive2:
        adaptive2.warm_exact_json("https://www.sofascore.com/")
        rec2 = adaptive2.fetch_api_json("/api/v1/event/13")
    assert rec2["status"] == 200
    assert safari_capture.is_safari_challenged() is True


def test_live_transport_counts_adaptive_browser_sessions_on_failure_and_retry(monkeypatch):
    from scrapers.sofascore.camoufox_capture import ProxyConnectivityError
    from scrapers.sofascore.capture_engine import ProviderBudgetToken, TransportError
    from scrapers.sofascore.live_capture import LeaseBackedCamoufoxTransport

    class _FakeStats:
        source = "sofascore_canary"
        budget_artifact_id = "art"
        dagrun_budget_bytes = 100000
        max_bytes = 100000
        total_bytes = 0
        up_bytes = 0
        down_bytes = 0
        upstream_fingerprint = "fp1"
        upstream_repins = 0
        budget_exceeded = False
        closed = False
        endpoint_request_provider_bytes = {}

    class _FakeLeaseClient:
        def __init__(self, _url):
            pass

        def acquire(self, **kw):
            return SimpleNamespace(
                source="sofascore_canary", max_bytes=100000, token="t", proxy_url="http://gw:8080"
            )

        def stats(self, _lease):
            return _FakeStats()

        def begin_endpoint(self, _lease, _ep, endpoint_path=""):
            return "b1"

        def finish_endpoint(self, _lease, _b):
            return _FakeStats()

        def close(self, _lease, **kw):
            return _FakeStats()

        def playwright_proxy(self, _lease):
            return {"server": "http://gw:8080", "username": "u", "password": "t"}

    monkeypatch.setenv("PROXY_FILTER_SOFASCORE_CANARY_HARD_CAP_BYTES", "100000")
    monkeypatch.setenv("SOFASCORE_BLOCK_RESOURCES", "1")
    engine = SimpleNamespace(
        run_id="r1",
        task_id="t1",
        budget=SimpleNamespace(policy=SimpleNamespace(artifact_id="art", hard_run_bytes=100000)),
        rate_limiter=SimpleNamespace(acquire=lambda: True),
    )

    # (a) Safari __enter__ failure reports browser_sessions=0.
    def _failing_safari_enter(**kw):
        class _Boom(_FakeCapture):
            def __enter__(self):
                raise RuntimeError("safari init failed")

        return _Boom([], used_browser=False)

    transport_a = LeaseBackedCamoufoxTransport(
        engine,
        canonical_url="https://www.sofascore.com/",
        scope="s",
        entity="e",
        mode="canary",
        control_url="http://control:8899",
        lease_client_factory=_FakeLeaseClient,
        capture_factory=lambda **kw: safari_capture.SofascoreAdaptiveCapture(
            safari_factory=_failing_safari_enter,
            **kw,
        ),
    )
    token = ProviderBudgetToken(
        run_id="r1",
        endpoint="event",
        reservation_token="tok",
        max_provider_bytes=100000,
    )
    with transport_a:
        with pytest.raises(TransportError) as exc_a:
            transport_a.request("https://www.sofascore.com/api/v1/event/1", provider_budget=token)
    assert exc_a.value.browser_sessions == 0

    # (b) Fallback warm failure (sessions=1) + retry (sessions=1) counts 2 total sessions.
    safari_b = _FakeCapture(
        [{"status": 403, "json": None, "challenge": False, "body": b"403", "headers": {}}],
        used_browser=False,
    )
    warm_calls = []

    class _FlakyCam(_FakeCapture):
        def warm_exact_json(self, nav_url: str):
            warm_calls.append(nav_url)
            if len(warm_calls) == 1:
                raise ProxyConnectivityError("dead exit")
            super().warm_exact_json(nav_url)

    transport_b = LeaseBackedCamoufoxTransport(
        engine,
        canonical_url="https://www.sofascore.com/",
        scope="s",
        entity="e",
        mode="canary",
        control_url="http://control:8899",
        lease_client_factory=_FakeLeaseClient,
        capture_factory=lambda **kw: safari_capture.SofascoreAdaptiveCapture(
            safari_factory=lambda **_sk: safari_b,
            camoufox_factory=lambda **_ck: _FlakyCam(
                [{"status": 200, "json": {"ok": 1}, "challenge": False, "body": b'{"ok":1}', "headers": {}}],
                used_browser=True,
            ),
            **kw,
        ),
    )
    with transport_b:
        with pytest.raises(TransportError) as exc_b1:
            transport_b.request("https://www.sofascore.com/api/v1/event/2", provider_budget=token)
        payload = transport_b.request("https://www.sofascore.com/api/v1/event/2", provider_budget=token)
    assert exc_b1.value.browser_sessions == 1
    assert payload.browser_sessions == 1
    assert payload.status_code == 200

    # (c) Single challenged lease does not latch process-wide; latch explicitly to
    # test direct Camoufox dead-exit during warm.
    assert safari_capture.is_safari_challenged() is False
    safari_capture.mark_safari_challenged()
    assert safari_capture.is_safari_challenged() is True

    class _DeadWarmCam(_FakeCapture):
        def warm_exact_json(self, nav_url: str):
            self._navigation_count += 1
            raise ProxyConnectivityError("dead exit on warm")

    transport_c = LeaseBackedCamoufoxTransport(
        engine,
        canonical_url="https://www.sofascore.com/",
        scope="s",
        entity="e",
        mode="canary",
        control_url="http://control:8899",
        lease_client_factory=_FakeLeaseClient,
        capture_factory=lambda **kw: safari_capture.SofascoreAdaptiveCapture(
            safari_factory=lambda **_sk: pytest.fail("Safari must be skipped when latched"),
            camoufox_factory=lambda **_ck: _DeadWarmCam([], used_browser=True),
            **kw,
        ),
    )
    with transport_c:
        with pytest.raises(TransportError) as exc_c:
            transport_c.request("https://www.sofascore.com/api/v1/event/3", provider_budget=token)
    assert exc_c.value.browser_sessions == 1
    assert exc_c.value.navigations == 1


def test_safari_capture_resets_session_on_tls_verify_error():
    class CertificateVerifyError(RuntimeError):
        pass

    sessions = []

    def _factory(_imp, _timeout):
        if not sessions:
            sess = _FakeSession([CertificateVerifyError("SSL certificate problem")])
        else:
            sess = _FakeSession([_FakeResponse(200, {"ok": True})])
        sessions.append(sess)
        return sess

    cap = safari_capture.SofascoreSafariCapture(
        proxy={"server": "http://gw:8080"},
        session_factory=_factory,
    )
    with cap:
        assert cap.fetch_api_json("/api/v1/player/2681878") is None
        assert cap._last_tls_error == "CertificateVerifyError"
        assert sessions[0].closed is True
        rec = cap.fetch_api_json("/api/v1/player/2681878")
    assert rec["status"] == 200
    assert cap._last_tls_error is None
    assert len(sessions) == 2
    assert sessions[1].closed is True


def test_adaptive_capture_switches_this_lease_only_after_two_tls_errors():
    limiter = safari_capture.SafariAdaptiveRateLimiter(120)
    calls = []

    class _TlsFlakySafari(_FakeCapture):
        _last_tls_error = None

        def fetch_api_json(self, path: str):
            calls.append(("safari", path))
            self._source_request_count += 1
            self._last_tls_error = "CertificateVerifyError"
            return None

    camoufox = _FakeCapture(
        [{"status": 200, "json": {"ok": 9}, "challenge": False, "body": b'{"ok":9}', "headers": {}}],
        used_browser=True,
    )
    adaptive = safari_capture.SofascoreAdaptiveCapture(
        proxy={"server": "http://gw:8080"},
        rate_limiter_obj=limiter,
        safari_factory=lambda **kw: _TlsFlakySafari([], used_browser=False),
        camoufox_factory=lambda **kw: camoufox,
    )
    with adaptive:
        adaptive.warm_exact_json("https://www.sofascore.com/")
        # 1st TLS error retries on Safari without starting Camoufox.
        assert adaptive.fetch_api_json("/api/v1/player/2681878") is None
        assert adaptive.used_browser is False
        # 2nd consecutive TLS error switches THIS lease only to Camoufox.
        rec = adaptive.fetch_api_json("/api/v1/player/2681878")
    assert rec["status"] == 200
    assert adaptive.used_browser is True
    assert adaptive._browser_session_count == 1
    assert safari_capture.is_safari_challenged() is False
    assert calls == [("safari", "/api/v1/player/2681878"), ("safari", "/api/v1/player/2681878")]


def test_adaptive_capture_resets_tls_error_streak_on_non_tls_none():
    errors = ["CertificateVerifyError", None, "CertificateVerifyError"]

    class _MixedNoneSafari(_FakeCapture):
        _last_tls_error = None

        def fetch_api_json(self, path: str):
            self._source_request_count += 1
            self._last_tls_error = errors.pop(0)
            return None

    adaptive = safari_capture.SofascoreAdaptiveCapture(
        proxy={"server": "http://gw:8080"},
        safari_factory=lambda **kw: _MixedNoneSafari([], used_browser=False),
        camoufox_factory=lambda **kw: pytest.fail("non-consecutive TLS errors must stay on Safari"),
    )
    with adaptive:
        adaptive.warm_exact_json("https://www.sofascore.com/")
        for _ in range(3):
            assert adaptive.fetch_api_json("/api/v1/player/1") is None
        assert adaptive.used_browser is False
