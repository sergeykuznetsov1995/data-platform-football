from __future__ import annotations

import hashlib
import json
import sys
import types
from datetime import datetime
from pathlib import Path

import pytest
import requests

import scrapers.whoscored.transport as transport_module
from scrapers.base.flaresolverr_client import (
    FlareSolverrCFChallengeFailed,
    FlareSolverrError,
    FlareSolverrResponseTooLarge,
    FlareSolverrRuntimeIdentityError,
    FlareSolverrTimeout,
)
from scrapers.whoscored.source_circuit import (
    CircuitPermit,
    SharedSourceCircuit,
    SourceCircuitOpen,
)
from scrapers.whoscored.transport import (
    CachedPayload,
    CloudflareChallenge,
    FailureKind,
    FetchRequest,
    JsonlRequestLedger,
    TransportContext,
    TransportRoute,
    WhoScoredTransport,
    WhoScoredTransportError,
    is_cloudflare_response,
    is_whoscored_structured_feed_access_gate,
)


CF_HTML = b"<html><title>Just a moment...</title><script src='/cdn-cgi/challenge-platform/x'></script></html>"
CF_ATTENTION_HTML = b"""<!doctype html>
<html><head><title>Attention Required! | Cloudflare</title>
<link rel="stylesheet" href="/cdn-cgi/styles/cf.errors.css"></head></html>"""
OK_HTML = b"<html><script>var matchCentreData = {}</script></html>"
MASKED_STATS_HTML = b"""
<html><body><script src="/Content/js/verify-client.js"></script>
The page you requested does not exist.</body></html>
"""
MOVED_STATS_HTML = b"""
<html><head><script src="https://cx-resources.oddschecker.com/fingerprint/verify-client.js?v1.0.1"></script>
<title>Object moved</title></head><body>
<h2>Object moved to <a href="/404.html?aspxerrorpath=/statisticsfeed/1/getteamstatistics">here</a>.</h2>
</body></html>
"""
TEAM_STATS_URL = (
    "https://www.whoscored.com/statisticsfeed/1/getteamstatistics?stageId=23752"
)
PLAYER_STATS_URL = (
    "https://www.whoscored.com/statisticsfeed/1/getplayerstatistics?stageId=23752"
)
TEAM_STATS_BOOTSTRAP = (
    "https://www.whoscored.com/Regions/247/Tournaments/36/Seasons/9967/"
    "Stages/23752/TeamStatistics"
)
PLAYER_STATS_BOOTSTRAP = (
    "https://www.whoscored.com/Regions/247/Tournaments/36/Seasons/9967/"
    "Stages/23753/TeamStatistics"
)


@pytest.fixture(autouse=True)
def _no_remembered_members_around_a_test():
    # #2473: members left after an unsolved challenge are remembered per
    # process; one test must never change the pool choice of another.
    transport_module.reset_unsolved_challenge_members()
    yield
    transport_module.reset_unsolved_challenge_members()


def _batch_solution(url, content=b'{"teamTableStats":[]}'):
    return {
        "ok": True,
        "content": content,
        "headers": {"content-type": "application/json"},
        "status": 200,
        "responseBytes": len(content),
        "finalUrl": url,
    }


class FakeHTTPResponse:
    def __init__(self, status_code=200, content=OK_HTML, headers=None, wire_bytes=None):
        self.status_code = status_code
        self.content = content
        self.headers = headers or {}
        self.download_size = len(content) if wire_bytes is None else wire_bytes


class FakeHTTPSession:
    def __init__(self, *responses):
        self.responses = list(responses)
        self.calls = []
        self.closed = False

    def get(self, url, timeout, **kwargs):
        self.calls.append((url, timeout, kwargs))
        result = self.responses.pop(0)
        if isinstance(result, Exception):
            raise result
        return result

    def close(self):
        self.closed = True


class FakeFSClient:
    def __init__(self, *results):
        self.results = list(results)
        self.created = []
        self.destroyed = []
        self.get_calls = []
        self.xhr_calls = []
        self.xhr_many_calls = []
        self.closed = False

    def create_session(self, session_id, proxy_url=None):
        self.created.append((session_id, proxy_url))

    def get(self, url, session_id, **kwargs):
        self.get_calls.append((url, session_id, kwargs))
        result = self.results.pop(0)
        if isinstance(result, Exception):
            raise result
        return {"url": url, **result}

    def xhr_get(self, url, session_id, **kwargs):
        self.xhr_calls.append((url, session_id, kwargs))
        result = self.results.pop(0)
        if isinstance(result, Exception):
            raise result
        return result

    def xhr_get_many(self, urls, session_id, **kwargs):
        self.xhr_many_calls.append((list(urls), session_id, kwargs))
        result = self.results.pop(0)
        if isinstance(result, Exception):
            raise result
        return result

    def destroy_session(self, session_id):
        self.destroyed.append(session_id)

    def destroy_session_strict(self, session_id):
        self.destroyed.append(session_id)

    def get_traffic_stats(self):
        return {"sessions_created": len(self.created)}

    def close(self):
        self.closed = True


class MemoryRawCache:
    def __init__(self, payload=None):
        self.payload = payload
        self.stored = []

    def load(self, key):
        return self.payload

    def store(self, key, payload, sha256):
        self.stored.append((key, payload, sha256))


class KeyedMemoryRawCache:
    def __init__(self):
        self.payloads = {}
        self.stored = []

    def load(self, key):
        return self.payloads.get(key)

    def store(self, key, payload, sha256):
        self.payloads[key] = payload
        self.stored.append((key, payload, sha256))


class MemoryLedger:
    def __init__(self):
        self.events = []

    def append(self, event):
        self.events.append(dict(event))


class FakeSourceCircuit:
    def __init__(self, *, probe=False, opened=False, recover_on_wait=False):
        self.probe = probe
        self.opened = opened
        self.recover_on_wait = recover_on_wait
        self.calls = []
        self.generation = 1

    def admit(self, *, wait=False):
        self.calls.append(("admit", wait))
        if self.opened:
            if not (wait and self.recover_on_wait):
                raise SourceCircuitOpen(state="open", retry_at=9_999.0)
            self.opened = False
            self.probe = True
        return CircuitPermit(
            generation=self.generation,
            probe_nonce=("a" * 32 if self.probe else None),
        )

    def succeed(self, permit):
        self.calls.append(("succeed", permit.is_probe))
        self.probe = False

    def trip(self, permit):
        self.calls.append(("trip", permit.is_probe))
        self.opened = True

    def inconclusive(self, permit):
        self.calls.append(("inconclusive", permit.is_probe))

    def abandon(self, permit):
        self.calls.append(("abandon", permit.is_probe))


def _transport(
    direct_http,
    *,
    direct_fs=None,
    raw_cache=None,
    budgets=None,
    attempts=2,
    http_attempts=3,
    http_retry_backoff=0.0,
    retry_backoff=0.0,
    retry_jitter=0.0,
    browser_session_owner=None,
    source_circuit=None,
    source_circuit_wait=False,
):
    factory_calls = []

    def factory(proxy_url):
        factory_calls.append(proxy_url)
        raise AssertionError("direct-only transport must not create a new session")

    transport = WhoScoredTransport(
        direct_http_session=direct_http,
        direct_fs_client=direct_fs or FakeFSClient(),
        http_session_factory=factory,
        raw_cache=raw_cache,
        budgets=budgets,
        direct_http_attempts=http_attempts,
        direct_http_retry_backoff_seconds=http_retry_backoff,
        direct_browser_attempts=attempts,
        browser_retry_backoff_seconds=retry_backoff,
        browser_retry_jitter_seconds=retry_jitter,
        browser_session_owner=browser_session_owner,
        source_circuit=source_circuit,
        source_circuit_wait=source_circuit_wait,
        context=TransportContext(),
    )
    return transport, factory_calls


@pytest.mark.unit
def test_direct_http_success_never_starts_browser_or_proxy():
    direct = FakeHTTPSession(FakeHTTPResponse(wire_bytes=777))
    fs = FakeFSClient()
    transport, factory_calls = _transport(direct, direct_fs=fs)

    result = transport.fetch("https://www.whoscored.com/Matches/1/Live")

    assert result.route is TransportRoute.DIRECT_HTTP
    assert result.wire_bytes == 777
    assert fs.created == []
    assert factory_calls == []


@pytest.mark.unit
def test_curl_sessions_never_inherit_ambient_proxy_configuration(monkeypatch):
    created = []

    class FakeCurlSession:
        def __init__(self, **kwargs):
            created.append(dict(kwargs))
            self.headers = {}
            self.proxies = {}

    requests_module = types.ModuleType("curl_cffi.requests")
    requests_module.Session = FakeCurlSession
    package = types.ModuleType("curl_cffi")
    package.requests = requests_module
    monkeypatch.setitem(sys.modules, "curl_cffi", package)
    monkeypatch.setitem(sys.modules, "curl_cffi.requests", requests_module)
    transport = WhoScoredTransport.__new__(WhoScoredTransport)
    transport._http_session_factory = None
    transport.impersonate = "chrome120"

    direct = transport._new_http_session(None)
    paid = transport._new_http_session("http://lease:token@proxy_filter:8900")

    assert created == [
        {"impersonate": "chrome120", "trust_env": False},
        {"impersonate": "chrome120", "trust_env": False},
    ]
    assert direct.proxies == {}
    assert paid.proxies == {
        "http": "http://lease:token@proxy_filter:8900",
        "https": "http://lease:token@proxy_filter:8900",
    }


@pytest.mark.unit
def test_direct_route_uses_residential_pool_when_proxy_file_set(monkeypatch, tmp_path):
    pool = tmp_path / "pool.txt"
    pool.write_text(
        "pool.example.io:10000:poolu:poolpw\n"
        "pool.example.io:10001:poolu:poolpw\n"
    )
    monkeypatch.setenv("WHOSCORED_PROXY_FILE", str(pool))
    monkeypatch.setenv("WHOSCORED_TRANSPORT_POLICY", "direct_only")

    seen = []

    def factory(proxy_url):
        seen.append(proxy_url)
        return FakeHTTPSession()

    transport = WhoScoredTransport(
        direct_fs_client=FakeFSClient(),
        http_session_factory=factory,
        context=TransportContext(transport_policy="direct_only"),
    )

    assert transport._pool_proxy_url is not None
    assert transport._pool_proxy_url.startswith("http://poolu:poolpw@pool.example.io:")
    # The direct curl session was built to egress through that pool member.
    assert seen == [transport._pool_proxy_url]


@pytest.mark.unit
@pytest.mark.parametrize("pool_file", ["", "missing", "empty"])
def test_real_direct_transport_refuses_host_ip_without_pool(
    monkeypatch, tmp_path, pool_file
):
    # #1471: a real direct_only transport (no injected session) must fail
    # before any request instead of silently egressing from the host IP.
    if pool_file == "":
        monkeypatch.setenv("WHOSCORED_PROXY_FILE", "")
    elif pool_file == "missing":
        monkeypatch.setenv("WHOSCORED_PROXY_FILE", str(tmp_path / "absent.txt"))
    else:
        empty = tmp_path / "empty.txt"
        empty.write_text("")
        monkeypatch.setenv("WHOSCORED_PROXY_FILE", str(empty))
    monkeypatch.setenv("WHOSCORED_TRANSPORT_POLICY", "direct_only")
    fs = FakeFSClient()

    with pytest.raises(ValueError, match="WHOSCORED_PROXY_FILE"):
        WhoScoredTransport(
            direct_fs_client=fs,
            context=TransportContext(transport_policy="direct_only"),
        )
    assert fs.created == [] and fs.get_calls == []


@pytest.mark.unit
def test_direct_route_stays_host_ip_without_proxy_file(monkeypatch):
    monkeypatch.delenv("WHOSCORED_PROXY_FILE", raising=False)
    monkeypatch.setenv("WHOSCORED_TRANSPORT_POLICY", "direct_only")

    seen = []

    def factory(proxy_url):
        seen.append(proxy_url)
        return FakeHTTPSession()

    transport = WhoScoredTransport(
        direct_fs_client=FakeFSClient(),
        http_session_factory=factory,
        context=TransportContext(transport_policy="direct_only"),
    )

    assert transport._pool_proxy_url is None
    assert seen == [None]


@pytest.mark.unit
def test_valid_raw_cache_skips_every_network_route():
    cache = MemoryRawCache(CachedPayload(content=OK_HTML))
    direct = FakeHTTPSession()
    transport, _ = _transport(direct, raw_cache=cache)
    network_gates = []

    result = transport.fetch(
        "https://www.whoscored.com/Matches/1/Live",
        before_network=lambda: network_gates.append("acquired"),
    )

    assert result.route is TransportRoute.RAW_CACHE
    assert direct.calls == []
    assert network_gates == []
    assert transport.get_traffic_stats()["cache_hits"] == 1


@pytest.mark.unit
def test_valid_structured_raw_cache_precedes_unresolved_source_probe():
    cache = MemoryRawCache(CachedPayload(content=b'{"cached":true}'))
    circuit = FakeSourceCircuit(probe=True)
    direct = FakeHTTPSession()
    transport, _ = _transport(
        direct,
        raw_cache=cache,
        source_circuit=circuit,
    )
    transport._source_circuit_permit = CircuitPermit(
        generation=1,
        probe_nonce="a" * 32,
    )

    result = transport.fetch(
        TEAM_STATS_URL,
        browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
        validator=lambda response: json.loads(response.content) is not None,
    )

    assert result.route is TransportRoute.RAW_CACHE
    assert circuit.calls == []
    assert direct.calls == []


@pytest.mark.unit
def test_success_is_stored_in_raw_cache_before_return():
    cache = MemoryRawCache()
    direct = FakeHTTPSession(FakeHTTPResponse(content=b"source"))
    transport, _ = _transport(direct, raw_cache=cache)

    result = transport.fetch("https://www.whoscored.com/Players/1/Show", cache_key="p1")

    assert cache.stored[0][0] == "p1"
    assert cache.stored[0][1].content == b"source"
    assert cache.stored[0][2] == result.sha256
    assert cache.stored[0][1].observed_at == result.observed_at
    assert datetime.fromisoformat(result.observed_at).tzinfo is not None


@pytest.mark.unit
def test_parser_rejection_is_stored_raw_before_it_is_raised():
    cache = MemoryRawCache()
    direct = FakeHTTPSession(FakeHTTPResponse(content=b"new source layout"))
    transport, _ = _transport(direct, raw_cache=cache)

    with pytest.raises(WhoScoredTransportError) as exc:
        transport.fetch(
            "https://www.whoscored.com/Players/1/Show",
            cache_key="p1",
            validator=lambda _: False,
        )

    assert exc.value.kind is FailureKind.CONTENT
    assert cache.stored[0][0] == "p1"
    assert cache.stored[0][1].content == b"new source layout"


@pytest.mark.unit
def test_parser_rejected_raw_cache_retries_direct_once_without_proxy():
    cache = MemoryRawCache(CachedPayload(content=b"new source layout"))
    direct = FakeHTTPSession(FakeHTTPResponse(content=b"second download"))
    transport, _ = _transport(direct, raw_cache=cache)
    network_gates = []

    with pytest.raises(WhoScoredTransportError) as exc:
        transport.fetch(
            "https://www.whoscored.com/Players/1/Show",
            cache_key="p1",
            validator=lambda _: False,
            before_network=lambda: network_gates.append("acquired"),
        )

    assert exc.value.kind is FailureKind.CONTENT
    assert len(direct.calls) == 1
    assert network_gates == ["acquired"]
    assert cache.stored[-1][1].content == b"second download"
    assert transport.get_traffic_stats()["cache_invalid"] == 1


@pytest.mark.unit
@pytest.mark.parametrize("status", [404, 429, 500])
def test_ordinary_http_error_never_enables_browser_or_proxy(status):
    response = FakeHTTPResponse(status_code=status, content=b"ordinary origin error")
    direct = FakeHTTPSession(*([response] * (3 if status >= 500 else 1)))
    fs = FakeFSClient()
    transport, _ = _transport(direct, direct_fs=fs)

    with pytest.raises(WhoScoredTransportError) as exc:
        transport.fetch("https://www.whoscored.com/x")

    assert exc.value.kind is FailureKind.HTTP_STATUS
    assert len(direct.calls) == (3 if status >= 500 else 1)
    assert fs.created == []


@pytest.mark.unit
def test_transient_direct_502_retries_with_a_token_and_never_uses_proxy():
    direct = FakeHTTPSession(
        FakeHTTPResponse(status_code=502, content=b"temporary upstream error"),
        FakeHTTPResponse(status_code=502, content=b"temporary upstream error"),
        FakeHTTPResponse(content=OK_HTML),
    )
    fs = FakeFSClient()
    transport, _ = _transport(direct, direct_fs=fs)
    tokens = []

    result = transport.fetch(
        "https://www.whoscored.com/Regions/247/Tournaments/36/Seasons/10498",
        before_network=lambda: tokens.append("token"),
    )

    assert result.route is TransportRoute.DIRECT_HTTP
    assert len(direct.calls) == 3
    assert tokens == ["token", "token", "token"]
    assert fs.created == []


@pytest.mark.unit
def test_production_direct_http_defaults_space_two_502s_before_success(monkeypatch):
    direct = FakeHTTPSession(
        FakeHTTPResponse(status_code=502, content=b"temporary upstream error"),
        FakeHTTPResponse(status_code=502, content=b"temporary upstream error"),
        FakeHTTPResponse(content=OK_HTML),
    )
    fs = FakeFSClient()
    sleeps = []
    tokens = []
    monkeypatch.setattr(
        "scrapers.whoscored.transport.time.sleep", lambda delay: sleeps.append(delay)
    )
    transport = WhoScoredTransport(
        direct_http_session=direct,
        direct_fs_client=fs,
    )

    result = transport.fetch(
        "https://www.whoscored.com/Regions/247/Tournaments/36/Seasons/10498",
        before_network=lambda: tokens.append("token"),
    )

    assert result.route is TransportRoute.DIRECT_HTTP
    assert len(direct.calls) == 3
    assert sleeps == [2.0, 4.0]
    assert tokens == ["token"] * 3
    assert fs.created == []


@pytest.mark.unit
def test_production_direct_http_defaults_fail_closed_after_three_502s(monkeypatch):
    direct = FakeHTTPSession(
        *[
            FakeHTTPResponse(status_code=502, content=b"temporary upstream error")
            for _ in range(3)
        ]
    )
    fs = FakeFSClient()
    sleeps = []
    tokens = []
    monkeypatch.setattr(
        "scrapers.whoscored.transport.time.sleep", lambda delay: sleeps.append(delay)
    )
    transport = WhoScoredTransport(
        direct_http_session=direct,
        direct_fs_client=fs,
    )

    with pytest.raises(WhoScoredTransportError) as raised:
        transport.fetch(
            "https://www.whoscored.com/Regions/247/Tournaments/36/Seasons/10498",
            before_network=lambda: tokens.append("token"),
        )

    assert raised.value.kind is FailureKind.HTTP_STATUS
    assert raised.value.status_code == 502
    assert len(direct.calls) == 3
    assert sleeps == [2.0, 4.0]
    assert tokens == ["token"] * 3
    assert fs.created == []


@pytest.mark.unit
def test_production_direct_http_timeout_waits_and_reacquires_token(monkeypatch):
    direct = FakeHTTPSession(
        requests.exceptions.Timeout("temporary timeout"),
        FakeHTTPResponse(content=OK_HTML),
    )
    fs = FakeFSClient()
    sleeps = []
    tokens = []
    monkeypatch.setattr(
        "scrapers.whoscored.transport.time.sleep", lambda delay: sleeps.append(delay)
    )
    transport = WhoScoredTransport(
        direct_http_session=direct,
        direct_fs_client=fs,
    )

    result = transport.fetch(
        "https://www.whoscored.com/Regions/247/Tournaments/36/Seasons/10498",
        before_network=lambda: tokens.append("token"),
    )

    assert result.route is TransportRoute.DIRECT_HTTP
    assert len(direct.calls) == 2
    assert sleeps == [2.0]
    assert tokens == ["token"] * 2
    assert fs.created == []


@pytest.mark.unit
@pytest.mark.parametrize("status", [404, 429])
def test_production_direct_http_nonretryable_status_does_not_sleep(monkeypatch, status):
    direct = FakeHTTPSession(
        FakeHTTPResponse(status_code=status, content=b"ordinary origin error")
    )
    sleeps = []
    tokens = []
    monkeypatch.setattr(
        "scrapers.whoscored.transport.time.sleep", lambda delay: sleeps.append(delay)
    )
    transport = WhoScoredTransport(
        direct_http_session=direct,
        direct_fs_client=FakeFSClient(),
    )

    with pytest.raises(WhoScoredTransportError) as raised:
        transport.fetch(
            "https://www.whoscored.com/Regions/247/Tournaments/36/Seasons/10498",
            before_network=lambda: tokens.append("token"),
        )

    assert raised.value.kind is FailureKind.HTTP_STATUS
    assert len(direct.calls) == 1
    assert sleeps == []
    assert tokens == ["token"]


@pytest.mark.unit
@pytest.mark.parametrize("value", [True, -1, float("nan"), float("inf"), "2"])
def test_invalid_direct_http_retry_backoff_fails_before_network(value):
    direct = FakeHTTPSession()
    fs = FakeFSClient()

    with pytest.raises(ValueError, match="direct_http_retry_backoff_seconds"):
        WhoScoredTransport(
            direct_http_session=direct,
            direct_fs_client=fs,
            direct_http_retry_backoff_seconds=value,
        )

    assert direct.calls == []
    assert fs.created == []


@pytest.mark.unit
@pytest.mark.parametrize("value", ["", "true", "2", "yes"])
def test_invalid_source_circuit_wait_environment_fails_before_network(
    monkeypatch, value
):
    direct = FakeHTTPSession()
    fs = FakeFSClient()
    monkeypatch.setenv("WHOSCORED_SOURCE_CIRCUIT_WAIT", value)

    with pytest.raises(ValueError, match="WHOSCORED_SOURCE_CIRCUIT_WAIT"):
        WhoScoredTransport(
            direct_http_session=direct,
            direct_fs_client=fs,
        )

    assert direct.calls == []
    assert fs.created == []


@pytest.mark.unit
def test_source_circuit_wait_requires_shared_path_before_network(monkeypatch):
    direct = FakeHTTPSession()
    fs = FakeFSClient()
    monkeypatch.setenv("WHOSCORED_SOURCE_CIRCUIT_WAIT", "1")
    monkeypatch.delenv("WHOSCORED_SOURCE_CIRCUIT_PATH", raising=False)

    with pytest.raises(ValueError, match="requires WHOSCORED_SOURCE_CIRCUIT_PATH"):
        WhoScoredTransport(
            direct_http_session=direct,
            direct_fs_client=fs,
        )

    assert direct.calls == []
    assert fs.created == []


@pytest.mark.unit
def test_structured_feed_access_gate_is_exact_and_source_scoped():
    assert is_whoscored_structured_feed_access_gate(
        TEAM_STATS_URL, 200, MASKED_STATS_HTML
    )
    assert not is_whoscored_structured_feed_access_gate(
        "https://www.whoscored.com/Matches/1/Live", 200, MASKED_STATS_HTML
    )
    assert not is_whoscored_structured_feed_access_gate(
        TEAM_STATS_URL, 404, MASKED_STATS_HTML
    )
    assert not is_whoscored_structured_feed_access_gate(
        TEAM_STATS_URL, 200, b"The page you requested does not exist"
    )


@pytest.mark.unit
def test_exact_same_origin_masked_feed_redirect_is_a_direct_browser_gate():
    headers = {
        "location": "/404.html?aspxerrorpath=/statisticsfeed/1/getteamstatistics",
        "server": "cloudflare",
    }

    assert is_whoscored_structured_feed_access_gate(
        TEAM_STATS_URL,
        302,
        MOVED_STATS_HTML,
        headers,
    )
    for location in (
        "https://evil.test/404.html?aspxerrorpath=/statisticsfeed/1/getteamstatistics",
        "/404.html?aspxerrorpath=/statisticsfeed/1/getplayerstatistics",
        "/404.html?aspxerrorpath=/statisticsfeed/1/getteamstatistics&next=evil",
        "/other?aspxerrorpath=/statisticsfeed/1/getteamstatistics",
    ):
        assert not is_whoscored_structured_feed_access_gate(
            TEAM_STATS_URL,
            302,
            MOVED_STATS_HTML,
            {"location": location},
        )


@pytest.mark.unit
def test_masked_structured_feed_uses_bootstrap_then_same_session_xhr_direct_only():
    direct = FakeHTTPSession(FakeHTTPResponse(content=MASKED_STATS_HTML))
    fs = FakeFSClient(
        {
            "html": "<html><body>Team Statistics</body></html>",
            "status": 200,
            "cookies": [],
            "userAgent": "browser",
        },
        {
            "content": b'{"teamTableStats":[]}',
            "headers": {"content-type": "application/json"},
            "status": 200,
            "responseBytes": 21,
            "finalUrl": TEAM_STATS_URL,
        },
    )
    transport, _ = _transport(direct, direct_fs=fs)

    result = transport.fetch(
        TEAM_STATS_URL,
        browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
        validator=lambda response: json.loads(response.content) is not None,
    )

    assert result.route is TransportRoute.DIRECT_FLARESOLVERR
    assert result.content == b'{"teamTableStats":[]}'
    assert len(fs.created) == 1
    assert fs.get_calls[0][0] == TEAM_STATS_BOOTSTRAP
    assert fs.xhr_calls[0][0] == TEAM_STATS_URL
    assert fs.get_calls[0][1] == fs.xhr_calls[0][1]
    assert direct.calls[0][2]["headers"]["X-Requested-With"] == "XMLHttpRequest"
    assert direct.calls[0][2]["headers"]["Referer"] == TEAM_STATS_BOOTSTRAP
    assert direct.calls[0][2]["allow_redirects"] is False


@pytest.mark.unit
def test_structured_redirect_is_not_followed_or_promoted_to_browser_or_paid():
    direct = FakeHTTPSession(
        FakeHTTPResponse(302, b"redirect", {"location": "https://evil.test/"})
    )
    fs = FakeFSClient()
    transport, _ = _transport(direct, direct_fs=fs)

    with pytest.raises(WhoScoredTransportError) as exc:
        transport.fetch(
            TEAM_STATS_URL,
            browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
        )

    assert exc.value.kind is FailureKind.HTTP_STATUS
    assert exc.value.status_code == 302
    assert direct.calls[0][2]["allow_redirects"] is False
    assert fs.created == []


@pytest.mark.unit
def test_exact_masked_redirect_is_not_followed_but_uses_direct_browser():
    direct = FakeHTTPSession(
        FakeHTTPResponse(
            302,
            MOVED_STATS_HTML,
            {
                "location": (
                    "/404.html?aspxerrorpath=/statisticsfeed/1/getteamstatistics"
                )
            },
        )
    )
    fs = FakeFSClient(
        {
            "html": "<html><body>Team Statistics</body></html>",
            "status": 200,
            "cookies": [],
            "userAgent": "browser",
        },
        {
            "content": b'{"teamTableStats":[]}',
            "headers": {"content-type": "application/json"},
            "status": 200,
            "responseBytes": 21,
            "finalUrl": TEAM_STATS_URL,
        },
    )
    transport, _ = _transport(direct, direct_fs=fs)

    result = transport.fetch(
        TEAM_STATS_URL,
        browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
        validator=lambda response: json.loads(response.content) is not None,
    )

    assert result.route is TransportRoute.DIRECT_FLARESOLVERR
    assert direct.calls[0][2]["allow_redirects"] is False
    assert len(fs.created) == 1


@pytest.mark.unit
@pytest.mark.parametrize(
    "bootstrap_url",
    [
        TEAM_STATS_BOOTSTRAP + "?next=https://evil.test",
        TEAM_STATS_BOOTSTRAP + "#fragment",
        TEAM_STATS_BOOTSTRAP.replace("/Regions/247/", "/Regions/x/"),
        TEAM_STATS_BOOTSTRAP.replace("/TeamStatistics", "/PlayerStatistics"),
        TEAM_STATS_BOOTSTRAP + "/extra/path",
        TEAM_STATS_BOOTSTRAP.replace("/Stages/", "/Stages%2f"),
    ],
)
def test_structured_bootstrap_must_match_exact_numeric_team_statistics_path(
    bootstrap_url,
):
    direct = FakeHTTPSession(FakeHTTPResponse())
    fs = FakeFSClient()
    transport, _ = _transport(direct, direct_fs=fs)

    with pytest.raises(WhoScoredTransportError) as exc:
        transport.fetch(TEAM_STATS_URL, browser_bootstrap_url=bootstrap_url)

    assert exc.value.kind is FailureKind.CONFIG
    assert direct.calls == []
    assert fs.created == []


@pytest.mark.unit
def test_structured_feed_allowlist_rejects_arbitrary_prefixed_path_before_network():
    direct = FakeHTTPSession(FakeHTTPResponse())
    fs = FakeFSClient()
    transport, _ = _transport(direct, direct_fs=fs)

    with pytest.raises(WhoScoredTransportError) as exc:
        transport.fetch(
            "https://www.whoscored.com/statisticsfeed/1/arbitrary",
            browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
        )

    assert exc.value.kind is FailureKind.CONFIG
    assert direct.calls == []
    assert fs.created == []


@pytest.mark.unit
def test_structured_feeds_reuse_one_validated_stage_bootstrap():
    direct = FakeHTTPSession(FakeHTTPResponse(content=MASKED_STATS_HTML))
    fs = FakeFSClient(
        {
            "html": "<html><body>Team Statistics</body></html>",
            "status": 200,
            "cookies": [],
            "userAgent": "browser",
        },
        {
            "content": b'{"teamTableStats":[]}',
            "headers": {"content-type": "application/json"},
            "status": 200,
            "responseBytes": 21,
            "finalUrl": TEAM_STATS_URL,
        },
        {
            "content": b'{"teamTableStats":[]}',
            "headers": {"content-type": "application/json"},
            "status": 200,
            "responseBytes": 21,
            "finalUrl": TEAM_STATS_URL + "&category=offensive",
        },
    )
    transport, _ = _transport(direct, direct_fs=fs)

    transport.fetch(TEAM_STATS_URL, browser_bootstrap_url=TEAM_STATS_BOOTSTRAP)
    transport.fetch(
        TEAM_STATS_URL + "&category=offensive",
        browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
    )

    assert len(fs.created) == 1
    assert len(fs.get_calls) == 1
    assert len(fs.xhr_calls) == 2
    assert fs.xhr_calls[0][1] == fs.xhr_calls[1][1]
    # The source-specific gate is stable for this exact bootstrap, so the
    # second raw miss avoids a duplicate direct request.
    assert len(direct.calls) == 1


@pytest.mark.unit
def test_structured_batch_uses_one_direct_gate_then_bounded_browser_batch():
    second_url = TEAM_STATS_URL + "&category=offensive"
    direct = FakeHTTPSession(FakeHTTPResponse(content=MASKED_STATS_HTML))
    fs = FakeFSClient(
        {
            "html": "<html><body>Team Statistics</body></html>",
            "status": 200,
            "cookies": [],
            "userAgent": "browser",
        },
        [_batch_solution(TEAM_STATS_URL), _batch_solution(second_url)],
    )
    cache = KeyedMemoryRawCache()
    ledger = MemoryLedger()
    transport, _ = _transport(direct, direct_fs=fs, raw_cache=cache)
    transport.request_ledger = ledger
    gates = []
    requests = [
        FetchRequest(
            url=url,
            cache_key=f"feed-{index}",
            validator=lambda response: json.loads(response.content) is not None,
            before_network=lambda: gates.append("acquired"),
            scope="INT-World Cup=2026",
            entity="team_stage_statistics",
            browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
        )
        for index, url in enumerate((TEAM_STATS_URL, second_url))
    ]

    results = transport.fetch_many(requests)

    assert [result.route for result in results] == [
        TransportRoute.DIRECT_FLARESOLVERR,
        TransportRoute.DIRECT_FLARESOLVERR,
    ]
    assert len(direct.calls) == 1
    assert len(fs.get_calls) == 1
    assert [call[0] for call in fs.xhr_many_calls] == [[TEAM_STATS_URL, second_url]]
    assert gates == ["acquired", "acquired"]
    assert [item[0] for item in cache.stored] == ["feed-0", "feed-1"]
    traffic = transport.get_traffic_stats()
    assert traffic["browser_batches"] == 1
    assert traffic["browser_batch_items"] == 2
    success_events = [
        event
        for event in ledger.events
        if event["status"] == "success"
        and "/statisticsfeed/" in event["url"]
        and event["cache_key"] in {"feed-0", "feed-1"}
    ]
    assert {event["cache_key"] for event in success_events} == {"feed-0", "feed-1"}
    assert all(event["response_bytes"] == 21 for event in success_events)
    for cache_key in ("feed-0", "feed-1"):
        logical_events = [
            event for event in ledger.events if event["cache_key"] == cache_key
        ]
        assert len({event["request_id"] for event in logical_events}) == 1


@pytest.mark.unit
def test_source_circuit_does_not_trip_on_expected_direct_access_gate():
    direct = FakeHTTPSession(FakeHTTPResponse(content=MASKED_STATS_HTML))
    fs = FakeFSClient(
        {
            "html": "<html><body>Team Statistics</body></html>",
            "status": 200,
        },
        {
            "content": b'{"teamTableStats":[]}',
            "headers": {"content-type": "application/json"},
            "status": 200,
            "responseBytes": 21,
            "finalUrl": TEAM_STATS_URL,
        },
    )
    circuit = FakeSourceCircuit()
    transport, _ = _transport(
        direct,
        direct_fs=fs,
        source_circuit=circuit,
    )

    result = transport.fetch(
        TEAM_STATS_URL,
        browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
        validator=lambda response: json.loads(response.content) is not None,
    )

    assert result.route is TransportRoute.DIRECT_FLARESOLVERR
    assert circuit.calls == [("admit", False), ("succeed", False)]


@pytest.mark.unit
def test_browser_access_gate_never_counts_as_cf_or_authorizes_paid():
    direct = FakeHTTPSession(FakeHTTPResponse(content=MASKED_STATS_HTML))
    fs = FakeFSClient(
        {"html": "<html><body>Team Statistics</body></html>", "status": 200},
        *[
            {
                "content": MASKED_STATS_HTML,
                "headers": {},
                "status": 200,
                "responseBytes": len(MASKED_STATS_HTML),
                "finalUrl": TEAM_STATS_URL,
            }
            for _ in range(4)
        ],
    )
    circuit = FakeSourceCircuit()
    transport, _ = _transport(
        direct,
        direct_fs=fs,
        attempts=4,
        source_circuit=circuit,
    )

    with pytest.raises(WhoScoredTransportError) as raised:
        transport.fetch(
            TEAM_STATS_URL,
            browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
            validator=lambda response: json.loads(response.content) is not None,
        )

    assert not isinstance(raised.value, CloudflareChallenge)
    assert raised.value.kind is FailureKind.CONTENT
    assert len(fs.xhr_calls) == 1
    assert circuit.calls == [("admit", False)]


@pytest.mark.unit
def test_authoritative_browser_cf_trips_shared_circuit_once_and_stops_retries():
    direct = FakeHTTPSession(FakeHTTPResponse(content=MASKED_STATS_HTML))
    fs = FakeFSClient(
        {
            "html": "<html><body>Team Statistics</body></html>",
            "status": 200,
        },
        {
            "content": CF_HTML,
            "headers": {"server": "cloudflare", "cf-ray": "ray"},
            "status": 403,
            "responseBytes": len(CF_HTML),
            "finalUrl": TEAM_STATS_URL,
        },
    )
    circuit = FakeSourceCircuit()
    transport, _ = _transport(
        direct,
        direct_fs=fs,
        attempts=4,
        source_circuit=circuit,
    )

    with pytest.raises(CloudflareChallenge) as raised:
        transport.fetch(
            TEAM_STATS_URL,
            browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
            validator=lambda response: json.loads(response.content) is not None,
        )

    assert raised.value.source_wide is True
    assert len(fs.created) == 1
    assert len(fs.xhr_calls) == 1
    assert circuit.calls == [("admit", False), ("trip", False)]


@pytest.mark.unit
@pytest.mark.parametrize("batched", [False, True])
def test_structured_bootstrap_typed_cf_is_authoritative_source_evidence(batched):
    direct = FakeHTTPSession(FakeHTTPResponse(content=MASKED_STATS_HTML))
    fs = FakeFSClient(FlareSolverrCFChallengeFailed("cloudflare blocked"))
    circuit = FakeSourceCircuit()
    transport, _ = _transport(
        direct,
        direct_fs=fs,
        attempts=4,
        source_circuit=circuit,
    )

    with pytest.raises(CloudflareChallenge) as raised:
        if batched:
            transport.fetch_many(
                [
                    FetchRequest(
                        url=TEAM_STATS_URL,
                        cache_key="bootstrap-cf",
                        browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
                    )
                ]
            )
        else:
            transport.fetch(
                TEAM_STATS_URL,
                browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
            )

    assert raised.value.source_wide is True
    assert len(fs.get_calls) == 1
    assert fs.xhr_calls == []
    assert fs.xhr_many_calls == []
    assert circuit.calls == [("admit", False), ("trip", False)]


@pytest.mark.unit
def test_open_source_circuit_rejects_before_rate_token_or_network():
    direct = FakeHTTPSession(FakeHTTPResponse(content=MASKED_STATS_HTML))
    fs = FakeFSClient()
    circuit = FakeSourceCircuit(opened=True)
    tokens = []
    transport, _ = _transport(
        direct,
        direct_fs=fs,
        source_circuit=circuit,
    )

    with pytest.raises(CloudflareChallenge) as raised:
        transport.fetch(
            TEAM_STATS_URL,
            browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
            before_network=lambda: tokens.append("token"),
        )

    assert raised.value.source_wide is True
    assert circuit.calls == [("admit", False)]
    assert tokens == []
    assert direct.calls == []
    assert fs.created == []


@pytest.mark.unit
def test_corrupt_source_circuit_fails_closed_before_token_or_network(tmp_path):
    state_path = tmp_path / "circuit" / "state.json"
    state_path.parent.mkdir()
    state_path.write_text("{broken\n", encoding="utf-8")
    state_path.chmod(0o600)
    direct = FakeHTTPSession(FakeHTTPResponse(content=MASKED_STATS_HTML))
    fs = FakeFSClient()
    tokens = []
    transport, _ = _transport(
        direct,
        direct_fs=fs,
        source_circuit=SharedSourceCircuit(state_path),
    )

    with pytest.raises(WhoScoredTransportError) as raised:
        transport.fetch(
            TEAM_STATS_URL,
            browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
            before_network=lambda: tokens.append("token"),
        )

    assert raised.value.kind is FailureKind.CONFIG
    assert tokens == []
    assert direct.calls == []
    assert fs.created == []


@pytest.mark.unit
def test_complete_raw_cache_replay_ignores_unresolved_source_probe():
    second_url = TEAM_STATS_URL + "&category=offensive"
    cache = KeyedMemoryRawCache()
    cache.payloads = {
        "warm-0": CachedPayload(content=b'{"cached":0}'),
        "warm-1": CachedPayload(content=b'{"cached":1}'),
    }
    direct = FakeHTTPSession()
    fs = FakeFSClient()
    circuit = FakeSourceCircuit(probe=True)
    transport, _ = _transport(
        direct,
        direct_fs=fs,
        raw_cache=cache,
        source_circuit=circuit,
    )
    transport._source_circuit_permit = CircuitPermit(
        generation=1,
        probe_nonce="a" * 32,
    )

    results = transport.fetch_many(
        [
            FetchRequest(
                url=url,
                cache_key=f"warm-{index}",
                browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
                validator=lambda response: json.loads(response.content) is not None,
            )
            for index, url in enumerate((TEAM_STATS_URL, second_url))
        ]
    )

    assert [result.route for result in results] == [
        TransportRoute.RAW_CACHE,
        TransportRoute.RAW_CACHE,
    ]
    assert circuit.calls == []
    assert direct.calls == []
    assert fs.created == []


@pytest.mark.unit
def test_half_open_batch_probes_one_feed_before_returning_to_bounded_batches():
    second_url = TEAM_STATS_URL + "&category=offensive"
    direct = FakeHTTPSession(FakeHTTPResponse(content=MASKED_STATS_HTML))
    fs = FakeFSClient(
        {
            "html": "<html><body>Team Statistics</body></html>",
            "status": 200,
        },
        [_batch_solution(TEAM_STATS_URL)],
        [_batch_solution(second_url)],
    )
    circuit = FakeSourceCircuit(probe=True)
    transport, _ = _transport(
        direct,
        direct_fs=fs,
        source_circuit=circuit,
    )

    results = transport.fetch_many(
        [
            FetchRequest(
                url=url,
                cache_key=f"probe-{index}",
                browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
            )
            for index, url in enumerate((TEAM_STATS_URL, second_url))
        ]
    )

    assert len(results) == 2
    assert [call[0] for call in fs.xhr_many_calls] == [
        [TEAM_STATS_URL],
        [second_url],
    ]
    assert circuit.calls == [
        ("admit", False),
        ("succeed", True),
        ("admit", False),
        ("succeed", False),
    ]


@pytest.mark.unit
def test_half_open_direct_502_is_one_inconclusive_physical_attempt():
    direct = FakeHTTPSession(
        FakeHTTPResponse(status_code=502, content=b"temporary upstream error")
    )
    fs = FakeFSClient()
    circuit = FakeSourceCircuit(probe=True)
    tokens = []
    transport, _ = _transport(
        direct,
        direct_fs=fs,
        http_attempts=3,
        source_circuit=circuit,
    )

    with pytest.raises(WhoScoredTransportError) as raised:
        transport.fetch(
            TEAM_STATS_URL,
            browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
            before_network=lambda: tokens.append("token"),
        )

    assert raised.value.status_code == 502
    assert len(direct.calls) == 1
    assert fs.created == []
    assert tokens == ["token"]
    assert circuit.calls == [("admit", False), ("inconclusive", True)]


@pytest.mark.unit
def test_half_open_serial_browser_502_is_one_inconclusive_xhr():
    soft_502 = b"<html><title>whoscored.com | 502: Bad gateway</title></html>"
    direct = FakeHTTPSession(FakeHTTPResponse(content=MASKED_STATS_HTML))
    fs = FakeFSClient(
        {"html": "<html><body>Team Statistics</body></html>", "status": 200},
        {
            "content": soft_502,
            "headers": {},
            "status": 200,
            "responseBytes": len(soft_502),
            "finalUrl": TEAM_STATS_URL,
        },
    )
    circuit = FakeSourceCircuit(probe=True)
    transport, _ = _transport(
        direct,
        direct_fs=fs,
        attempts=4,
        source_circuit=circuit,
    )

    with pytest.raises(WhoScoredTransportError) as raised:
        transport.fetch(
            TEAM_STATS_URL,
            browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
        )

    assert raised.value.status_code == 502
    assert len(fs.xhr_calls) == 1
    assert len(fs.destroyed) == 1
    assert circuit.calls == [("admit", False), ("inconclusive", True)]


@pytest.mark.unit
def test_half_open_batch_browser_502_is_one_inconclusive_xhr():
    transient_502 = _batch_solution(TEAM_STATS_URL)
    transient_502["status"] = 502
    direct = FakeHTTPSession(FakeHTTPResponse(content=MASKED_STATS_HTML))
    fs = FakeFSClient(
        {"html": "<html><body>Team Statistics</body></html>", "status": 200},
        [transient_502],
    )
    circuit = FakeSourceCircuit(probe=True)
    transport, _ = _transport(
        direct,
        direct_fs=fs,
        attempts=4,
        source_circuit=circuit,
    )

    with pytest.raises(WhoScoredTransportError) as raised:
        transport.fetch_many(
            [
                FetchRequest(
                    url=TEAM_STATS_URL,
                    cache_key="half-open-502",
                    browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
                )
            ]
        )

    assert raised.value.status_code == 502
    assert [call[0] for call in fs.xhr_many_calls] == [[TEAM_STATS_URL]]
    assert len(fs.destroyed) == 1
    assert circuit.calls == [("admit", False), ("inconclusive", True)]


@pytest.mark.unit
def test_batch_authoritative_browser_cf_trips_once_and_never_pays():
    second_url = TEAM_STATS_URL + "&category=offensive"
    direct = FakeHTTPSession(FakeHTTPResponse(content=MASKED_STATS_HTML))

    def cf_solution(url):
        return {
            "ok": True,
            "content": CF_HTML,
            "headers": {"server": "cloudflare", "cf-ray": "ray"},
            "status": 403,
            "responseBytes": len(CF_HTML),
            "finalUrl": url,
        }

    fs = FakeFSClient(
        {
            "html": "<html><body>Team Statistics</body></html>",
            "status": 200,
        },
        [cf_solution(TEAM_STATS_URL), cf_solution(second_url)],
    )
    circuit = FakeSourceCircuit()
    transport, _ = _transport(
        direct,
        direct_fs=fs,
        attempts=4,
        source_circuit=circuit,
    )

    with pytest.raises(CloudflareChallenge) as raised:
        transport.fetch_many(
            [
                FetchRequest(
                    url=url,
                    cache_key=f"blocked-{index}",
                    browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
                )
                for index, url in enumerate((TEAM_STATS_URL, second_url))
            ]
        )

    assert raised.value.source_wide is True
    assert len(fs.xhr_many_calls) == 1
    assert circuit.calls == [("admit", False), ("trip", False)]


@pytest.mark.unit
def test_batch_source_cf_trips_before_terminal_sibling_error():
    second_url = TEAM_STATS_URL + "&category=offensive"
    cf_solution = {
        "ok": True,
        "content": CF_HTML,
        "headers": {"server": "cloudflare", "cf-ray": "ray"},
        "status": 403,
        "responseBytes": len(CF_HTML),
        "finalUrl": second_url,
    }
    direct = FakeHTTPSession(FakeHTTPResponse(content=MASKED_STATS_HTML))
    fs = FakeFSClient(
        {"html": "<html><body>Team Statistics</body></html>", "status": 200},
        [_batch_solution(TEAM_STATS_URL, b'{"bad":true}'), cf_solution],
    )
    circuit = FakeSourceCircuit()
    transport, _ = _transport(
        direct,
        direct_fs=fs,
        attempts=4,
        source_circuit=circuit,
    )

    with pytest.raises(CloudflareChallenge) as raised:
        transport.fetch_many(
            [
                FetchRequest(
                    url=TEAM_STATS_URL,
                    cache_key="mixed-terminal",
                    validator=lambda _response: False,
                    browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
                ),
                FetchRequest(
                    url=second_url,
                    cache_key="mixed-cf",
                    browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
                ),
            ]
        )

    assert raised.value.source_wide is True
    assert circuit.calls == [("admit", False), ("trip", False)]
    assert len(fs.xhr_many_calls) == 1
    assert len(fs.destroyed) == 1


@pytest.mark.unit
def test_capacity_wait_mode_resumes_with_one_half_open_probe_after_cooldown():
    direct = FakeHTTPSession(FakeHTTPResponse(content=MASKED_STATS_HTML))
    fs = FakeFSClient(
        {"html": "<html><body>Team Statistics</body></html>", "status": 200},
        {
            "content": CF_HTML,
            "headers": {"server": "cloudflare", "cf-ray": "ray"},
            "status": 403,
            "responseBytes": len(CF_HTML),
            "finalUrl": TEAM_STATS_URL,
        },
        {"html": "<html><body>Team Statistics</body></html>", "status": 200},
        {
            "content": b'{"teamTableStats":[]}',
            "headers": {"content-type": "application/json"},
            "status": 200,
            "responseBytes": 21,
            "finalUrl": TEAM_STATS_URL,
        },
    )
    circuit = FakeSourceCircuit(recover_on_wait=True)
    tokens = []
    transport, _ = _transport(
        direct,
        direct_fs=fs,
        attempts=4,
        source_circuit=circuit,
        source_circuit_wait=True,
    )

    result = transport.fetch(
        TEAM_STATS_URL,
        browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
        validator=lambda response: json.loads(response.content) is not None,
        before_network=lambda: tokens.append("token"),
    )

    assert result.route is TransportRoute.DIRECT_FLARESOLVERR
    assert len(fs.created) == 2
    assert tokens == ["token", "token"]
    assert circuit.calls == [
        ("admit", True),
        ("trip", False),
        ("admit", True),
        ("succeed", True),
    ]


@pytest.mark.unit
def test_capacity_wait_mode_rechunks_blocked_batch_to_one_half_open_probe():
    second_url = TEAM_STATS_URL + "&category=offensive"

    def cf_solution(url):
        return {
            "ok": True,
            "content": CF_HTML,
            "headers": {"server": "cloudflare", "cf-ray": "ray"},
            "status": 403,
            "responseBytes": len(CF_HTML),
            "finalUrl": url,
        }

    direct = FakeHTTPSession(FakeHTTPResponse(content=MASKED_STATS_HTML))
    fs = FakeFSClient(
        {"html": "<html><body>Team Statistics</body></html>", "status": 200},
        [cf_solution(TEAM_STATS_URL), cf_solution(second_url)],
        {"html": "<html><body>Team Statistics</body></html>", "status": 200},
        [_batch_solution(TEAM_STATS_URL)],
        [_batch_solution(second_url)],
    )
    circuit = FakeSourceCircuit(recover_on_wait=True)
    transport, _ = _transport(
        direct,
        direct_fs=fs,
        attempts=4,
        source_circuit=circuit,
        source_circuit_wait=True,
    )

    results = transport.fetch_many(
        [
            FetchRequest(
                url=url,
                cache_key=f"cooldown-{index}",
                browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
            )
            for index, url in enumerate((TEAM_STATS_URL, second_url))
        ]
    )

    assert len(results) == 2
    assert [len(call[0]) for call in fs.xhr_many_calls] == [2, 1, 1]
    assert len(fs.created) == 2
    assert len(fs.destroyed) == 1
    assert circuit.calls == [
        ("admit", True),
        ("trip", False),
        ("admit", True),
        ("succeed", True),
        ("admit", True),
        ("succeed", False),
    ]


@pytest.mark.unit
def test_structured_batch_direct_probe_spaces_two_502s_before_success(monkeypatch):
    direct = FakeHTTPSession(
        FakeHTTPResponse(status_code=502, content=b"temporary upstream error"),
        FakeHTTPResponse(status_code=502, content=b"temporary upstream error"),
        FakeHTTPResponse(content=b'{"teamTableStats":[]}'),
    )
    fs = FakeFSClient()
    sleeps = []
    tokens = []
    monkeypatch.setattr(
        "scrapers.whoscored.transport.time.sleep", lambda delay: sleeps.append(delay)
    )
    transport = WhoScoredTransport(
        direct_http_session=direct,
        direct_fs_client=fs,
    )

    results = transport.fetch_many(
        [
            FetchRequest(
                url=TEAM_STATS_URL,
                cache_key="direct-probe-recovers",
                validator=lambda response: json.loads(response.content) is not None,
                before_network=lambda: tokens.append("token"),
                browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
            )
        ]
    )

    assert results[0].route is TransportRoute.DIRECT_HTTP
    assert len(direct.calls) == 3
    assert sleeps == [2.0, 4.0]
    assert tokens == ["token"] * 3
    assert fs.created == []


@pytest.mark.unit
def test_structured_batch_direct_probe_retries_timeout_with_new_token(monkeypatch):
    direct = FakeHTTPSession(
        requests.exceptions.Timeout("temporary timeout"),
        FakeHTTPResponse(content=b'{"teamTableStats":[]}'),
    )
    fs = FakeFSClient()
    sleeps = []
    tokens = []
    monkeypatch.setattr(
        "scrapers.whoscored.transport.time.sleep", lambda delay: sleeps.append(delay)
    )
    transport = WhoScoredTransport(
        direct_http_session=direct,
        direct_fs_client=fs,
    )

    results = transport.fetch_many(
        [
            FetchRequest(
                url=TEAM_STATS_URL,
                cache_key="direct-probe-timeout",
                validator=lambda response: json.loads(response.content) is not None,
                before_network=lambda: tokens.append("token"),
                browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
            )
        ]
    )

    assert results[0].route is TransportRoute.DIRECT_HTTP
    assert len(direct.calls) == 2
    assert sleeps == [2.0]
    assert tokens == ["token"] * 2
    assert fs.created == []


@pytest.mark.unit
def test_structured_batch_direct_probe_three_502s_never_use_browser_or_paid(
    monkeypatch,
):
    direct = FakeHTTPSession(
        *[
            FakeHTTPResponse(status_code=502, content=b"temporary upstream error")
            for _ in range(3)
        ]
    )
    fs = FakeFSClient()
    sleeps = []
    tokens = []
    monkeypatch.setattr(
        "scrapers.whoscored.transport.time.sleep", lambda delay: sleeps.append(delay)
    )
    transport = WhoScoredTransport(
        direct_http_session=direct,
        direct_fs_client=fs,
    )

    with pytest.raises(WhoScoredTransportError) as raised:
        transport.fetch_many(
            [
                FetchRequest(
                    url=TEAM_STATS_URL,
                    cache_key="direct-probe-exhausted",
                    validator=lambda response: json.loads(response.content) is not None,
                    before_network=lambda: tokens.append("token"),
                    browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
                )
            ]
        )

    assert raised.value.kind is FailureKind.HTTP_STATUS
    assert raised.value.status_code == 502
    assert len(direct.calls) == 3
    assert sleeps == [2.0, 4.0]
    assert tokens == ["token"] * 3
    assert fs.created == []


@pytest.mark.unit
def test_eight_structured_source_urls_consume_exactly_eight_rate_tokens():
    urls = [TEAM_STATS_URL + f"&category=token-{index}" for index in range(8)]
    direct = FakeHTTPSession(FakeHTTPResponse(content=MASKED_STATS_HTML))
    fs = FakeFSClient(
        {"html": "<html><body>Team Statistics</body></html>", "status": 200},
        [_batch_solution(url) for url in urls],
    )
    transport, _ = _transport(direct, direct_fs=fs)
    tokens = []

    transport.fetch_many(
        [
            FetchRequest(
                url=url,
                cache_key=f"token-feed-{index}",
                before_network=lambda: tokens.append("token"),
                browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
            )
            for index, url in enumerate(urls)
        ]
    )

    assert len(direct.calls) == 1
    assert len(fs.xhr_many_calls) == 1
    assert tokens == ["token"] * 8


@pytest.mark.unit
def test_partial_browser_batch_caches_success_and_retry_fetches_only_failed_target():
    second_url = TEAM_STATS_URL + "&category=offensive"
    cache = KeyedMemoryRawCache()
    first_direct = FakeHTTPSession(FakeHTTPResponse(content=MASKED_STATS_HTML))
    first_fs = FakeFSClient(
        {
            "html": "<html><body>Team Statistics</body></html>",
            "status": 200,
        },
        [
            _batch_solution(TEAM_STATS_URL),
            {"ok": False, "kind": "fetch_failed", "responseBytes": 0},
        ],
    )
    first, _ = _transport(
        first_direct,
        direct_fs=first_fs,
        raw_cache=cache,
        attempts=1,
    )
    requests = [
        FetchRequest(
            url=url,
            cache_key=f"feed-{index}",
            validator=lambda response: json.loads(response.content) is not None,
            browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
        )
        for index, url in enumerate((TEAM_STATS_URL, second_url))
    ]

    with pytest.raises(WhoScoredTransportError) as exc:
        first.fetch_many(requests)

    assert exc.value.kind is FailureKind.BROWSER
    assert set(cache.payloads) == {"feed-0"}
    assert [call[0] for call in first_fs.xhr_many_calls] == [
        [TEAM_STATS_URL, second_url]
    ]

    retry_direct = FakeHTTPSession(FakeHTTPResponse(content=MASKED_STATS_HTML))
    retry_fs = FakeFSClient(
        {
            "html": "<html><body>Team Statistics</body></html>",
            "status": 200,
        },
        [_batch_solution(second_url)],
    )
    retry, _ = _transport(
        retry_direct,
        direct_fs=retry_fs,
        raw_cache=cache,
        attempts=1,
    )

    retried = retry.fetch_many(requests)

    assert retried[0].route is TransportRoute.RAW_CACHE
    assert retried[1].route is TransportRoute.DIRECT_FLARESOLVERR
    assert len(retry_direct.calls) == 1
    assert [call[0] for call in retry_fs.xhr_many_calls] == [[second_url]]
    assert set(cache.payloads) == {"feed-0", "feed-1"}


@pytest.mark.unit
def test_browser_batch_retries_only_transient_502_target_without_paid():
    second_url = TEAM_STATS_URL + "&category=offensive"
    direct = FakeHTTPSession(FakeHTTPResponse(content=MASKED_STATS_HTML))
    bootstrap = {
        "html": "<html><body>Team Statistics</body></html>",
        "status": 200,
    }
    transient_502 = _batch_solution(second_url)
    transient_502["status"] = 502
    fs = FakeFSClient(
        bootstrap,
        [_batch_solution(TEAM_STATS_URL), transient_502],
        bootstrap,
        [_batch_solution(second_url)],
    )
    cache = KeyedMemoryRawCache()
    tokens = []
    transport, factory_calls = _transport(
        direct,
        direct_fs=fs,
        raw_cache=cache,
        attempts=2,
    )
    requests = [
        FetchRequest(
            url=url,
            cache_key=f"transient-502-{index}",
            validator=lambda response: json.loads(response.content) is not None,
            before_network=lambda: tokens.append("token"),
            browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
        )
        for index, url in enumerate((TEAM_STATS_URL, second_url))
    ]

    results = transport.fetch_many(requests)

    assert [result.status_code for result in results] == [200, 200]
    assert [call[0] for call in fs.xhr_many_calls] == [
        [TEAM_STATS_URL, second_url],
        [second_url],
    ]
    assert len(fs.created) == 2
    assert len(fs.destroyed) == 1
    assert tokens == ["token"] * 3
    assert set(cache.payloads) == {"transient-502-0", "transient-502-1"}
    assert factory_calls == []


@pytest.mark.unit
def test_browser_batch_repeated_502_fails_closed_without_paid():
    direct = FakeHTTPSession(FakeHTTPResponse(content=MASKED_STATS_HTML))
    bootstrap = {
        "html": "<html><body>Team Statistics</body></html>",
        "status": 200,
    }
    first_502 = _batch_solution(TEAM_STATS_URL)
    first_502["status"] = 502
    second_502 = _batch_solution(TEAM_STATS_URL)
    second_502["status"] = 502
    fs = FakeFSClient(
        bootstrap,
        [first_502],
        bootstrap,
        [second_502],
    )
    tokens = []
    transport, factory_calls = _transport(
        direct,
        direct_fs=fs,
        attempts=2,
    )

    with pytest.raises(WhoScoredTransportError) as exc:
        transport.fetch_many(
            [
                FetchRequest(
                    url=TEAM_STATS_URL,
                    cache_key="repeated-502",
                    validator=lambda response: json.loads(response.content) is not None,
                    before_network=lambda: tokens.append("token"),
                    browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
                )
            ]
        )

    assert exc.value.kind is FailureKind.HTTP_STATUS
    assert exc.value.status_code == 502
    assert exc.value.retryable is True
    assert [call[0] for call in fs.xhr_many_calls] == [
        [TEAM_STATS_URL],
        [TEAM_STATS_URL],
    ]
    assert len(fs.created) == 2
    assert len(fs.destroyed) == 2
    assert tokens == ["token"] * 2
    assert factory_calls == []


@pytest.mark.unit
def test_transient_browser_bootstrap_redirect_retries_direct_without_paid():
    direct = FakeHTTPSession(FakeHTTPResponse(content=MASKED_STATS_HTML))
    fs = FakeFSClient(
        {"html": MASKED_STATS_HTML.decode(), "status": 302},
        {
            "html": "<html><body>Team Statistics</body></html>",
            "status": 200,
        },
        [_batch_solution(TEAM_STATS_URL)],
    )
    transport, factory_calls = _transport(
        direct,
        direct_fs=fs,
        attempts=2,
    )

    result = transport.fetch_many(
        [
            FetchRequest(
                url=TEAM_STATS_URL,
                cache_key="bootstrap-redirect",
                browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
                validator=lambda response: json.loads(response.content) is not None,
            )
        ]
    )

    assert result[0].route is TransportRoute.DIRECT_FLARESOLVERR
    assert len(fs.get_calls) == 2
    assert len(fs.created) == 2
    assert len(fs.destroyed) == 1
    assert factory_calls == []


@pytest.mark.unit
def test_batch_runtime_error_then_cf_never_enables_paid_fallback():
    direct = FakeHTTPSession(FakeHTTPResponse(content=MASKED_STATS_HTML))
    bootstrap_solution = {
        "html": "<html><body>Team Statistics</body></html>",
        "status": 200,
    }
    cf_solution = {
        "ok": True,
        "content": CF_HTML,
        "headers": {"server": "cloudflare", "cf-ray": "abc"},
        "status": 403,
        "responseBytes": len(CF_HTML),
        "finalUrl": TEAM_STATS_URL,
    }
    fs = FakeFSClient(
        bootstrap_solution,
        [{"ok": False, "kind": "fetch_failed", "responseBytes": 0}],
        bootstrap_solution,
        [cf_solution],
    )
    transport, factory_calls = _transport(
        direct,
        direct_fs=fs,
        attempts=2,
    )

    with pytest.raises(WhoScoredTransportError) as exc:
        transport.fetch_many(
            [
                FetchRequest(
                    url=TEAM_STATS_URL,
                    cache_key="mixed-evidence",
                    browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
                )
            ]
        )

    assert exc.value.kind is FailureKind.BROWSER
    assert len(fs.xhr_many_calls) == 2
    assert factory_calls == []


@pytest.mark.unit
def test_batch_endpoint_error_clears_gate_before_next_direct_request():
    direct = FakeHTTPSession(
        FakeHTTPResponse(content=MASKED_STATS_HTML),
        FakeHTTPResponse(content=b'{"recovered":true}'),
    )
    fs = FakeFSClient(
        {"html": "<html><body>Team Statistics</body></html>", "status": 200},
        FlareSolverrTimeout("batch endpoint unavailable"),
    )
    transport, _ = _transport(
        direct,
        direct_fs=fs,
        attempts=1,
    )

    with pytest.raises(WhoScoredTransportError) as exc:
        transport.fetch_many(
            [
                FetchRequest(
                    url=TEAM_STATS_URL,
                    cache_key="endpoint-timeout",
                    browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
                )
            ]
        )

    recovered = transport.fetch(
        TEAM_STATS_URL + "&category=recovered",
        browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
        validator=lambda response: json.loads(response.content) is not None,
    )
    assert exc.value.kind is FailureKind.TIMEOUT
    assert recovered.route is TransportRoute.DIRECT_HTTP
    assert len(direct.calls) == 2


@pytest.mark.unit
def test_batch_aggregate_413_is_nonretryable_budget_failure_and_never_paid():
    direct = FakeHTTPSession(
        FakeHTTPResponse(content=MASKED_STATS_HTML),
        FakeHTTPResponse(content=b'{"recovered":true}'),
    )
    fs = FakeFSClient(
        {"html": "<html><body>Team Statistics</body></html>", "status": 200},
        FlareSolverrResponseTooLarge("FlareSolverr HTTP 413: aggregate too large"),
    )
    transport, factory_calls = _transport(
        direct,
        direct_fs=fs,
        attempts=2,
    )

    with pytest.raises(WhoScoredTransportError) as exc:
        transport.fetch_many(
            [
                FetchRequest(
                    url=TEAM_STATS_URL,
                    cache_key="aggregate-limit",
                    browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
                )
            ]
        )

    # The terminal error also clears bootstrap gate evidence. A later logical
    # URL must try direct again instead of treating the limit as CF evidence.
    recovered = transport.fetch(
        TEAM_STATS_URL + "&category=after-budget",
        browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
        validator=lambda response: json.loads(response.content) is not None,
    )

    assert exc.value.kind is FailureKind.BUDGET
    assert exc.value.retryable is False
    assert recovered.route is TransportRoute.DIRECT_HTTP
    assert len(direct.calls) == 2
    assert factory_calls == []


@pytest.mark.unit
def test_structured_transport_chunks_large_scope_at_server_batch_limit():
    urls = [TEAM_STATS_URL + f"&category=item-{index}" for index in range(17)]
    direct = FakeHTTPSession(FakeHTTPResponse(content=MASKED_STATS_HTML))
    fs = FakeFSClient(
        {"html": "<html><body>Team Statistics</body></html>", "status": 200},
        [_batch_solution(url) for url in urls[:8]],
        [_batch_solution(url) for url in urls[8:16]],
        [_batch_solution(url) for url in urls[16:]],
    )
    transport, _ = _transport(direct, direct_fs=fs, raw_cache=KeyedMemoryRawCache())

    results = transport.fetch_many(
        [
            FetchRequest(
                url=url,
                cache_key=f"feed-{index}",
                browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
            )
            for index, url in enumerate(urls)
        ]
    )

    assert len(results) == 17
    assert len(direct.calls) == 1
    assert [len(call[0]) for call in fs.xhr_many_calls] == [8, 8, 1]
    assert [url for call in fs.xhr_many_calls for url in call[0]] == urls


@pytest.mark.unit
def test_raw_cache_stays_ahead_of_an_open_direct_gate_circuit():
    cache = MemoryRawCache()
    direct = FakeHTTPSession(FakeHTTPResponse(content=MASKED_STATS_HTML))
    fs = FakeFSClient(
        {
            "html": "<html><body>Team Statistics</body></html>",
            "status": 200,
        },
        {
            "content": b'{"teamTableStats":[]}',
            "status": 200,
            "responseBytes": 21,
        },
    )
    transport, _ = _transport(direct, direct_fs=fs, raw_cache=cache)

    transport.fetch(TEAM_STATS_URL, browser_bootstrap_url=TEAM_STATS_BOOTSTRAP)
    cache.payload = CachedPayload(content=b'{"cached":true}')
    cached = transport.fetch(
        TEAM_STATS_URL + "&category=passing",
        browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
        validator=lambda response: json.loads(response.content) is not None,
    )

    assert cached.route is TransportRoute.RAW_CACHE
    assert len(direct.calls) == 1
    assert len(fs.xhr_calls) == 1


@pytest.mark.unit
def test_direct_gate_circuit_is_isolated_by_exact_bootstrap():
    direct = FakeHTTPSession(
        FakeHTTPResponse(content=MASKED_STATS_HTML),
        FakeHTTPResponse(content=MASKED_STATS_HTML),
    )
    fs = FakeFSClient(
        {
            "html": "<html><body>Team Statistics</body></html>",
            "status": 200,
        },
        {
            "content": b'{"teamTableStats":[]}',
            "status": 200,
            "responseBytes": 21,
        },
        {
            "html": "<html><body>Player Statistics</body></html>",
            "status": 200,
        },
        {
            "content": b'{"teamTableStats":[]}',
            "status": 200,
            "responseBytes": 21,
        },
    )
    transport, _ = _transport(direct, direct_fs=fs)

    transport.fetch(TEAM_STATS_URL, browser_bootstrap_url=TEAM_STATS_BOOTSTRAP)
    transport.fetch(PLAYER_STATS_URL, browser_bootstrap_url=PLAYER_STATS_BOOTSTRAP)

    assert len(direct.calls) == 2
    assert [call[0] for call in fs.get_calls] == [
        TEAM_STATS_BOOTSTRAP,
        PLAYER_STATS_BOOTSTRAP,
    ]
    assert len(fs.xhr_calls) == 2


@pytest.mark.unit
def test_parser_and_browser_errors_do_not_leave_direct_gate_circuit_open():
    parser_direct = FakeHTTPSession(
        FakeHTTPResponse(content=b'{"unexpected":true}'),
        FakeHTTPResponse(content=b'{"recovered":true}'),
    )
    parser_fs = FakeFSClient()
    parser_transport, _ = _transport(
        parser_direct,
        direct_fs=parser_fs,
    )

    with pytest.raises(WhoScoredTransportError) as parser_exc:
        parser_transport.fetch(
            TEAM_STATS_URL,
            browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
            validator=lambda _: False,
        )
    parser_recovery = parser_transport.fetch(
        TEAM_STATS_URL + "&category=passing",
        browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
        validator=lambda response: json.loads(response.content) is not None,
    )

    assert parser_exc.value.kind is FailureKind.CONTENT
    assert parser_recovery.route is TransportRoute.DIRECT_HTTP
    assert len(parser_direct.calls) == 2
    assert parser_fs.created == []

    browser_direct = FakeHTTPSession(
        FakeHTTPResponse(content=MASKED_STATS_HTML),
        FakeHTTPResponse(content=b'{"recovered":true}'),
    )
    browser_fs = FakeFSClient(FlareSolverrTimeout("browser unavailable"))
    browser_transport, _ = _transport(
        browser_direct,
        direct_fs=browser_fs,
        attempts=1,
    )

    with pytest.raises(WhoScoredTransportError) as browser_exc:
        browser_transport.fetch(
            TEAM_STATS_URL,
            browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
        )
    browser_recovery = browser_transport.fetch(
        TEAM_STATS_URL + "&category=defensive",
        browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
        validator=lambda response: json.loads(response.content) is not None,
    )

    assert browser_exc.value.kind is FailureKind.TIMEOUT
    assert browser_recovery.route is TransportRoute.DIRECT_HTTP
    assert len(browser_direct.calls) == 2


@pytest.mark.unit
def test_browser_xhr_bootstrap_rejects_non_allowlisted_target_before_network():
    direct = FakeHTTPSession(FakeHTTPResponse())
    fs = FakeFSClient()
    transport, _ = _transport(direct, direct_fs=fs)

    with pytest.raises(WhoScoredTransportError) as exc:
        transport.fetch(
            "https://www.whoscored.com/Matches/1/Live",
            browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
        )

    assert exc.value.kind is FailureKind.CONFIG
    assert direct.calls == []
    assert fs.created == []


@pytest.mark.unit
def test_masked_html_on_non_feed_path_never_enables_browser_or_proxy():
    direct = FakeHTTPSession(FakeHTTPResponse(content=MASKED_STATS_HTML))
    fs = FakeFSClient()
    transport, _ = _transport(direct, direct_fs=fs)

    with pytest.raises(WhoScoredTransportError) as exc:
        transport.fetch(
            "https://www.whoscored.com/Matches/1/Live",
            validator=lambda _: False,
        )

    assert exc.value.kind is FailureKind.CONTENT
    assert fs.created == []


@pytest.mark.unit
def test_direct_cloudflare_uses_fresh_direct_browser_with_media_disabled():
    direct = FakeHTTPSession(FakeHTTPResponse(403, CF_HTML, {"server": "cloudflare"}))
    fs = FakeFSClient(
        {"html": OK_HTML.decode(), "status": 200, "cookies": [], "userAgent": "x"}
    )
    transport, _ = _transport(direct, direct_fs=fs)

    result = transport.fetch("https://www.whoscored.com/Matches/1/Live")

    assert result.route is TransportRoute.DIRECT_FLARESOLVERR
    assert len(fs.created) == 1
    assert fs.created[0][1] is None
    assert fs.get_calls[0][2]["disable_media"] is True
    # A successful direct session is reused to amortize CF bootstrap traffic.
    assert fs.destroyed == []
    transport.close()
    assert fs.destroyed == [fs.created[0][0]]


@pytest.mark.unit
def test_default_browser_session_name_is_unchanged(monkeypatch):
    monkeypatch.setattr(
        "scrapers.whoscored.transport.uuid.uuid4",
        lambda: types.SimpleNamespace(hex="0123456789abcdef"),
    )
    direct = FakeHTTPSession(FakeHTTPResponse(403, CF_HTML, {"cf-ray": "x"}))
    fs = FakeFSClient({"html": OK_HTML.decode(), "status": 200})
    transport, _ = _transport(direct, direct_fs=fs)

    transport.fetch("https://www.whoscored.com/Matches/1/Live")

    assert fs.created == [("ws-direct_flaresolverr-0123456789", None)]


@pytest.mark.unit
def test_capacity_owner_isolated_browser_session_name(monkeypatch):
    monkeypatch.setattr(
        "scrapers.whoscored.transport.uuid.uuid4",
        lambda: types.SimpleNamespace(hex="0123456789abcdef"),
    )
    owner = "a1b2c3d4e5f60718"
    direct = FakeHTTPSession(FakeHTTPResponse(403, CF_HTML, {"cf-ray": "x"}))
    fs = FakeFSClient({"html": OK_HTML.decode(), "status": 200})
    transport, _ = _transport(
        direct,
        direct_fs=fs,
        browser_session_owner=owner,
    )

    transport.fetch("https://www.whoscored.com/Matches/1/Live")

    assert fs.created == [(f"ws-cap-{owner}-direct_flaresolverr-0123456789", None)]


class _OwnerStringSubclass(str):
    pass


@pytest.mark.unit
@pytest.mark.parametrize(
    "owner",
    [
        "",
        "a" * 15,
        "a" * 33,
        "A" * 16,
        "a" * 15 + "-",
        "a" * 15 + "/",
        "a" * 15 + "é",
        1234567890123456,
        _OwnerStringSubclass("a" * 16),
    ],
)
def test_invalid_capacity_owner_fails_before_session_side_effect(owner):
    direct = FakeHTTPSession()
    fs = FakeFSClient()

    with pytest.raises(ValueError, match="browser_session_owner"):
        WhoScoredTransport(
            direct_http_session=direct,
            direct_fs_client=fs,
            browser_session_owner=owner,
        )

    assert direct.calls == []
    assert fs.created == []


@pytest.mark.unit
def test_direct_browser_retries_cloudflare_origin_502_rendered_as_http_200():
    soft_502 = b"<html><title>whoscored.com | 502: Bad gateway</title></html>"
    direct = FakeHTTPSession(FakeHTTPResponse(403, CF_HTML, {"cf-ray": "x"}))
    fs = FakeFSClient(
        {"html": soft_502.decode(), "status": 200},
        {"html": OK_HTML.decode(), "status": 200},
    )
    tokens = []
    transport, _ = _transport(direct, direct_fs=fs, attempts=2)

    result = transport.fetch(
        "https://www.whoscored.com/Matches/1/Live",
        before_network=lambda: tokens.append(1),
    )

    assert result.content == OK_HTML
    assert result.route is TransportRoute.DIRECT_FLARESOLVERR
    assert len(fs.get_calls) == 2
    # The initial browser attempt shares the logical request's acquired token;
    # the additional physical retry acquires one more.
    assert len(tokens) == 2


@pytest.mark.unit
def test_production_browser_defaults_recover_two_masked_502s_with_backoff(
    monkeypatch,
):
    soft_502 = b"<html><title>whoscored.com | 502: Bad gateway</title></html>"
    direct = FakeHTTPSession(FakeHTTPResponse(403, CF_HTML, {"cf-ray": "x"}))
    fs = FakeFSClient(
        {"html": soft_502.decode(), "status": 200},
        {"html": soft_502.decode(), "status": 200},
        {"html": OK_HTML.decode(), "status": 200},
    )
    sleeps = []
    tokens = []
    monkeypatch.setattr(
        "scrapers.whoscored.transport.time.sleep", lambda delay: sleeps.append(delay)
    )
    monkeypatch.setattr(
        "scrapers.whoscored.transport.random.uniform", lambda _low, _high: 0.0
    )
    transport = WhoScoredTransport(
        direct_http_session=direct,
        direct_fs_client=fs,
        direct_browser_attempts=4,
    )

    result = transport.fetch(
        "https://www.whoscored.com/Matches/1/Live",
        before_network=lambda: tokens.append("token"),
    )

    assert result.content == OK_HTML
    assert result.route is TransportRoute.DIRECT_FLARESOLVERR
    assert len(fs.get_calls) == 3
    assert len(fs.created) == 3
    assert len(fs.destroyed) == 2
    assert sleeps == [2.0, 4.0]
    assert tokens == ["token"] * 3


@pytest.mark.unit
def test_production_batch_defaults_recover_two_masked_502s_with_backoff(
    monkeypatch,
):
    bootstrap = {"html": "<html>Team Statistics</html>", "status": 200}
    first_502 = _batch_solution(TEAM_STATS_URL)
    first_502["status"] = 502
    second_502 = _batch_solution(TEAM_STATS_URL)
    second_502["status"] = 502
    direct = FakeHTTPSession(FakeHTTPResponse(content=MASKED_STATS_HTML))
    fs = FakeFSClient(
        bootstrap,
        [first_502],
        bootstrap,
        [second_502],
        bootstrap,
        [_batch_solution(TEAM_STATS_URL)],
    )
    sleeps = []
    tokens = []
    monkeypatch.setattr(
        "scrapers.whoscored.transport.time.sleep", lambda delay: sleeps.append(delay)
    )
    monkeypatch.setattr(
        "scrapers.whoscored.transport.random.uniform", lambda _low, _high: 0.0
    )
    transport = WhoScoredTransport(
        direct_http_session=direct,
        direct_fs_client=fs,
        direct_browser_attempts=4,
    )

    result = transport.fetch_many(
        [
            FetchRequest(
                url=TEAM_STATS_URL,
                cache_key="production-default-502",
                validator=lambda response: json.loads(response.content) is not None,
                before_network=lambda: tokens.append("token"),
                browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
            )
        ]
    )

    assert result[0].route is TransportRoute.DIRECT_FLARESOLVERR
    assert len(fs.xhr_many_calls) == 3
    assert len(fs.created) == 3
    assert len(fs.destroyed) == 2
    assert sleeps == [2.0, 4.0]
    assert tokens == ["token"] * 3


@pytest.mark.unit
def test_production_browser_defaults_recover_three_cf_challenges_with_jitter(
    monkeypatch,
):
    direct = FakeHTTPSession(FakeHTTPResponse(403, CF_HTML, {"cf-ray": "x"}))
    fs = FakeFSClient(
        FlareSolverrCFChallengeFailed("cloudflare challenge"),
        FlareSolverrCFChallengeFailed("cloudflare challenge"),
        FlareSolverrCFChallengeFailed("cloudflare challenge"),
        {"html": OK_HTML.decode(), "status": 200},
    )
    cache = MemoryRawCache()
    sleeps = []
    tokens = []
    jitter_values = iter((0.5, 1.0, 2.0))
    monkeypatch.setattr(
        "scrapers.whoscored.transport.time.sleep", lambda delay: sleeps.append(delay)
    )
    monkeypatch.setattr(
        "scrapers.whoscored.transport.random.uniform",
        lambda low, high: next(jitter_values),
    )
    transport = WhoScoredTransport(
        direct_http_session=direct,
        direct_fs_client=fs,
        raw_cache=cache,
        direct_browser_attempts=4,
    )

    result = transport.fetch(
        "https://www.whoscored.com/Matches/1/Live",
        before_network=lambda: tokens.append("token"),
    )

    assert result.route is TransportRoute.DIRECT_FLARESOLVERR
    assert len(fs.get_calls) == 4
    assert len(fs.created) == 4
    assert len(fs.destroyed) == 3
    assert sleeps == [2.5, 5.0, 10.0]
    assert tokens == ["token"] * 4
    assert len(cache.stored) == 1


@pytest.mark.unit
def test_production_batch_defaults_recover_three_cf_challenges_with_jitter(
    monkeypatch,
):
    bootstrap = {"html": "<html>Team Statistics</html>", "status": 200}
    direct = FakeHTTPSession(FakeHTTPResponse(content=MASKED_STATS_HTML))
    fs = FakeFSClient(
        FlareSolverrCFChallengeFailed("cloudflare challenge"),
        FlareSolverrCFChallengeFailed("cloudflare challenge"),
        FlareSolverrCFChallengeFailed("cloudflare challenge"),
        bootstrap,
        [_batch_solution(TEAM_STATS_URL)],
    )
    sleeps = []
    tokens = []
    jitter_values = iter((0.5, 1.0, 2.0))
    monkeypatch.setattr(
        "scrapers.whoscored.transport.time.sleep", lambda delay: sleeps.append(delay)
    )
    monkeypatch.setattr(
        "scrapers.whoscored.transport.random.uniform",
        lambda low, high: next(jitter_values),
    )
    transport = WhoScoredTransport(
        direct_http_session=direct,
        direct_fs_client=fs,
        direct_browser_attempts=4,
    )

    result = transport.fetch_many(
        [
            FetchRequest(
                url=TEAM_STATS_URL,
                cache_key="production-default-cf",
                validator=lambda response: json.loads(response.content) is not None,
                before_network=lambda: tokens.append("token"),
                browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
            )
        ]
    )

    assert result[0].route is TransportRoute.DIRECT_FLARESOLVERR
    assert len(fs.get_calls) == 4
    assert len(fs.xhr_many_calls) == 1
    assert len(fs.created) == 4
    assert len(fs.destroyed) == 3
    assert sleeps == [2.5, 5.0, 10.0]
    assert tokens == ["token"] * 4


@pytest.mark.unit
def test_production_batch_retries_only_four_cf_items_until_fourth_attempt(
    monkeypatch,
):
    urls = [TEAM_STATS_URL + f"&category=cf-{index}" for index in range(8)]

    def cf_solution(url):
        solution = _batch_solution(url, CF_HTML)
        solution.update(
            {
                "status": 403,
                "headers": {"server": "cloudflare", "cf-ray": "abc"},
            }
        )
        return solution

    bootstrap = {"html": "<html>Team Statistics</html>", "status": 200}
    first_outcomes = [
        *[_batch_solution(url) for url in urls[:4]],
        *[cf_solution(url) for url in urls[4:]],
    ]
    direct = FakeHTTPSession(FakeHTTPResponse(content=MASKED_STATS_HTML))
    fs = FakeFSClient(
        bootstrap,
        first_outcomes,
        bootstrap,
        [cf_solution(url) for url in urls[4:]],
        bootstrap,
        [cf_solution(url) for url in urls[4:]],
        bootstrap,
        [_batch_solution(url) for url in urls[4:]],
    )
    cache = KeyedMemoryRawCache()
    sleeps = []
    tokens = []
    jitter_values = iter((0.5, 1.0, 2.0))
    monkeypatch.setattr(
        "scrapers.whoscored.transport.time.sleep", lambda delay: sleeps.append(delay)
    )
    monkeypatch.setattr(
        "scrapers.whoscored.transport.random.uniform",
        lambda low, high: next(jitter_values),
    )
    transport = WhoScoredTransport(
        direct_http_session=direct,
        direct_fs_client=fs,
        raw_cache=cache,
        direct_browser_attempts=4,
    )

    results = transport.fetch_many(
        [
            FetchRequest(
                url=url,
                cache_key=f"partial-cf-{index}",
                validator=lambda response: json.loads(response.content) is not None,
                before_network=lambda: tokens.append("token"),
                browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
            )
            for index, url in enumerate(urls)
        ]
    )

    assert all(result.route is TransportRoute.DIRECT_FLARESOLVERR for result in results)
    assert [len(call[0]) for call in fs.xhr_many_calls] == [8, 4, 4, 4]
    assert len(fs.created) == 4
    assert len(fs.destroyed) == 3
    assert sleeps == [2.5, 5.0, 10.0]
    assert tokens == ["token"] * 20
    assert len(cache.stored) == 8
    assert set(cache.payloads) == {f"partial-cf-{index}" for index in range(8)}


@pytest.mark.unit
def test_production_browser_four_cf_challenges_fail_closed_without_paid(
    monkeypatch,
):
    direct = FakeHTTPSession(FakeHTTPResponse(403, CF_HTML, {"cf-ray": "x"}))
    fs = FakeFSClient(
        *[FlareSolverrCFChallengeFailed("cloudflare challenge") for _ in range(4)]
    )
    sleeps = []
    tokens = []
    monkeypatch.setattr(
        "scrapers.whoscored.transport.time.sleep", lambda delay: sleeps.append(delay)
    )
    monkeypatch.setattr(
        "scrapers.whoscored.transport.random.uniform", lambda _low, _high: 0.0
    )
    transport = WhoScoredTransport(
        direct_http_session=direct,
        direct_fs_client=fs,
        direct_browser_attempts=4,
    )

    with pytest.raises(CloudflareChallenge):
        transport.fetch(
            "https://www.whoscored.com/Matches/1/Live",
            before_network=lambda: tokens.append("token"),
        )

    assert len(fs.get_calls) == 4
    assert len(fs.created) == 4
    assert len(fs.destroyed) == 4
    assert sleeps == [2.0, 4.0, 8.0]
    assert tokens == ["token"] * 4


@pytest.mark.unit
def test_stale_flaresolverr_identity_is_config_failure_before_cache():
    direct = FakeHTTPSession(FakeHTTPResponse(content=MASKED_STATS_HTML))
    runtime_error = FlareSolverrRuntimeIdentityError(
        "FlareSolverr runtime identity does not match the attested extension"
    )
    fs = FakeFSClient(runtime_error)
    cache = MemoryRawCache()
    transport, factory_calls = _transport(
        direct,
        direct_fs=fs,
        raw_cache=cache,
        attempts=4,
    )

    with pytest.raises(WhoScoredTransportError) as raised:
        transport.fetch(
            TEAM_STATS_URL,
            validator=lambda response: json.loads(response.content) is not None,
            browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
        )

    assert raised.value.kind is FailureKind.CONFIG
    assert raised.value.retryable is False
    assert len(fs.get_calls) == 1
    assert len(fs.created) == 1
    assert cache.stored == []
    assert factory_calls == []



@pytest.mark.unit
@pytest.mark.parametrize(
    ("message", "expected_retryable", "expected_batch_calls"),
    [
        (
            "FlareSolverr HTTP 502: WhoScored page request header is unavailable.",
            False,
            1,
        ),
        ("FlareSolverr HTTP 502: ordinary browser failure", True, 3),
    ],
)
def test_missing_site_header_batch_failure_is_not_retried(
    message, expected_retryable, expected_batch_calls
):
    """The stage-stat XHR fails synchronously in the extension when the page's
    RequireJS site-header token is absent, and a bootstrap reload does not
    recover it (#1017): every retry only burns wall-clock and proxy bytes, so
    that failure must leave the browser loop on the first raise while ordinary
    browser failures keep retrying.
    """
    bootstrap = {
        "html": "<html><body>Team Statistics</body></html>",
        "status": 200,
        "cookies": [],
        "userAgent": "browser",
    }
    direct = FakeHTTPSession(FakeHTTPResponse(content=MASKED_STATS_HTML))
    fs = FakeFSClient(
        *[item for _ in range(3) for item in (bootstrap, FlareSolverrError(message))]
    )
    transport, factory_calls = _transport(
        direct, direct_fs=fs, raw_cache=KeyedMemoryRawCache(), attempts=3
    )
    request = FetchRequest(
        url=TEAM_STATS_URL,
        cache_key="feed-0",
        validator=lambda response: json.loads(response.content) is not None,
        scope="INT-World Cup=2026",
        entity="team_stage_statistics",
        browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
    )

    with pytest.raises(WhoScoredTransportError) as raised:
        transport.fetch_many([request])

    assert raised.value.kind is FailureKind.BROWSER
    assert raised.value.retryable is expected_retryable
    assert len(fs.xhr_many_calls) == expected_batch_calls
    assert factory_calls == []

@pytest.mark.unit
@pytest.mark.parametrize("value", [True, -1, float("nan"), float("inf"), "2"])
def test_invalid_browser_retry_jitter_fails_before_network(value):
    direct = FakeHTTPSession()
    fs = FakeFSClient()

    with pytest.raises(ValueError, match="browser_retry_jitter_seconds"):
        WhoScoredTransport(
            direct_http_session=direct,
            direct_fs_client=fs,
            browser_retry_jitter_seconds=value,
        )

    assert direct.calls == []
    assert fs.created == []


@pytest.mark.unit
def test_browser_retry_jitter_never_exceeds_total_backoff_cap(monkeypatch):
    transport, _ = _transport(
        FakeHTTPSession(),
        retry_backoff=30.0,
        retry_jitter=2.0,
    )
    sleeps = []
    jitter_calls = []
    monkeypatch.setattr(
        "scrapers.whoscored.transport.time.sleep", lambda delay: sleeps.append(delay)
    )

    def maximum_jitter(low, high):
        jitter_calls.append((low, high))
        return high

    monkeypatch.setattr("scrapers.whoscored.transport.random.uniform", maximum_jitter)

    transport._wait_before_browser_retry(0)

    assert jitter_calls == [(0.0, 2.0)]
    assert sleeps == [30.0]


@pytest.mark.unit
def test_zero_browser_backoff_skips_jitter_rng_and_sleep(monkeypatch):
    transport, _ = _transport(
        FakeHTTPSession(),
        retry_backoff=0.0,
        retry_jitter=2.0,
    )
    sleeps = []
    monkeypatch.setattr(
        "scrapers.whoscored.transport.time.sleep", lambda delay: sleeps.append(delay)
    )

    def unexpected_jitter(_low, _high):
        raise AssertionError("jitter RNG must not run when browser backoff is zero")

    monkeypatch.setattr(
        "scrapers.whoscored.transport.random.uniform", unexpected_jitter
    )

    transport._wait_before_browser_retry(3)

    assert sleeps == []


@pytest.mark.unit
@pytest.mark.parametrize(
    "transient_error",
    [
        FlareSolverrError("internal browser failure"),
        FlareSolverrTimeout("browser timeout"),
    ],
)
def test_serial_retryable_browser_failure_rotates_and_retries_without_paid(
    transient_error,
):
    direct = FakeHTTPSession(FakeHTTPResponse(403, CF_HTML, {"cf-ray": "x"}))
    fs = FakeFSClient(
        transient_error,
        {"html": OK_HTML.decode(), "status": 200},
    )
    tokens = []
    transport, factory_calls = _transport(
        direct,
        direct_fs=fs,
        attempts=2,
    )

    result = transport.fetch(
        "https://www.whoscored.com/Matches/1/Live",
        before_network=lambda: tokens.append("token"),
    )

    assert result.route is TransportRoute.DIRECT_FLARESOLVERR
    assert len(fs.get_calls) == 2
    assert len(fs.created) == 2
    assert len(fs.destroyed) == 1
    assert tokens == ["token"] * 2
    assert factory_calls == []


@pytest.mark.unit
def test_direct_browser_soft_origin_502_exhaustion_never_enables_paid_proxy():
    soft_502 = b"<html><title>whoscored.com | 502: Bad gateway</title></html>"
    direct = FakeHTTPSession(FakeHTTPResponse(403, CF_HTML, {"cf-ray": "x"}))
    fs = FakeFSClient(
        {"html": soft_502.decode(), "status": 200},
        {"html": soft_502.decode(), "status": 200},
    )
    transport, _ = _transport(direct, direct_fs=fs, attempts=2)

    with pytest.raises(WhoScoredTransportError) as exc:
        transport.fetch("https://www.whoscored.com/Matches/1/Live")

    assert exc.value.kind is FailureKind.HTTP_STATUS
    assert exc.value.status_code == 502
    assert exc.value.retryable is True
    assert len(fs.get_calls) == 2


@pytest.mark.unit
def test_lost_create_response_destroys_possible_orphan_browser_session():
    class CreateThenTimeoutFS(FakeFSClient):
        def create_session(self, session_id, proxy_url=None):
            self.created.append((session_id, proxy_url))
            raise FlareSolverrTimeout("create response lost")

    direct = FakeHTTPSession(FakeHTTPResponse(403, CF_HTML, {"cf-ray": "x"}))
    fs = CreateThenTimeoutFS()
    transport, _ = _transport(direct, direct_fs=fs)

    with pytest.raises(WhoScoredTransportError) as exc:
        transport.fetch("https://www.whoscored.com/Matches/1/Live")

    assert exc.value.kind is FailureKind.TIMEOUT
    assert len(fs.created) == 2
    assert fs.destroyed == [created[0] for created in fs.created]
    assert transport.get_traffic_stats()["browser_sessions"] == 0


@pytest.mark.unit
def test_system_exit_during_browser_create_destroys_deterministic_session_id():
    class CreateThenTerminateFS(FakeFSClient):
        def create_session(self, session_id, proxy_url=None):
            self.created.append((session_id, proxy_url))
            raise SystemExit(143)

    direct = FakeHTTPSession(FakeHTTPResponse(403, CF_HTML, {"cf-ray": "x"}))
    fs = CreateThenTerminateFS()
    transport, _ = _transport(direct, direct_fs=fs)

    with pytest.raises(SystemExit) as raised:
        transport.fetch("https://www.whoscored.com/Matches/1/Live")

    assert raised.value.code == 143
    assert len(fs.created) == 1
    assert fs.destroyed == [fs.created[0][0]]
    assert transport._browser_sessions == {}


@pytest.mark.unit
def test_system_exit_after_remote_create_before_return_destroys_tracked_session():
    class TerminateOnBrowserSessionIncrement:
        def __init__(self, wrapped):
            object.__setattr__(self, "_wrapped", wrapped)
            object.__setattr__(self, "_terminated", False)

        def __getattr__(self, name):
            return getattr(self._wrapped, name)

        def __setattr__(self, name, value):
            if name == "browser_sessions" and not self._terminated:
                object.__setattr__(self, "_terminated", True)
                raise SystemExit(143)
            setattr(self._wrapped, name, value)

    direct = FakeHTTPSession(FakeHTTPResponse(403, CF_HTML, {"cf-ray": "x"}))
    fs = FakeFSClient()
    transport, _ = _transport(direct, direct_fs=fs)
    transport.stats = TerminateOnBrowserSessionIncrement(transport.stats)

    with pytest.raises(SystemExit) as raised:
        transport.fetch("https://www.whoscored.com/Matches/1/Live")

    assert raised.value.code == 143
    assert len(fs.created) == 1
    assert fs.destroyed == [fs.created[0][0]]
    assert transport._browser_sessions == {}
    assert transport.get_traffic_stats()["browser_sessions"] == 0


@pytest.mark.unit
def test_system_exit_during_destroy_keeps_session_tracked_for_close_retry():
    class TerminateFirstDestroyFS(FakeFSClient):
        def destroy_session(self, session_id):
            self.destroyed.append(session_id)
            if len(self.destroyed) == 1:
                raise SystemExit(143)

    direct = FakeHTTPSession(FakeHTTPResponse(403, CF_HTML, {"cf-ray": "x"}))
    fs = TerminateFirstDestroyFS(
        {"html": OK_HTML.decode(), "status": 200, "cookies": [], "userAgent": "x"}
    )
    transport, _ = _transport(direct, direct_fs=fs)
    transport.fetch("https://www.whoscored.com/Matches/1/Live")
    session_id = fs.created[0][0]

    with pytest.raises(SystemExit) as raised:
        transport.close()

    assert raised.value.code == 143
    assert (
        transport._browser_sessions[TransportRoute.DIRECT_FLARESOLVERR].session_id
        == session_id
    )

    transport.close()

    assert fs.destroyed == [session_id, session_id]
    assert transport._browser_sessions == {}
    assert direct.closed is True
    assert fs.closed is True


@pytest.mark.unit
def test_supervised_browser_session_is_fsynced_before_create_and_after_destroy(
    tmp_path,
    monkeypatch,
):
    owner = "a" * 24
    ledger_path = tmp_path / "remote-resources.jsonl"
    monkeypatch.setenv(transport_module.SUPERVISOR_SESSION_OWNER_ENV, owner)
    monkeypatch.setenv(
        transport_module.SUPERVISOR_RESOURCE_LEDGER_ENV,
        str(ledger_path),
    )
    direct = FakeHTTPSession(FakeHTTPResponse(403, CF_HTML, {"cf-ray": "x"}))
    fs = FakeFSClient(
        {"html": OK_HTML.decode(), "status": 200, "cookies": [], "userAgent": "x"}
    )
    transport, _ = _transport(direct, direct_fs=fs)

    transport.fetch("https://www.whoscored.com/Matches/1/Live")

    events = [json.loads(line) for line in ledger_path.read_text().splitlines()]
    assert [event["event"] for event in events] == ["owned"]
    session_id = events[0]["session_id"]
    assert session_id.startswith(f"ws-cap-{owner}-")
    assert fs.created == [(session_id, None)]

    transport.close()

    events = [json.loads(line) for line in ledger_path.read_text().splitlines()]
    assert [event["event"] for event in events] == ["owned", "released"]
    assert fs.destroyed == [session_id]


@pytest.mark.unit
def test_supervised_drop_detaches_session_on_error_and_releases_nonexistent_session(
    tmp_path,
    monkeypatch,
):
    from scrapers.base.flaresolverr_client import FlareSolverrError

    owner = "b" * 24
    ledger_path = tmp_path / "supervised-drop.jsonl"
    monkeypatch.setenv(transport_module.SUPERVISOR_SESSION_OWNER_ENV, owner)
    monkeypatch.setenv(
        transport_module.SUPERVISOR_RESOURCE_LEDGER_ENV,
        str(ledger_path),
    )

    class FlakySupervisedFS(FakeFSClient):
        def __init__(self):
            super().__init__(
                {"html": CF_HTML.decode(), "status": 403},
                {"html": OK_HTML.decode(), "status": 200, "cookies": [], "userAgent": "x"},
            )
            self.fail_first_destroy_for: str | None = None
            self.missing_sessions: set[str] = set()

        def create_session(self, session_id, proxy_url=None):
            if not self.created and "missing" in session_id:
                raise FlareSolverrError("create failed before registration")
            super().create_session(session_id, proxy_url=proxy_url)
            if len(self.created) == 1:
                self.fail_first_destroy_for = session_id

        def destroy_session_strict(self, session_id):
            self.destroyed.append(session_id)
            if session_id in self.missing_sessions:
                raise FlareSolverrError("Error: The session doesn't exist.")
            if self.fail_first_destroy_for == session_id:
                self.fail_first_destroy_for = None
                raise FlareSolverrError("transient 502 during destroy")

    direct = FakeHTTPSession(FakeHTTPResponse(403, CF_HTML, {"cf-ray": "x"}))
    fs = FlakySupervisedFS()
    transport, _ = _transport(direct, direct_fs=fs, attempts=2)

    # Attempt 1 gets CF 403 -> drops session_1 -> destroy_session_strict raises transient 502.
    # Attempt 2 MUST detach session_1 and create a brand-new session_2 (not reuse session_1!).
    result = transport.fetch("https://www.whoscored.com/Matches/1/Live")
    assert result.content == OK_HTML
    assert len(fs.created) == 2
    s1, s2 = fs.created[0][0], fs.created[1][0]
    assert s1 != s2

    # s1 destroy failed transiently, so s1 must NOT be marked released yet.
    events_mid = [json.loads(line) for line in ledger_path.read_text().splitlines()]
    released_mid = {e["session_id"] for e in events_mid if e["event"] == "released"}
    assert s1 not in released_mid

    # Now s1 was already reaped on server ("The session doesn't exist."); close()
    # retries pending supervised releases and releases both s1 and s2.
    fs.missing_sessions.add(s1)
    transport.close()

    events_end = [json.loads(line) for line in ledger_path.read_text().splitlines()]
    released_end = {e["session_id"] for e in events_end if e["event"] == "released"}
    assert released_end == {s1, s2}
    assert transport._browser_sessions == {}


@pytest.mark.unit
def test_ordinary_destroy_error_remains_best_effort_and_untracks_session(caplog):
    class FailDestroyFS(FakeFSClient):
        def destroy_session(self, session_id):
            self.destroyed.append(session_id)
            raise RuntimeError(f"destroy failed {session_id}")

    direct = FakeHTTPSession(FakeHTTPResponse(403, CF_HTML, {"cf-ray": "x"}))
    fs = FailDestroyFS(
        {"html": OK_HTML.decode(), "status": 200, "cookies": [], "userAgent": "x"}
    )
    transport, _ = _transport(direct, direct_fs=fs)
    transport.fetch("https://www.whoscored.com/Matches/1/Live")
    session_id = fs.created[0][0]

    with caplog.at_level("DEBUG"):
        transport.close()

    assert fs.destroyed == [session_id]
    assert session_id not in caplog.text
    assert transport._browser_sessions == {}
    assert direct.closed is True
    assert fs.closed is True


@pytest.mark.unit
def test_transport_close_releases_http_and_browser_pools():
    direct = FakeHTTPSession()
    direct_fs = FakeFSClient()
    transport, _ = _transport(direct, direct_fs=direct_fs)

    transport.close()

    assert direct.closed is True
    assert direct_fs.closed is True


@pytest.mark.unit
def test_timeout_from_direct_browser_does_not_enable_paid_proxy():
    direct = FakeHTTPSession(FakeHTTPResponse(403, CF_HTML, {"cf-ray": "x"}))
    fs = FakeFSClient(
        FlareSolverrTimeout("down"),
        FlareSolverrTimeout("still down"),
    )
    transport, _ = _transport(direct, direct_fs=fs)

    with pytest.raises(WhoScoredTransportError) as exc:
        transport.fetch("https://www.whoscored.com/Matches/1/Live")

    assert exc.value.kind is FailureKind.TIMEOUT
    assert len(fs.get_calls) == 2
    assert len(fs.created) == 2
    assert len(fs.destroyed) == 2


@pytest.mark.unit
def test_rendered_browser_challenge_without_source_headers_is_confirmed_cf():
    direct = FakeHTTPSession(FakeHTTPResponse(403, CF_HTML, {"cf-ray": "initial"}))
    direct_fs = FakeFSClient(
        {"html": CF_HTML.decode(), "status": 403},
        {"html": CF_HTML.decode(), "status": 403},
    )
    transport, _ = _transport(direct, direct_fs=direct_fs)

    with pytest.raises(CloudflareChallenge) as exc:
        transport.fetch("https://www.whoscored.com/Matches/1/Live")

    assert exc.value.route is TransportRoute.DIRECT_FLARESOLVERR
    assert len(direct.calls) == 1
    assert len(direct_fs.created) == 2


# #2473: Cloudflare injects its own script into ordinary application pages, so
# a solved page can carry challenge-platform markup next to its real payload.
CF_MARKUP_OK_HTML = (
    b'<html><head><script src="/cdn-cgi/challenge-platform/h/b/scripts/jsd/x.js">'
    b"</script></head><body><script>var matchCentreData = {}</script></body></html>"
)
CF_MARKUP_NO_PAYLOAD_HTML = (
    b'<html><head><script src="/cdn-cgi/challenge-platform/h/b/scripts/jsd/x.js">'
    b"</script></head><body><div>Just a moment...</div></body></html>"
)


def _payload_validator(response):
    if b"matchCentreData" not in response.content:
        raise ValueError("no matchCentreData")
    return True


@pytest.mark.unit
def test_solved_page_with_cloudflare_markup_is_kept_when_validator_proves_payload():
    direct = FakeHTTPSession(FakeHTTPResponse(403, CF_HTML, {"cf-ray": "initial"}))
    fs = FakeFSClient({"html": CF_MARKUP_OK_HTML.decode(), "status": 200})
    validator_sizes = []
    transport, _ = _transport(direct, direct_fs=fs)

    def validator(response):
        validator_sizes.append(len(response.content))
        return _payload_validator(response)

    result = transport.fetch(
        "https://www.whoscored.com/Matches/1/Live", validator=validator
    )

    assert result.route is TransportRoute.DIRECT_FLARESOLVERR
    assert result.content == CF_MARKUP_OK_HTML
    assert len(fs.get_calls) == 1
    assert validator_sizes == [len(CF_MARKUP_OK_HTML)]
    assert transport.stats.cf_marker_pages_accepted == 1
    assert transport.stats.failures[FailureKind.CLOUDFLARE.value] == 1
    assert transport.stats.as_dict()["cf_marker_pages_accepted"] == 1


@pytest.mark.unit
def test_page_with_cloudflare_markup_and_no_payload_stays_a_challenge():
    direct = FakeHTTPSession(FakeHTTPResponse(403, CF_HTML, {"cf-ray": "initial"}))
    fs = FakeFSClient(
        {"html": CF_MARKUP_NO_PAYLOAD_HTML.decode(), "status": 200},
        {"html": CF_HTML.decode(), "status": 403},
    )
    transport, _ = _transport(direct, direct_fs=fs)

    with pytest.raises(CloudflareChallenge) as exc:
        transport.fetch(
            "https://www.whoscored.com/Matches/1/Live", validator=_payload_validator
        )

    assert exc.value.route is TransportRoute.DIRECT_FLARESOLVERR
    assert len(fs.get_calls) == 2
    assert transport.stats.cf_marker_pages_accepted == 0


@pytest.mark.unit
def test_page_with_cloudflare_markup_without_validator_stays_a_challenge():
    direct = FakeHTTPSession(FakeHTTPResponse(403, CF_HTML, {"cf-ray": "initial"}))
    fs = FakeFSClient({"html": CF_MARKUP_OK_HTML.decode(), "status": 200})
    transport, _ = _transport(direct, direct_fs=fs, attempts=1)

    with pytest.raises(CloudflareChallenge):
        transport.fetch("https://www.whoscored.com/Matches/1/Live")

    assert transport.stats.cf_marker_pages_accepted == 0


@pytest.mark.unit
def test_browser_403_with_markup_stays_a_challenge_despite_payload_token():
    body = CF_HTML.replace(
        b"</html>", b"<script>var matchCentreData = {}</script></html>"
    )
    direct = FakeHTTPSession(FakeHTTPResponse(403, CF_HTML, {"cf-ray": "initial"}))
    fs = FakeFSClient({"html": body.decode(), "status": 403})
    transport, _ = _transport(direct, direct_fs=fs, attempts=1)

    with pytest.raises(CloudflareChallenge):
        transport.fetch(
            "https://www.whoscored.com/Matches/1/Live", validator=_payload_validator
        )

    assert transport.stats.cf_marker_pages_accepted == 0


@pytest.mark.unit
def test_direct_page_with_cloudflare_markup_and_payload_never_starts_browser():
    direct = FakeHTTPSession(FakeHTTPResponse(200, CF_MARKUP_OK_HTML))
    fs = FakeFSClient()
    transport, _ = _transport(direct, direct_fs=fs)

    result = transport.fetch(
        "https://www.whoscored.com/Matches/1/Live", validator=_payload_validator
    )

    assert result.route is TransportRoute.DIRECT_HTTP
    assert fs.created == []
    assert transport.stats.cf_marker_pages_accepted == 1


@pytest.mark.unit
def test_validator_rejection_is_not_treated_as_cloudflare():
    direct = FakeHTTPSession(FakeHTTPResponse(content=b"wrong page"))
    fs = FakeFSClient()
    transport, _ = _transport(direct, direct_fs=fs)

    with pytest.raises(WhoScoredTransportError) as exc:
        transport.fetch("https://www.whoscored.com/x", validator=lambda _: False)

    assert exc.value.kind is FailureKind.CONTENT
    assert fs.created == []


@pytest.mark.unit
def test_cloudflare_classifier_does_not_misclassify_header_only_429():
    assert not is_cloudflare_response(
        429, {"server": "cloudflare", "cf-ray": "abc"}, b"rate limited"
    )
    assert not is_cloudflare_response(429, {}, CF_HTML)
    assert is_cloudflare_response(429, {"cf-ray": "abc"}, CF_HTML)


@pytest.mark.unit
def test_cloudflare_attention_block_enables_direct_browser_only_with_cf_header():
    assert not is_cloudflare_response(403, {}, CF_ATTENTION_HTML)
    assert is_cloudflare_response(
        403,
        {"server": "cloudflare", "cf-ray": "live-response"},
        CF_ATTENTION_HTML,
    )

    direct = FakeHTTPSession(
        FakeHTTPResponse(
            403,
            CF_ATTENTION_HTML,
            {"server": "cloudflare", "cf-ray": "live-response"},
        )
    )
    fs = FakeFSClient(
        {"html": OK_HTML.decode(), "status": 200, "cookies": [], "userAgent": "x"}
    )
    transport, _ = _transport(direct, direct_fs=fs)

    assert (
        transport.fetch("https://www.whoscored.com/Regions/247/Tournaments/36").route
        is TransportRoute.DIRECT_FLARESOLVERR
    )


@pytest.mark.unit
def test_direct_browser_session_is_reused_and_cookies_replayed():
    direct = FakeHTTPSession(
        FakeHTTPResponse(403, CF_HTML, {"cf-ray": "one"}),
        FakeHTTPResponse(403, CF_HTML, {"cf-ray": "two"}),
    )
    fs = FakeFSClient(
        {
            "html": OK_HTML.decode(),
            "status": 200,
            "cookies": [{"name": "cf_clearance", "value": "token"}],
            "userAgent": "solved-agent",
        },
        {"html": OK_HTML.decode(), "status": 200},
    )
    transport, _ = _transport(direct, direct_fs=fs)

    transport.fetch("https://www.whoscored.com/Matches/1/Live")
    transport.fetch("https://www.whoscored.com/Matches/2/Live")

    assert len(fs.created) == 1
    assert len(fs.get_calls) == 2


@pytest.mark.unit
def test_request_ledger_has_airflow_identity_route_bytes_and_raw_hash():
    ledger = MemoryLedger()
    source_response = FakeHTTPResponse(content=b"source", wire_bytes=777)
    source_response.response_size = 888
    source_response.upload_size = 0
    source_response.request_size = 123
    direct = FakeHTTPSession(source_response)
    context = TransportContext(
        dag_id="dag_ingest_whoscored",
        run_id="scheduled__2026-07-11",
        task_id="matches",
        map_index=3,
        try_number=2,
        scope="ENG-Premier League/2526",
        entity="match",
    )
    transport = WhoScoredTransport(
        direct_http_session=direct,
        direct_fs_client=FakeFSClient(),
        context=context,
        request_ledger=ledger,
    )

    result = transport.fetch(
        "https://www.whoscored.com/Matches/1/Live?cachebust=1",
        cache_key="whoscored:match:1",
    )

    event = ledger.events[-1]
    assert event["dag_id"] == "dag_ingest_whoscored"
    assert event["run_id"] == "scheduled__2026-07-11"
    assert event["task_id"] == "matches"
    assert event["map_index"] == 3 and event["try_number"] == 2
    assert event["scope"] == "ENG-Premier League/2526"
    assert event["entity"] == "match"
    assert event["route"] == "direct_http"
    assert result.wire_bytes == 888
    assert event["request_bytes"] == 123
    assert event["response_bytes"] == 888
    assert event["raw_sha256"] == result.sha256
    assert event["url"] == ("https://www.whoscored.com/Matches/1/Live?cachebust=1")


@pytest.mark.unit
def test_jsonl_request_ledger_fsync_contract_uses_private_append_only_file(tmp_path):
    path = tmp_path / "requests.jsonl"
    ledger = JsonlRequestLedger(str(path))
    ledger.append({"event_id": "one", "response_bytes": 10})
    ledger.append({"event_id": "two", "response_bytes": 20})

    assert [json.loads(line)["event_id"] for line in path.read_text().splitlines()] == [
        "one",
        "two",
    ]
    assert path.stat().st_mode & 0o777 == 0o600


@pytest.fixture
def request_ledger_clock(monkeypatch):
    from datetime import datetime, timezone

    current = [datetime(2026, 11, 22, 12, tzinfo=timezone.utc)]

    class LedgerDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return current[0].astimezone(tz)

    monkeypatch.setattr("scrapers.whoscored.transport.datetime", LedgerDatetime)
    return current


@pytest.mark.unit
def test_request_ledger_daily_files_record_pool_and_host_egress(
    tmp_path, monkeypatch, request_ledger_clock
):
    import hashlib

    path = tmp_path / "requests.jsonl"
    proxy = "http://test:secret@pool.invalid:10002"
    monkeypatch.setenv("WHOSCORED_REQUEST_LEDGER_PATH", str(path))
    monkeypatch.setenv("AIRFLOW_CTX_DAG_ID", "dag_ingest_whoscored")
    for index, pool_url in enumerate((proxy, ""), start=1):
        transport = WhoScoredTransport(
            direct_http_session=FakeHTTPSession(
                FakeHTTPResponse(content=b"source", wire_bytes=777)
            ),
            direct_fs_client=FakeFSClient(),
            context=TransportContext.from_env(),
        )
        assert transport.request_ledger.daily_files is True
        transport._pool_proxy_url = pool_url
        transport.fetch(f"https://www.whoscored.com/Matches/{index}/Live")

    utc_date = request_ledger_clock[0].date().isoformat()
    daily_path = tmp_path / f"requests.{utc_date}.jsonl"
    events = [json.loads(line) for line in daily_path.read_text().splitlines()]
    assert len(events) == 2
    assert [event["egress"] for event in events] == [
        "pool:" + hashlib.sha256(proxy.encode()).hexdigest()[:8],
        "host",
    ]
    for event in events:
        assert event["lane"] == "current"
        assert isinstance(event["elapsed_ms"], int)
        assert event["elapsed_ms"] >= 0
        assert proxy not in event["egress"]
        assert "secret" not in event["egress"]
        assert "pool.invalid" not in event["egress"]
    day_content = path.with_suffix(".day.json").read_text()
    assert proxy not in day_content
    assert "secret" not in day_content
    assert "pool.invalid" not in day_content
    assert daily_path.stat().st_mode & 0o777 == 0o600
    assert not path.exists()


@pytest.mark.unit
def test_request_ledger_daily_counter_accumulates_lanes_and_prunes(
    tmp_path, monkeypatch, request_ledger_clock
):
    from datetime import timedelta

    path = tmp_path / "requests.jsonl"
    day_path = path.with_suffix(".day.json")
    today = request_ledger_clock[0].date()
    old = {
        (today - timedelta(days=offset)).isoformat(): {"service": offset}
        for offset in range(1, 41)
    }
    day_path.write_text(json.dumps(old))
    ledger = JsonlRequestLedger(str(path))
    for index, (dag_id, sent, received) in enumerate(
        (
            ("dag_ingest_whoscored", 11, 101),
            ("dag_backfill_whoscored", 29, 202),
            ("dag_ingest_whoscored", 17, 303),
        ),
        start=1,
    ):
        monkeypatch.setenv("AIRFLOW_CTX_DAG_ID", dag_id)
        response = FakeHTTPResponse(content=b"source", wire_bytes=received)
        response.request_size = sent
        response.response_size = received
        transport = WhoScoredTransport(
            direct_http_session=FakeHTTPSession(response),
            direct_fs_client=FakeFSClient(),
            context=TransportContext.from_env(),
            request_ledger=ledger,
        )
        transport.fetch(f"https://www.whoscored.com/Matches/{index}/Live")

    totals = json.loads(day_path.read_text())
    assert totals[today.isoformat()] == {"current": 432, "history": 231}
    assert len(totals) == 35
    assert set(totals) == set(sorted(old)[-34:]) | {today.isoformat()}
    for date in sorted(old)[-34:]:
        assert totals[date] == old[date]
    assert day_path.stat().st_mode & 0o777 == 0o600
    events = [json.loads(line) for line in path.read_text().splitlines()]
    for lane in ("current", "history"):
        assert totals[today.isoformat()][lane] == sum(
            event["request_bytes"] + event["response_bytes"]
            for event in events
            if event["lane"] == lane
        )


@pytest.mark.unit
def test_request_ledger_daily_counter_io_failure_keeps_event(
    tmp_path, caplog, request_ledger_clock
):
    path = tmp_path / "requests.jsonl"
    path.with_suffix(".day.json").mkdir()
    transport = WhoScoredTransport(
        direct_http_session=FakeHTTPSession(
            FakeHTTPResponse(content=b"source", wire_bytes=777)
        ),
        direct_fs_client=FakeFSClient(),
        request_ledger=JsonlRequestLedger(str(path), daily_files=True),
    )

    result = transport.fetch("https://www.whoscored.com/Matches/1/Live")

    utc_date = request_ledger_clock[0].date().isoformat()
    events = [
        json.loads(line)
        for line in (tmp_path / f"requests.{utc_date}.jsonl").read_text().splitlines()
    ]
    assert len(events) == 1
    assert events[0]["raw_sha256"] == result.sha256
    assert "daily byte counter update failed (#1479)" in caplog.text


@pytest.mark.unit
def test_jsonl_request_ledger_default_keeps_original_path(tmp_path, request_ledger_clock):
    path = tmp_path / "requests.jsonl"
    ledger = JsonlRequestLedger(str(path))

    ledger.append({"event_id": "original"})

    assert json.loads(path.read_text()) == {"event_id": "original"}
    assert list(tmp_path.iterdir()) == [path]


@pytest.mark.unit
def test_jsonl_request_ledger_daily_rotation_uses_append_date(
    tmp_path, request_ledger_clock
):
    from datetime import timedelta

    path = tmp_path / "requests.jsonl"
    ledger = JsonlRequestLedger(str(path), daily_files=True)
    first_date = request_ledger_clock[0].date().isoformat()
    ledger.append({"event_id": "first", "occurred_at": "2000-01-01T00:00:00+00:00"})
    request_ledger_clock[0] += timedelta(days=1)
    second_date = request_ledger_clock[0].date().isoformat()
    ledger.append({"event_id": "second"})

    assert json.loads((tmp_path / f"requests.{first_date}.jsonl").read_text())[
        "event_id"
    ] == "first"
    assert json.loads((tmp_path / f"requests.{second_date}.jsonl").read_text()) == {
        "event_id": "second"
    }
    assert not path.exists()


@pytest.mark.unit
@pytest.mark.parametrize("initial", ["", "broken json", "null"])
def test_request_ledger_daily_counter_recovers_corrupt_content(tmp_path, initial):
    path = tmp_path / "requests.jsonl"
    day_path = path.with_suffix(".day.json")
    day_path.write_text(initial)
    ledger = JsonlRequestLedger(str(path))

    ledger.daily_counter.update("2026-11-22", "service", 123)
    ledger.daily_counter.update("2026-11-22", "service", -10)

    assert json.loads(day_path.read_text()) == {"2026-11-22": {"service": 123}}


@pytest.mark.unit
def test_request_ledger_elapsed_ms_uses_activation_and_missing_start(monkeypatch):
    from scrapers.whoscored.transport import TransportRoute

    ledger = MemoryLedger()
    transport = WhoScoredTransport(
        direct_http_session=FakeHTTPSession(
            FakeHTTPResponse(content=b"source", wire_bytes=777)
        ),
        direct_fs_client=FakeFSClient(),
        context=TransportContext(dag_id="unknown_dag"),
        request_ledger=ledger,
    )
    clock = [10.0]
    monkeypatch.setattr("time.monotonic", lambda: clock[0])
    transport._activate_request(cache_key="match:1", scope=None, entity=None)
    clock[0] = 10.125
    transport._record_ledger(
        url="https://www.whoscored.com/Matches/1/Live",
        route=TransportRoute.DIRECT_HTTP,
        status="success",
    )
    transport._activate_request(cache_key="match:2", scope=None, entity=None)
    clock[0] = 10.375
    transport._record_ledger(
        url="https://www.whoscored.com/Matches/2/Live",
        route=TransportRoute.DIRECT_HTTP,
        status="success",
    )
    del transport._request_started
    transport._record_ledger(
        url="https://www.whoscored.com/Matches/2/Live",
        route=TransportRoute.DIRECT_HTTP,
        status="success",
    )

    assert [event["elapsed_ms"] for event in ledger.events] == [125, 250, 0]
    assert all(event["lane"] == "service" for event in ledger.events)


class SimpleControlSession:
    def __init__(self, response):
        self.response = response
        self.posts = []
        self.gets = []
        self.deletes = []
        self.trust_env = True
        self.closed = False

    def post(self, url, **kwargs):
        self.posts.append((url, kwargs))
        return self.response

    def get(self, url, **kwargs):
        self.gets.append((url, kwargs))
        return self.response

    def delete(self, url, **kwargs):
        self.deletes.append((url, kwargs))
        return self.response

    def close(self):
        self.closed = True


PROXY_407 = RuntimeError(
    "Failed to perform, curl: (56) CONNECT tunnel failed, response 407."
)


def _pool_transport(monkeypatch, tmp_path, *sessions, http_attempts=1, pool_size=2):
    from scrapers.whoscored.transport import ProxyUnavailable  # noqa: F401

    pool = tmp_path / "pool.txt"
    pool.write_text(
        "".join(f"pool.example.io:{10000 + i}:poolu:poolpw\n" for i in range(pool_size))
    )
    monkeypatch.setenv("WHOSCORED_PROXY_FILE", str(pool))
    queue = list(sessions)
    seen = []

    def factory(proxy_url):
        seen.append(proxy_url)
        return queue.pop(0)

    transport = WhoScoredTransport(
        direct_fs_client=FakeFSClient(),
        http_session_factory=factory,
        direct_http_attempts=http_attempts,
        direct_http_retry_backoff_seconds=0,
        context=TransportContext(transport_policy="direct_only"),
    )
    return transport, seen


@pytest.mark.unit
def test_proxy_unavailable_is_not_a_transport_error():
    from scrapers.whoscored.transport import ProxyUnavailable

    # Per-match handlers catch WhoScoredTransportError and would turn a dead
    # pool into a retryable failure row for every candidate (V1).
    assert not issubclass(ProxyUnavailable, WhoScoredTransportError)


@pytest.mark.unit
@pytest.mark.parametrize(
    "error",
    [
        PROXY_407,
        RuntimeError("curl: (7) Failed to connect to pool.example.io port 10000"),
        RuntimeError("curl: (97) proxy handshake failed"),
    ],
)
def test_second_proxy_failure_after_member_swap_raises_proxy_unavailable(
    monkeypatch, tmp_path, error
):
    from scrapers.whoscored.transport import ProxyUnavailable

    first = FakeHTTPSession(error)
    second = FakeHTTPSession(error)
    transport, seen = _pool_transport(monkeypatch, tmp_path, first, second)

    with pytest.raises(ProxyUnavailable):
        transport.fetch("https://www.whoscored.com/Matches/1/Live")

    # Authorization repeats the source; transient failures validate via ipify.
    assert len(seen) == 2 and seen[0] != seen[1]
    assert len(first.calls) == 1 and len(second.calls) == 1
    assert first.closed is True
    stats = transport.get_traffic_stats()
    assert stats["failures"] == {"proxy": 2 if error is PROXY_407 else 1}
    assert stats["route_successes"] == {}


@pytest.mark.unit
def test_proxy_failure_recovers_on_swapped_member(monkeypatch, tmp_path):
    first = FakeHTTPSession(PROXY_407)
    second = FakeHTTPSession(FakeHTTPResponse())
    transport, seen = _pool_transport(monkeypatch, tmp_path, first, second)

    result = transport.fetch("https://www.whoscored.com/Matches/1/Live")

    assert result.route is TransportRoute.DIRECT_HTTP
    assert len(seen) == 2
    assert transport.get_traffic_stats()["route_successes"] == {"direct_http": 1}


@pytest.mark.unit
def test_non_proxy_curl_failure_keeps_retryable_timeout_without_swap(
    monkeypatch, tmp_path
):
    first = FakeHTTPSession(RuntimeError("curl: (28) Operation timed out"))
    transport, seen = _pool_transport(monkeypatch, tmp_path, first)

    with pytest.raises(WhoScoredTransportError) as caught:
        transport.fetch("https://www.whoscored.com/Matches/1/Live")

    assert caught.value.kind is FailureKind.TIMEOUT
    assert caught.value.retryable is True
    assert len(seen) == 1


UNSOLVED_CHALLENGE = FlareSolverrError(
    "FlareSolverr HTTP 500: Error: Error solving the challenge. "
    "Timeout after 60.0 seconds."
)
BROKEN_TUNNEL = FlareSolverrError(
    "FlareSolverr HTTP 500: Error: Error solving the challenge. "
    "Message: unknown error: net::ERR_TUNNEL_CONNECTION_FAILED"
)
CF_DIRECT = FakeHTTPResponse(403, CF_HTML, {"cf-ray": "initial"})
SCHEDULE_MONTH = "https://www.whoscored.com/tournaments/2/data/?d=202611"


def _cf_pool_transport(monkeypatch, tmp_path, sessions, fs, *, pool_size=3, attempts=4, **kwargs):
    """A pooled transport whose direct sessions come from ``sessions`` in member order."""
    pool = tmp_path / "pool.txt"
    pool.write_text(
        "".join(f"pool.example.io:{10000 + i}:poolu:poolpw\n" for i in range(pool_size))
    )
    monkeypatch.setenv("WHOSCORED_PROXY_FILE", str(pool))
    monkeypatch.setenv(transport_module.POOL_CHALLENGE_ROTATION_ENV, "1")
    queue = list(sessions)
    seen = []

    def factory(proxy_url):
        seen.append(proxy_url)
        return queue.pop(0)

    direct_cf_rotations = kwargs.pop("direct_cf_rotations", 0)
    transport = WhoScoredTransport(
        direct_fs_client=fs,
        http_session_factory=factory,
        direct_http_attempts=1,
        direct_http_retry_backoff_seconds=0,
        direct_browser_attempts=attempts,
        direct_cf_rotations=direct_cf_rotations,
        browser_retry_backoff_seconds=0,
        browser_retry_jitter_seconds=0,
        context=TransportContext(transport_policy="direct_only"),
        **kwargs,
    )
    return transport, seen


@pytest.mark.unit
@pytest.mark.parametrize("browser_failure", [UNSOLVED_CHALLENGE, BROKEN_TUNNEL])
def test_pool_unsolved_challenge_moves_to_the_next_member_and_its_direct_route(
    monkeypatch, tmp_path, browser_failure
):
    # #2473: the retry after an unsolved challenge belongs to another member,
    # and that member starts with its own direct route.
    fs = FakeFSClient(browser_failure)
    transport, seen = _cf_pool_transport(
        monkeypatch,
        tmp_path,
        [FakeHTTPSession(CF_DIRECT), FakeHTTPSession(FakeHTTPResponse())],
        fs,
    )
    tokens = []

    result = transport.fetch(
        SCHEDULE_MONTH, before_network=lambda: tokens.append("token")
    )

    assert result.route is TransportRoute.DIRECT_HTTP
    assert len(seen) == 2 and seen[0] != seen[1]
    assert len(fs.get_calls) == 1
    assert [proxy for _, proxy in fs.created] == [seen[0]]
    assert tokens == ["token", "token"]
    assert transport.stats.pool_rotations_cloudflare == 1
    assert transport.stats.as_dict()["pool_rotations_cloudflare"] == 1


@pytest.mark.unit
def test_pool_unsolved_challenge_spends_at_most_four_members_per_page(
    monkeypatch, tmp_path
):
    fs = FakeFSClient(*[UNSOLVED_CHALLENGE for _ in range(4)])
    transport, seen = _cf_pool_transport(
        monkeypatch,
        tmp_path,
        [FakeHTTPSession(CF_DIRECT) for _ in range(4)],
        fs,
        pool_size=6,
    )

    with pytest.raises(WhoScoredTransportError) as caught:
        transport.fetch("https://www.whoscored.com/Matches/1/Live")

    assert caught.value.kind is FailureKind.BROWSER
    assert caught.value.retryable is True
    assert len(seen) == 4 and len(set(seen)) == 4
    assert len(fs.get_calls) == 4
    assert [proxy for _, proxy in fs.created] == seen
    assert transport.stats.pool_rotations_cloudflare == 3
    assert sorted(transport_module._UNSOLVED_CHALLENGE_MEMBERS) == sorted(seen)


@pytest.mark.unit
def test_pool_next_page_skips_the_members_that_failed_to_solve(monkeypatch, tmp_path):
    fs = FakeFSClient(UNSOLVED_CHALLENGE, UNSOLVED_CHALLENGE)
    transport, seen = _cf_pool_transport(
        monkeypatch,
        tmp_path,
        [FakeHTTPSession(CF_DIRECT), FakeHTTPSession(CF_DIRECT), FakeHTTPSession(FakeHTTPResponse())],
        fs,
        pool_size=3,
        attempts=2,
    )

    with pytest.raises(WhoScoredTransportError):
        transport.fetch("https://www.whoscored.com/Matches/1/Live")
    result = transport.fetch(SCHEDULE_MONTH)

    assert result.route is TransportRoute.DIRECT_HTTP
    assert len(seen) == 3 and len(set(seen)) == 3
    assert len(fs.get_calls) == 2  # the second page never reached the browser
    assert transport.stats.pool_rotations_cloudflare == 2


@pytest.mark.unit
def test_pool_fresh_member_tries_direct_http_before_browser_for_a_match_page(
    monkeypatch, tmp_path
):
    # Clean rotated members serve match pages directly without a second browser
    # session; challenged rotated members still fall back to FlareSolverr.
    first_clean = FakeHTTPSession(CF_DIRECT)
    second_clean = FakeHTTPSession(FakeHTTPResponse())
    fs_clean = FakeFSClient(UNSOLVED_CHALLENGE)
    transport_clean, seen_clean = _cf_pool_transport(
        monkeypatch, tmp_path, [first_clean, second_clean], fs_clean
    )

    result_clean = transport_clean.fetch("https://www.whoscored.com/Matches/1/Live")

    assert result_clean.route is TransportRoute.DIRECT_HTTP
    assert len(seen_clean) == 2 and seen_clean[0] != seen_clean[1]
    assert len(first_clean.calls) == 1 and len(second_clean.calls) == 1
    assert [proxy for _, proxy in fs_clean.created] == [seen_clean[0]]
    assert len(fs_clean.get_calls) == 1

    transport_module._UNSOLVED_CHALLENGE_MEMBERS.clear()
    first_cf = FakeHTTPSession(CF_DIRECT)
    second_cf = FakeHTTPSession(CF_DIRECT)
    fs_cf = FakeFSClient(UNSOLVED_CHALLENGE, {"html": OK_HTML.decode(), "status": 200})
    transport_cf, seen_cf = _cf_pool_transport(
        monkeypatch, tmp_path, [first_cf, second_cf], fs_cf
    )

    result_cf = transport_cf.fetch("https://www.whoscored.com/Matches/2/Live")

    assert result_cf.route is TransportRoute.DIRECT_FLARESOLVERR
    assert len(seen_cf) == 2 and seen_cf[0] != seen_cf[1]
    assert len(first_cf.calls) == 1 and len(second_cf.calls) == 1
    assert [proxy for _, proxy in fs_cf.created] == seen_cf
    assert len(fs_cf.get_calls) == 2


@pytest.mark.unit
def test_pool_banned_member_is_left_before_the_scope_gives_up(monkeypatch, tmp_path):
    # #2473: "Probably your IP is banned" describes the member, not the source.
    fs = FakeFSClient(
        FlareSolverrCFChallengeFailed(
            "FlareSolverr HTTP 500: Error: Error solving the challenge. "
            "Cloudflare has blocked this request. Probably your IP is banned "
            "for this site, check in your web browser."
        )
    )
    transport, seen = _cf_pool_transport(
        monkeypatch,
        tmp_path,
        [FakeHTTPSession(CF_DIRECT), FakeHTTPSession(FakeHTTPResponse())],
        fs,
        source_circuit=FakeSourceCircuit(),
        source_circuit_wait=False,
    )

    result = transport.fetch(SCHEDULE_MONTH)

    assert result.route is TransportRoute.DIRECT_HTTP
    assert len(seen) == 2
    assert len(fs.get_calls) == 1


@pytest.mark.unit
def test_pool_challenge_rotation_waits_for_the_daily_runner_opt_in(
    monkeypatch, tmp_path
):
    # #2473: without the daily opt-in (history, replay, tooling) a pooled
    # transport keeps the same member and its ordinary retries.
    fs = FakeFSClient(
        UNSOLVED_CHALLENGE, UNSOLVED_CHALLENGE, {"html": OK_HTML.decode(), "status": 200}
    )
    transport, seen = _cf_pool_transport(
        monkeypatch,
        tmp_path,
        [FakeHTTPSession(CF_DIRECT)],
        fs,
        pool_size=3,
        attempts=3,
    )
    monkeypatch.setenv(transport_module.POOL_CHALLENGE_ROTATION_ENV, "0")
    transport._pool_challenge_rotation = False

    result = transport.fetch("https://www.whoscored.com/Matches/1/Live")

    assert result.route is TransportRoute.DIRECT_FLARESOLVERR
    assert len(seen) == 1
    assert len(fs.get_calls) == 3
    assert transport.stats.pool_rotations_cloudflare == 0
    assert transport_module._UNSOLVED_CHALLENGE_MEMBERS == {}


@pytest.mark.unit
def test_pool_challenge_rotation_leaves_stage_bootstrap_and_feeds_alone(
    monkeypatch, tmp_path
):
    # The stage lane keeps the shared source circuit: its pages never rotate.
    fs = FakeFSClient(
        UNSOLVED_CHALLENGE, UNSOLVED_CHALLENGE, {"html": OK_HTML.decode(), "status": 200}
    )
    transport, seen = _cf_pool_transport(
        monkeypatch,
        tmp_path,
        [FakeHTTPSession(CF_DIRECT)],
        fs,
        pool_size=3,
        attempts=3,
    )

    result = transport.fetch(TEAM_STATS_BOOTSTRAP)

    assert result.route is TransportRoute.DIRECT_FLARESOLVERR
    assert len(seen) == 1
    assert len(fs.get_calls) == 3
    assert transport.stats.pool_rotations_cloudflare == 0


@pytest.mark.unit
def test_pool_tab_crash_keeps_the_member(monkeypatch, tmp_path):
    # A crashed Chromium tab is cured by a new browser session, not a member.
    from scrapers.base.flaresolverr_client import FlareSolverrTabCrashed

    fs = FakeFSClient(
        FlareSolverrTabCrashed("FlareSolverr tab crashed (cmd=request.get): target crashed"),
        {"html": OK_HTML.decode(), "status": 200},
    )
    transport, seen = _cf_pool_transport(
        monkeypatch,
        tmp_path,
        [FakeHTTPSession(CF_DIRECT)],
        fs,
        pool_size=3,
        attempts=2,
    )

    result = transport.fetch("https://www.whoscored.com/Matches/1/Live")

    assert result.route is TransportRoute.DIRECT_FLARESOLVERR
    assert len(seen) == 1
    assert {proxy for _, proxy in fs.created} == set(seen)
    assert transport.stats.pool_rotations_cloudflare == 0
    assert transport_module._UNSOLVED_CHALLENGE_MEMBERS == {}


@pytest.mark.unit
def test_pool_fresh_member_direct_failure_answers_for_the_page(monkeypatch, tmp_path):
    # On the new member the schedule document answers directly with a 404:
    # that is the page's verdict, exactly as on a first member, and no browser
    # attempt follows.
    fs = FakeFSClient(FlareSolverrCFChallengeFailed("cloudflare challenge"))
    transport, seen = _cf_pool_transport(
        monkeypatch,
        tmp_path,
        [FakeHTTPSession(CF_DIRECT), FakeHTTPSession(FakeHTTPResponse(404, b"gone"))],
        fs,
    )

    with pytest.raises(WhoScoredTransportError) as caught:
        transport.fetch(SCHEDULE_MONTH)

    assert (caught.value.kind, caught.value.status_code) == (FailureKind.HTTP_STATUS, 404)
    assert len(seen) == 2
    assert len(fs.get_calls) == 1


@pytest.mark.unit
def test_page_with_cloudflare_markup_needs_an_explicit_validator_yes(monkeypatch):
    direct = FakeHTTPSession(FakeHTTPResponse(403, CF_HTML, {"cf-ray": "initial"}))
    fs = FakeFSClient({"html": CF_MARKUP_OK_HTML.decode(), "status": 200})
    transport, _ = _transport(direct, direct_fs=fs, attempts=1)

    with pytest.raises(CloudflareChallenge):
        transport.fetch(
            "https://www.whoscored.com/Matches/1/Live", validator=lambda _: None
        )

    assert transport.stats.cf_marker_pages_accepted == 0


@pytest.mark.unit
def test_cache_hits_of_a_kept_page_are_not_counted_again():
    direct = FakeHTTPSession(FakeHTTPResponse(200, CF_MARKUP_OK_HTML))
    transport, _ = _transport(direct, raw_cache=KeyedMemoryRawCache())
    url = "https://www.whoscored.com/Matches/1/Live"

    first = transport.fetch(url, validator=_payload_validator)
    second = transport.fetch(url, validator=_payload_validator)

    assert first.route is TransportRoute.DIRECT_HTTP
    assert second.route is TransportRoute.RAW_CACHE
    assert second.content == CF_MARKUP_OK_HTML
    assert transport.stats.cache_hits == 1
    assert transport.stats.cf_marker_pages_accepted == 1


@pytest.mark.unit
def test_pool_without_a_spare_member_keeps_its_same_member_retries(
    monkeypatch, tmp_path
):
    fs = FakeFSClient(
        UNSOLVED_CHALLENGE, UNSOLVED_CHALLENGE, {"html": OK_HTML.decode(), "status": 200}
    )
    transport, seen = _cf_pool_transport(
        monkeypatch,
        tmp_path,
        [FakeHTTPSession(CF_DIRECT)],
        fs,
        pool_size=1,
        attempts=3,
    )

    result = transport.fetch("https://www.whoscored.com/Matches/1/Live")

    assert result.route is TransportRoute.DIRECT_FLARESOLVERR
    assert len(seen) == 1
    assert len(fs.get_calls) == 3
    assert transport.stats.pool_rotations_cloudflare == 0


@pytest.mark.unit
def test_pinned_history_member_is_never_rotated_for_a_challenge(monkeypatch, tmp_path):
    fs = FakeFSClient(
        UNSOLVED_CHALLENGE, UNSOLVED_CHALLENGE, {"html": OK_HTML.decode(), "status": 200}
    )
    monkeypatch.setenv("WHOSCORED_PROXY_MEMBER", "1")
    transport, seen = _cf_pool_transport(
        monkeypatch,
        tmp_path,
        [FakeHTTPSession(CF_DIRECT)],
        fs,
        pool_size=3,
        attempts=3,
    )

    result = transport.fetch("https://www.whoscored.com/Matches/1/Live")

    assert result.route is TransportRoute.DIRECT_FLARESOLVERR
    assert transport._pool_member_pinned is True
    assert len(seen) == 1
    assert len(fs.get_calls) == 3
    assert transport.stats.pool_rotations_cloudflare == 0
    assert transport_module._UNSOLVED_CHALLENGE_MEMBERS == {}


@pytest.mark.unit
@pytest.mark.parametrize(
    "browser_failures",
    [
        [
            FlareSolverrTimeout("FlareSolverr unreachable (ReadTimeout): timed out"),
            FlareSolverrTimeout("FlareSolverr unreachable (ReadTimeout): timed out"),
        ],
        [
            {"html": "<html><title>whoscored.com | 502: Bad gateway</title></html>", "status": 200},
            {"html": "<html><title>whoscored.com | 502: Bad gateway</title></html>", "status": 200},
        ],
    ],
    ids=["solver-outage", "origin-502"],
)
def test_pool_member_is_kept_when_the_failure_is_not_about_the_member(
    monkeypatch, tmp_path, browser_failures
):
    fs = FakeFSClient(*browser_failures, {"html": OK_HTML.decode(), "status": 200})
    transport, seen = _cf_pool_transport(
        monkeypatch,
        tmp_path,
        [FakeHTTPSession(CF_DIRECT)],
        fs,
        pool_size=3,
        attempts=3,
    )

    result = transport.fetch("https://www.whoscored.com/Matches/1/Live")

    assert result.route is TransportRoute.DIRECT_FLARESOLVERR
    assert len(seen) == 1
    assert len(fs.get_calls) == 3
    assert transport.stats.pool_rotations_cloudflare == 0
    assert transport_module._UNSOLVED_CHALLENGE_MEMBERS == {}


@pytest.mark.unit
@pytest.mark.parametrize("failure", ["tls", "certificate", "http502"])
@pytest.mark.parametrize("http_attempts", [1, 3])
def test_schedule_pool_failure_probes_replacement_before_single_replay(
    monkeypatch, tmp_path, failure, http_attempts
):
    from curl_cffi.requests.exceptions import CertificateVerifyError, SSLError

    first = FakeHTTPSession(
        SSLError("curl: (35) TLS connect error", code=35)
        if failure == "tls" else CertificateVerifyError("curl: (60) certificate verify failed", code=60)
        if failure == "certificate" else FakeHTTPResponse(status_code=502)
    )
    second = FakeHTTPSession(FakeHTTPResponse(), FakeHTTPResponse(content=b'{"tournaments":[]}'))
    transport, seen = _pool_transport(
        monkeypatch, tmp_path, first, second, http_attempts=http_attempts
    )
    original_proxy = transport._pool_proxy_url
    transport._stage_http_context = ("bootstrap", "token", first, original_proxy)
    tokens = []
    source = "https://www.whoscored.com/tournaments/25590/data/?d=202610"

    result = transport.fetch(source, before_network=lambda: tokens.append(1))

    assert result.status_code == 200
    assert [call[0] for call in first.calls + second.calls] == [
        source, transport_module.EGRESS_PROBE_URL, source,
    ]
    assert len(seen) == 2 and seen[0] != seen[1]
    assert first.closed
    assert transport._stage_http_context is None
    assert len(tokens) == 2
    assert transport.get_traffic_stats()["route_successes"] == {"direct_http": 1}
    assert not transport._direct_fs.get_calls


@pytest.mark.unit
@pytest.mark.parametrize("failure", ["tls", "certificate", "http502", "proxy", "timeout", "http500", "http503"])
def test_schedule_pool_replay_failure_stops_after_three_distinct_members(
    monkeypatch, tmp_path, failure
):
    from curl_cffi.requests.exceptions import CertificateVerifyError, SSLError

    def failed():
        return (SSLError("curl: (35) TLS connect error", code=35)
                if failure == "tls" else CertificateVerifyError("curl: (60) certificate verify failed", code=60)
                if failure == "certificate" else PROXY_502
                if failure == "proxy" else FakeHTTPResponse(status_code=502))

    first = FakeHTTPSession(failed())
    replay_failure = {
        "timeout": RuntimeError("curl: (28) timed out"),
        "http500": FakeHTTPResponse(status_code=500),
        "http503": FakeHTTPResponse(status_code=503),
    }.get(failure, failed())
    second = FakeHTTPSession(FakeHTTPResponse(), replay_failure)
    third = FakeHTTPSession(FakeHTTPResponse(), replay_failure)
    fourth = FakeHTTPSession()
    transport, seen = _pool_transport(
        monkeypatch, tmp_path, first, second, third, fourth, http_attempts=3, pool_size=4
    )
    tokens = []
    with pytest.raises(WhoScoredTransportError) as caught:
        transport.fetch(
            "https://www.whoscored.com/tournaments/25590/data/?d=202610",
            before_network=lambda: tokens.append(1),
        )
    assert caught.value.kind is (
        FailureKind.TIMEOUT if failure in {"tls", "certificate", "proxy", "timeout"} else FailureKind.HTTP_STATUS
    )
    assert caught.value.retryable is False
    # #1839: spend the source budget on three distinct members, never a fourth.
    assert len(seen) == len(set(seen)) == 3
    source = "https://www.whoscored.com/tournaments/25590/data/?d=202610"
    assert [call[0] for s in (first, second, third) for call in s.calls] == [
        source, transport_module.EGRESS_PROBE_URL, source,
        transport_module.EGRESS_PROBE_URL, source,
    ]
    assert fourth.calls == []
    assert first.closed and second.closed
    assert len(tokens) == 3
    assert not transport._direct_fs.get_calls


@pytest.mark.unit
@pytest.mark.parametrize("code", [28])
def test_schedule_other_curl_errors_do_not_renew_session(monkeypatch, tmp_path, code):
    from curl_cffi.requests.exceptions import RequestException

    first = FakeHTTPSession(
        RequestException(f"curl: ({code}) other failure", code=code),
        FakeHTTPResponse(),
    )
    transport, seen = _pool_transport(monkeypatch, tmp_path, first, http_attempts=3)
    transport.fetch("https://www.whoscored.com/tournaments/25590/data/?d=202610")
    assert len(seen) == 1 and len(first.calls) == 2
    assert not first.closed


@pytest.mark.unit
@pytest.mark.parametrize("code", [35, 60])
def test_tls_failure_without_pool_keeps_error_policy(code):
    from curl_cffi.requests.exceptions import CertificateVerifyError, SSLError

    error_type = SSLError if code == 35 else CertificateVerifyError
    session = FakeHTTPSession(error_type(f"curl: ({code}) TLS error", code=code))
    transport, seen = _transport(session, http_attempts=1)

    with pytest.raises(WhoScoredTransportError) as caught:
        transport.fetch("https://www.whoscored.com/tournaments/25590/data/?d=202610")

    assert caught.value.kind is FailureKind.TIMEOUT
    assert caught.value.retryable is True
    assert len(session.calls) == 1
    assert not session.closed
    assert seen == []


@pytest.mark.unit
@pytest.mark.parametrize("url", [
    "https://www.whoscored.com/Matches/1/Live",
    "https://www.whoscored.com/tournaments/25590/data/",
    "https://www.whoscored.com/tournaments/25590/data/?d=202699",
    "https://www.whoscored.com/tournaments/25590/data/?d=000010",
    "http://www.whoscored.com/tournaments/25590/data/?d=202610",
    "https://www.whoscored.com/tournaments/25590/data/?d=202610&d=202611",
    "https://user@www.whoscored.com/tournaments/25590/data/?d=202610",
    "https://www.whoscored.com:443/tournaments/25590/data/?d=202610",
    "https://www.whoscored.com/tournaments/25590/data/?d=202610#fragment",
])
@pytest.mark.parametrize("code", [35, 60])
def test_pool_tls_error_recovers_for_other_urls(monkeypatch, tmp_path, url, code):
    from curl_cffi.requests.exceptions import SSLError

    first = FakeHTTPSession(SSLError(f"curl: ({code}) TLS error", code=code))
    second = FakeHTTPSession(FakeHTTPResponse(), FakeHTTPResponse())
    transport, seen = _pool_transport(monkeypatch, tmp_path, first, second, http_attempts=3)
    transport.fetch(url)
    assert len(seen) == 2 and seen[0] != seen[1]
    assert len(first.calls) == 1 and len(second.calls) == 2
    assert first.closed


@pytest.mark.unit
def test_pool_5xx_swaps_member_once_and_keeps_retry_policy(monkeypatch, tmp_path):
    first = FakeHTTPSession(FakeHTTPResponse(status_code=502, content=b"bad gateway"))
    second = FakeHTTPSession(FakeHTTPResponse(), FakeHTTPResponse())
    transport, seen = _pool_transport(
        monkeypatch, tmp_path, first, second, http_attempts=2
    )

    result = transport.fetch("https://www.whoscored.com/Matches/1/Live")

    assert result.status_code == 200
    assert len(seen) == 2 and seen[0] != seen[1]
    stats = transport.get_traffic_stats()
    assert stats["route_requests"] == {"direct_http": 2}
    assert stats["route_successes"] == {"direct_http": 1}


@pytest.mark.unit
def test_pool_5xx_rotation_excludes_current_before_random_choice(monkeypatch, tmp_path):
    # Always picking the first entry made the bounded random search miss the
    # healthy second member and eventually exhaust the session factory.
    monkeypatch.setattr("scrapers.utils.proxy_manager.random.choice", lambda pool: pool[0])
    test_pool_5xx_swaps_member_once_and_keeps_retry_policy(monkeypatch, tmp_path)


@pytest.mark.unit
def test_egress_probe_hits_ipify_only(monkeypatch, tmp_path):
    session = FakeHTTPSession(FakeHTTPResponse(content=b"203.0.113.7"))
    transport, seen = _pool_transport(monkeypatch, tmp_path, session)

    transport.probe_egress()

    assert [call[0] for call in session.calls] == ["https://api.ipify.org"]
    assert len(seen) == 1
    # A probe is not a source answer.
    assert transport.get_traffic_stats()["route_successes"] == {}


@pytest.mark.unit
def test_egress_probe_swaps_once_then_raises_proxy_unavailable(monkeypatch, tmp_path):
    from scrapers.whoscored.transport import ProxyUnavailable

    first = FakeHTTPSession(PROXY_407)
    second = FakeHTTPSession(FakeHTTPResponse(status_code=407, content=b""))
    transport, seen = _pool_transport(monkeypatch, tmp_path, first, second)

    with pytest.raises(ProxyUnavailable, match="HTTP 407"):
        transport.probe_egress()

    assert len(seen) == 2 and seen[0] != seen[1]
    assert all("whoscored" not in call[0] for call in first.calls + second.calls)


@pytest.mark.unit
def test_egress_probe_is_noop_without_pool():
    session = FakeHTTPSession()
    transport, _ = _transport(session)

    transport.probe_egress()

    assert session.calls == []

# --- #1599: bounded recovery on distinct pool members ------------------------

PROXY_502 = RuntimeError("curl: (56) CONNECT tunnel failed, response 502")


def _ordered_pool_transport(monkeypatch, tmp_path, sessions, *, choices=None):
    from scrapers.utils.proxy_manager import ProxyManager

    urls = [f"http://test:secret@pool.invalid:{10000 + i}" for i in range(len(sessions))]

    def select_member(self, *, excluded_http_urls=None):
        return next(
            (url for url in (choices or urls) if url not in (excluded_http_urls or set())),
            None,
        )

    monkeypatch.setattr(ProxyManager, "get_http_proxy_url", select_member)
    transport, seen = _pool_transport(monkeypatch, tmp_path, *sessions, pool_size=len(sessions))
    return transport, seen, urls


@pytest.mark.unit
@pytest.mark.parametrize("status", [403, 500, 522])
def test_egress_recovery_mixed_failures_reaches_live_fourth(monkeypatch, tmp_path, status):
    sessions = [
        FakeHTTPSession(PROXY_502),
        FakeHTTPSession(FakeHTTPResponse(status_code=status)),
        FakeHTTPSession(ConnectionError("egress unavailable")),
        FakeHTTPSession(FakeHTTPResponse()),
    ]
    transport, seen, urls = _ordered_pool_transport(monkeypatch, tmp_path, sessions)

    transport.probe_egress()

    assert seen == urls
    assert [call[0] for session in sessions for call in session.calls] == [
        transport_module.EGRESS_PROBE_URL,
    ] * 4
    assert all(session.closed for session in sessions[:-1])
    assert transport._pool_proxy_url == urls[3]
    assert transport.get_traffic_stats()["route_successes"] == {}


@pytest.mark.unit
@pytest.mark.parametrize("failure", [
    RuntimeError("curl: (35) TLS connect error"),
    RuntimeError("curl: (60) certificate verify failed"),
    FakeHTTPResponse(status_code=502),
])
def test_pool_source_recovery_reaches_healthy_third(monkeypatch, tmp_path, failure):
    sessions = [
        FakeHTTPSession(failure),
        FakeHTTPSession(FakeHTTPResponse(), failure),
        FakeHTTPSession(FakeHTTPResponse(), FakeHTTPResponse()),
        FakeHTTPSession(),
    ]
    transport, seen, urls = _ordered_pool_transport(monkeypatch, tmp_path, sessions)
    source = "https://www.whoscored.com/tournaments/25590/data/?d=202610"
    tokens = []

    assert transport.fetch(source, before_network=lambda: tokens.append(1)).status_code == 200

    assert seen == urls[:3]
    assert [call[0] for session in sessions for call in session.calls] == [
        source, transport_module.EGRESS_PROBE_URL, source,
        transport_module.EGRESS_PROBE_URL, source,
    ]
    assert sessions[3].calls == []
    assert len(tokens) == 3
    assert transport.get_traffic_stats()["route_successes"] == {"direct_http": 1}


@pytest.mark.unit
def test_pool_source_407_keeps_two_member_budget_after_502(monkeypatch, tmp_path):
    sessions = [
        FakeHTTPSession(PROXY_407),
        FakeHTTPSession(FakeHTTPResponse(status_code=502)),
        FakeHTTPSession(),
    ]
    transport, seen, urls = _ordered_pool_transport(monkeypatch, tmp_path, sessions)

    with pytest.raises(WhoScoredTransportError) as caught:
        transport.fetch("https://www.whoscored.com/Matches/1/Live")

    assert caught.value.retryable is False
    assert seen == urls[:2]
    assert [len(session.calls) for session in sessions] == [1, 1, 0]


@pytest.mark.unit
def test_pool_source_final_failure_does_not_leak_credentials(monkeypatch, tmp_path, caplog):
    import traceback

    error = RuntimeError("curl: (35) TLS connect error")
    final_error = RuntimeError("curl: (35) TLS error http://test:secret@pool.invalid:10002")
    sessions = [
        FakeHTTPSession(error),
        FakeHTTPSession(FakeHTTPResponse(), error),
        FakeHTTPSession(FakeHTTPResponse(), final_error),
    ]
    transport, seen, urls = _ordered_pool_transport(monkeypatch, tmp_path, sessions)

    with pytest.raises(WhoScoredTransportError) as caught:
        transport.fetch("https://www.whoscored.com/tournaments/25590/data/?d=202610")

    assert caught.value.retryable is False
    assert seen == urls
    rendered = "".join(traceback.format_exception(caught.type, caught.value, caught.tb))
    assert "secret" not in rendered + caplog.text
    assert "pool.invalid" not in rendered + caplog.text


@pytest.mark.unit
@pytest.mark.parametrize("failures", [0, 1, 2, 3, 9])
@pytest.mark.parametrize("error", [PROXY_502, RuntimeError("curl: (60) certificate verify failed")])
def test_egress_recovery_reaches_first_healthy_member(monkeypatch, tmp_path, failures, error):
    sessions = [FakeHTTPSession(error) for _ in range(failures)]
    sessions.append(FakeHTTPSession(FakeHTTPResponse()))
    transport, seen, urls = _ordered_pool_transport(monkeypatch, tmp_path, sessions)
    permit = object()
    transport._source_circuit_permit = permit
    transport._source_circuit_browser_blocked = True
    transport._direct_gate_circuits.add("source-gate")

    transport.probe_egress()

    assert seen == urls
    assert all(len(session.calls) == 1 for session in sessions)
    assert all(session.closed for session in sessions[:-1])
    assert transport._pool_proxy_url == urls[-1]
    assert transport.get_traffic_stats()["route_successes"] == {}
    assert transport._source_circuit_permit is permit
    assert transport._source_circuit_browser_blocked is True
    assert transport._direct_gate_circuits == {"source-gate"}


@pytest.mark.unit
@pytest.mark.parametrize("members", [1, 2, 3, 4, 10, 11])
def test_egress_recovery_exhausts_distinct_members_only(monkeypatch, tmp_path, members):
    sessions = [FakeHTTPSession(PROXY_502) for _ in range(members)]
    transport, seen, urls = _ordered_pool_transport(monkeypatch, tmp_path, sessions)
    with pytest.raises(transport_module.ProxyUnavailable, match="access check exhausted"):
        transport.probe_egress()
    assert seen == urls[:10]
    assert sum(len(session.calls) for session in sessions) == min(members, 10)


@pytest.mark.unit
def test_egress_recovery_does_not_revisit_or_leak_credentials(monkeypatch, tmp_path, caplog):
    urls = [f"http://test:secret@pool.invalid:{10000 + i}" for i in range(3)]
    secret_error = RuntimeError(f"curl: (56) CONNECT tunnel failed, response 502 {urls[0]}")
    sessions = [FakeHTTPSession(secret_error) for _ in range(3)]
    transport, seen, _ = _ordered_pool_transport(
        monkeypatch, tmp_path, sessions, choices=[urls[0], urls[0], urls[1], urls[0], urls[1], urls[2]]
    )
    with pytest.raises(transport_module.ProxyUnavailable) as caught:
        transport.probe_egress()
    assert seen == urls
    assert "secret" not in str(caught.value) + caplog.text
    assert "pool.invalid" not in str(caught.value) + caplog.text
    assert "reason=budget_exhausted" in caplog.text
    assert "members=3" in caplog.text


@pytest.mark.unit
def test_egress_recovery_407_stays_bounded_to_two_members(monkeypatch, tmp_path):
    sessions = [FakeHTTPSession(PROXY_407) for _ in range(3)]
    transport, seen, urls = _ordered_pool_transport(monkeypatch, tmp_path, sessions)
    with pytest.raises(transport_module.ProxyUnavailable):
        transport.probe_egress()
    assert seen == urls[:2]
    assert sessions[2].calls == []


@pytest.mark.unit
@pytest.mark.parametrize("replay_fails", [False, True])
def test_pool_recovery_probes_before_single_source_replay(monkeypatch, tmp_path, replay_fails):
    sessions = [FakeHTTPSession(PROXY_502), FakeHTTPSession(PROXY_502),
                FakeHTTPSession(FakeHTTPResponse(), PROXY_502 if replay_fails else FakeHTTPResponse())]
    transport, seen, urls = _ordered_pool_transport(monkeypatch, tmp_path, sessions)
    source = "https://www.whoscored.com/Matches/1/Live"
    if replay_fails:
        with pytest.raises(transport_module.ProxyUnavailable):
            transport.fetch(source)
    else:
        assert transport.fetch(source).status_code == 200
    assert seen == urls
    assert [call[0] for session in sessions for call in session.calls] == [
        source, transport_module.EGRESS_PROBE_URL, transport_module.EGRESS_PROBE_URL, source]
    assert transport.get_traffic_stats()["route_successes"] == ({} if replay_fails else {"direct_http": 1})


@pytest.mark.unit
@pytest.mark.parametrize("members", [4, 11])
def test_pool_recovery_failed_validation_never_replays_source(monkeypatch, tmp_path, members):
    sessions = [FakeHTTPSession(PROXY_502) for _ in range(members)]
    transport, seen, urls = _ordered_pool_transport(monkeypatch, tmp_path, sessions)
    source = "https://www.whoscored.com/Matches/1/Live"
    with pytest.raises(transport_module.ProxyUnavailable):
        transport.fetch(source)
    assert seen == urls[:10]
    assert [call[0] for session in sessions for call in session.calls] == [
        source, *([transport_module.EGRESS_PROBE_URL] * (min(members, 10) - 1))]


@pytest.mark.unit
def test_egress_recovery_member_identity_survives_next_operation(monkeypatch, tmp_path, caplog):
    import logging
    sessions = [FakeHTTPSession(PROXY_502), FakeHTTPSession(FakeHTTPResponse(), FakeHTTPResponse())]
    transport, _, _ = _ordered_pool_transport(monkeypatch, tmp_path, sessions)
    caplog.set_level(logging.INFO, logger="scrapers.whoscored.transport")
    transport.probe_egress()
    caplog.clear()
    transport.probe_egress()
    assert "attempt=1 member=2" in caplog.text
    assert all(record.levelno == logging.INFO for record in caplog.records)


@pytest.mark.unit
def test_egress_recovery_stops_when_no_distinct_replacement_remains(monkeypatch, tmp_path):
    sessions = [FakeHTTPSession(PROXY_502)]
    transport, seen, urls = _ordered_pool_transport(monkeypatch, tmp_path, sessions)
    calls = []
    select = transport._pool_manager.get_http_proxy_url

    def record_choice(*, excluded_http_urls=None):
        calls.append(set(excluded_http_urls or ()))
        return select(excluded_http_urls=excluded_http_urls)

    monkeypatch.setattr(transport._pool_manager, "get_http_proxy_url", record_choice)
    with pytest.raises(transport_module.ProxyUnavailable, match="budget_exhausted"):
        transport.probe_egress()
    assert calls == []
    assert seen == urls[:1]
    assert len(sessions[0].calls) == 1
    assert sessions[0].closed is False


@pytest.mark.unit
def test_rotation_without_eligible_member_keeps_session_and_exclusions(monkeypatch, tmp_path):
    from scrapers.utils.proxy_manager import ProxyManager

    monkeypatch.setattr("scrapers.utils.proxy_manager.random.choice", lambda pool: pool[0])
    session = FakeHTTPSession()
    transport, seen = _pool_transport(monkeypatch, tmp_path, session)
    manager = ProxyManager()
    manager.add_proxy_url(seen[0])
    transport._pool_manager = manager
    excluded = {"http://other.invalid:8080"}

    assert transport._rotate_pool_proxy(excluded) is False
    assert excluded == {"http://other.invalid:8080"}
    assert transport._direct_http is session
    assert transport._pool_proxy_url == seen[0]
    assert len(seen) == 1
    assert session.closed is False


@pytest.mark.unit
def test_pool_recovery_suppresses_credentials_in_traceback(monkeypatch, tmp_path, caplog):
    import traceback
    secret_error = RuntimeError("curl: (56) CONNECT tunnel failed, response 502 http://user:private-password@proxy.invalid")
    sessions = [FakeHTTPSession(secret_error), FakeHTTPSession(FakeHTTPResponse(), secret_error)]
    transport, _, _ = _ordered_pool_transport(monkeypatch, tmp_path, sessions)
    with pytest.raises(transport_module.ProxyUnavailable) as caught:
        transport.fetch("https://www.whoscored.com/Matches/1/Live")
    rendered = "".join(traceback.format_exception(caught.type, caught.value, caught.tb))
    assert "private-password" not in rendered + caplog.text
    assert "proxy.invalid" not in rendered + caplog.text


@pytest.mark.unit
def test_egress_recovery_curl_timeout_does_not_hide_healthy_third(monkeypatch, tmp_path):
    from curl_cffi.requests.exceptions import Timeout

    sessions = [FakeHTTPSession(PROXY_502), FakeHTTPSession(Timeout("ipify timed out", code=28)),
                FakeHTTPSession(FakeHTTPResponse())]
    transport, seen, urls = _ordered_pool_transport(monkeypatch, tmp_path, sessions)

    transport.probe_egress()

    assert seen == urls
    assert [len(session.calls) for session in sessions] == [1, 1, 1]
    assert transport.get_traffic_stats()["route_successes"] == {}


@pytest.mark.unit
def test_source_curl_timeout_keeps_timeout_policy_without_pool_rotation(monkeypatch, tmp_path):
    from curl_cffi.requests.exceptions import Timeout

    sessions = [FakeHTTPSession(Timeout("source timed out", code=28)), FakeHTTPSession()]
    transport, seen, urls = _ordered_pool_transport(monkeypatch, tmp_path, sessions)

    with pytest.raises(WhoScoredTransportError) as caught:
        transport.fetch("https://www.whoscored.com/Matches/1/Live")

    assert caught.value.kind is FailureKind.TIMEOUT
    assert caught.value.retryable is True
    assert seen == urls[:1]
    assert sessions[1].calls == []


@pytest.mark.unit
@pytest.mark.parametrize("authorized_at", [0, 1, 3])
def test_late_407_never_restarts_extended_egress_budget(monkeypatch, tmp_path, authorized_at):
    sessions = [FakeHTTPSession(PROXY_502) for _ in range(10)]
    sessions[authorized_at] = FakeHTTPSession(PROXY_407)
    transport, seen, urls = _ordered_pool_transport(monkeypatch, tmp_path, sessions)
    with pytest.raises(transport_module.ProxyUnavailable):
        transport.probe_egress()
    assert seen == urls[:max(2, authorized_at + 1)]
    assert all(not session.calls for session in sessions[len(seen):])


@pytest.mark.unit
@pytest.mark.parametrize("failure", ["tls", "certificate", "http502"])
def test_pool_recovery_preserves_single_half_open_source_probe(monkeypatch, tmp_path, failure):
    first = FakeHTTPSession(
        RuntimeError("curl: (35) TLS connect error")
        if failure == "tls" else RuntimeError("curl: (60) certificate verify failed")
        if failure == "certificate" else FakeHTTPResponse(status_code=502)
    )
    transport, seen = _pool_transport(monkeypatch, tmp_path, first, http_attempts=3)
    circuit = FakeSourceCircuit(probe=True)
    transport._source_circuit = circuit
    with pytest.raises(WhoScoredTransportError) as caught:
        transport.fetch(TEAM_STATS_URL)
    assert caught.value.kind is (FailureKind.TIMEOUT if failure in {"tls", "certificate"} else FailureKind.HTTP_STATUS)
    assert len(seen) == 1
    assert len(first.calls) == 1
    assert circuit.calls == [("admit", False), ("inconclusive", True)]


# --- #1478: source-issued statistics token, same pooled session only ----------

STAGE_TOKEN = "a" * 43 + "="


def _statistics_html(script=None):
    if script is None:
        script = (
            "window.require.config.params.site = {"
            'gSiteHeaderName: "Model-last-Mode", '
            f'gSiteHeaderValue: "{STAGE_TOKEN}"' + "};"
        )
    return (
        "<html><head><script>" + script + "</script></head>"
        '<body><div id="statistics-team-table-summary"></div></body></html>'
    ).encode()


@pytest.mark.unit
def test_statistics_preparation_adds_source_token_to_same_http_session():
    direct = FakeHTTPSession(
        FakeHTTPResponse(content=_statistics_html()),
        FakeHTTPResponse(content=b'{"teamTableStats":[]}'),
    )
    direct.cookies = requests.cookies.RequestsCookieJar()
    direct.cookies.set("source-session", "fixture", domain="www.whoscored.com")
    cache = KeyedMemoryRawCache()
    transport, _ = _transport(direct, raw_cache=cache)
    gate = []

    prepared = transport.prepare_stage_statistics(
        TEAM_STATS_BOOTSTRAP,
        cache_key="bootstrap",
        before_network=lambda: gate.append(1),
        scope="scope",
        entity="statistics_bootstrap",
    )
    result = transport.fetch(
        TEAM_STATS_URL,
        cache_key="feed",
        browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
        validator=lambda response: json.loads(response.content) is not None,
    )

    assert transport.impersonate == "chrome142"
    assert prepared.sha256 == hashlib.sha256(_statistics_html()).hexdigest()
    assert prepared.route is result.route is TransportRoute.DIRECT_HTTP
    assert cache.stored[0][1].content == _statistics_html()
    assert gate == [1]
    assert direct.calls[1][2]["headers"]["Model-last-Mode"] == STAGE_TOKEN
    assert direct.calls[1][2]["headers"]["Referer"] == TEAM_STATS_BOOTSTRAP
    assert direct.cookies.get("source-session") == "fixture"
    stats = transport.get_traffic_stats()
    assert stats["stage_xhr_token"] == {"available": 1, "curl_2xx_responses": 1}
    assert STAGE_TOKEN not in json.dumps(stats)
    assert "source-session" not in json.dumps(stats)


@pytest.mark.unit
@pytest.mark.parametrize(
    "script",
    [
        "",
        'var gSiteHeaderName="wrong"; var gSiteHeaderValue="' + STAGE_TOKEN + '";',
        'var gSiteHeaderName="Model-last-Mode"; var gSiteHeaderValue="bad";',
        'var gSiteHeaderName="Model-last-Mode"; var gSiteHeaderValue=compute();',
        'var gSiteHeaderName="Model-last-Mode"; var gSiteHeaderValue="'
        + STAGE_TOKEN
        + '" + "more";',
        '// gSiteHeaderName="Model-last-Mode"; gSiteHeaderValue="' + STAGE_TOKEN + '";',
        '/* gSiteHeaderName="Model-last-Mode"; gSiteHeaderValue="'
        + STAGE_TOKEN
        + '"; */',
        'var template=`gSiteHeaderName="Model-last-Mode"; gSiteHeaderValue="'
        + STAGE_TOKEN
        + '";`; ',
        "var example=\"gSiteHeaderName: 'Model-last-Mode', gSiteHeaderValue: '"
        + STAGE_TOKEN
        + "'\";",
    ],
)
def test_complete_statistics_html_without_literal_token_is_source_absence(script):
    from scrapers.whoscored.transport import StageStatisticsUnavailable

    cache = KeyedMemoryRawCache()
    transport, _ = _transport(
        FakeHTTPSession(FakeHTTPResponse(content=_statistics_html(script))),
        raw_cache=cache,
    )

    with pytest.raises(StageStatisticsUnavailable) as caught:
        transport.prepare_stage_statistics(TEAM_STATS_BOOTSTRAP, cache_key="bootstrap")

    assert caught.value.kind is FailureKind.CONTENT
    assert caught.value.observed_at == cache.stored[0][1].observed_at
    assert not caught.value.retryable
    assert len(cache.stored) == 1
    assert transport._stage_http_context is None
    assert transport.get_traffic_stats()["stage_xhr_token"] == {"source_unavailable": 1}


@pytest.mark.unit
@pytest.mark.parametrize(
    "content",
    [
        b'<html><body><div id="statistics-team-table-summary">',
        b"<html><body>The page you requested does not exist.</body></html>",
        b"<html><body>Maintenance</body></html>",
    ],
)
def test_incomplete_statistics_html_is_not_source_absence(content):
    from scrapers.whoscored.transport import StageStatisticsUnavailable

    fs = FakeFSClient()
    transport, _ = _transport(
        FakeHTTPSession(FakeHTTPResponse(content=content)), direct_fs=fs
    )
    with pytest.raises(WhoScoredTransportError) as caught:
        transport.prepare_stage_statistics(TEAM_STATS_BOOTSTRAP, cache_key="bootstrap")
    assert caught.value.kind is FailureKind.CONTENT
    assert not isinstance(caught.value, StageStatisticsUnavailable)
    assert not fs.created


@pytest.mark.unit
def test_statistics_preparation_cf_uses_pool_and_replays_cookies():
    direct = FakeHTTPSession(
        FakeHTTPResponse(
            status_code=403, content=CF_HTML, headers={"server": "cloudflare"}
        ),
        FakeHTTPResponse(content=b"{}"),
    )
    direct.cookies = requests.cookies.RequestsCookieJar()
    direct.headers = {}
    fs = FakeFSClient(
        {
            "html": _statistics_html().decode(),
            "status": 200,
            "cookies": [
                {
                    "name": "cf_clearance",
                    "value": "fixture",
                    "domain": "www.whoscored.com",
                    "path": "/",
                }
            ],
            "userAgent": "Chromium/142 fixture",
        }
    )
    transport, _ = _transport(direct, direct_fs=fs)
    transport._pool_proxy_url = "http://fixture.invalid:10000"

    response = transport.prepare_stage_statistics(
        TEAM_STATS_BOOTSTRAP, cache_key="bootstrap"
    )
    transport.fetch(TEAM_STATS_URL, browser_bootstrap_url=TEAM_STATS_BOOTSTRAP)

    assert response.route is TransportRoute.DIRECT_FLARESOLVERR
    assert fs.created[0][1] == transport._pool_proxy_url
    assert direct.cookies.get("cf_clearance") == "fixture"
    assert direct.headers["User-Agent"] == "Chromium/142 fixture"
    assert direct.calls[-1][2]["headers"]["Model-last-Mode"] == STAGE_TOKEN


@pytest.mark.unit
def test_statistics_preparation_preserves_cf_and_open_circuit_fail_closed():
    from scrapers.whoscored.transport import StageStatisticsUnavailable

    circuit = FakeSourceCircuit(opened=True)
    direct = FakeHTTPSession()
    fs = FakeFSClient()
    transport, _ = _transport(direct, direct_fs=fs, source_circuit=circuit)
    with pytest.raises(CloudflareChallenge) as caught:
        transport.prepare_stage_statistics(TEAM_STATS_BOOTSTRAP, cache_key="bootstrap")
    assert isinstance(caught.value.__cause__, SourceCircuitOpen)
    assert not direct.calls and not fs.created
    assert not isinstance(caught.value, StageStatisticsUnavailable)

    circuit.opened = False
    direct.responses = [
        FakeHTTPResponse(
            status_code=403, content=CF_HTML, headers={"server": "cloudflare"}
        )
    ]
    fs.results = [FlareSolverrCFChallengeFailed("challenge")]
    with pytest.raises(CloudflareChallenge):
        transport.prepare_stage_statistics(TEAM_STATS_BOOTSTRAP, cache_key="bootstrap")
    assert circuit.opened


@pytest.mark.unit
def test_statistics_raw_cache_precedes_circuit_and_does_not_bind_old_cookies():
    cache = KeyedMemoryRawCache()
    cache.payloads["bootstrap"] = CachedPayload(content=_statistics_html())
    circuit = FakeSourceCircuit(opened=True)
    direct = FakeHTTPSession()
    transport, _ = _transport(direct, raw_cache=cache, source_circuit=circuit)
    gate = []
    result = transport.prepare_stage_statistics(
        TEAM_STATS_BOOTSTRAP,
        cache_key="bootstrap",
        before_network=lambda: gate.append(1),
    )
    assert result.route is TransportRoute.RAW_CACHE
    assert not direct.calls and not circuit.calls and not gate
    assert transport._stage_http_context is None


@pytest.mark.unit
@pytest.mark.parametrize(
    "url,referer",
    [
        (TEAM_STATS_URL, PLAYER_STATS_BOOTSTRAP),
        (
            TEAM_STATS_URL.replace("www.whoscored.com", "different.invalid"),
            TEAM_STATS_BOOTSTRAP,
        ),
        (TEAM_STATS_URL.replace("23752", "23753"), TEAM_STATS_BOOTSTRAP),
        (TEAM_STATS_URL + "&stageId=23753", TEAM_STATS_BOOTSTRAP),
    ],
)
def test_statistics_token_never_crosses_bootstrap_host_or_stage(url, referer):
    direct = FakeHTTPSession(
        FakeHTTPResponse(content=_statistics_html()), FakeHTTPResponse(content=b"{}")
    )
    transport, _ = _transport(direct)
    transport.prepare_stage_statistics(TEAM_STATS_BOOTSTRAP, cache_key="bootstrap")
    transport._http_fetch(
        url, session=direct, route=TransportRoute.DIRECT_HTTP, referer=referer
    )
    assert "Model-last-Mode" not in direct.calls[-1][2].get("headers", {})


@pytest.mark.unit
def test_statistics_token_not_replayed_after_pool_rotation(monkeypatch, tmp_path):
    first = FakeHTTPSession(FakeHTTPResponse(content=_statistics_html()), PROXY_407)
    second = FakeHTTPSession(FakeHTTPResponse(content=b"{}"))
    transport, seen = _pool_transport(monkeypatch, tmp_path, first, second)
    transport.prepare_stage_statistics(TEAM_STATS_BOOTSTRAP, cache_key="bootstrap")
    transport.fetch(TEAM_STATS_URL, browser_bootstrap_url=TEAM_STATS_BOOTSTRAP)
    assert len(seen) == 2
    assert "Model-last-Mode" not in second.calls[0][2]["headers"]
    assert transport._stage_http_context is None


@pytest.mark.unit
def test_browser_batch_uses_pool_and_recreates_session_after_rotation(
    monkeypatch, tmp_path
):
    first = FakeHTTPSession(FakeHTTPResponse(content=MASKED_STATS_HTML))
    second = FakeHTTPSession(FakeHTTPResponse(content=MASKED_STATS_HTML))
    transport, seen = _pool_transport(monkeypatch, tmp_path, first, second)
    fs = FakeFSClient(
        {"html": OK_HTML.decode(), "status": 200},
        [_batch_solution(TEAM_STATS_URL)],
        {"html": OK_HTML.decode(), "status": 200},
        [_batch_solution(TEAM_STATS_URL)],
    )
    transport._direct_fs = fs

    def request(key):
        return [
            FetchRequest(
                url=TEAM_STATS_URL,
                cache_key=key,
                browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
            )
        ]

    transport.fetch_many(request("one"))
    assert transport._rotate_pool_proxy()
    transport.fetch_many(request("two"))
    assert [member for _, member in fs.created] == seen
    assert fs.created[0][0] != fs.created[1][0]
    assert fs.destroyed == [fs.created[0][0]]


@pytest.mark.unit
def test_cached_statistics_bootstrap_falls_back_to_pooled_browser_xhr():
    cache = KeyedMemoryRawCache()
    cache.payloads["bootstrap"] = CachedPayload(content=_statistics_html())
    direct = FakeHTTPSession(
        FakeHTTPResponse(
            status_code=403, content=CF_HTML, headers={"server": "cloudflare"}
        )
    )
    fs = FakeFSClient(
        {"html": _statistics_html().decode(), "status": 200},
        [_batch_solution(TEAM_STATS_URL)],
    )
    transport, _ = _transport(direct, direct_fs=fs, raw_cache=cache)
    transport._pool_proxy_url = "http://fixture.invalid:10000"
    prepared = transport.prepare_stage_statistics(
        TEAM_STATS_BOOTSTRAP, cache_key="bootstrap"
    )
    result = transport.fetch_many(
        [
            FetchRequest(
                url=TEAM_STATS_URL,
                cache_key="feed",
                browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
                validator=lambda response: json.loads(response.content) is not None,
            )
        ]
    )
    assert prepared.route is TransportRoute.RAW_CACHE
    assert "Model-last-Mode" not in direct.calls[0][2]["headers"]
    assert result[0].route is TransportRoute.DIRECT_FLARESOLVERR
    assert fs.created[0][1] == transport._pool_proxy_url
    assert len(fs.xhr_many_calls) == 1


@pytest.mark.unit
def test_cached_statistics_bootstrap_preserves_binding_of_current_session():
    cache = KeyedMemoryRawCache()
    direct = FakeHTTPSession(
        FakeHTTPResponse(content=_statistics_html()), FakeHTTPResponse(content=b"{}")
    )
    transport, _ = _transport(direct, raw_cache=cache)
    transport.prepare_stage_statistics(TEAM_STATS_BOOTSTRAP, cache_key="bootstrap")
    assert (
        transport.prepare_stage_statistics(
            TEAM_STATS_BOOTSTRAP, cache_key="bootstrap"
        ).route
        is TransportRoute.RAW_CACHE
    )
    transport.fetch(TEAM_STATS_URL, browser_bootstrap_url=TEAM_STATS_BOOTSTRAP)
    assert direct.calls[-1][2]["headers"]["Model-last-Mode"] == STAGE_TOKEN


@pytest.mark.unit
def test_statistics_path_feed_uses_token_for_matching_stage_only():
    direct = FakeHTTPSession(
        FakeHTTPResponse(content=_statistics_html()),
        FakeHTTPResponse(content=b"{}"),
        FakeHTTPResponse(content=b"{}"),
    )
    transport, _ = _transport(direct)
    transport.prepare_stage_statistics(TEAM_STATS_BOOTSTRAP, cache_key="bootstrap")
    for stage in ("23752", "23753"):
        transport._http_fetch(
            f"https://www.whoscored.com/stagestatfeed/{stage}/stageteams/",
            session=direct,
            route=TransportRoute.DIRECT_HTTP,
            referer=TEAM_STATS_BOOTSTRAP,
        )
    assert direct.calls[1][2]["headers"]["Model-last-Mode"] == STAGE_TOKEN
    assert "Model-last-Mode" not in direct.calls[2][2]["headers"]


@pytest.mark.unit
def test_statistics_cached_source_absence_keeps_original_observation_time():
    from scrapers.whoscored.transport import StageStatisticsUnavailable

    observed_at = "2026-10-01T12:00:00+00:00"
    cache = KeyedMemoryRawCache()
    cache.payloads["bootstrap"] = CachedPayload(
        content=_statistics_html(""), observed_at=observed_at
    )
    direct = FakeHTTPSession()
    transport, _ = _transport(
        direct, raw_cache=cache, source_circuit=FakeSourceCircuit(opened=True)
    )
    with pytest.raises(StageStatisticsUnavailable) as caught:
        transport.prepare_stage_statistics(TEAM_STATS_BOOTSTRAP, cache_key="bootstrap")
    assert caught.value.observed_at == observed_at
    assert caught.value.route is TransportRoute.RAW_CACHE
    assert not direct.calls


@pytest.mark.unit
@pytest.mark.parametrize("status_code", [301, 302, 303, 307, 308])
def test_statistics_bootstrap_redirect_cannot_bind_destination_token(status_code):
    from scrapers.whoscored.transport import StageBootstrapRedirect, StageStatisticsUnavailable

    direct = FakeHTTPSession(
        FakeHTTPResponse(
            status_code=status_code,
            content=_statistics_html(),
            headers={"lOcAtIoN": "https://user:password@www.whoscored.com/x;jsessionid=SECRET/y;token=TOKEN?q=PRIVATE#fragment"},
        )
    )
    transport, _ = _transport(direct)
    with pytest.raises(WhoScoredTransportError) as caught:
        transport.prepare_stage_statistics(TEAM_STATS_BOOTSTRAP, cache_key="bootstrap")
    assert isinstance(caught.value, StageBootstrapRedirect)
    assert caught.value.status_code == status_code
    assert caught.value.redirect_location == "https://www.whoscored.com/x/y"
    assert caught.value.kind is FailureKind.HTTP_STATUS
    assert not isinstance(caught.value, StageStatisticsUnavailable)
    assert direct.calls[0][2]["allow_redirects"] is False
    assert transport._stage_http_context is None


def test_source_statistics_link_bootstraps_without_redirect_and_binds_xhr():
    # Shape observed in saved source HTML from the failed weekly run 12 Oct.
    bootstrap = (
        "https://www.whoscored.com/regions/252/tournaments/2/seasons/10743/"
        "stages/24533/teamstatistics/england-premier-league-2025-2026"
    )
    feed = TEAM_STATS_URL.replace("23752", "24533")
    direct = FakeHTTPSession(
        FakeHTTPResponse(content=_statistics_html()), FakeHTTPResponse(content=b"{}")
    )
    transport, _ = _transport(direct)
    transport.prepare_stage_statistics(bootstrap, cache_key="bootstrap")
    response = transport.fetch(feed, browser_bootstrap_url=bootstrap)
    assert response.route is TransportRoute.DIRECT_HTTP
    assert direct.calls[0][0] == bootstrap
    assert direct.calls[0][2]["allow_redirects"] is False
    assert direct.calls[1][2]["headers"]["Model-last-Mode"] == STAGE_TOKEN
    assert direct.calls[1][2]["headers"]["Referer"] == bootstrap


@pytest.mark.parametrize(
    "foreign",
    [
        "http://www.whoscored.com/regions/252/tournaments/2/seasons/10743/stages/24533/teamstatistics/england",
        "https://other.example/regions/252/tournaments/2/seasons/10743/stages/24533/teamstatistics/england",
        "https://www.whoscored.com:444/regions/252/tournaments/2/seasons/10743/stages/24533/teamstatistics/england",
        "https://user:secret@www.whoscored.com/regions/252/tournaments/2/seasons/10743/stages/24533/teamstatistics/england",
        "/regions/253/tournaments/2/seasons/10743/stages/24533/teamstatistics/england",
        "/regions/252/tournaments/3/seasons/10743/stages/24533/teamstatistics/england",
        "/regions/252/tournaments/2/seasons/11141/stages/24533/teamstatistics/england",
        "/regions/252/tournaments/2/seasons/10743/stages/25544/teamstatistics/england",
        "/regions/252/tournaments/2/seasons/10743/stages/24533/playerstatistics/england",
        "/regions/252/tournaments/2/seasons/10743/stages/24533/teamstatistics/england?stageId=25544",
        "/regions/252/tournaments/2/seasons/10743/stages/24533/teamstatistics/england#other",
        "/regions/252/tournaments/2/seasons/10743/stages/24533/teamstatistics/../matches",
        "https://www.whoscored.com:invalid/path",
        "https://[malformed/path",
    ],
)
def test_source_statistics_link_ignores_foreign_or_malformed_navigation(foreign):
    canonical = (
        "/regions/252/tournaments/2/seasons/10743/stages/24533/"
        "teamstatistics/england-premier-league-2025-2026"
    )
    html = f'<a href="{foreign}">wrong</a><a href="{canonical}">Team Statistics</a>'
    ids = dict(region_id=252, tournament_id=2, season_id=10743, stage_id=24533)
    assert transport_module.stage_statistics_url_from_html(html, **ids) == (
        "https://www.whoscored.com" + canonical
    )
    assert transport_module.stage_statistics_url_from_html(
        f'<a href="{foreign}">wrong</a>', **ids
    ) is None


@pytest.mark.parametrize(
    "season,stage,slug",
    [(10743, 24533, "england-premier-league-2025-2026"),
     (11141, 25544, "england-premier-league-2026-2027")],
)
def test_source_statistics_link_from_saved_navigation(season, stage, slug):
    path = Path(__file__).resolve().parents[2] / "fixtures/whoscored/statistics_navigation_excerpt.html"
    url = transport_module.stage_statistics_url_from_html(
        path.read_text(), region_id=252, tournament_id=2, season_id=season, stage_id=stage
    )
    assert url == (
        f"https://www.whoscored.com/regions/252/tournaments/2/seasons/{season}/"
        f"stages/{stage}/teamstatistics/{slug}"
    )


@pytest.mark.parametrize("season,stage,year", [(10621, 24121, 2025), (10980, 25039, 2026)])
def test_source_unicode_statistics_link_becomes_exact_wire_uri(season, stage, year):
    source = (
        f"/regions/31/tournaments/95/seasons/{season}/stages/{stage}/"
        f"teamstatistics/brazil-brasileirão-{year}"
    )
    uri = "https://www.whoscored.com" + source.replace("ã", "%C3%A3")
    url = transport_module.stage_statistics_url_from_html(
        (Path(__file__).parents[2] / "fixtures/whoscored/statistics_navigation_excerpt.html").read_text(),
        region_id=31, tournament_id=95, season_id=season, stage_id=stage,
    )
    assert url == uri
    direct = FakeHTTPSession(
        FakeHTTPResponse(content=_statistics_html()), FakeHTTPResponse(content=b"{}")
    )
    transport, _ = _transport(direct)
    transport.prepare_stage_statistics(url, cache_key="bootstrap")
    transport.fetch(TEAM_STATS_URL.replace("23752", str(stage)), browser_bootstrap_url=url)
    assert direct.calls[0][0] == uri
    assert direct.calls[0][2]["allow_redirects"] is False
    assert direct.calls[1][2]["headers"]["Referer"] == uri
    assert direct.calls[1][2]["headers"]["Model-last-Mode"] == STAGE_TOKEN


@pytest.mark.parametrize("slug", ["bad%C3", "bad%FF", "bad%2Fslug", "bad%252Fslug", "bad%2Eslug", "bad%00slug", "bad\\slug", "bad%3Fslug"])
def test_source_statistics_link_rejects_ambiguous_encoded_slug(slug):
    path = "/regions/31/tournaments/95/seasons/10980/stages/25039/teamstatistics/" + slug
    assert transport_module.stage_statistics_url_from_html(
        f'<a href="{path}">Team Statistics</a>',
        region_id=31, tournament_id=95, season_id=10980, stage_id=25039,
    ) is None


# --- #1478 review: cache age and browser navigation evidence ------------------


@pytest.mark.unit
@pytest.mark.parametrize(
    "url",
    [
        TEAM_STATS_URL,
        PLAYER_STATS_URL + "&currentPage=2",
        "https://www.whoscored.com/Matches/123/Live",
    ],
)
def test_cached_json_replay_preserves_original_observation_for_every_page(url):
    observed_at = "2026-10-01T12:00:00+00:00"
    cache = KeyedMemoryRawCache()
    cache.payloads["json"] = CachedPayload(
        content=b'{"teamTableStats":[]}', observed_at=observed_at
    )
    direct = FakeHTTPSession()
    transport, _ = _transport(direct, raw_cache=cache)
    result = transport.fetch(
        url,
        cache_key="json",
        validator=lambda response: json.loads(response.content) is not None,
    )
    assert result.observed_at == observed_at
    assert result.route is TransportRoute.RAW_CACHE
    assert not direct.calls


class _SourceURLFSApiSession:
    """Offline API envelope exercises shared get/_post and source adaptation."""

    def __init__(self, html, *, final_url=None, include_url=True):
        self.html = html
        self.final_url = final_url
        self.include_url = include_url
        self.posts = []

    def post(self, url, *, json, timeout):
        self.posts.append((url, dict(json), timeout))
        document = {"status": "ok"}
        if json["cmd"] == "request.get":
            document["solution"] = {
                "response": self.html.decode(),
                "status": 200,
                "cookies": [
                    {
                        "name": "source-session",
                        "value": "from-browser",
                        "domain": "www.whoscored.com",
                        "path": "/",
                    }
                ],
                "userAgent": "Chromium/142 fixture",
            }
            if self.include_url:
                document["solution"]["url"] = self.final_url
        content = transport_module.json.dumps(
            document, sort_keys=True, separators=(",", ":")
        ).encode()
        return types.SimpleNamespace(
            ok=True,
            status_code=200,
            text=content.decode(),
            content=content,
            json=lambda: document,
        )

    def close(self):
        pass


@pytest.mark.unit
@pytest.mark.parametrize("script", [None, ""])
def test_source_browser_url_adapter_accepts_exact_page_before_token_or_absence(script):
    from scrapers.whoscored.transport import StageStatisticsUnavailable

    api = _SourceURLFSApiSession(
        _statistics_html(script), final_url=TEAM_STATS_BOOTSTRAP
    )
    fs = transport_module.FlareSolverrClient(url="http://fixture.invalid:8191")
    fs.session = api
    direct = FakeHTTPSession(
        FakeHTTPResponse(
            status_code=403, content=CF_HTML, headers={"server": "cloudflare"}
        ),
        FakeHTTPResponse(content=b"{}"),
    )
    direct.cookies = requests.cookies.RequestsCookieJar()
    direct.headers = {}
    cache = KeyedMemoryRawCache()
    transport, _ = _transport(direct, direct_fs=fs, raw_cache=cache)
    if script == "":
        with pytest.raises(StageStatisticsUnavailable):
            transport.prepare_stage_statistics(
                TEAM_STATS_BOOTSTRAP, cache_key="bootstrap"
            )
    else:
        result = transport.prepare_stage_statistics(
            TEAM_STATS_BOOTSTRAP, cache_key="bootstrap"
        )
        assert result.route is TransportRoute.DIRECT_FLARESOLVERR
        transport.fetch(TEAM_STATS_URL, browser_bootstrap_url=TEAM_STATS_BOOTSTRAP)
        assert direct.calls[-1][2]["headers"]["Model-last-Mode"] == STAGE_TOKEN
    assert direct.cookies.get("source-session") == "from-browser"
    assert len(cache.stored) >= 1
    stats = fs.get_traffic_stats()
    assert stats["requests"] == 1
    assert stats["fs_response_bytes"] > 0
    assert stats["sessions_created"] == 1
    assert stats["top_traffic_urls"][0]["requests"] == 1
    assert api.posts[1][1]["disableMedia"] is True


@pytest.mark.unit
@pytest.mark.parametrize(
    "final_url,include_url",
    [
        (PLAYER_STATS_BOOTSTRAP, True),
        (TEAM_STATS_BOOTSTRAP.replace("www.whoscored.com", "external.invalid"), True),
        (None, False),
        (None, True),
    ],
)
@pytest.mark.parametrize("script", [None, ""])
def test_source_browser_url_adapter_rejects_wrong_or_missing_page_before_replay(
    final_url, include_url, script
):
    from scrapers.whoscored.transport import StageStatisticsUnavailable

    api = _SourceURLFSApiSession(
        _statistics_html(script), final_url=final_url, include_url=include_url
    )
    fs = transport_module.FlareSolverrClient(url="http://fixture.invalid:8191")
    fs.session = api
    direct = FakeHTTPSession(
        FakeHTTPResponse(
            status_code=403, content=CF_HTML, headers={"server": "cloudflare"}
        )
    )
    direct.cookies = requests.cookies.RequestsCookieJar()
    direct.headers = {}
    cache = KeyedMemoryRawCache()
    transport, _ = _transport(direct, direct_fs=fs, raw_cache=cache)
    with pytest.raises(WhoScoredTransportError) as caught:
        transport.prepare_stage_statistics(TEAM_STATS_BOOTSTRAP, cache_key="bootstrap")
    assert not isinstance(caught.value, StageStatisticsUnavailable)
    assert caught.value.kind is FailureKind.BROWSER
    assert not caught.value.retryable
    assert not direct.cookies and not direct.headers
    assert transport._stage_http_context is None
    assert not cache.stored
    assert [request[1]["cmd"] for request in api.posts] == [
        "sessions.create",
        "request.get",
        "sessions.destroy",
    ]
    assert fs.get_traffic_stats()["requests"] == 1
    assert transport.get_traffic_stats()["route_requests"]["direct_flaresolverr"] == 1


@pytest.mark.unit
@pytest.mark.parametrize("batch", [False, True])
def test_browser_statistics_feed_rejects_wrong_bootstrap_before_xhr(batch):
    direct = FakeHTTPSession(FakeHTTPResponse(content=MASKED_STATS_HTML))
    fs = FakeFSClient(
        {
            "html": _statistics_html().decode(),
            "status": 200,
            "url": PLAYER_STATS_BOOTSTRAP,
        }
    )
    direct.cookies = requests.cookies.RequestsCookieJar()
    transport, _ = _transport(direct, direct_fs=fs)
    with pytest.raises(WhoScoredTransportError) as caught:
        if batch:
            transport.fetch_many(
                [
                    FetchRequest(
                        url=TEAM_STATS_URL,
                        cache_key="feed",
                        browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
                    )
                ]
            )
        else:
            transport.fetch(
                TEAM_STATS_URL,
                cache_key="feed",
                browser_bootstrap_url=TEAM_STATS_BOOTSTRAP,
            )
    assert caught.value.kind is FailureKind.BROWSER
    assert not fs.xhr_calls and not fs.xhr_many_calls
    assert not direct.cookies
    assert len(fs.destroyed) == 1


@pytest.mark.unit
def test_source_browser_url_adapter_retains_common_runtime_authority():
    fs = transport_module.FlareSolverrClient(
        url="http://fixture.invalid:8191",
        expected_version="3.4.6",
        expected_extension_sha256="a" * 64,
    )
    api = _SourceURLFSApiSession(_statistics_html(), final_url=TEAM_STATS_BOOTSTRAP)
    api.get = lambda *args, **kwargs: types.SimpleNamespace(
        ok=True,
        json=lambda: {
            "status": "ok",
            "version": "unexpected",
            "extension_sha256": "a" * 64,
        },
    )
    fs.session = api
    with pytest.raises(FlareSolverrRuntimeIdentityError):
        fs.get(TEAM_STATS_BOOTSTRAP, "source-session")
    assert not api.posts
    assert fs.get_traffic_stats()["requests"] == 0


@pytest.mark.unit
def test_transport_source_browser_constructor_remains_patchable(monkeypatch):
    created = []

    def constructor(**kwargs):
        created.append(kwargs)
        return FakeFSClient()

    monkeypatch.setattr(transport_module, "FlareSolverrClient", constructor)
    transport = WhoScoredTransport(direct_http_session=FakeHTTPSession())
    assert isinstance(transport._direct_fs, FakeFSClient)
    assert len(created) == 1



@pytest.mark.unit
def test_history_workers_own_disjoint_pool_lines_through_rotation(monkeypatch, tmp_path):
    # #1481: worker i owns lines j with j % N == i; a rotation after a proxy
    # failure stays inside that subset and never takes a neighbour's address.
    pool = tmp_path / "pool.txt"
    pool.write_text("".join(f"pool.example.io:{10000 + i}:poolu:poolpw\n" for i in range(7)))
    monkeypatch.setenv("WHOSCORED_PROXY_FILE", str(pool))
    monkeypatch.setenv("WHOSCORED_TRANSPORT_POLICY", "direct_only")
    monkeypatch.setenv("WHOSCORED_PROXY_MEMBER", "5")

    def ports(worker):
        monkeypatch.setenv("WHOSCORED_PROXY_WORKER", worker)
        transport = WhoScoredTransport(
            direct_fs_client=FakeFSClient(),
            http_session_factory=lambda proxy_url: FakeHTTPSession(),
            context=TransportContext(transport_policy="direct_only"),
        )
        seen = [transport._pool_proxy_url]
        tried = set(seen)
        while transport._rotate_pool_proxy(tried):
            seen.append(transport._pool_proxy_url)
            tried.add(transport._pool_proxy_url)
        return [int(url.rsplit(":", 1)[1]) - 10000 for url in seen]

    owned = [ports(f"{i}/3") for i in range(3)]
    assert owned[0][0] == [0, 3, 6][5 % 3]
    assert [sorted(lines) for lines in owned] == [[0, 3, 6], [1, 4], [2, 5]]


MAINTENANCE_HTML = (
    b"<html><head><title>WhoScored.com</title></head><body>"
    b"<p>We are unable to respond to you at the moment but we will be back "
    b"shortly.</p>"
    b"<p>Please check us again soon and thanks for your patience.</p>"
    b"</body></html>"
)
MATCHCENTRE_WITH_MAINTENANCE_TEXT_HTML = (
    b"<html><head><title>WhoScored.com</title></head><body>"
    b"<script>var matchCentreData = {}</script>"
    b"<!-- We are unable to respond to you at the moment but we will be back "
    b"shortly. -->"
    b"<!-- Please check us again soon and thanks for your patience. -->"
    b"</body></html>"
)


def _matchcentre_validator(response):
    return True if b"matchCentreData" in response.content else False


@pytest.mark.unit
def test_maintenance_page_retries_direct_then_recovers_without_browser():
    direct = FakeHTTPSession(
        FakeHTTPResponse(content=MAINTENANCE_HTML),
        FakeHTTPResponse(content=OK_HTML),
    )
    fs = FakeFSClient()
    cache = MemoryRawCache()
    transport, _ = _transport(direct, direct_fs=fs, raw_cache=cache)

    result = transport.fetch(
        "https://www.whoscored.com/Matches/1/Live",
        cache_key="m1",
        validator=_matchcentre_validator,
    )

    assert result.route is TransportRoute.DIRECT_HTTP
    assert result.content == OK_HTML
    assert len(direct.calls) == 2
    assert fs.created == []
    # The transient maintenance shell is never persisted to the raw cache.
    assert [entry[1].content for entry in cache.stored] == [OK_HTML]


@pytest.mark.unit
def test_maintenance_page_bounded_exhaustion_is_retryable_http_status_200():
    direct = FakeHTTPSession(*[FakeHTTPResponse(content=MAINTENANCE_HTML)] * 3)
    fs = FakeFSClient()
    transport, _ = _transport(direct, direct_fs=fs)

    with pytest.raises(WhoScoredTransportError) as exc:
        transport.fetch(
            "https://www.whoscored.com/Matches/1/Live",
            validator=_matchcentre_validator,
        )

    assert exc.value.kind is FailureKind.HTTP_STATUS
    assert exc.value.kind is not FailureKind.CONTENT
    assert exc.value.status_code == 200
    assert exc.value.retryable is True
    assert "maintenance" in str(exc.value).lower()
    assert len(direct.calls) == 3
    assert fs.created == []


@pytest.mark.unit
def test_maintenance_page_in_browser_retries_within_bounded_attempts():
    direct = FakeHTTPSession(FakeHTTPResponse(403, CF_HTML, {"cf-ray": "x"}))
    fs = FakeFSClient(
        {"html": MAINTENANCE_HTML.decode(), "status": 200},
        {"html": OK_HTML.decode(), "status": 200},
    )
    transport, _ = _transport(direct, direct_fs=fs, attempts=2)

    result = transport.fetch(
        "https://www.whoscored.com/Matches/1/Live",
        validator=_matchcentre_validator,
    )

    assert result.route is TransportRoute.DIRECT_FLARESOLVERR
    assert result.content == OK_HTML
    assert len(fs.get_calls) == 2


@pytest.mark.unit
def test_cached_maintenance_page_is_rejected_and_refetched_direct():
    cache = MemoryRawCache(
        CachedPayload(content=MAINTENANCE_HTML, status_code=200, headers={})
    )
    direct = FakeHTTPSession(FakeHTTPResponse(content=OK_HTML))
    fs = FakeFSClient()
    transport, _ = _transport(direct, direct_fs=fs, raw_cache=cache)

    result = transport.fetch(
        "https://www.whoscored.com/Matches/1/Live",
        cache_key="m1",
        validator=_matchcentre_validator,
    )

    assert result.route is TransportRoute.DIRECT_HTTP
    assert result.content == OK_HTML
    assert len(direct.calls) == 1
    assert fs.created == []
    assert transport.get_traffic_stats()["cache_invalid"] == 1
    assert transport.get_traffic_stats()["cache_hits"] == 0


@pytest.mark.unit
def test_maintenance_signature_requires_both_sentences_and_exact_title():
    drift_pages = [
        # Single sentence only.
        b"<html><head><title>WhoScored.com</title></head><body>"
        b"We are unable to respond to you at the moment but we will be back "
        b"shortly.</body></html>",
        # Both sentences but a different title.
        b"<html><head><title>WhoScored.com | Maintenance</title></head><body>"
        b"We are unable to respond to you at the moment but we will be back "
        b"shortly. Please check us again soon and thanks for your patience."
        b"</body></html>",
        # Exact title but a generic missing-payload shell.
        b"<html><head><title>WhoScored.com</title></head><body>"
        b"<div id=\"layout\"></div></body></html>",
    ]
    for content in drift_pages:
        direct = FakeHTTPSession(FakeHTTPResponse(content=content))
        fs = FakeFSClient()
        transport, _ = _transport(direct, direct_fs=fs, http_attempts=2)

        with pytest.raises(WhoScoredTransportError) as exc:
            transport.fetch(
                "https://www.whoscored.com/Matches/1/Live",
                validator=_matchcentre_validator,
            )

        assert exc.value.kind is FailureKind.CONTENT
        assert exc.value.retryable is False
        # Non-maintenance drift never consumes a transport retry.
        assert len(direct.calls) == 1
        assert fs.created == []


@pytest.mark.unit
def test_matchcentre_page_embedding_maintenance_text_is_accepted():
    direct = FakeHTTPSession(
        FakeHTTPResponse(content=MATCHCENTRE_WITH_MAINTENANCE_TEXT_HTML)
    )
    fs = FakeFSClient()
    transport, _ = _transport(direct, direct_fs=fs)

    result = transport.fetch(
        "https://www.whoscored.com/Matches/1/Live",
        validator=_matchcentre_validator,
    )

    assert result.route is TransportRoute.DIRECT_HTTP
    assert result.content == MATCHCENTRE_WITH_MAINTENANCE_TEXT_HTML
    assert len(direct.calls) == 1
    assert fs.created == []


def _padded_matchcentre_with_maintenance_text(padding: int) -> bytes:
    # Normal page: both maintenance sentences and the exact title sit near
    # the top (embedded prose), while the real matchCentreData payload is
    # pushed past ``padding`` filler bytes.
    return (
        b"<html><head><title>WhoScored.com</title></head><body>"
        b"<!-- We are unable to respond to you at the moment but we will be "
        b"back shortly. -->"
        b"<!-- Please check us again soon and thanks for your patience. -->"
        + b" " * padding
        + b"<script>var matchCentreData = {}</script></body></html>"
    )


@pytest.mark.unit
@pytest.mark.parametrize("padding", [0, 16_384])
def test_matchcentre_payload_after_padding_is_never_retried_as_maintenance(padding):
    # Regression: the detector truncated the body to 16KiB before checking
    # for matchCentreData, so a valid page whose payload began past that
    # window was misclassified as maintenance and burned bounded retries.
    page = _padded_matchcentre_with_maintenance_text(padding)
    direct = FakeHTTPSession(FakeHTTPResponse(content=page))
    fs = FakeFSClient()
    transport, _ = _transport(direct, direct_fs=fs, http_attempts=2)

    result = transport.fetch(
        "https://www.whoscored.com/Matches/1/Live",
        validator=_matchcentre_validator,
    )

    assert result.route is TransportRoute.DIRECT_HTTP
    assert result.content == page
    assert len(direct.calls) == 1
    assert fs.created == []


@pytest.mark.unit
def test_oversized_maintenance_like_shell_is_drift_not_maintenance():
    # Observed maintenance shells are <1KiB; a body larger than the 16KiB
    # bound is rejected by length alone and is ordinary content drift, never
    # a retryable maintenance status.
    shell = MAINTENANCE_HTML + b" " * 16_385
    assert len(shell) > 16_384
    direct = FakeHTTPSession(FakeHTTPResponse(content=shell))
    fs = FakeFSClient()
    transport, _ = _transport(direct, direct_fs=fs, http_attempts=2)

    with pytest.raises(WhoScoredTransportError) as exc:
        transport.fetch(
            "https://www.whoscored.com/Matches/1/Live",
            validator=_matchcentre_validator,
        )

    assert exc.value.kind is FailureKind.CONTENT
    assert exc.value.retryable is False
    assert len(direct.calls) == 1
    assert fs.created == []


@pytest.mark.unit
def test_cloudflare_challenge_markup_takes_priority_over_maintenance_text():
    hybrid = (
        b"<html><head><title>WhoScored.com</title>"
        b"<script src='/cdn-cgi/challenge-platform/x'></script></head><body>"
        b"We are unable to respond to you at the moment but we will be back "
        b"shortly. Please check us again soon and thanks for your patience."
        b"</body></html>"
    )
    direct = FakeHTTPSession(FakeHTTPResponse(200, hybrid, {"cf-ray": "x"}))
    fs = FakeFSClient({"html": OK_HTML.decode(), "status": 200})
    transport, _ = _transport(direct, direct_fs=fs)

    result = transport.fetch(
        "https://www.whoscored.com/Matches/1/Live",
        validator=_matchcentre_validator,
    )

    # The Cloudflare guard routes to the direct browser; the maintenance
    # detector must never swallow a challenge as an ordinary HTTP status.
    assert result.route is TransportRoute.DIRECT_FLARESOLVERR
    assert len(direct.calls) == 1
    assert len(fs.get_calls) == 1


# ------------------- Turkish ISP block page (#WS-81-6) ----------------------

ISP_BLOCK_HTML = (
    "<html><head><title>ERISIME_ENGELLENMIS</title></head><body>"
    "<h1>Erisime_Engellenmis</h1>"
    "<p>Bu internet adresine erisime engellenmistir. 6415 sayılı kanun "
    "gereği Spor Toto Teşkilat Başkanlığı tarafından engellenmiştir. "
    "Bilgi için: ihbarweb.org.tr</p></body></html>"
).encode("utf-8")

# FlareSolverr answers a crashed tab or a dead browser session with HTTP 500,
# which the client raises as a plain FlareSolverrError (no typed cause).
TAB_CRASHED_HTTP_500 = FlareSolverrError(
    "FlareSolverr HTTP 500: Error: unhandled exception: Tab crashed"
)
INVALID_SESSION_HTTP_500 = FlareSolverrError(
    "FlareSolverr HTTP 500: Error: invalid session id: session deleted"
)


def _isp_pool_transport(
    monkeypatch, tmp_path, sessions, fs, *, http_attempts=2, attempts=3, **kwargs
):
    """A pooled transport with the challenge rotation enabled."""
    pool = tmp_path / "pool.txt"
    pool.write_text(
        "".join(f"pool.example.io:{10000 + i}:poolu:poolpw\n" for i in range(3))
    )
    monkeypatch.setenv("WHOSCORED_PROXY_FILE", str(pool))
    monkeypatch.setenv(transport_module.POOL_CHALLENGE_ROTATION_ENV, "1")
    queue = list(sessions)
    seen = []

    def factory(proxy_url):
        seen.append(proxy_url)
        return queue.pop(0)

    direct_cf_rotations = kwargs.pop("direct_cf_rotations", 0)
    transport = WhoScoredTransport(
        direct_fs_client=fs,
        http_session_factory=factory,
        direct_http_attempts=http_attempts,
        direct_http_retry_backoff_seconds=0,
        direct_browser_attempts=attempts,
        direct_cf_rotations=direct_cf_rotations,
        browser_retry_backoff_seconds=0,
        browser_retry_jitter_seconds=0,
        context=TransportContext(transport_policy="direct_only"),
        **kwargs,
    )
    return transport, seen


@pytest.mark.unit
def test_isp_block_page_detector_is_narrow():
    from scrapers.whoscored.transport import _is_isp_block_page

    assert _is_isp_block_page(ISP_BLOCK_HTML) is True
    assert _is_isp_block_page(ISP_BLOCK_HTML.decode()) is True
    # Decision prose without the blocking authority is ordinary drift.
    assert _is_isp_block_page(
        "<html><body>Erisime_Engellenmis: bu adrese erisime "
        "engellenmistir.</body></html>"
    ) is False
    # Authority without the block decision is an ordinary Turkish page.
    assert _is_isp_block_page(
        "<html><body>Spor Toto bilgi merkezi: ihbarweb.org.tr ve "
        "6415 sayılı kanun.</body></html>"
    ) is False
    # A real application payload always wins over embedded prose.
    payload = ISP_BLOCK_HTML + b"<script>var matchCentreData = {}</script>"
    assert _is_isp_block_page(payload) is False
    # Anything past the bounded size is a real page, not a censoring shell.
    assert _is_isp_block_page(ISP_BLOCK_HTML + b" " * 32_769) is False
    assert _is_isp_block_page(b"<html></html>") is False


@pytest.mark.unit
def test_isp_block_page_on_direct_http_rotates_and_retries_the_new_member(
    monkeypatch, tmp_path
):
    cache = KeyedMemoryRawCache()
    fs = FakeFSClient()
    transport, seen = _isp_pool_transport(
        monkeypatch,
        tmp_path,
        [
            FakeHTTPSession(FakeHTTPResponse(200, ISP_BLOCK_HTML)),
            FakeHTTPSession(FakeHTTPResponse(200, OK_HTML)),
        ],
        fs,
        raw_cache=cache,
    )

    result = transport.fetch("https://www.whoscored.com/Matches/1/Live")

    assert result.route is TransportRoute.DIRECT_HTTP
    assert result.content == OK_HTML
    assert len(seen) == 2 and seen[0] != seen[1]
    # The blocked member is remembered so later pages leave it first.
    assert sorted(transport_module._UNSOLVED_CHALLENGE_MEMBERS) == [seen[0]]
    assert transport.stats.pool_rotations_cloudflare == 1
    # The censoring page is never persisted to the raw cache.
    assert [entry[1].content for entry in cache.stored] == [OK_HTML]


@pytest.mark.unit
def test_isp_block_page_direct_exhaustion_is_retryable_proxy(monkeypatch, tmp_path):
    fs = FakeFSClient()
    transport, seen = _isp_pool_transport(
        monkeypatch,
        tmp_path,
        [FakeHTTPSession(FakeHTTPResponse(200, ISP_BLOCK_HTML))],
        fs,
        http_attempts=1,
    )

    with pytest.raises(WhoScoredTransportError) as caught:
        transport.fetch("https://www.whoscored.com/Matches/1/Live")

    assert caught.value.kind is FailureKind.PROXY
    assert caught.value.retryable is True
    assert caught.value.status_code == 200
    assert caught.value.kind is not FailureKind.CONTENT
    assert "ISP/geo-block" in str(caught.value)
    # No pool member was consumed, but the blocked one is remembered for the
    # next page: the retry belongs to a later attempt on another member.
    assert len(seen) == 1
    assert transport.stats.pool_rotations_cloudflare == 0
    assert sorted(transport_module._UNSOLVED_CHALLENGE_MEMBERS) == [seen[0]]


@pytest.mark.unit
def test_isp_block_page_in_browser_rotates_member_and_retries(monkeypatch, tmp_path):
    cache = KeyedMemoryRawCache()
    fs = FakeFSClient(
        {"html": ISP_BLOCK_HTML.decode(), "status": 200},
        {"html": OK_HTML.decode(), "status": 200},
    )
    transport, seen = _isp_pool_transport(
        monkeypatch,
        tmp_path,
        [FakeHTTPSession(CF_DIRECT), FakeHTTPSession(CF_DIRECT)],
        fs,
        raw_cache=cache,
    )

    result = transport.fetch("https://www.whoscored.com/Matches/1/Live")

    assert result.route is TransportRoute.DIRECT_FLARESOLVERR
    assert result.content == OK_HTML
    assert len(seen) == 2 and seen[0] != seen[1]
    # The blocked member was remembered and left; the browser session moved
    # with the rotation and the retry ran on the new member.
    assert [proxy for _, proxy in fs.created] == [seen[0], seen[1]]
    assert sorted(transport_module._UNSOLVED_CHALLENGE_MEMBERS) == [seen[0]]
    assert transport.stats.pool_rotations_cloudflare == 1
    # The censoring page is never persisted to the raw cache.
    assert [entry[1].content for entry in cache.stored] == [OK_HTML]


@pytest.mark.unit
def test_isp_block_page_in_browser_without_rotation_keeps_the_retry_bounded(
    monkeypatch, tmp_path
):
    # Without the rotation opt-in the retryable PROXY failure still retries
    # the browser in place instead of failing the page outright.
    pool = tmp_path / "pool.txt"
    pool.write_text("pool.example.io:10000:poolu:poolpw\n")
    monkeypatch.setenv("WHOSCORED_PROXY_FILE", str(pool))
    fs = FakeFSClient(
        {"html": ISP_BLOCK_HTML.decode(), "status": 200},
        {"html": OK_HTML.decode(), "status": 200},
    )
    direct = FakeHTTPSession(CF_DIRECT)
    transport, _ = _transport(direct, direct_fs=fs, attempts=2)

    result = transport.fetch("https://www.whoscored.com/Matches/1/Live")

    assert result.route is TransportRoute.DIRECT_FLARESOLVERR
    assert result.content == OK_HTML
    assert len(fs.get_calls) == 2
    assert transport.stats.pool_rotations_cloudflare == 0
    assert transport_module._UNSOLVED_CHALLENGE_MEMBERS == {}


@pytest.mark.unit
def test_cached_isp_block_page_is_rejected_and_refetched_direct():
    cache = MemoryRawCache(
        CachedPayload(content=ISP_BLOCK_HTML, status_code=200, headers={})
    )
    direct = FakeHTTPSession(FakeHTTPResponse(content=OK_HTML))
    fs = FakeFSClient()
    transport, _ = _transport(direct, direct_fs=fs, raw_cache=cache)

    result = transport.fetch(
        "https://www.whoscored.com/Matches/1/Live",
        cache_key="m1",
        validator=_matchcentre_validator,
    )

    assert result.route is TransportRoute.DIRECT_HTTP
    assert result.content == OK_HTML
    assert len(direct.calls) == 1
    assert fs.created == []
    stats = transport.get_traffic_stats()
    assert stats["cache_invalid"] == 1
    assert stats["cache_hits"] == 0


@pytest.mark.unit
def test_isp_block_page_never_reaches_the_validator():
    seen_validators = []
    direct = FakeHTTPSession(FakeHTTPResponse(200, ISP_BLOCK_HTML))
    fs = FakeFSClient()
    transport, _ = _transport(direct, direct_fs=fs)

    with pytest.raises(WhoScoredTransportError) as caught:
        transport.fetch(
            "https://www.whoscored.com/Matches/1/Live",
            validator=lambda response: seen_validators.append(response) or True,
        )

    assert caught.value.kind is FailureKind.PROXY
    assert seen_validators == []
    # Without a pool to rotate, the same egress is not retried in place.
    assert len(direct.calls) == 1
    assert fs.created == []


@pytest.mark.unit
def test_http_500_tab_crash_and_dead_session_do_not_blame_the_pool_member(
    monkeypatch, tmp_path
):
    # FlareSolverr answers a crashed tab or a dead session with HTTP 500 plain
    # errors; their cure is a fresh browser session, never a pool rotation.
    for browser_failure in (TAB_CRASHED_HTTP_500, INVALID_SESSION_HTTP_500):
        fs = FakeFSClient(browser_failure, {"html": OK_HTML.decode(), "status": 200})
        transport, seen = _isp_pool_transport(
            monkeypatch,
            tmp_path,
            [FakeHTTPSession(CF_DIRECT)],
            fs,
        )

        result = transport.fetch("https://www.whoscored.com/Matches/1/Live")

        assert result.route is TransportRoute.DIRECT_FLARESOLVERR
        assert len(seen) == 1
        assert {proxy for _, proxy in fs.created} == set(seen)
        assert transport.stats.pool_rotations_cloudflare == 0
        assert transport_module._UNSOLVED_CHALLENGE_MEMBERS == {}


@pytest.mark.unit
@pytest.mark.parametrize(
    "failure_text",
    [
        "FlareSolverr HTTP 500: Error: unhandled exception: Tab crashed",
        "FlareSolverr HTTP 500: Error: Target crashed while executing",
        "FlareSolverr HTTP 500: Error: Page crashed",
        "FlareSolverr HTTP 500: Error: renderer backend is gone",
        "FlareSolverr HTTP 500: Error: invalid session id",
        "FlareSolverr HTTP 500: Error: session deleted because the page crashed",
        "FlareSolverr HTTP 500: Error: session not created: chrome failed to start",
        "FlareSolverr HTTP 500: Error: the session doesn't exist anymore",
    ],
)
def test_local_browser_failure_markers_keep_the_member(failure_text):
    from scrapers.whoscored.transport import _browser_failure_blames_member

    exc = WhoScoredTransportError(
        failure_text,
        kind=FailureKind.BROWSER,
        url="https://www.whoscored.com/Matches/1/Live",
        retryable=True,
    )
    assert _browser_failure_blames_member(exc) is False


@pytest.mark.unit
def test_member_blaming_browser_failures_are_still_recognized():
    from scrapers.whoscored.transport import _browser_failure_blames_member

    blamed = WhoScoredTransportError(
        "FlareSolverr HTTP 500: Error solving the challenge. "
        "Timeout after 60.0 seconds.",
        kind=FailureKind.BROWSER,
        url="https://www.whoscored.com/Matches/1/Live",
        retryable=True,
    )
    assert _browser_failure_blames_member(blamed) is True
    from scrapers.base.flaresolverr_client import FlareSolverrTabCrashed

    typed_crash = WhoScoredTransportError(
        "FlareSolverr tab crashed (cmd=request.get): target crashed",
        kind=FailureKind.BROWSER,
        url="https://www.whoscored.com/Matches/1/Live",
        retryable=True,
    )
    typed_crash.__cause__ = FlareSolverrTabCrashed(str(typed_crash))
    assert _browser_failure_blames_member(typed_crash) is False


@pytest.mark.unit
def test_isp_block_page_matches_turkish_uppercase_dotted_i():
    from scrapers.whoscored.transport import _is_isp_block_page

    html = (
        "<html><body>WHOSCORED.COM ER\u0130\u015e\u0130ME ENGELLENM\u0130\u015eT\u0130R "
        "SPOR TOTO TE\u015eK\u0130LAT BA\u015eKANLI\u011eI</body></html>"
    ).encode("utf-8")
    assert _is_isp_block_page(html) is True


CHROME_NEW_TAB_HTML = (
    b'<html dir="ltr" lang="en"><head><meta charset="utf-8">'
    b'<title>New Tab</title></head><body>'
    b'<cr-iconset name="ntp"><svg></svg></cr-iconset></body></html>'
)


@pytest.mark.unit
def test_is_browser_internal_page_matches_chrome_ntp_narrowly():
    from scrapers.whoscored.transport import _is_browser_internal_page

    assert _is_browser_internal_page(CHROME_NEW_TAB_HTML) is True
    assert _is_browser_internal_page(
        "<html><head><title>New Tab</title></head>"
        "<body>chrome://new-tab-page</body></html>"
    ) is True
    # Must never match a real WhoScored match page or an unrelated page.
    assert _is_browser_internal_page(
        CHROME_NEW_TAB_HTML + b"<script>matchCentreData = {};</script>"
    ) is False
    assert _is_browser_internal_page(
        b"<html><head><title>New Tab</title></head><body>plain page</body></html>"
    ) is False


@pytest.mark.unit
def test_chrome_new_tab_retries_on_fresh_session_without_blaming_member_or_caching(
    monkeypatch, tmp_path
):
    cache = MemoryRawCache()
    fs = FakeFSClient(
        {"html": CHROME_NEW_TAB_HTML.decode(), "status": 200},
        {"html": OK_HTML.decode(), "status": 200},
    )
    transport, seen = _isp_pool_transport(
        monkeypatch,
        tmp_path,
        [FakeHTTPSession(CF_DIRECT)],
        fs,
    )
    transport.raw_cache = cache

    result = transport.fetch(
        "https://www.whoscored.com/Matches/1985787/Live",
        cache_key="m1985787",
        validator=_matchcentre_validator,
    )

    assert result.route is TransportRoute.DIRECT_FLARESOLVERR
    assert result.content == OK_HTML
    assert len(seen) == 1
    assert len(fs.created) == 2
    assert {proxy for _, proxy in fs.created} == set(seen)
    assert transport.stats.pool_rotations_cloudflare == 0
    assert transport_module._UNSOLVED_CHALLENGE_MEMBERS == {}
    # Only the valid page was cached, never the New Tab page.
    assert len(cache.stored) == 1
    assert cache.stored[0][1].content == OK_HTML


@pytest.mark.unit
def test_chrome_new_tab_exhaustion_raises_retryable_browser_error_and_never_caches():
    cache = MemoryRawCache()
    direct = FakeHTTPSession(CF_DIRECT)
    fs = FakeFSClient(
        {"html": CHROME_NEW_TAB_HTML.decode(), "status": 200},
        {"html": CHROME_NEW_TAB_HTML.decode(), "status": 200},
    )
    transport, _ = _transport(
        direct, direct_fs=fs, raw_cache=cache, attempts=2
    )

    with pytest.raises(WhoScoredTransportError) as caught:
        transport.fetch(
            "https://www.whoscored.com/Matches/1985787/Live",
            cache_key="m1985787",
            validator=_matchcentre_validator,
        )

    assert caught.value.kind is FailureKind.BROWSER
    assert caught.value.retryable is True
    assert cache.stored == []


@pytest.mark.unit
def test_chrome_new_tab_poisoned_raw_cache_entry_is_ignored():
    cache = MemoryRawCache(
        CachedPayload(content=CHROME_NEW_TAB_HTML, status_code=200, headers={})
    )
    direct = FakeHTTPSession(FakeHTTPResponse(content=OK_HTML))
    fs = FakeFSClient()
    transport, _ = _transport(direct, direct_fs=fs, raw_cache=cache)

    result = transport.fetch(
        "https://www.whoscored.com/Matches/1985787/Live",
        cache_key="m1985787",
        validator=_matchcentre_validator,
    )

    assert result.route is TransportRoute.DIRECT_HTTP
    assert result.content == OK_HTML
    stats = transport.get_traffic_stats()
    assert stats["cache_invalid"] == 1
    assert stats["cache_hits"] == 0


@pytest.mark.unit
def test_cf_marked_page_propagates_explicit_validator_content_error_without_rotation(
    monkeypatch, tmp_path
):
    # #2473: a proven non-Opta match page that embeds /cdn-cgi/challenge-platform/
    # raises explicit FailureKind.CONTENT from its validator; transport must
    # persist raw proof and propagate CONTENT instead of rotating proxies on
    # CloudflareChallenge.
    non_opta_with_cf = (
        b"<html><head><title>Copa Libertadores Live</title></head><body>"
        b'<script src="/cdn-cgi/challenge-platform/scripts/jsd/main.js"></script>'
        b"<script>require.config.params['matchheader'] = {matchId: 2039095};</script>"
        b"<script>require.config.params['args'] = {matchId: 2039095, matchCentreData: null};</script>"
        b"</body></html>"
    )
    cache = MemoryRawCache()
    fs = FakeFSClient({"html": non_opta_with_cf.decode(), "status": 200})
    transport, seen = _isp_pool_transport(
        monkeypatch,
        tmp_path,
        [FakeHTTPSession(CF_DIRECT)],
        fs,
    )
    transport.raw_cache = cache

    def _non_opta_validator(response):
        raise WhoScoredTransportError(
            "content validator failed: matchCentreData is explicitly null",
            kind=FailureKind.CONTENT,
            url=response.url,
            route=response.route,
            status_code=response.status_code,
        )

    with pytest.raises(WhoScoredTransportError) as caught:
        transport.fetch(
            "https://www.whoscored.com/Matches/2039095/Live",
            cache_key="m2039095",
            validator=_non_opta_validator,
        )

    assert caught.value.kind is FailureKind.CONTENT
    assert not isinstance(caught.value, CloudflareChallenge)
    assert len(seen) == 1
    assert len(fs.get_calls) == 1
    assert transport.stats.pool_rotations_cloudflare == 0
    assert transport_module._UNSOLVED_CHALLENGE_MEMBERS == {}
    assert len(cache.stored) == 1
    assert cache.stored[0][1].content == non_opta_with_cf


@pytest.mark.unit
def test_cf_marked_page_still_raises_cloudflare_on_ordinary_validator_error():
    unproved_with_cf = (
        b"<html><head><title>Blocked</title></head><body>"
        b'<script src="/cdn-cgi/challenge-platform/scripts/jsd/main.js"></script>'
        b"</body></html>"
    )
    direct = FakeHTTPSession(CF_DIRECT)
    fs = FakeFSClient({"html": unproved_with_cf.decode(), "status": 200})
    transport, _ = _transport(direct, direct_fs=fs, attempts=1)

    def _ordinary_error(_response):
        raise ValueError("matchCentreData not found")

    with pytest.raises(CloudflareChallenge):
        transport.fetch(
            "https://www.whoscored.com/Matches/2039095/Live",
            validator=_ordinary_error,
        )


@pytest.mark.unit
def test_empty_http_200_response_retries_and_does_not_crash_raw_cache():
    """#1478: a 0-byte HTTP 200 payload must retry instead of raising RawStoreError."""

    class StrictRawCache(MemoryRawCache):
        def store(self, key, payload, sha256):
            if not payload.content:
                raise RuntimeError(f"Refusing to store an empty response for {key}")
            return super().store(key, payload, sha256)

    url = "https://www.whoscored.com/tournaments/25554/data/?d=202611"
    key = "whoscored:schedule:25554:202611"
    raw_cache = StrictRawCache()
    direct = FakeHTTPSession(
        FakeHTTPResponse(status_code=200, content=b""),
        FakeHTTPResponse(status_code=200, content=b'{"tournaments":[]}'),
    )
    transport, _ = _transport(direct, raw_cache=raw_cache, attempts=2)

    response = transport.fetch(url, cache_key=key)
    assert response.content == b'{"tournaments":[]}'
    assert len(direct.calls) == 2
    assert len(raw_cache.stored) == 1

    always_empty = FakeHTTPSession(
        FakeHTTPResponse(status_code=200, content=b""),
        FakeHTTPResponse(status_code=200, content=b""),
        FakeHTTPResponse(status_code=200, content=b""),
    )
    failing_transport, _ = _transport(
        always_empty,
        raw_cache=StrictRawCache(),
        attempts=2,
    )
    with pytest.raises(WhoScoredTransportError) as caught:
        failing_transport.fetch(url, cache_key=key)
    assert caught.value.kind is FailureKind.CONTENT
    assert caught.value.retryable is True
    assert "empty response" in str(caught.value)


@pytest.mark.unit
def test_start_offset_does_not_pin_and_skips_quarantined_pool_members(monkeypatch, tmp_path):
    from scrapers.whoscored.history_state import HistoryState

    state_db = tmp_path / "history.sqlite"
    hs = HistoryState(state_db)
    # Quarantine member 0 and member 2; member 1 stays healthy.
    bad0 = transport_module._proxy_member_hash("http://poolu:poolpw@pool.example.io:10000")
    bad2 = transport_module._proxy_member_hash("http://poolu:poolpw@pool.example.io:10002")
    now = __import__("time").time()
    hs.record_proxy_failure(bad0, now=now, error="Timeout")
    hs.record_proxy_failure(bad2, now=now, error="Timeout")

    monkeypatch.setenv(transport_module.PROXY_START_OFFSET_ENV, "0")
    monkeypatch.setenv(transport_module.HISTORY_STATE_PATH_ENV, str(state_db))
    monkeypatch.setenv(transport_module.BROWSER_TIMEOUT_MS_ENV, "45000")

    fs = FakeFSClient(UNSOLVED_CHALLENGE)
    transport, seen = _cf_pool_transport(
        monkeypatch,
        tmp_path,
        [FakeHTTPSession(FakeHTTPResponse())],
        fs,
        pool_size=3,
        attempts=2,
    )

    assert transport._pool_member_pinned is False
    assert transport._cf_rotation_allowed() is True
    assert transport.browser_timeout_ms == 45_000
    assert seen == ["http://poolu:poolpw@pool.example.io:10001"]

    res = transport.fetch(SCHEDULE_MONTH)
    assert res.route is TransportRoute.DIRECT_HTTP
    # TransportResponse.text caches decoded content cleanly.
    assert res.text is res.text


@pytest.mark.unit
def test_repeated_direct_403_after_browser_replay_rotates_member(monkeypatch, tmp_path):
    fs = FakeFSClient(
        {
            "html": OK_HTML.decode(),
            "status": 200,
            "cookies": [{"name": "cf_clearance", "value": "c1"}],
            "userAgent": "UA-1",
        },
        {"html": OK_HTML.decode(), "status": 200},
    )
    # Member 0 solves in FS, then fails direct_http 403 twice on next 2 match requests,
    # triggering rotation to member 1 on the 3rd request.
    s0 = FakeHTTPSession(CF_DIRECT, CF_DIRECT, CF_DIRECT)
    s1 = FakeHTTPSession(FakeHTTPResponse())
    transport, seen = _cf_pool_transport(
        monkeypatch,
        tmp_path,
        [s0, s1],
        fs,
        pool_size=2,
        attempts=2,
    )

    r1 = transport.fetch("https://www.whoscored.com/Matches/1/Live")
    assert r1.route is TransportRoute.DIRECT_FLARESOLVERR
    assert transport._replayed_browser_identity is True

    # Next two fetches hit direct_http 403 after replay -> 2nd triggers rotation to s1.
    r2 = transport.fetch("https://www.whoscored.com/Matches/2/Live")
    assert r2.route is TransportRoute.DIRECT_FLARESOLVERR
    r3 = transport.fetch("https://www.whoscored.com/tournaments/2/data/?d=202611")
    assert r3.route is TransportRoute.DIRECT_HTTP
    assert len(seen) == 2
    assert transport.stats.pool_rotations_cloudflare >= 1


@pytest.mark.unit
def test_warm_proxy_cookies_reused_across_transports_and_cleared_on_403(monkeypatch, tmp_path):
    import sqlite3
    from scrapers.whoscored.history_state import HistoryState

    state_db = tmp_path / "history.sqlite"
    HistoryState(state_db)
    monkeypatch.setenv(transport_module.PROXY_START_OFFSET_ENV, "0")
    monkeypatch.setenv(transport_module.HISTORY_STATE_PATH_ENV, str(state_db))

    fs1 = FakeFSClient(
        {
            "html": OK_HTML.decode(),
            "status": 200,
            "cookies": [{"name": "cf_clearance", "value": "warm-tok", "domain": ".whoscored.com"}],
            "userAgent": "WarmUA/1.0",
        }
    )
    t1, _ = _cf_pool_transport(
        monkeypatch,
        tmp_path,
        [FakeHTTPSession(CF_DIRECT)],
        fs1,
        pool_size=1,
        attempts=2,
    )
    r1 = t1.fetch("https://www.whoscored.com/Matches/10/Live")
    assert r1.route is TransportRoute.DIRECT_FLARESOLVERR
    assert t1.stats.browser_cloudflare_unsolved == 0
    assert t1.stats.failures["cloudflare"] == 1

    # Raw proxy URL / credentials never stored in SQLite proxy_cookies.
    con = sqlite3.connect(state_db)
    dumped = str(con.execute("SELECT member_hash, cookies_json FROM proxy_cookies").fetchall())
    con.close()
    assert "poolu" not in dumped
    assert "poolpw" not in dumped
    assert "pool.example.io" not in dumped
    assert "pool:" in dumped

    # Second transport restores warm cookie + UA and succeeds via direct HTTP with 0 browser calls.
    import requests as _requests

    s2 = FakeHTTPSession(FakeHTTPResponse())
    s2.cookies = _requests.cookies.RequestsCookieJar()
    s2.headers = {}
    fs2 = FakeFSClient(UNSOLVED_CHALLENGE)
    t2, _ = _cf_pool_transport(
        monkeypatch,
        tmp_path,
        [s2],
        fs2,
        pool_size=1,
        attempts=2,
    )
    r2 = t2.fetch("https://www.whoscored.com/Matches/11/Live")
    assert r2.route is TransportRoute.DIRECT_HTTP
    assert len(fs2.get_calls) == 0
    assert s2.cookies.get("cf_clearance") == "warm-tok"
    assert s2.headers["User-Agent"] == "WarmUA/1.0"

    # Cached cookie 403 clears stored cookie entry before FlareSolverr retries.
    t3, _ = _cf_pool_transport(
        monkeypatch,
        tmp_path,
        [FakeHTTPSession(CF_DIRECT)],
        FakeFSClient(FlareSolverrCFChallengeFailed("Cloudflare challenge not solved")),
        pool_size=1,
        attempts=1,
    )
    assert t3._loaded_cached_cookies is True
    with pytest.raises(transport_module.CloudflareChallenge):
        t3.fetch("https://www.whoscored.com/Matches/12/Live")
    assert t3.stats.browser_cloudflare_unsolved == 1
    assert t3._loaded_cached_cookies is False
    con = sqlite3.connect(state_db)
    remaining = con.execute("SELECT COUNT(*) FROM proxy_cookies").fetchone()[0]
    con.close()
    assert remaining == 0


@pytest.mark.unit
def test_random_pool_startup_skips_quarantined_members(monkeypatch, tmp_path):
    from scrapers.whoscored.history_state import HistoryState

    state_db = tmp_path / "history.sqlite"
    hs = HistoryState(state_db)
    bad0 = transport_module._proxy_member_hash("http://poolu:poolpw@pool.example.io:10000")
    bad1 = transport_module._proxy_member_hash("http://poolu:poolpw@pool.example.io:10001")
    now = __import__("time").time()
    hs.record_proxy_failure(bad0, now=now, error="ProxyError")
    hs.record_proxy_failure(bad1, now=now, error="Timeout")

    monkeypatch.delenv(transport_module.PROXY_START_OFFSET_ENV, raising=False)
    monkeypatch.delenv("WHOSCORED_PROXY_MEMBER", raising=False)
    monkeypatch.setenv(transport_module.HISTORY_STATE_PATH_ENV, str(state_db))

    transport, seen = _cf_pool_transport(
        monkeypatch,
        tmp_path,
        [FakeHTTPSession(FakeHTTPResponse())],
        FakeFSClient(UNSOLVED_CHALLENGE),
        pool_size=3,
        attempts=2,
    )
    assert seen == ["http://poolu:poolpw@pool.example.io:10002"]
    res = transport.fetch(SCHEDULE_MONTH)
    assert res.route is TransportRoute.DIRECT_HTTP


@pytest.mark.unit
def test_rotated_fresh_member_with_cached_cookies_uses_direct_http_before_browser(
    monkeypatch, tmp_path
):
    from scrapers.whoscored.history_state import HistoryState
    import requests as _requests

    state_db = tmp_path / "history.sqlite"
    hs = HistoryState(state_db)
    p0 = "http://poolu:poolpw@pool.example.io:10000"
    p1 = "http://poolu:poolpw@pool.example.io:10001"
    hs.put_proxy_cookies(
        transport_module._proxy_member_hash(p1),
        [{"name": "cf_clearance", "value": "warm-p1", "domain": ".whoscored.com"}],
        user_agent="WarmUA/2.0",
        now=__import__("time").time(),
    )
    monkeypatch.setenv(transport_module.PROXY_START_OFFSET_ENV, "0")
    monkeypatch.setenv(transport_module.HISTORY_STATE_PATH_ENV, str(state_db))
    monkeypatch.setattr(
        transport_module.WhoScoredTransport,
        "_select_warm_proxy",
        lambda self, proxies, *, excluded_urls, bad_hashes: (
            p1 if p1 not in excluded_urls and not excluded_urls else None
        ) if excluded_urls else None,
    )

    s0 = FakeHTTPSession(CF_DIRECT)
    s1 = FakeHTTPSession(FakeHTTPResponse())
    s1.cookies = _requests.cookies.RequestsCookieJar()
    s1.headers = {}
    fs = FakeFSClient(UNSOLVED_CHALLENGE)
    transport, seen = _cf_pool_transport(
        monkeypatch, tmp_path, [s0, s1], fs, pool_size=2, attempts=2
    )

    res = transport.fetch("https://www.whoscored.com/Matches/101/Live")

    assert res.route is TransportRoute.DIRECT_HTTP
    assert seen == [p0, p1]
    assert len(fs.get_calls) == 1
    assert len(s1.calls) == 1
    assert s1.cookies.get("cf_clearance") == "warm-p1"


@pytest.mark.unit
def test_rotated_fresh_member_with_rejected_cached_cookies_falls_back_to_browser(
    monkeypatch, tmp_path
):
    from scrapers.whoscored.history_state import HistoryState

    state_db = tmp_path / "history.sqlite"
    hs = HistoryState(state_db)
    p0 = "http://poolu:poolpw@pool.example.io:10000"
    p1 = "http://poolu:poolpw@pool.example.io:10001"
    hs.put_proxy_cookies(
        transport_module._proxy_member_hash(p1),
        [{"name": "cf_clearance", "value": "stale-p1", "domain": ".whoscored.com"}],
        user_agent="WarmUA/2.0",
        now=__import__("time").time(),
    )
    monkeypatch.setenv(transport_module.PROXY_START_OFFSET_ENV, "0")
    monkeypatch.setenv(transport_module.HISTORY_STATE_PATH_ENV, str(state_db))

    s0 = FakeHTTPSession(CF_DIRECT)
    s1 = FakeHTTPSession(CF_DIRECT)
    fs = FakeFSClient(UNSOLVED_CHALLENGE, {"html": OK_HTML.decode(), "status": 200})
    # Start on p0 (no cookies), rotate to warm p1, get 403 on p1, clear cookies, solve via FS on p1.
    orig_select = transport_module.WhoScoredTransport._select_warm_proxy

    def select_only_on_rotation(self, proxies, *, excluded_urls, bad_hashes):
        if not excluded_urls:
            return None
        return orig_select(self, proxies, excluded_urls=excluded_urls, bad_hashes=bad_hashes)

    monkeypatch.setattr(
        transport_module.WhoScoredTransport, "_select_warm_proxy", select_only_on_rotation
    )
    transport, seen = _cf_pool_transport(
        monkeypatch, tmp_path, [s0, s1], fs, pool_size=2, attempts=2
    )

    res = transport.fetch("https://www.whoscored.com/Matches/102/Live")

    assert res.route is TransportRoute.DIRECT_FLARESOLVERR
    assert seen == [p0, p1]
    assert len(s1.calls) == 1
    assert len(fs.get_calls) == 2
    assert hs.get_proxy_cookies(transport_module._proxy_member_hash(p1), now=__import__("time").time()) is None


@pytest.mark.unit
def test_startup_and_rotation_prefer_warm_non_quarantined_proxy(monkeypatch, tmp_path):
    from scrapers.whoscored.history_state import HistoryState

    state_db = tmp_path / "history.sqlite"
    hs = HistoryState(state_db)
    p0 = "http://poolu:poolpw@pool.example.io:10000"
    p1 = "http://poolu:poolpw@pool.example.io:10001"
    p2 = "http://poolu:poolpw@pool.example.io:10002"
    now = __import__("time").time()
    hs.put_proxy_cookies(
        transport_module._proxy_member_hash(p1),
        [{"name": "cf_clearance", "value": "older"}],
        now=now - 200.0,
    )
    hs.put_proxy_cookies(
        transport_module._proxy_member_hash(p2),
        [{"name": "cf_clearance", "value": "freshest"}],
        now=now - 50.0,
    )
    monkeypatch.setenv(transport_module.PROXY_START_OFFSET_ENV, "0")
    monkeypatch.setenv(transport_module.HISTORY_STATE_PATH_ENV, str(state_db))

    # Startup picks freshest warm p2 instead of start_offset p0; rotation picks warm p1.
    s_p2 = FakeHTTPSession(FakeHTTPResponse())
    s_p1 = FakeHTTPSession(FakeHTTPResponse())
    transport, seen = _cf_pool_transport(
        monkeypatch, tmp_path, [s_p2, s_p1], FakeFSClient(), pool_size=3, attempts=2
    )
    assert seen == [p2]
    assert transport._loaded_cached_cookies is True
    assert transport._rotate_pool_proxy(reason="test") is True
    assert seen == [p2, p1]

    # When p2 is quarantined, startup picks p1 instead.
    hs.record_proxy_failure(transport_module._proxy_member_hash(p2), now=now, error="Timeout")
    transport2, seen2 = _cf_pool_transport(
        monkeypatch, tmp_path, [FakeHTTPSession(FakeHTTPResponse())], FakeFSClient(), pool_size=3, attempts=2
    )
    assert seen2 == [p1]


@pytest.mark.unit
def test_env_direct_browser_attempts_one_caps_retries_and_rotates_on_next_fetch(
    monkeypatch, tmp_path
):
    from scrapers.whoscored.history_state import HistoryState

    state_db = tmp_path / "history.sqlite"
    HistoryState(state_db)
    monkeypatch.setenv(transport_module.PROXY_START_OFFSET_ENV, "0")
    monkeypatch.setenv(transport_module.HISTORY_STATE_PATH_ENV, str(state_db))
    monkeypatch.setenv(transport_module.DIRECT_BROWSER_ATTEMPTS_ENV, "1")

    p0 = "http://poolu:poolpw@pool.example.io:10000"
    p1 = "http://poolu:poolpw@pool.example.io:10001"
    fs = FakeFSClient(UNSOLVED_CHALLENGE, {"html": OK_HTML.decode(), "status": 200})
    transport, seen = _cf_pool_transport(
        monkeypatch,
        tmp_path,
        [FakeHTTPSession(CF_DIRECT), FakeHTTPSession(CF_DIRECT)],
        fs,
        pool_size=2,
        attempts=None,
    )
    assert transport.direct_browser_attempts == 1

    with pytest.raises(transport_module.WhoScoredTransportError):
        transport.fetch("https://www.whoscored.com/Matches/201/Live")
    assert len(fs.get_calls) == 1
    assert seen == [p0]
    assert p0 in transport_module._UNSOLVED_CHALLENGE_MEMBERS

    # Next fetch leaves the failed member p0 before starting on p1.
    res = transport.fetch("https://www.whoscored.com/Matches/202/Live")
    assert res.route is TransportRoute.DIRECT_FLARESOLVERR
    assert seen == [p0, p1]
    assert len(fs.get_calls) == 2


@pytest.mark.unit
def test_probe_egress_skips_ipify_when_warm_and_runs_when_cold(monkeypatch, tmp_path):
    from scrapers.whoscored.history_state import HistoryState

    state_db = tmp_path / "history.sqlite"
    hs = HistoryState(state_db)
    p0 = "http://poolu:poolpw@pool.example.io:10000"
    monkeypatch.setenv(transport_module.PROXY_START_OFFSET_ENV, "0")
    monkeypatch.setenv(transport_module.HISTORY_STATE_PATH_ENV, str(state_db))

    # Cold proxy runs ipify probe.
    s_cold = FakeHTTPSession(FakeHTTPResponse(200, b"1.2.3.4"))
    t_cold, _ = _cf_pool_transport(
        monkeypatch, tmp_path, [s_cold], FakeFSClient(), pool_size=1
    )
    t_cold.probe_egress()
    assert len(s_cold.calls) == 1

    # Warm proxy skips ipify probe.
    hs.put_proxy_cookies(
        transport_module._proxy_member_hash(p0),
        [{"name": "cf_clearance", "value": "warm"}],
        now=__import__("time").time(),
    )
    s_warm = FakeHTTPSession(FakeHTTPResponse(200, b"1.2.3.4"))
    t_warm, _ = _cf_pool_transport(
        monkeypatch, tmp_path, [s_warm], FakeFSClient(), pool_size=1
    )
    assert t_warm._loaded_cached_cookies is True
    t_warm.probe_egress()
    assert s_warm.calls == []


@pytest.mark.unit
def test_direct_http_403_rotates_to_clean_proxy_without_opening_browser(
    monkeypatch, tmp_path
):
    import sqlite3
    import time as _time
    from scrapers.whoscored.history_state import (
        HistoryState,
        PROXY_HEALTH_FIRST_TTL_SECONDS,
    )

    state_db = tmp_path / "history.sqlite"
    hs = HistoryState(state_db)
    monkeypatch.setenv(transport_module.PROXY_START_OFFSET_ENV, "0")
    monkeypatch.setenv(transport_module.HISTORY_STATE_PATH_ENV, str(state_db))
    monkeypatch.delenv(transport_module.DIRECT_CF_ROTATIONS_ENV, raising=False)
    monkeypatch.delenv(transport_module.DIRECT_BROWSER_ATTEMPTS_ENV, raising=False)

    pool = tmp_path / "pool.txt"
    pool.write_text(
        "".join(f"pool.example.io:{10000 + i}:poolu:poolpw\n" for i in range(4))
    )
    monkeypatch.setenv("WHOSCORED_PROXY_FILE", str(pool))
    monkeypatch.setenv(transport_module.POOL_CHALLENGE_ROTATION_ENV, "1")

    seen = []
    sessions = [FakeHTTPSession(CF_DIRECT), FakeHTTPSession(FakeHTTPResponse())]

    def factory(proxy_url):
        seen.append(proxy_url)
        return sessions.pop(0)

    fs = FakeFSClient(UNSOLVED_CHALLENGE)
    transport = WhoScoredTransport(
        direct_fs_client=fs,
        http_session_factory=factory,
        direct_http_attempts=1,
        direct_http_retry_backoff_seconds=0,
        browser_retry_backoff_seconds=0,
        browser_retry_jitter_seconds=0,
        context=TransportContext(transport_policy="direct_only"),
    )
    assert transport.direct_cf_rotations == 2
    assert transport.direct_browser_attempts == 2
    assert PROXY_HEALTH_FIRST_TTL_SECONDS == 1800.0
    assert transport_module.CF_UNSOLVED_MEMBER_TTL_SECONDS == 1800.0

    tokens = []
    res = transport.fetch(
        "https://www.whoscored.com/Matches/301/Live",
        before_network=lambda: tokens.append("tok"),
    )

    assert res.route is TransportRoute.DIRECT_HTTP
    assert len(seen) == 2 and seen[0] != seen[1]
    assert len(fs.get_calls) == 0
    assert tokens == ["tok", "tok"]
    assert transport.stats.pool_rotations_cloudflare == 1
    assert seen[0] in transport_module._UNSOLVED_CHALLENGE_MEMBERS

    # Cold direct_http 403 must NOT quarantine a clean proxy in persistent proxy_health.
    bad_hash = transport_module._proxy_member_hash(seen[0])
    con = sqlite3.connect(state_db)
    row = con.execute(
        "SELECT bad_until, last_error FROM proxy_health WHERE member_hash=?",
        (bad_hash,),
    ).fetchone()
    con.close()
    assert row is None
    assert hs.bad_proxy_members(now=_time.time()) == set()


@pytest.mark.unit
def test_bad_proxy_members_ignores_legacy_direct_http_403_and_clears_stale_warm_cookies(
    monkeypatch, tmp_path
):
    import time as _time
    from scrapers.whoscored.history_state import HistoryState

    state_db = tmp_path / "history.sqlite"
    hs = HistoryState(state_db)
    now_ts = _time.time()
    hs.record_proxy_failure("legacy-403", now=now_ts, error="direct_http_403")
    hs.record_proxy_failure("real-browser", now=now_ts, error="browser:WhoScoredTransportError")
    assert hs.bad_proxy_members(now=now_ts) == {"real-browser"}

    # Warm member hitting direct_http 403 clears stale cached cookies without quarantine.
    monkeypatch.setenv(transport_module.PROXY_START_OFFSET_ENV, "0")
    monkeypatch.setenv(transport_module.HISTORY_STATE_PATH_ENV, str(state_db))
    monkeypatch.delenv(transport_module.DIRECT_CF_ROTATIONS_ENV, raising=False)
    pool = tmp_path / "pool.txt"
    pool.write_text(
        "".join(f"pool.example.io:{10000 + i}:poolu:poolpw\n" for i in range(2))
    )
    p0 = "http://poolu:poolpw@pool.example.io:10000"
    p0_hash = transport_module._proxy_member_hash(p0)
    hs.put_proxy_cookies(
        p0_hash,
        [{"name": "cf_clearance", "value": "stale"}],
        user_agent="UA/1",
        now=now_ts,
    )
    monkeypatch.setenv("WHOSCORED_PROXY_FILE", str(pool))
    monkeypatch.setenv(transport_module.POOL_CHALLENGE_ROTATION_ENV, "1")
    sessions = [FakeHTTPSession(CF_DIRECT), FakeHTTPSession(FakeHTTPResponse())]
    transport = WhoScoredTransport(
        direct_fs_client=FakeFSClient(UNSOLVED_CHALLENGE),
        http_session_factory=lambda _p: sessions.pop(0),
        direct_http_attempts=1,
        direct_http_retry_backoff_seconds=0,
        browser_retry_backoff_seconds=0,
        browser_retry_jitter_seconds=0,
        context=TransportContext(transport_policy="direct_only"),
    )
    assert transport._loaded_cached_cookies is True
    res = transport.fetch("https://www.whoscored.com/Matches/399/Live")
    assert res.route is TransportRoute.DIRECT_HTTP
    assert hs.get_proxy_cookies(p0_hash, now=now_ts) is None
    assert p0_hash not in hs.bad_proxy_members(now=now_ts)


@pytest.mark.unit
def test_direct_http_403_falls_back_to_browser_when_all_direct_rotations_challenged(
    monkeypatch, tmp_path
):
    monkeypatch.setenv(transport_module.PROXY_START_OFFSET_ENV, "0")
    monkeypatch.delenv(transport_module.DIRECT_CF_ROTATIONS_ENV, raising=False)
    monkeypatch.delenv(transport_module.DIRECT_BROWSER_ATTEMPTS_ENV, raising=False)

    pool = tmp_path / "pool.txt"
    pool.write_text(
        "".join(f"pool.example.io:{10000 + i}:poolu:poolpw\n" for i in range(4))
    )
    monkeypatch.setenv("WHOSCORED_PROXY_FILE", str(pool))
    monkeypatch.setenv(transport_module.POOL_CHALLENGE_ROTATION_ENV, "1")

    seen = []
    sessions = [FakeHTTPSession(CF_DIRECT) for _ in range(4)]

    def factory(proxy_url):
        seen.append(proxy_url)
        return sessions.pop(0)

    fs = FakeFSClient({"html": OK_HTML.decode(), "status": 200})
    transport = WhoScoredTransport(
        direct_fs_client=fs,
        http_session_factory=factory,
        direct_http_attempts=1,
        direct_http_retry_backoff_seconds=0,
        browser_retry_backoff_seconds=0,
        browser_retry_jitter_seconds=0,
        context=TransportContext(transport_policy="direct_only"),
    )

    res = transport.fetch("https://www.whoscored.com/Matches/302/Live")

    assert res.route is TransportRoute.DIRECT_FLARESOLVERR
    # Initial member + 2 direct HTTP rotations = 3 members tried before browser.
    assert len(seen) == 3 and len(set(seen)) == 3
    assert len(fs.get_calls) == 1
    assert [proxy for _, proxy in fs.created] == [seen[2]]
    assert transport.stats.pool_rotations_cloudflare == 2


@pytest.mark.unit
def test_direct_http_403_single_member_pool_does_not_quarantine_or_skip_browser(
    monkeypatch, tmp_path
):
    from scrapers.whoscored.history_state import HistoryState

    state_db = tmp_path / "history.sqlite"
    hs = HistoryState(state_db)
    monkeypatch.setenv(transport_module.PROXY_START_OFFSET_ENV, "0")
    monkeypatch.setenv(transport_module.HISTORY_STATE_PATH_ENV, str(state_db))

    fs = FakeFSClient({"html": OK_HTML.decode(), "status": 200})
    transport, seen = _cf_pool_transport(
        monkeypatch,
        tmp_path,
        [FakeHTTPSession(CF_DIRECT)],
        fs,
        pool_size=1,
        direct_cf_rotations=2,
    )

    res = transport.fetch("https://www.whoscored.com/Matches/303/Live")

    assert res.route is TransportRoute.DIRECT_FLARESOLVERR
    assert len(seen) == 1
    assert len(fs.get_calls) == 1
    assert transport.stats.pool_rotations_cloudflare == 0
    assert transport_module._UNSOLVED_CHALLENGE_MEMBERS == {}
    assert hs.bad_proxy_members(now=__import__("time").time()) == set()


@pytest.mark.unit
def test_direct_http_403_pinned_member_or_stage_bootstrap_skips_direct_rotation(
    monkeypatch, tmp_path
):
    monkeypatch.setenv("WHOSCORED_PROXY_MEMBER", "1")
    fs_pinned = FakeFSClient({"html": OK_HTML.decode(), "status": 200})
    t_pinned, seen_pinned = _cf_pool_transport(
        monkeypatch,
        tmp_path,
        [FakeHTTPSession(CF_DIRECT)],
        fs_pinned,
        pool_size=3,
        direct_cf_rotations=2,
    )
    res_pinned = t_pinned.fetch("https://www.whoscored.com/Matches/304/Live")
    assert res_pinned.route is TransportRoute.DIRECT_FLARESOLVERR
    assert len(seen_pinned) == 1
    assert len(fs_pinned.get_calls) == 1
    assert t_pinned.stats.pool_rotations_cloudflare == 0

    monkeypatch.delenv("WHOSCORED_PROXY_MEMBER", raising=False)
    fs_stage = FakeFSClient({"html": OK_HTML.decode(), "status": 200})
    t_stage, seen_stage = _cf_pool_transport(
        monkeypatch,
        tmp_path,
        [FakeHTTPSession(CF_DIRECT)],
        fs_stage,
        pool_size=3,
        direct_cf_rotations=2,
    )
    res_stage = t_stage.fetch(TEAM_STATS_BOOTSTRAP)
    assert res_stage.route is TransportRoute.DIRECT_FLARESOLVERR
    assert len(seen_stage) == 1
    assert len(fs_stage.get_calls) == 1
    assert t_stage.stats.pool_rotations_cloudflare == 0


@pytest.mark.unit
def test_direct_http_403_rotated_member_404_propagates_without_browser(
    monkeypatch, tmp_path
):
    fs = FakeFSClient({"html": OK_HTML.decode(), "status": 200})
    transport, seen = _cf_pool_transport(
        monkeypatch,
        tmp_path,
        [FakeHTTPSession(CF_DIRECT), FakeHTTPSession(FakeHTTPResponse(404, b"gone"))],
        fs,
        pool_size=3,
        direct_cf_rotations=2,
    )

    with pytest.raises(WhoScoredTransportError) as caught:
        transport.fetch("https://www.whoscored.com/Matches/305/Live")

    assert (caught.value.kind, caught.value.status_code) == (FailureKind.HTTP_STATUS, 404)
    assert len(seen) == 2 and seen[0] != seen[1]
    assert len(fs.get_calls) == 0
    assert transport.stats.pool_rotations_cloudflare == 1


@pytest.mark.unit
def test_direct_http_403_does_not_rotate_onto_already_quarantined_proxies(
    monkeypatch, tmp_path
):
    import time as _time
    from scrapers.whoscored.history_state import HistoryState

    state_db = tmp_path / "history.sqlite"
    hs = HistoryState(state_db)
    p1 = "http://poolu:poolpw@pool.example.io:10001"
    p2 = "http://poolu:poolpw@pool.example.io:10002"
    now = _time.time()
    hs.record_proxy_failure(
        transport_module._proxy_member_hash(p1),
        now=now,
        error="browser:WhoScoredTransportError",
    )
    hs.record_proxy_failure(
        transport_module._proxy_member_hash(p2),
        now=now,
        error="browser:WhoScoredTransportError",
    )

    monkeypatch.setenv(transport_module.PROXY_START_OFFSET_ENV, "0")
    monkeypatch.setenv(transport_module.HISTORY_STATE_PATH_ENV, str(state_db))

    fs = FakeFSClient({"html": OK_HTML.decode(), "status": 200})
    transport, seen = _cf_pool_transport(
        monkeypatch,
        tmp_path,
        [FakeHTTPSession(CF_DIRECT)],
        fs,
        pool_size=3,
        direct_cf_rotations=2,
    )

    res = transport.fetch("https://www.whoscored.com/Matches/306/Live")

    assert res.route is TransportRoute.DIRECT_FLARESOLVERR
    assert seen == ["http://poolu:poolpw@pool.example.io:10000"]
    assert transport.stats.pool_rotations_cloudflare == 0
    assert len(fs.get_calls) == 1


@pytest.mark.unit
def test_replay_browser_identity_aligns_linux_chromium_client_hints(
    monkeypatch, tmp_path
):
    from curl_cffi.requests import Session as CurlSession
    from scrapers.whoscored.history_state import HistoryState

    state_db = tmp_path / "history.sqlite"
    HistoryState(state_db)
    monkeypatch.setenv(transport_module.PROXY_START_OFFSET_ENV, "0")
    monkeypatch.setenv(transport_module.HISTORY_STATE_PATH_ENV, str(state_db))

    linux_ua = (
        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/142.0.7444.175 Safari/537.36"
    )
    s1 = CurlSession(impersonate="chrome142", trust_env=False)
    monkeypatch.setattr(
        s1, "get", lambda *a, **kw: CF_DIRECT
    )
    fs = FakeFSClient(
        {
            "html": OK_HTML.decode(),
            "status": 200,
            "cookies": [
                {"name": "cf_clearance", "value": "linux-tok", "domain": ".whoscored.com"}
            ],
            "userAgent": linux_ua,
        }
    )
    t1, _ = _cf_pool_transport(
        monkeypatch, tmp_path, [s1], fs, pool_size=1, attempts=2
    )
    res = t1.fetch("https://www.whoscored.com/Matches/401/Live")
    assert res.route is TransportRoute.DIRECT_FLARESOLVERR
    assert t1._direct_http.headers["User-Agent"] == linux_ua
    assert t1._direct_http.headers["sec-ch-ua-platform"] == '"Linux"'
    assert t1._direct_http.headers["sec-ch-ua-mobile"] == "?0"
    assert 'v="142"' in t1._direct_http.headers["sec-ch-ua"]

    # Fresh transport restoring cached proxy cookies aligns Client Hints too.
    s2 = CurlSession(impersonate="chrome142", trust_env=False)
    t2, _ = _cf_pool_transport(
        monkeypatch, tmp_path, [s2], FakeFSClient(), pool_size=1, attempts=2
    )
    assert t2._loaded_cached_cookies is True
    assert s2.headers["User-Agent"] == linux_ua
    assert s2.headers["sec-ch-ua-platform"] == '"Linux"'
    assert s2.headers["sec-ch-ua-mobile"] == "?0"
    assert 'v="142"' in s2.headers["sec-ch-ua"]
    assert s2.cookies.get("cf_clearance") == "linux-tok"
    t2.close()
    t1.close()


@pytest.mark.unit
def test_warm_browser_session_preserved_across_match_chunk_when_direct_http_403_persists(
    monkeypatch, tmp_path
):
    import time as _time
    from scrapers.whoscored.history_state import HistoryState

    state_db = tmp_path / "history.sqlite"
    hs = HistoryState(state_db)
    monkeypatch.setenv(transport_module.PROXY_START_OFFSET_ENV, "0")
    monkeypatch.setenv(transport_module.HISTORY_STATE_PATH_ENV, str(state_db))
    monkeypatch.delenv(transport_module.DIRECT_CF_ROTATIONS_ENV, raising=False)
    monkeypatch.delenv(transport_module.DIRECT_BROWSER_ATTEMPTS_ENV, raising=False)

    pool = tmp_path / "pool.txt"
    pool.write_text(
        "".join(f"pool.example.io:{10000 + i}:poolu:poolpw\n" for i in range(4))
    )
    monkeypatch.setenv("WHOSCORED_PROXY_FILE", str(pool))
    monkeypatch.setenv(transport_module.POOL_CHALLENGE_ROTATION_ENV, "1")

    seen = []
    sessions = [FakeHTTPSession(CF_DIRECT, CF_DIRECT, CF_DIRECT) for _ in range(4)]

    def factory(proxy_url):
        seen.append(proxy_url)
        return sessions.pop(0)

    fs = FakeFSClient(
        *[
            {
                "html": OK_HTML.decode(),
                "status": 200,
                "cookies": [
                    {
                        "name": "cf_clearance",
                        "value": "warm-match-tok",
                        "domain": ".whoscored.com",
                    }
                ],
                "userAgent": (
                    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
                    "(KHTML, like Gecko) Chrome/142.0.7444.175 Safari/537.36"
                ),
            }
            for _ in range(5)
        ]
    )
    transport = WhoScoredTransport(
        direct_fs_client=fs,
        http_session_factory=factory,
        direct_http_attempts=1,
        direct_http_retry_backoff_seconds=0,
        browser_retry_backoff_seconds=0,
        browser_retry_jitter_seconds=0,
        context=TransportContext(transport_policy="direct_only"),
    )

    for idx in range(1, 6):
        res = transport.fetch(f"https://www.whoscored.com/Matches/{500 + idx}/Live")
        assert res.route is TransportRoute.DIRECT_FLARESOLVERR

    # Match 1 does cold direct rotations (3 members tried), opens 1 warm FS session.
    # Matches 2..5 preserve that exact warm FS session without cold rotations/destroys.
    assert len(seen) == 3
    assert transport.stats.browser_sessions == 1
    assert len(fs.created) == 1
    assert fs.destroyed == []
    assert hs.get_proxy_cookies(transport_module._proxy_member_hash(seen[-1]), now=_time.time()) is not None
    assert hs.bad_proxy_members(now=_time.time()) == set()
    # Member #3 saw Match 1 (cold 403 before opening FS) and Match 2 (one post-replay 403 ->
    # _direct_403_after_replay == 1); Matches 3..5 skipped direct_http completely.
    assert [url for url, _, _ in transport._direct_http.calls] == [
        "https://www.whoscored.com/Matches/501/Live",
        "https://www.whoscored.com/Matches/502/Live",
    ]
    assert seen[-1] not in transport_module._UNSOLVED_CHALLENGE_MEMBERS


@pytest.mark.unit
def test_bad_proxy_members_ignores_direct_http_403_after_replay(tmp_path):
    import time as _time
    from scrapers.whoscored.history_state import HistoryState

    hs = HistoryState(tmp_path / "history.sqlite")
    now_ts = _time.time()
    hs.record_proxy_failure("cold-403", now=now_ts, error="direct_http_403")
    hs.record_proxy_failure("replay-403", now=now_ts, error="direct_http_403_after_replay")
    hs.record_proxy_failure("real-browser", now=now_ts, error="browser:WhoScoredTransportError")
    assert hs.bad_proxy_members(now=now_ts) == {"real-browser"}
