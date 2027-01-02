import base64
import gzip
import io
import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from email.utils import format_datetime

import pytest
import requests

from scrapers.fotmob.raw_store import FotMobRawStore
from scrapers.fotmob.request_signature import (
    MasParams,
    MasRequestSigner,
    MasSourceError,
)
from scrapers.fotmob.transport import (
    FetchOutcome,
    FotMobTransport,
    _parse_retry_after,
    canonicalize_target,
)


class FakeResponse:
    def __init__(self, status, body=b"", headers=None, url=None):
        self.status_code = status
        self.raw = io.BytesIO(body)
        self.headers = headers or {}
        self.url = url
        self.closed = False

    def close(self):
        self.closed = True


class FakeSession:
    def __init__(self, responses):
        self.responses = list(responses)
        self.headers = {}
        self.proxies = {"https": "http://must-be-cleared.invalid"}
        self.trust_env = True
        self.calls = []
        self._lock = threading.Lock()

    def get(self, url, **kwargs):
        with self._lock:
            self.calls.append((url, kwargs))
            response = self.responses.pop(0)
        if isinstance(response, Exception):
            raise response
        if response.url is None:
            response.url = url
        return response


def _store(tmp_path):
    return FotMobRawStore.from_uri(tmp_path.as_uri())


def _transport(responses, *, raw_store=None, **kwargs):
    session = FakeSession(responses)
    transport = FotMobTransport(
        raw_store,
        session=session,
        sleep_fn=lambda _delay: None,
        jitter_fn=lambda _low, _high: 0.0,
        **kwargs,
    )
    return transport, session


def test_canonical_target_sorts_query_and_enforces_https_allowlist():
    first = canonicalize_target(
        "leagues",
        [("season", "2025/2026"), ("id", 47), ("id", 42), ("skip", None)],
    )
    second = canonicalize_target(
        "https://www.fotmob.com/api/data/leagues?id=42",
        {"id": 47, "season": "2025/2026"},
    )
    assert first == second
    assert first.canonical_url == (
        "https://www.fotmob.com/api/data/leagues?id=42&id=47&season=2025%2F2026"
    )
    data_host = canonicalize_target(
        "https://data.fotmob.com/stats/47/season/2025/goals.json"
    )
    assert data_host.canonical_url.startswith("https://data.fotmob.com/")

    for bad in (
        "http://www.fotmob.com/api/data/leagues",
        "https://example.com/api/data/leagues",
        "https://user@www.fotmob.com/api/data/leagues",
        "https://www.fotmob.com:444/api/data/leagues",
        "",
    ):
        with pytest.raises(ValueError):
            canonicalize_target(bad)


def test_cancel_interrupts_worker_retry_wait_cooperatively():
    class NotifyingSession(FakeSession):
        def __init__(self):
            super().__init__([requests.ConnectionError("down")])
            self.called = threading.Event()

        def get(self, url, **kwargs):
            self.called.set()
            return super().get(url, **kwargs)

        def close(self):
            return None

    session = NotifyingSession()
    transport = FotMobTransport(
        session=session,
        max_attempts=4,
        backoff_base=60,
        jitter_fn=lambda _low, _high: 0.0,
    )

    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(transport.fetch_json, "allLeagues")
        assert session.called.wait(1)
        transport.cancel()
        with pytest.raises(RuntimeError, match="cancelled"):
            future.result(timeout=1)


def test_direct_success_measures_wire_and_decoded_bytes_and_commits_raw(tmp_path):
    decoded = b'{"details":{"name":"Premier League"}}'
    encoded = gzip.compress(decoded, mtime=0)
    response = FakeResponse(
        200,
        encoded,
        {
            "Content-Encoding": "gzip",
            "ETag": '"v1"',
            "Last-Modified": "Fri, 10 Jul 2026 12:00:00 GMT",
        },
    )
    transport, session = _transport([response], raw_store=_store(tmp_path))

    result = transport.fetch_json("leagues", {"season": "2025/2026", "id": 47})

    assert result.outcome == FetchOutcome.SUCCESS
    assert result.status == "success"
    assert result.ok and result.data == {"details": {"name": "Premier League"}}
    assert result.body == decoded
    assert result.encoded_bytes == result.direct_bytes == len(encoded)
    assert result.decoded_bytes == len(decoded)
    assert result.proxy_bytes == 0
    assert result.etag == '"v1"'
    assert result.raw_uri and result.raw_uri.endswith(".json.gz")
    assert result.content_hash and result.fetched_at
    assert session.trust_env is False
    assert session.proxies == {}
    assert session.headers["Accept-Encoding"] == "gzip, deflate"
    assert session.calls[0][0].endswith("id=47&season=2025%2F2026")
    assert session.calls[0][1]["allow_redirects"] is False
    assert response.closed

    stats = transport.snapshot_stats()
    assert stats.logical_targets == stats.attempts == 1
    assert stats.status_counts == {"200": 1}
    assert stats.outcome_counts == {"success": 1}
    assert stats.direct_bytes == stats.encoded_bytes == len(encoded)
    assert stats.decoded_bytes == len(decoded)
    assert stats.proxy_bytes == 0


def test_etag_and_last_modified_304_replay_cached_body(tmp_path):
    store = _store(tmp_path)
    target = canonicalize_target("allLeagues")
    body = b'{"countries":[{"name":"England"}]}'
    stored = store.store(
        target,
        body,
        fetched_at="2026-07-10T12:00:00+00:00",
        etag='"catalog-v7"',
        last_modified="Fri, 10 Jul 2026 12:00:00 GMT",
    )
    transport, session = _transport(
        [FakeResponse(304)],
        raw_store=store,
        max_attempts=2,
    )

    result = transport.fetch_json("allLeagues")

    assert result.outcome == FetchOutcome.NOT_MODIFIED
    assert result.http_status == 304
    assert result.cache_hit and not result.stale
    assert result.body == body
    assert result.raw_uri == stored.raw_uri
    assert result.fetched_at == stored.fetched_at
    assert result.direct_bytes == 0
    request_headers = session.calls[0][1]["headers"]
    assert request_headers == {
        "If-None-Match": '"catalog-v7"',
        "If-Modified-Since": "Fri, 10 Jul 2026 12:00:00 GMT",
    }
    _, refreshed = store.load(target)
    assert refreshed.fetched_at == stored.fetched_at
    assert refreshed.validated_at > refreshed.fetched_at
    stats = transport.snapshot_stats()
    assert stats.cache_hits == stats.not_modified == 1
    assert stats.decoded_bytes == len(body)


def test_rotated_url_neither_inherits_validators_nor_closes_on_304(tmp_path):
    """Мина A1 (урок FBref 05.08): кэш-валидатор не переезжает на новый URL.

    Ротация Next.js build id меняет физический адрес карточки игрока. Если бы
    ETag/Last-Modified достались новому адресу, источник ответил бы 304 «не
    изменилось» на страницу, которую никогда не качали, и цель закрылась бы
    успехом без единого 200.
    """

    store = _store(tmp_path)
    old_url = "https://www.fotmob.com/_next/data/build-1/players/10.json"
    new_url = "https://www.fotmob.com/_next/data/build-2/players/10.json"
    body = b'{"pageProps":{"data":{"id":10}}}'
    store.store(
        canonicalize_target(old_url),
        body,
        fetched_at="2026-08-18T12:00:00+00:00",
        etag='"player-10-v7"',
        last_modified="Mon, 18 Aug 2026 12:00:00 GMT",
    )

    transport, session = _transport([FakeResponse(304)], raw_store=store)
    result = transport.fetch_json(new_url)

    # Валидаторы прежнего адреса на новый не уехали...
    assert session.calls[0][1]["headers"] == {}
    # ...а 304 без собственного сырья не закрывает цель успехом.
    assert result.outcome == FetchOutcome.TERMINAL_FAILURE
    assert result.http_status == 304
    assert not result.cache_hit
    assert result.body is None
    assert "304 without a valid raw body" in result.error

    # Контроль: у прежнего адреса механизм валидаторов работает — иначе первая
    # половина теста была бы зелёной по пустой причине.
    same_url_transport, same_url_session = _transport(
        [FakeResponse(304)], raw_store=store
    )
    replay = same_url_transport.fetch_json(old_url)
    assert same_url_session.calls[0][1]["headers"] == {
        "If-None-Match": '"player-10-v7"',
        "If-Modified-Since": "Mon, 18 Aug 2026 12:00:00 GMT",
    }
    assert replay.outcome == FetchOutcome.NOT_MODIFIED
    assert replay.body == body


@pytest.mark.parametrize("value", ["Infinity", "-Infinity", "NaN"])
def test_parse_retry_after_ignores_non_finite_values(value):
    now = datetime(2026, 8, 18, 12, tzinfo=timezone.utc)
    assert _parse_retry_after(value, now) is None
    transport, _session = _transport([], backoff_base=2)
    assert transport._retry_delay(2, value) == 4.0


@pytest.mark.parametrize("value", ["Infinity", "-Infinity", "NaN"])
def test_retry_after_duration_ignores_non_finite_values(value):
    assert FotMobTransport._retry_after_duration(value) is None


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("2.5", 2.5),
        ("0", 0.0),
        ("-3", 0.0),
        ("Tue, 18 Aug 2026 12:00:03 GMT", 3.0),
        ("Tue, 18 Aug 2026 11:59:59 GMT", 0.0),
    ],
)
def test_parse_retry_after_preserves_finite_values_and_http_dates(value, expected):
    now = datetime(2026, 8, 18, 12, tzinfo=timezone.utc)
    assert _parse_retry_after(value, now) == expected


def test_retry_after_retryable_statuses_then_success_are_counted(monkeypatch):
    import scrapers.fotmob.transport as module
    class Clock(datetime):
        current = datetime(2026, 10, 26, tzinfo=timezone.utc)
        @classmethod
        def now(cls, tz=None):
            return cls.current
    monkeypatch.setattr(module, "datetime", Clock)
    delays = []
    session = FakeSession(
        [
            FakeResponse(429, b"rate", {"Retry-After": "3"}),
            FakeResponse(503, b"busy"),
            FakeResponse(200, b'{"ok":true}'),
        ]
    )
    def sleep(seconds):
        delays.append(seconds)
        Clock.current += timedelta(seconds=seconds)
    transport = FotMobTransport(
        session=session,
        max_attempts=4,
        sleep_fn=sleep,
        jitter_fn=lambda _low, _high: 0.0,
    )

    result = transport.fetch_json("allLeagues")

    assert result.outcome == FetchOutcome.SUCCESS
    assert result.attempts == 3 and result.retries == 2
    assert delays == [3.0, 2.0]
    assert result.direct_bytes == len(b"rate") + len(b"busy") + len(b'{"ok":true}')
    stats = transport.snapshot_stats()
    assert stats.attempts == 3 and stats.retries == 2
    assert stats.status_counts == {"429": 1, "503": 1, "200": 1}


def test_exhausted_429_preserves_final_retry_after_for_caller():
    transport, _session = _transport(
        [FakeResponse(429, b"rate", {"Retry-After": "7200"})],
        max_attempts=1,
    )

    result = transport.fetch_json("leagues", {"id": 47})

    assert result.outcome == FetchOutcome.RETRYABLE_FAILURE
    assert result.retry_after == timedelta(hours=2)


def test_exhausted_retryable_response_replays_valid_stale_cache(tmp_path):
    store = _store(tmp_path)
    target = canonicalize_target("leagues", {"id": 42, "season": "2025/2026"})
    body = b'{"details":{"name":"Champions League"}}'
    store.store(target, body, etag='"ucl-v1"')
    transport, _ = _transport(
        [FakeResponse(503, b"down"), FakeResponse(503, b"still down")],
        raw_store=store,
        max_attempts=2,
    )

    result = transport.fetch_json(
        "leagues",
        {"season": "2025/2026", "id": 42},
    )

    assert result.outcome == FetchOutcome.STALE_REPLAY
    assert result.ok and result.cache_hit and result.stale
    assert not result.terminal
    assert result.http_status == 503
    assert result.json_data["details"]["name"] == "Champions League"
    assert result.attempts == 2 and result.retries == 1
    assert "retryable HTTP 503" in result.error
    stats = transport.snapshot_stats()
    assert stats.stale_replays == stats.cache_hits == 1


@pytest.mark.parametrize("status", [204, 404])
def test_terminal_not_available_never_replays_old_cache(tmp_path, status):
    store = _store(tmp_path)
    target = canonicalize_target("playerData", {"id": 999})
    store.store(target, b'{"old":true}', etag='"old"')
    transport, session = _transport(
        [FakeResponse(status, b"not found")],
        raw_store=store,
        max_attempts=4,
    )

    result = transport.fetch_json("playerData", {"id": 999})

    assert result.outcome == FetchOutcome.NOT_AVAILABLE
    assert result.terminal and not result.cache_hit and not result.stale
    assert result.json_data is None and result.body is None
    assert result.attempts == 1 and result.retries == 0
    assert len(session.calls) == 1


def test_null_json_body_is_terminal_not_available(tmp_path):
    # FotMob answers 200 with a literal ``null`` body for dead catalog
    # entries (e.g. placeholder/promo competitions). That carries no data
    # for any parser and must degrade like a 204/404, not crash downstream
    # into a false schema_drift.
    transport, session = _transport(
        [FakeResponse(200, b"null")],
        raw_store=_store(tmp_path),
    )

    result = transport.fetch_json("leagues", {"id": 285})

    assert result.outcome == FetchOutcome.NOT_AVAILABLE
    assert result.terminal and not result.ok
    assert result.json_data is None and result.body is None
    assert "null JSON body" in result.error
    assert len(session.calls) == 1


def test_revalidated_null_cache_stays_not_available(tmp_path):
    store = _store(tmp_path)
    target = canonicalize_target("leagues", {"id": 285})
    store.store(target, b"null", etag='"dead-v1"')
    transport, _session = _transport(
        [FakeResponse(304, b"", {"ETag": '"dead-v1"'})],
        raw_store=store,
    )

    result = transport.fetch_json("leagues", {"id": 285})

    assert result.outcome == FetchOutcome.NOT_AVAILABLE
    assert result.terminal and not result.ok and not result.cache_hit
    assert result.json_data is None and result.body is None


def test_stale_replay_of_null_cache_preserves_stale_provenance(tmp_path):
    store = _store(tmp_path)
    target = canonicalize_target("leagues", {"id": 285})
    store.store(target, b"null", etag='"dead-v1"')
    transport, _session = _transport(
        [FakeResponse(503, b"down"), FakeResponse(503, b"still down")],
        raw_store=store,
        max_attempts=2,
    )

    result = transport.fetch_json("leagues", {"id": 285})

    assert result.outcome == FetchOutcome.NOT_AVAILABLE
    assert not result.terminal and not result.ok
    assert result.cache_hit and result.stale
    assert result.http_status == 503
    assert result.json_data is None and result.body is None


def test_terminal_status_is_not_retried_and_retryable_can_disable_stale(tmp_path):
    store = _store(tmp_path)
    target = canonicalize_target("leagues", {"id": 289})
    store.store(target, b'{"name":"AFCON"}')
    terminal, terminal_session = _transport(
        [FakeResponse(403, b"forbidden"), FakeResponse(200, b"{}")],
        raw_store=store,
        max_attempts=4,
    )
    result = terminal.fetch_json("leagues", {"id": 289})
    assert result.outcome == FetchOutcome.TERMINAL_FAILURE
    assert result.terminal and result.attempts == 1
    assert len(terminal_session.calls) == 1

    retryable, _ = _transport(
        [FakeResponse(500, b"broken")],
        raw_store=store,
        max_attempts=1,
    )
    result = retryable.fetch_json(
        "leagues",
        {"id": 289},
        allow_stale_on_error=False,
    )
    assert result.outcome == FetchOutcome.RETRYABLE_FAILURE
    assert not result.terminal and not result.cache_hit


def test_network_errors_retry_and_stale_age_can_reject_replay(tmp_path):
    store = _store(tmp_path)
    target = canonicalize_target("leagues", {"id": 63})
    old = (datetime.now(timezone.utc) - timedelta(hours=2)).isoformat()
    store.store(target, b'{"name":"RPL"}', fetched_at=old)
    error = requests.ConnectionError("offline")
    transport, _ = _transport(
        [error, requests.Timeout("still offline")],
        raw_store=store,
        max_attempts=2,
        max_stale_seconds=60,
    )

    result = transport.fetch_json("leagues", {"id": 63})

    assert result.outcome == FetchOutcome.RETRYABLE_FAILURE
    assert result.attempts == 2 and result.retries == 1
    assert result.direct_bytes == 0
    assert transport.snapshot_stats().status_counts == {"exception": 2}


def test_invalid_fresh_json_uses_cache_but_corrupt_cache_is_not_replayed(tmp_path):
    store = _store(tmp_path)
    target = canonicalize_target("leagues", {"id": 47})
    body = b'{"valid":true}'
    record = store.store(target, body)
    transport, _ = _transport(
        [FakeResponse(200, b"not-json")],
        raw_store=store,
        max_attempts=1,
    )
    result = transport.fetch_json("leagues", {"id": 47})
    assert result.outcome == FetchOutcome.STALE_REPLAY
    assert result.body == body
    assert "invalid JSON response" in result.error

    store._write_bytes(record.blob_key, b"corrupt")
    transport, session = _transport(
        [FakeResponse(503, b"down")],
        raw_store=store,
        max_attempts=1,
    )
    result = transport.fetch_json("leagues", {"id": 47})
    assert result.outcome == FetchOutcome.RETRYABLE_FAILURE
    assert not result.cache_hit
    assert "retryable HTTP 503" in result.error
    assert session.calls[0][1]["headers"] == {}


def test_offline_replay_and_thread_safe_aggregate_stats(tmp_path):
    store = _store(tmp_path)
    target = canonicalize_target("allLeagues")
    store.store(target, b'{"count":555}')
    replay = FotMobTransport(store).replay_json("allLeagues")
    assert replay.outcome == FetchOutcome.SUCCESS
    assert replay.cache_hit and replay.attempts == 0 and replay.direct_bytes == 0

    count = 32
    responses = [FakeResponse(200, b'{"ok":true}') for _ in range(count)]
    transport, _ = _transport(responses, max_attempts=1)
    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(
            pool.map(lambda _: transport.fetch_json("allLeagues"), range(count))
        )
    assert all(result.outcome == FetchOutcome.SUCCESS for result in results)
    stats = transport.snapshot_stats()
    assert stats.logical_targets == count
    assert stats.attempts == count
    assert stats.status_counts == {"200": count}
    assert stats.outcome_counts == {"success": count}
    assert stats.decoded_bytes == count * len(b'{"ok":true}')


def test_offline_player_replay_uses_recorded_target_key_not_current_build(tmp_path):
    store = _store(tmp_path)
    historical = canonicalize_target(
        "https://www.fotmob.com/_next/data/build-from-original-run/players/10.json"
    )
    body = b'{"pageProps":{"data":{"id":10,"name":"Ten"}}}'
    stored = store.store(historical, body)
    transport = FotMobTransport(store)

    replay = transport.replay_target_key(historical.target_key)

    assert replay.outcome == FetchOutcome.SUCCESS
    assert replay.url == historical.canonical_url
    assert replay.target_key == historical.target_key
    assert replay.content_hash == stored.content_hash
    assert replay.body == body
    assert replay.cache_hit and replay.attempts == 0
    assert replay.direct_bytes == replay.proxy_bytes == 0
    missing = transport.replay_target_key("a" * 64)
    assert missing.outcome == FetchOutcome.TERMINAL_FAILURE
    assert "target-key replay failed" in missing.error


def test_cached_alias_replays_exact_selected_season_without_network(tmp_path):
    store = _store(tmp_path)
    selected = canonicalize_target("leagues", {"id": 47})
    exact = canonicalize_target("leagues", {"id": 47, "season": "2025/2026"})
    body = b'{"details":{"selectedSeason":"2025/2026"}}'
    store.store(selected, body)
    transport = FotMobTransport(store)

    transport.alias_cached_json(selected.canonical_url, exact.canonical_url)
    replay = transport.replay_json(exact.canonical_url)

    assert replay.ok and replay.cache_hit
    assert replay.attempts == replay.direct_bytes == replay.proxy_bytes == 0
    assert replay.body == body


def test_document_fetch_reuses_direct_only_accounting_without_json_validation():
    html = b'<script id="__NEXT_DATA__">{"buildId":"build-123"}</script>'
    encoded = gzip.compress(html, mtime=0)
    transport, session = _transport(
        [FakeResponse(200, encoded, {"Content-Encoding": "gzip"})]
    )

    result = transport.fetch_document()

    assert result.ok and result.body == html and result.json_data is None
    assert result.direct_bytes == len(encoded) and result.proxy_bytes == 0
    assert session.trust_env is False and session.proxies == {}
    stats = transport.snapshot_stats()
    assert stats.logical_targets == stats.attempts == 1
    assert stats.direct_bytes == len(encoded)
    assert stats.decoded_bytes == len(html)


@pytest.mark.parametrize("document", [False, True])
@pytest.mark.parametrize("status", [429, 503])
def test_long_retry_after_defers_without_early_retry_and_blocks_second_client(document, status):
    from scrapers.fotmob.shared_rate_limiter import CompositeRateLimiter, RefundableRateLimiter
    from tests.unit.scrapers.test_fotmob_shared_rate_limiter import _limiter
    shared, connection = _limiter(rows=[(3.0,)] * 8)
    def client(responses):
        local = RefundableRateLimiter(max_requests=60, window_seconds=60, burst_size=4)
        return _transport(responses, rate_limiter=CompositeRateLimiter(local, shared), max_retry_delay=60)
    first, session = client([FakeResponse(status, b"busy", {"Retry-After": "7200"}), FakeResponse(200, b'{}')])
    fetch = first.fetch_document if document else first.fetch_json
    result = fetch("https://www.fotmob.com/")
    assert result.outcome == FetchOutcome.RETRYABLE_FAILURE
    assert result.retry_after == timedelta(hours=2)
    assert result.blocked_until is not None
    assert len(session.calls) == 1
    second_shared = type(shared)("ignored", connection=connection)
    second, other_session = client([FakeResponse(200, b'{}')])
    second.rate_limiter.shared = second_shared
    other = second.fetch_json("allLeagues")
    assert other.attempts == 0 and other.stop_reason == "retry_after"
    assert not other_session.calls


def test_three_distinct_403_stop_wave_and_shared_client():
    from scrapers.fotmob.shared_rate_limiter import CompositeRateLimiter, RefundableRateLimiter
    from tests.unit.scrapers.test_fotmob_shared_rate_limiter import _limiter
    shared, connection = _limiter(rows=[(3.0,)] * 10)
    transport, session = _transport([FakeResponse(403)] * 4)
    transport.rate_limiter = CompositeRateLimiter(
        RefundableRateLimiter(max_requests=600, window_seconds=60, burst_size=10), shared)
    transport.fetch_json("leagues", {"id": 1})
    transport.fetch_json("leagues", {"id": 1})
    transport.fetch_document("https://www.fotmob.com/")
    assert transport.stop_reason is None
    transport.fetch_json("leagues", {"id": 2})
    blocked = transport.fetch_json("leagues", {"id": 3})
    assert blocked.stop_reason == "ban" and blocked.attempts == 0
    assert timedelta(minutes=14) < blocked.retry_after <= timedelta(minutes=15)
    assert len(session.calls) == 4
    other, session2 = _transport([FakeResponse(200, b'{}')])
    other.rate_limiter = CompositeRateLimiter(
        RefundableRateLimiter(max_requests=60, window_seconds=60, burst_size=4),
        type(shared)("ignored", connection=connection))
    assert other.fetch_document().stop_reason == "ban"
    assert session2.calls == []


@pytest.mark.parametrize("reason", ["retry_after", "ban"])
@pytest.mark.parametrize("document", [False, True])
def test_failed_pause_write_is_republished_after_reconnect(reason, document):
    import psycopg2
    from scrapers.fotmob.shared_rate_limiter import CompositeRateLimiter, RefundableRateLimiter
    from tests.unit.scrapers.test_fotmob_shared_rate_limiter import _limiter

    shared, broken = _limiter(rows=[(3.0,)])
    recovered_shared, recovered = _limiter(rows=[(3.0,)])
    first, first_session = _transport([FakeResponse(200, b'{}')])
    second, second_session = _transport([FakeResponse(200, b'{}')])
    for transport, limiter in [(first, shared), (second, recovered_shared)]:
        transport.rate_limiter = CompositeRateLimiter(
            RefundableRateLimiter(max_requests=60, window_seconds=60, burst_size=4),
            limiter,
        )

    def unavailable():
        raise psycopg2.OperationalError("metadb unavailable")

    broken.broken = True
    shared._connect = unavailable
    with pytest.raises(psycopg2.OperationalError):
        first._pause(7200, reason)
    until = first.blocked_until
    assert shared._connection is None
    assert recovered.pause is None

    shared._connect = lambda: recovered
    fetch = first.fetch_document if document else first.fetch_json
    assert fetch("https://www.fotmob.com/").stop_reason == reason
    assert recovered.pause == (until, reason)
    other = second.fetch_json("allLeagues")
    assert other.stop_reason == reason and other.blocked_until == until
    assert other.attempts == 0
    assert first_session.calls == second_session.calls == []


def test_non_403_response_resets_ban_series():
    transport, session = _transport([FakeResponse(s, b'{}') for s in [403, 403, 404, 403, 403, 200]])
    for target in range(6):
        transport.fetch_json("leagues", {"id": target})
    assert transport.stop_reason is None
    assert len(session.calls) == 6


@pytest.mark.parametrize("document", [False, True])
def test_expired_pause_still_requires_rate_limit_admission(monkeypatch, document):
    transport, session = _transport([FakeResponse(200, b'{}')])
    class Limiter:
        calls = 0
        def acquire(self, **kwargs):
            self.calls += 1
            return True
    limiter = Limiter()
    transport.rate_limiter = limiter
    # Pause is seen inside acquire, and expires before the next loop.
    states = iter([None, (datetime.now(timezone.utc), "retry_after"), None, None, None])
    monkeypatch.setattr(transport, "_pause_state", lambda: next(states, None))
    fetch = transport.fetch_document if document else transport.fetch_json
    assert fetch("https://www.fotmob.com/").ok
    assert len(session.calls) == limiter.calls == 1


@pytest.mark.parametrize("status", [200, 404])
def test_non_403_headers_reset_series_even_when_body_read_fails(status):
    class BrokenBody:
        def read(self, **kwargs):
            raise requests.ConnectionError("body interrupted")
    response = FakeResponse(status)
    response.raw = BrokenBody()
    transport, session = _transport([FakeResponse(403), FakeResponse(403), response, FakeResponse(403)], max_attempts=1)
    for target in range(4):
        transport.fetch_json("leagues", {"id": target})
    assert transport.stop_reason is None
    assert transport.snapshot_stats().attempts == 4
    assert len(session.calls) == 4


MAS_PARAMS = MasParams(
    foo="production:0123456789abcdef0123456789abcdef01234567",
    build_time="1796135052330",
    secret="0123456789abcdef" * 4,
)
MAS_PARAMS_NEXT = MasParams(
    foo="production:abcdef0123456789abcdef0123456789abcdef",
    build_time="1796200000000",
    secret="f" * 64,
)
MAS_HOMEPAGE = (
    b'<script src="https://static.fotmob.com/_next/static/chunks/pages/'
    b'_app-0123456789abcdef.js" defer="" crossorigin="anonymous"></script>'
)
# The deployed chunk with made-up constants, in the client's minified shape.
MAS_BUNDLE = (
    b'r.headers["x-mas"]=((e,t=new Date(Date.now()))=>{let r,n={url:e,code:t.getTime(),'
    b'foo:"production:0123456789abcdef0123456789abcdef01234567",buildTime:"1796135052330"},'
    b'o=u(`${JSON.stringify(n)}0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef`);'
    b"return r=JSON.stringify({body:n,signature:o}),btoa(r)})(t)"
)


class MasLoader:
    """Outcomes are consumed in order; the last one repeats."""

    def __init__(self, *outcomes):
        self.outcomes = list(outcomes)
        self.calls = 0

    def __call__(self):
        self.calls += 1
        outcome = self.outcomes.pop(0) if len(self.outcomes) > 1 else self.outcomes[0]
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


def _rejected(reason, date=None):
    headers = {"x-mas-rejected": reason}
    if date is not None:
        headers["Date"] = date
    return FakeResponse(401, b"", headers=headers)


def _signed_transport(responses, loader, **kwargs):
    session = FakeSession(responses)
    transport = FotMobTransport(
        session=session,
        request_signer=MasRequestSigner(load_params=loader),
        sleep_fn=lambda _delay: None,
        jitter_fn=lambda _low, _high: 0.0,
        **kwargs,
    )
    return transport, session


def _mas_header(session, index):
    return session.calls[index][1]["headers"].get("x-mas")


def _mas_body(session, index):
    return json.loads(base64.b64decode(_mas_header(session, index)))["body"]


def test_signed_requests_carry_the_web_client_signature_with_the_wire_url():
    transport, session = _signed_transport(
        [FakeResponse(200, b'{"ok": true}')], MasLoader(MAS_PARAMS)
    )
    result = transport.fetch_json("leagues", {"season": "2025/2026", "id": 47})
    assert result.outcome is FetchOutcome.SUCCESS
    ((url, kwargs),) = session.calls
    assert url == "https://www.fotmob.com/api/data/leagues?id=47&season=2025%2F2026"
    body = json.loads(base64.b64decode(kwargs["headers"]["x-mas"]))["body"]
    assert body["url"] == "/api/data/leagues?id=47&season=2025%2F2026"
    assert (body["foo"], body["buildTime"]) == (MAS_PARAMS.foo, MAS_PARAMS.build_time)
    assert abs(body["code"] - time.time() * 1000) < 60_000
    stats = transport.snapshot_stats()
    assert (stats.mas_signed, stats.mas_rejections) == (1, {})
    assert stats.mas_discovery_failures == 0 and stats.mas_last_error is None


def test_requests_outside_the_signed_scope_are_sent_unchanged():
    loader = MasLoader(MAS_PARAMS)
    transport, session = _signed_transport(
        [FakeResponse(200, b"{}"), FakeResponse(200, b"{}")], loader
    )
    transport.fetch_json("https://data.fotmob.com/stats/47/season/2025/goals.json")
    transport.fetch_json("https://www.fotmob.com/api/data/leagues?user=47")
    assert [_mas_header(session, index) for index in range(2)] == [None, None]
    assert loader.calls == 0
    assert transport.snapshot_stats().mas_signed == 0


def test_stale_build_rejection_is_retried_once_with_reloaded_constants():
    loader = MasLoader(MAS_PARAMS, MAS_PARAMS_NEXT)
    transport, session = _signed_transport(
        [_rejected("build-too-old"), FakeResponse(200, b'{"ok": true}')], loader
    )
    result = transport.fetch_json("allLeagues")
    assert (result.outcome, result.attempts) == (FetchOutcome.SUCCESS, 2)
    assert loader.calls == 2
    assert [_mas_body(session, index)["foo"] for index in range(2)] == [
        MAS_PARAMS.foo,
        MAS_PARAMS_NEXT.foo,
    ]
    stats = transport.snapshot_stats()
    assert stats.status_counts == {"401": 1, "200": 1}
    assert (stats.mas_signed, stats.mas_rejections) == (2, {"build-too-old": 1})


@pytest.mark.parametrize("reason", ["build-too-old", "bad-signature"])
def test_repeated_rejection_ends_terminal_with_its_reason(reason):
    loader = MasLoader(MAS_PARAMS, MAS_PARAMS_NEXT)
    transport, session = _signed_transport([_rejected(reason), _rejected(reason)], loader)
    result = transport.fetch_json("allLeagues")
    assert result.outcome is FetchOutcome.TERMINAL_FAILURE and result.terminal
    assert result.http_status == 401
    assert result.error == f"FotMob returned terminal HTTP 401 (x-mas-rejected: {reason})"
    assert len(session.calls) == 2
    assert transport.snapshot_stats().mas_rejections == {reason: 2}


def test_rejection_without_new_constants_is_not_retried():
    loader = MasLoader(MAS_PARAMS)
    transport, session = _signed_transport([_rejected("build-too-old")], loader)
    result = transport.fetch_json("allLeagues")
    assert result.outcome is FetchOutcome.TERMINAL_FAILURE
    assert result.error == "FotMob returned terminal HTTP 401 (x-mas-rejected: build-too-old)"
    assert len(session.calls) == 1
    assert loader.calls == 2


def test_signature_retry_respects_the_attempt_limit():
    loader = MasLoader(MAS_PARAMS, MAS_PARAMS_NEXT)
    transport, session = _signed_transport([_rejected("build-too-old")], loader, max_attempts=1)
    result = transport.fetch_json("allLeagues")
    assert result.outcome is FetchOutcome.TERMINAL_FAILURE
    assert result.error == "FotMob returned terminal HTTP 401 (x-mas-rejected: build-too-old)"
    assert len(session.calls) == 1
    assert loader.calls == 1


def test_expired_code_is_retried_on_the_server_clock():
    loader = MasLoader(MAS_PARAMS)
    ahead = format_datetime(datetime.now(timezone.utc) + timedelta(hours=2), usegmt=True)
    transport, session = _signed_transport(
        [_rejected("code-expired", ahead), FakeResponse(200, b"{}")], loader
    )
    assert transport.fetch_json("allLeagues").outcome is FetchOutcome.SUCCESS
    first, second = (_mas_body(session, index)["code"] for index in range(2))
    assert second - first >= (timedelta(hours=2).total_seconds() - 1) * 1000
    assert loader.calls == 1
    assert transport.snapshot_stats().mas_rejections == {"code-expired": 1}


def test_unreadable_client_documents_leave_requests_unsigned_and_explain_the_401():
    failure = MasSourceError("/: HTTP 503: FotMob returned retryable HTTP 503")
    transport, session = _signed_transport([_rejected("missing")], MasLoader(failure))
    result = transport.fetch_json("allLeagues")
    assert result.outcome is FetchOutcome.TERMINAL_FAILURE
    assert result.error == "FotMob returned terminal HTTP 401 (x-mas-rejected: missing)"
    assert _mas_header(session, 0) is None
    assert len(session.calls) == 1
    stats = transport.snapshot_stats()
    assert (stats.mas_signed, stats.mas_rejections) == (0, {"missing": 1})
    assert stats.mas_discovery_failures == 1
    assert stats.mas_last_error == "MasSourceError: /: HTTP 503: FotMob returned retryable HTTP 503"


def test_unsigned_transport_keeps_the_plain_terminal_401():
    transport, session = _transport([_rejected("missing")])
    result = transport.fetch_json("allLeagues")
    assert result.error == "FotMob returned terminal HTTP 401"
    assert _mas_header(session, 0) is None
    stats = transport.snapshot_stats()
    assert (stats.mas_signed, stats.mas_rejections) == (0, {})


def test_enabled_signature_reads_constants_from_the_two_live_documents(tmp_path):
    session = FakeSession([
        FakeResponse(200, MAS_HOMEPAGE),
        FakeResponse(200, MAS_BUNDLE),
        FakeResponse(200, b'{"ok": true}'),
    ])
    transport = FotMobTransport(
        _store(tmp_path),
        session=session,
        sleep_fn=lambda _delay: None,
        jitter_fn=lambda _low, _high: 0.0,
    )
    transport.enable_request_signature()

    result = transport.fetch_json("allLeagues")

    assert result.outcome is FetchOutcome.SUCCESS
    assert [url for url, _kwargs in session.calls] == [
        "https://www.fotmob.com/",
        "https://www.fotmob.com/_next/static/chunks/pages/_app-0123456789abcdef.js",
        "https://www.fotmob.com/api/data/allLeagues",
    ]
    assert [_mas_header(session, index) for index in (0, 1)] == [None, None]
    assert _mas_body(session, 2)["foo"] == MAS_PARAMS.foo
    stats = transport.snapshot_stats()
    assert (stats.attempts, stats.status_counts) == (3, {"200": 3})
    assert stats.mas_discovery_failures == 0 and stats.mas_last_error is None
    # Discovery must not disturb the worker's per-target attempt accounting.
    assert transport.thread_attempt_stats()["attempts"] == 1


def test_failed_document_discovery_is_reported_with_the_rejection(tmp_path):
    session = FakeSession([FakeResponse(404), _rejected("missing")])
    transport = FotMobTransport(
        _store(tmp_path),
        session=session,
        max_attempts=1,
        sleep_fn=lambda _delay: None,
        jitter_fn=lambda _low, _high: 0.0,
    )
    transport.enable_request_signature()

    result = transport.fetch_json("allLeagues")

    assert result.error == "FotMob returned terminal HTTP 401 (x-mas-rejected: missing)"
    assert [url for url, _kwargs in session.calls] == [
        "https://www.fotmob.com/",
        "https://www.fotmob.com/api/data/allLeagues",
    ]
    stats = transport.snapshot_stats()
    assert stats.status_counts == {"404": 1, "401": 1}
    assert stats.mas_discovery_failures == 1
    assert stats.mas_last_error == "MasSourceError: /: HTTP 404: FotMob returned 404"


def test_no_signature_is_counted_for_a_request_that_is_not_sent():
    transport, session = _signed_transport([], MasLoader(MAS_PARAMS))
    transport._pause(60, "retry_after")

    result = transport.fetch_json("allLeagues")

    assert result.stop_reason == "retry_after"
    assert session.calls == []
    stats = transport.snapshot_stats()
    assert (stats.mas_signed, stats.attempts) == (0, 0)


def test_session_level_query_parameters_are_cleared_before_signing():
    session = requests.Session()
    session.params["v"] = "1"
    FotMobTransport(session=session)
    assert session.params == {}


def test_shared_pause_publishes_outside_guard_lock():
    from types import SimpleNamespace

    locked_during_publish = []

    class SharedGuard:
        def pause(self, _until, _reason):
            locked_during_publish.append(transport._guard_lock.locked())

        def pause_state(self):
            return None

    limiter = SimpleNamespace(acquire=lambda timeout=None: True, shared=SharedGuard())
    transport = FotMobTransport(rate_limiter=limiter)
    transport._pause(30, "retry_after")
    assert locked_during_publish == [False]
    assert transport._pause_pending is False
    transport.close()


def test_decode_wire_body_bounds_gzip_and_deflate_bombs_and_pools_thread_sessions(
    monkeypatch,
):
    import zlib
    import scrapers.fotmob.transport as transport_mod

    monkeypatch.setattr(transport_mod, "MAX_DECOMPRESSED_WIRE_BYTES", 64)
    gz_bomb = gzip.compress(b"X" * 256)
    zlib_bomb = zlib.compress(b"Y" * 256)
    raw_deflate_bomb = zlib.compressobj(wbits=-zlib.MAX_WBITS)
    raw_deflate_bytes = raw_deflate_bomb.compress(b"Z" * 256) + raw_deflate_bomb.flush()

    for encoding, payload in (
        ("gzip", gz_bomb),
        ("deflate", zlib_bomb),
        ("deflate", raw_deflate_bytes),
    ):
        with pytest.raises(ValueError, match="exceeds limit"):
            transport_mod._decode_wire_body(payload, encoding)

    # Truncated deflate stream fails closed with zlib.error instead of returning partial bytes.
    truncated_zlib = zlib.compress(b'{"ok":true}')[:-3]
    with pytest.raises(zlib.error):
        transport_mod._decode_wire_body(truncated_zlib, "deflate")

    # Owned transport checks out up to N concurrent requests.Session instances,
    # reuses them across repeated ThreadPoolExecutors without unbounded growth,
    # and closes every owned session on transport.close().
    closed_ids: list[int] = []
    real_close = requests.Session.close
    monkeypatch.setattr(
        requests.Session,
        "close",
        lambda self: (closed_ids.append(id(self)), real_close(self))[1],
    )
    t = FotMobTransport()

    for _round in range(3):
        barrier = threading.Barrier(3)

        def checkout_session_id() -> int:
            s, gen = t._acquire_session()
            try:
                barrier.wait(timeout=5.0)
                return id(s)
            finally:
                t._release_session(s, gen)

        with ThreadPoolExecutor(max_workers=3) as pool:
            worker_ids = list(pool.map(lambda _: checkout_session_id(), range(3)))
        assert len(set(worker_ids)) == 3

    assert len(t._owned_sessions) == 3
    all_owned_ids = {id(s) for s in t._owned_sessions}
    t.close()
    assert all_owned_ids.issubset(set(closed_ids))
    assert t._owned_sessions == []
    assert t._idle_sessions == []


# -- Turnstile pass (#2689) -------------------------------------------------- #


def _refused():
    """The edge's answer on 2026-12-15: 27 bytes, no Retry-After, no validators."""
    from tests.unit.scrapers.test_fotmob_turnstile_pass import REJECTION

    return FakeResponse(403, REJECTION, headers={"Content-Type": "application/json"})


def _pass_transport(responses, tmp_path, *outcomes, **kwargs):
    """A transport whose pass provider runs the given solver outcomes."""
    from scrapers.fotmob.turnstile_pass import TurnstilePassProvider
    from tests.unit.scrapers.test_fotmob_turnstile_pass import Solver

    solver = Solver(*outcomes)
    provider = TurnstilePassProvider(tmp_path / "pass.json", solve=solver)
    transport = FotMobTransport(
        session=FakeSession(responses),
        sleep_fn=lambda _delay: None,
        jitter_fn=lambda _low, _high: 0.0,
        **kwargs,
    )
    transport.enable_turnstile_pass(provider)
    return transport, solver, provider


def _cookies(session):
    return [kwargs["headers"].get("Cookie") for _url, kwargs in session.calls]


def test_valid_pass_rides_every_json_request_and_no_document(tmp_path):
    from tests.unit.scrapers.test_fotmob_turnstile_pass import issued_pass

    stored = issued_pass()
    transport, solver, provider = _pass_transport(
        [FakeResponse(200, b'{"ok": true}'), FakeResponse(200, b"<html></html>")],
        tmp_path,
        stored,
    )
    provider.refresh(None)

    assert transport.fetch_json("leagues", {"id": 47}).outcome is FetchOutcome.SUCCESS
    assert transport.fetch_document("https://www.fotmob.com/").outcome is FetchOutcome.SUCCESS

    assert _cookies(transport.session) == [stored.cookie_header, None]
    # The stored pass is sent as it is; the browser did not run for these.
    assert solver.calls == 1


def test_pass_and_signature_are_sent_together(tmp_path):
    from tests.unit.scrapers.test_fotmob_turnstile_pass import issued_pass

    stored = issued_pass()
    solver = MasLoader(MAS_PARAMS)
    transport, _solver, provider = _pass_transport(
        [FakeResponse(200, b'{"ok": true}')], tmp_path, stored
    )
    transport.request_signer = MasRequestSigner(load_params=solver)
    provider.refresh(None)

    assert transport.fetch_json("allLeagues").outcome is FetchOutcome.SUCCESS

    ((url, kwargs),) = transport.session.calls
    assert kwargs["headers"]["Cookie"] == stored.cookie_header
    assert json.loads(base64.b64decode(kwargs["headers"]["x-mas"]))["body"]["url"] == (
        "/api/data/allLeagues"
    )


def test_refused_pass_is_replaced_once_and_the_request_retried(tmp_path):
    from tests.unit.scrapers.test_fotmob_turnstile_pass import issued_pass

    old = issued_pass("a", issued=datetime.now(timezone.utc) - timedelta(hours=2))
    new = issued_pass("b")
    transport, solver, provider = _pass_transport(
        [_refused(), FakeResponse(200, b'{"ok": true}')], tmp_path, old, new
    )
    provider.refresh(None)

    result = transport.fetch_json("leagues", {"id": 47})

    assert (result.outcome, result.attempts) == (FetchOutcome.SUCCESS, 2)
    assert _cookies(transport.session) == [old.cookie_header, new.cookie_header]
    assert solver.calls == 2
    stats = transport.snapshot_stats()
    assert stats.status_counts == {"403": 1, "200": 1}
    assert (
        stats.turnstile_rejections,
        stats.turnstile_refreshes,
        stats.turnstile_refresh_failures,
    ) == (1, 1, 0)
    assert (stats.turnstile_last_error, transport.stop_reason) == (None, None)


def test_second_refusal_after_a_replacement_ends_the_request(tmp_path):
    from tests.unit.scrapers.test_fotmob_turnstile_pass import issued_pass

    old = issued_pass("a", issued=datetime.now(timezone.utc) - timedelta(hours=2))
    new = issued_pass("b")
    transport, solver, provider = _pass_transport(
        [_refused(), _refused()], tmp_path, old, new
    )
    provider.refresh(None)

    result = transport.fetch_json("leagues", {"id": 1})

    assert (result.outcome, result.http_status, result.attempts) == (
        FetchOutcome.TERMINAL_FAILURE,
        403,
        2,
    )
    assert result.error == "FotMob returned terminal HTTP 403"
    # The replaced pass was refused too: no second browser for the same target.
    assert solver.calls == 2
    assert transport.stop_reason is None
    stats = transport.snapshot_stats()
    assert (
        stats.turnstile_rejections,
        stats.turnstile_refreshes,
        stats.turnstile_refresh_failures,
    ) == (2, 1, 0)


def test_unreplaceable_pass_keeps_the_ban_series(tmp_path):
    from scrapers.fotmob.turnstile_pass import TurnstileSolveError

    transport, solver, provider = _pass_transport(
        [_refused() for _ in range(3)], tmp_path, TurnstileSolveError("timeout")
    )

    for target in range(3):
        result = transport.fetch_json("leagues", {"id": target})

    assert (result.stop_reason, result.attempts) == ("ban", 1)
    assert _cookies(transport.session) == [None, None, None]
    # The browser ran once; its backoff held it back for the next two targets.
    assert solver.calls == 1
    stats = transport.snapshot_stats()
    assert (
        stats.turnstile_rejections,
        stats.turnstile_refreshes,
        stats.turnstile_refresh_failures,
    ) == (3, 0, 3)
    # The reason, and when the browser may run again (#3012).
    assert stats.turnstile_last_error.startswith("timeout; next attempt after ")


def test_other_403_is_a_ban_signal_even_with_a_pass(tmp_path):
    from tests.unit.scrapers.test_fotmob_turnstile_pass import issued_pass

    transport, solver, provider = _pass_transport(
        [FakeResponse(403) for _ in range(3)], tmp_path, issued_pass()
    )
    provider.refresh(None)

    for target in range(3):
        result = transport.fetch_json("leagues", {"id": target})

    assert result.stop_reason == "ban"
    assert solver.calls == 1
    stats = transport.snapshot_stats()
    assert (
        stats.turnstile_rejections,
        stats.turnstile_refreshes,
        stats.turnstile_refresh_failures,
    ) == (0, 0, 0)


def test_304_parses_json_once_and_avoids_gzip_recompression(tmp_path, monkeypatch):
    store = _store(tmp_path)
    target = canonicalize_target("leagues", {"id": 47})
    body = b'{"details":{"id":47}}'
    initial = store.store(
        target,
        body,
        fetched_at="2026-12-20T10:00:00+00:00",
        validated_at="2026-12-20T10:00:00+00:00",
        etag='"v1"',
        last_modified="Sun, 20 Dec 2026 10:00:00 GMT",
        source_encoded_bytes=15,
    )

    monkeypatch.setattr(
        gzip,
        "compress",
        lambda *_a, **_kw: (_ for _ in ()).throw(AssertionError("unexpected gzip.compress on 304")),
    )
    json_calls = 0
    real_json_loads = json.loads

    def counting_loads(value, *args, **kwargs):
        nonlocal json_calls
        if value == body:
            json_calls += 1
        return real_json_loads(value, *args, **kwargs)

    monkeypatch.setattr(json, "loads", counting_loads)
    transport, session = _transport(
        [FakeResponse(304, headers={"ETag": '"v2"'})],
        raw_store=store,
        max_attempts=1,
    )

    result = transport.fetch_json("leagues", {"id": 47})

    assert result.outcome == FetchOutcome.NOT_MODIFIED
    assert result.json_data == {"details": {"id": 47}}
    assert result.etag == '"v2"'
    assert result.fetched_at == initial.fetched_at
    assert result.validated_at != initial.validated_at
    assert json_calls == 1
    assert session.calls[0][1]["headers"]["If-None-Match"] == '"v1"'
    reloaded_body, reloaded_record = store.load(target)
    assert reloaded_body == body
    assert reloaded_record.etag == '"v2"'
    assert reloaded_record.validated_at == result.validated_at


def test_unreadable_403_body_still_counts_towards_the_ban_series(tmp_path):
    class BrokenBody:
        def read(self, **kwargs):
            raise requests.ConnectionError("body interrupted")

    unreadable = FakeResponse(403)
    unreadable.raw = BrokenBody()
    transport, _solver, _provider = _pass_transport(
        [unreadable, _refused(), _refused()], tmp_path, max_attempts=1
    )

    results = [transport.fetch_json("leagues", {"id": target}) for target in range(3)]

    assert [result.outcome for result in results] == [
        FetchOutcome.RETRYABLE_FAILURE,
        FetchOutcome.TERMINAL_FAILURE,
        FetchOutcome.TERMINAL_FAILURE,
    ]
    assert results[-1].stop_reason == "ban"


def test_refused_pass_is_not_replaced_without_an_attempt_left(tmp_path):
    from tests.unit.scrapers.test_fotmob_turnstile_pass import issued_pass

    transport, solver, provider = _pass_transport(
        [_refused()], tmp_path, issued_pass(), max_attempts=1
    )

    result = transport.fetch_json("leagues", {"id": 1})

    assert (result.outcome, result.http_status) == (FetchOutcome.TERMINAL_FAILURE, 403)
    assert solver.calls == 0


def test_transport_without_a_pass_provider_reads_the_refusal_as_any_403():
    transport, session = _transport([_refused() for _ in range(3)])

    for target in range(3):
        result = transport.fetch_json("leagues", {"id": target})

    assert result.stop_reason == "ban"
    assert _cookies(session) == [None, None, None]
    stats = transport.snapshot_stats()
    assert (
        stats.turnstile_rejections,
        stats.turnstile_refreshes,
        stats.turnstile_refresh_failures,
    ) == (0, 0, 0)


def test_304_parses_json_once_and_avoids_gzip_recompression(tmp_path, monkeypatch):
    store = _store(tmp_path)
    target = canonicalize_target("leagues", {"id": 47})
    body = b'{"details":{"id":47}}'
    initial = store.store(
        target,
        body,
        fetched_at="2026-12-20T10:00:00+00:00",
        validated_at="2026-12-20T10:00:00+00:00",
        etag='"v1"',
        last_modified="Sun, 20 Dec 2026 10:00:00 GMT",
        source_encoded_bytes=15,
    )

    monkeypatch.setattr(
        gzip,
        "compress",
        lambda *_a, **_kw: (_ for _ in ()).throw(AssertionError("unexpected gzip.compress on 304")),
    )
    json_calls = 0
    real_json_loads = json.loads

    def counting_loads(value, *args, **kwargs):
        nonlocal json_calls
        if value == body:
            json_calls += 1
        return real_json_loads(value, *args, **kwargs)

    monkeypatch.setattr(json, "loads", counting_loads)
    transport, session = _transport(
        [FakeResponse(304, headers={"ETag": '"v2"'})],
        raw_store=store,
        max_attempts=1,
    )

    result = transport.fetch_json("leagues", {"id": 47})

    assert result.outcome == FetchOutcome.NOT_MODIFIED
    assert result.json_data == {"details": {"id": 47}}
    assert result.etag == '"v2"'
    assert result.fetched_at == initial.fetched_at
    assert result.validated_at != initial.validated_at
    assert json_calls == 1
    assert session.calls[0][1]["headers"]["If-None-Match"] == '"v1"'
    reloaded_body, reloaded_record = store.load(target)
    assert reloaded_body == body
    assert reloaded_record.etag == '"v2"'
    assert reloaded_record.validated_at == result.validated_at
