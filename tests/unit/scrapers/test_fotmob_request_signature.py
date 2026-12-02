import base64
import json
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from email.utils import format_datetime

import pytest

from scrapers.fotmob.request_signature import (
    MAS_MAX_AGE_SECONDS,
    MAS_MIN_REFRESH_SECONDS,
    MasParams,
    MasRequestSigner,
    MasSourceError,
    app_chunk_path,
    build_mas_signature,
    mas_applies,
    params_from_bundle,
    relative_request_url,
)


SECRET = "0123456789abcdef" * 4
FOO = "production:0123456789abcdef0123456789abcdef01234567"
BUILD_TIME = "1796135052330"
PARAMS = MasParams(foo=FOO, build_time=BUILD_TIME, secret=SECRET)
OTHER = MasParams(
    foo="production:abcdef0123456789abcdef0123456789abcdef",
    build_time="1796200000000",
    secret="f" * 64,
)

# The deployed chunk with made-up constants, in the client's minified shape.
BUNDLE = (
    'let f=0,g=new Set(["build-too-old","bad-signature"]);'
    'r.headers["x-mas"]=((e,t=new Date(Date.now()+f))=>{let r,n={url:e,code:t.getTime(),'
    f'foo:"{FOO}",buildTime:"{BUILD_TIME}"}},'
    "o=u(`${JSON.stringify(n)}" + SECRET + "`);"
    "return r=JSON.stringify({body:n,signature:o}),btoa(r)})(t)"
)
HOMEPAGE = (
    '<script src="https://static.fotmob.com/_next/static/chunks/pages/'
    '_app-0123456789abcdef.js" defer="" crossorigin="anonymous"></script>'
)


class Clock:
    def __init__(self, now_ms=1_796_185_746_000):
        self.now_ms = now_ms

    def __call__(self):
        return self.now_ms

    def advance(self, seconds):
        self.now_ms += int(seconds * 1000)

    def date_header(self, offset_ms=0):
        moment = datetime.fromtimestamp((self.now_ms + offset_ms) / 1000, tz=timezone.utc)
        return format_datetime(moment, usegmt=True)


class Loader:
    """``outcomes`` are consumed in order; the last one repeats."""

    def __init__(self, *outcomes):
        self.outcomes = list(outcomes)
        self.calls = 0
        self.lock = threading.Lock()

    def __call__(self):
        with self.lock:
            self.calls += 1
            outcome = self.outcomes.pop(0) if len(self.outcomes) > 1 else self.outcomes[0]
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


def _signer(loader, clock, **kwargs):
    return MasRequestSigner(load_params=loader, now_ms=clock, **kwargs)


def _body(header):
    return json.loads(base64.b64decode(header))["body"]


def test_signature_matches_recorded_vector():
    signed = build_mas_signature(
        "/api/data/leagues?id=47&season=2025%2F2026", PARAMS, code_ms=1_796_185_746_289
    )
    assert signed.header == (
        "eyJib2R5Ijp7InVybCI6Ii9hcGkvZGF0YS9sZWFndWVzP2lkPTQ3JnNlYXNvbj0yMDI1JTJGMjAyNiIs"
        "ImNvZGUiOjE3OTYxODU3NDYyODksImZvbyI6InByb2R1Y3Rpb246MDEyMzQ1Njc4OWFiY2RlZjAxMjM0"
        "NTY3ODlhYmNkZWYwMTIzNDU2NyIsImJ1aWxkVGltZSI6IjE3OTYxMzUwNTIzMzAifSwic2lnbmF0dXJl"
        "IjoiMzdGN0JEMjU1QjdDMDE1NzVGRDIwOUJEMDcxREU0OUEifQ=="
    )
    assert signed.params is PARAMS
    unpacked = json.loads(base64.b64decode(signed.header))
    assert list(unpacked) == ["body", "signature"]
    assert list(unpacked["body"]) == ["url", "code", "foo", "buildTime"]
    assert unpacked["body"]["code"] == 1_796_185_746_289
    assert unpacked["signature"] == "37F7BD255B7C01575FD209BD071DE49A"


def test_params_from_bundle_requires_one_version_and_one_secret():
    assert params_from_bundle(BUNDLE) == PARAMS
    assert params_from_bundle(BUNDLE + BUNDLE) == PARAMS

    for broken, message in (
        ("console.log('nothing here')", "versions=0 secrets=0"),
        (BUNDLE + "x=u(`${JSON.stringify(n)}" + "a" * 64 + "}`)", "versions=1 secrets=2"),
        (BUNDLE.replace('foo:"production:', 'bar:"production:'), "versions=0 secrets=1"),
    ):
        with pytest.raises(MasSourceError, match=message):
            params_from_bundle(broken)


@pytest.mark.parametrize(
    "html,expected",
    [
        (HOMEPAGE, "/_next/static/chunks/pages/_app-0123456789abcdef.js"),
        (
            '<script src="/_next/static/chunks/pages/_app-0123456789abcdef.js"></script>',
            "/_next/static/chunks/pages/_app-0123456789abcdef.js",
        ),
        (
            '<link href="https://cdn.example.com/_next/static/chunks/pages/_app-deadbeef.js">'
            '<script defer src="//www.fotmob.com/_next/static/chunks/pages/_app-0123456789abcdef.js">',
            "/_next/static/chunks/pages/_app-0123456789abcdef.js",
        ),
        ("<html><body>No scripts</body></html>", None),
        (
            '<script src="https://cdn.example.com/_next/static/chunks/pages/_app-0123456789abcdef.js">',
            None,
        ),
        (HOMEPAGE + HOMEPAGE.replace("0123456789abcdef", "fedcba9876543210"), None),
    ],
)
def test_app_chunk_path_accepts_exactly_one_known_host(html, expected):
    if expected is None:
        with pytest.raises(MasSourceError):
            app_chunk_path(html)
    else:
        assert app_chunk_path(html) == expected


@pytest.mark.parametrize(
    "url,expected",
    [
        ("https://www.fotmob.com/api/data/allLeagues", True),
        ("https://www.fotmob.com/api/data/leagues?id=47&season=2025%2F2026", True),
        ("https://www.fotmob.com/", False),
        ("https://www.fotmob.com/_next/data/build.json", False),
        ("https://www.fotmob.com/api/data/leagues?user=47", False),
        ("https://www.fotmob.com/api/data/leagues?user=", False),
        ("https://data.fotmob.com/stats/47/season/2025/goals.json", False),
    ],
)
def test_mas_applies_mirrors_the_web_client(url, expected):
    assert mas_applies(url) is expected


def test_relative_request_url_keeps_the_wire_percent_encoding():
    assert (
        relative_request_url("https://www.fotmob.com/api/data/leagues?id=47&season=2025%2F2026")
        == "/api/data/leagues?id=47&season=2025%2F2026"
    )
    # ``requests`` decodes unreserved escapes before sending; the signed value
    # follows the same normalisation as the request line.
    assert relative_request_url("https://www.fotmob.com/api/data/a%7Eb?x=%41") == "/api/data/a~b?x=A"
    assert relative_request_url("/api/data/x") == "/api/data/x"


def test_signer_stays_unsigned_until_the_documents_are_readable():
    clock = Clock()
    loader = Loader(MasSourceError("homepage: HTTP 503"))
    signer = _signer(loader, clock)

    assert [signer.sign("/api/data/x") for _ in range(5)] == [None] * 5
    assert (loader.calls, signer.failures) == (1, 1)
    assert signer.last_error == "MasSourceError: homepage: HTTP 503"

    clock.advance(MAS_MIN_REFRESH_SECONDS - 1)
    assert signer.sign("/api/data/x") is None
    assert loader.calls == 1

    loader.outcomes = [PARAMS]
    clock.advance(2)
    assert _body(signer.sign("/api/data/x").header) == {
        "url": "/api/data/x",
        "code": clock.now_ms,
        "foo": FOO,
        "buildTime": BUILD_TIME,
    }
    assert (loader.calls, signer.failures) == (2, 1)


def test_signer_reloads_once_after_a_stale_build_rejection():
    clock = Clock()
    loader = Loader(PARAMS, OTHER)
    signer = _signer(loader, clock)
    signed = signer.sign("/api/data/x")

    assert signer.rejection_is_retryable("build-too-old", signed) is True
    assert loader.calls == 2
    assert signer.sign("/api/data/x").params is OTHER
    assert signer.rejection_is_retryable("bad-signature", signed) is True


def test_signer_does_not_redownload_unchanged_documents_for_every_target():
    clock = Clock()
    loader = Loader(PARAMS)
    signer = _signer(loader, clock)
    signed = signer.sign("/api/data/x")
    assert loader.calls == 1

    for reason in ("build-too-old", "bad-signature"):
        assert signer.rejection_is_retryable(reason, signed) is False
    assert loader.calls == 2
    assert signer.sign("/api/data/x").params is PARAMS

    clock.advance(MAS_MIN_REFRESH_SECONDS)
    assert signer.rejection_is_retryable("bad-signature", signed) is False
    assert loader.calls == 3


def test_signer_repeats_only_an_unsigned_request_reported_missing():
    clock = Clock()
    loader = Loader(PARAMS)
    signer = _signer(loader, clock)

    assert signer.rejection_is_retryable("missing", None) is True
    assert signer.rejection_is_retryable("missing", signer.sign("/api/data/x")) is False
    assert signer.rejection_is_retryable("missing", None, clock.date_header()) is True
    assert loader.calls == 1


def test_signer_re_syncs_the_request_clock_from_the_server_date():
    clock = Clock()
    signer = _signer(Loader(PARAMS), clock)

    assert signer.rejection_is_retryable("code-expired", None, "not a date") is False
    assert signer.rejection_is_retryable("code-expired", None, None) is False
    # Half of the ``Date`` header's resolution is not a detectable skew.
    assert signer.rejection_is_retryable("code-expired", None, clock.date_header(500)) is False

    assert signer.rejection_is_retryable("code-expired", None, clock.date_header(2 * 60 * 60 * 1000)) is True
    assert _body(signer.sign("/api/data/x").header)["code"] == clock.now_ms + 2 * 60 * 60 * 1000
    # The same skew cannot be fixed by a third attempt.
    assert signer.rejection_is_retryable("code-expired", None, clock.date_header(2 * 60 * 60 * 1000)) is False

    assert signer.rejection_is_retryable("code-expired", None, clock.date_header()) is True
    assert _body(signer.sign("/api/data/x").header)["code"] == clock.now_ms


def test_signer_ignores_unknown_rejection_reasons():
    signer = _signer(Loader(PARAMS), Clock())
    assert signer.rejection_is_retryable("turnstile", None) is False


def test_signer_refreshes_parameters_after_max_age():
    clock = Clock()
    loader = Loader(PARAMS, OTHER)
    signer = _signer(loader, clock)
    assert signer.sign("/api/data/x").params is PARAMS

    clock.advance(MAS_MAX_AGE_SECONDS - 1)
    assert signer.sign("/api/data/x").params is PARAMS
    assert loader.calls == 1

    clock.advance(2)
    assert signer.sign("/api/data/x").params is OTHER
    assert loader.calls == 2


def test_signer_loads_once_for_concurrent_workers():
    clock = Clock()
    started = threading.Event()
    release = threading.Event()
    calls = []

    def slow_load():
        calls.append(1)
        started.set()
        assert release.wait(5)
        return PARAMS

    signer = _signer(slow_load, clock)
    with ThreadPoolExecutor(max_workers=8) as pool:
        futures = [pool.submit(signer.sign, f"/api/data/{index}") for index in range(8)]
        assert started.wait(5)
        release.set()
        results = [future.result(timeout=10) for future in futures]

    assert calls == [1]
    assert [_body(result.header)["url"] for result in results] == [
        f"/api/data/{index}" for index in range(8)
    ]
