"""FBref chromium warm-up (#2877): screen reading, relay, cookie hand-off."""

from __future__ import annotations

import asyncio
import gzip
import hashlib
import shutil
import socket
import sqlite3
import subprocess
import threading
from pathlib import Path

import pytest

from scrapers.fbref import chromium_warmup as cw
from scrapers.fbref.fetcher import FBrefFetcher

FIXTURES = Path(__file__).resolve().parents[2] / "fixtures" / "fbref" / "chromium_warmup"


def _real_frame(name: str, width: int, height: int) -> cw.Frame:
    data = gzip.decompress((FIXTURES / name).read_bytes())
    assert len(data) == width * height * 4
    return cw.Frame(width, height, 0, 0, data)


def _blank(width: int = 640, height: int = 560) -> bytearray:
    return bytearray(b"\xf8\xf8\xf8\x00" * (width * height))


def _paint(data: bytearray, width: int, x0: int, y0: int, x1: int, y1: int, value: int) -> None:
    for y in range(y0, y1):
        for x in range(x0, x1):
            at = (y * width + x) * 4
            data[at:at + 3] = bytes((value, value, value))


# -- the screen ------------------------------------------------------------- #
def test_real_challenge_frame_finds_the_checkbox_not_the_heading():
    frame = _real_frame("challenge_frame_640x560.bgrx.gz", 640, 560)

    assert cw.checkbox_center(frame) == (213, 476)
    assert cw.site_logo_visible(frame) is False


def test_real_passed_frame_shows_the_logo_and_no_checkbox():
    frame = _real_frame("passed_frame_1280x700.bgrx.gz", 1280, 700)

    assert cw.checkbox_center(frame) is None
    assert cw.site_logo_visible(frame) is True


def test_thin_outline_is_a_checkbox_and_a_bold_ring_is_not():
    width = 640
    thin = _blank()
    # 24 px square, 2 px outline, white inside.
    _paint(thin, width, 300, 300, 324, 302, 70)
    _paint(thin, width, 300, 322, 324, 324, 70)
    _paint(thin, width, 300, 300, 302, 324, 70)
    _paint(thin, width, 322, 300, 324, 324, 70)
    assert cw.checkbox_center(cw.Frame(width, 560, 0, 0, bytes(thin))) == (311, 311)

    bold = _blank()
    # Same size, 7 px strokes: a bold heading glyph.
    _paint(bold, width, 300, 300, 324, 307, 70)
    _paint(bold, width, 300, 317, 324, 324, 70)
    _paint(bold, width, 300, 300, 307, 324, 70)
    _paint(bold, width, 317, 300, 324, 324, 70)
    assert cw.checkbox_center(cw.Frame(width, 560, 0, 0, bytes(bold))) is None


def test_profile_selects_chromium_only_when_named_first():
    assert cw.chromium_warmup_requested("chromium") is True
    assert cw.chromium_warmup_requested(" chromium , native") is True
    assert cw.chromium_warmup_requested("native,chromium") is False
    assert cw.chromium_warmup_requested("") is False
    assert cw.chromium_warmup_requested(None) is False


# -- the solve loop --------------------------------------------------------- #
class _Browser:
    def poll(self):
        return None


class _Screen:
    def __init__(self, frames):
        self.frames = list(frames)
        self.clicks = []

    def grab(self):
        return self.frames.pop(0) if len(self.frames) > 1 else self.frames[0]

    def click(self, x, y):
        self.clicks.append((x, y))


@pytest.fixture
def fast(monkeypatch):
    monkeypatch.setattr(cw, "CHROMIUM_POLL_S", 0.0)
    monkeypatch.setattr(cw, "CHROMIUM_WIDGET_SETTLE_S", 0.0)
    monkeypatch.setattr(cw, "CHROMIUM_COOKIE_WAIT_S", 0.0)
    monkeypatch.setattr(cw, "CHROMIUM_SOLVE_TIMEOUT_S", 5.0)


def _solver(frames):
    transport = cw.ChromiumWarmupTransport(geoip=False)
    transport._browser = _Browser()
    transport._screen = _Screen(frames)
    transport._cookie_file = "/nonexistent/Cookies"
    return transport


def test_solve_clicks_the_settled_checkbox_once_and_passes(fast):
    challenge = _real_frame("challenge_frame_640x560.bgrx.gz", 640, 560)
    passed = _real_frame("passed_frame_1280x700.bgrx.gz", 1280, 700)
    transport = _solver([challenge, challenge, passed, passed, passed])

    assert transport._solve() is True
    assert transport._screen.clicks == [(213, 476)]
    assert transport._last_challenge_seen is True
    assert transport._last_looped is False


def test_solve_reports_a_loop_when_the_checkbox_returns_after_the_click(fast):
    challenge = _real_frame("challenge_frame_640x560.bgrx.gz", 640, 560)
    gone = cw.Frame(640, 560, 0, 0, bytes(_blank()))
    transport = _solver([challenge, challenge, gone, challenge])

    assert transport._solve() is False
    assert transport._last_looped is True
    assert transport._last_solve_failure == "cloudflare"


def test_solve_stops_when_the_browser_exits(fast):
    transport = _solver([cw.Frame(640, 560, 0, 0, bytes(_blank()))])
    transport._browser.poll = lambda: 0

    assert transport._solve() is False
    assert transport._last_solve_failure == "browser_exited"


def test_relay_caps_are_what_the_earlier_attempts_left():
    transport = cw.ChromiumWarmupTransport(
        geoip=False, max_network_bytes=1000, max_network_requests=10)
    transport._bytes_total = 600
    transport._unobserved_reserved_bytes = 300
    transport._network_requests_started = 7
    assert transport._remaining_budget() == (100, 3)

    transport._bytes_total = 700
    with pytest.raises(RuntimeError):
        transport._remaining_budget()
    assert transport._byte_budget_exhausted is True

    spent = cw.ChromiumWarmupTransport(geoip=False, max_network_requests=2)
    spent._network_requests_started = 2
    with pytest.raises(RuntimeError):
        spent._remaining_budget()
    assert spent._request_budget_exhausted is True

    assert cw.ChromiumWarmupTransport(geoip=False)._remaining_budget() == (None, None)


def test_fetch_without_the_pass_cookie_fails_without_a_paid_rotation(monkeypatch):
    transport = cw.ChromiumWarmupTransport(geoip=False, max_proxy_rotations=3)
    starts = []
    monkeypatch.setattr(transport, "_start", lambda: starts.append(1))
    monkeypatch.setattr(transport, "_solve", lambda: True)
    monkeypatch.setattr(transport, "_stop", lambda: None)

    assert transport.fetch("https://fbref.com/en/") is None
    assert starts == [1]
    assert transport.cf_challenges_passed == 0

    def stop_with_cookie():
        transport._cookies = {"cf_clearance": "c"}

    monkeypatch.setattr(transport, "_stop", stop_with_cookie)
    assert transport.fetch("https://fbref.com/en/") == "chromium-warmup-ok"
    assert transport.cf_challenges_passed == 1


# -- the hand-off ----------------------------------------------------------- #
SIGNATURES = {
    "user-agent": "Mozilla/5.0 (X11; Linux x86_64) Chrome/143.0.0.0 Safari/537.36",
    "accept": "text/html",
    "accept-language": "en-US,en;q=0.9",
    "sec-ch-ua": '"Chromium";v="143", "Not A(Brand";v="24"',
    "sec-ch-ua-mobile": "?0",
    "sec-ch-ua-platform": '"Linux"',
}


def test_clearance_needs_the_pass_cookie_and_client_hints():
    transport = cw.ChromiumWarmupTransport(geoip=False)
    transport._signatures = dict(SIGNATURES)
    transport._cookies = {"__cf_bm": "b"}
    assert transport.get_clearance() is None

    transport._cookies = {"__cf_bm": "b", "cf_clearance": "c"}
    clearance = transport.get_clearance()
    assert clearance["cookies"] == {"__cf_bm": "b", "cf_clearance": "c"}
    assert clearance["impersonate"] == cw.CHROMIUM_IMPERSONATE
    assert clearance["user_agent"] == SIGNATURES["user-agent"]

    transport._signatures.pop("sec-ch-ua")
    assert transport.get_clearance() is None


@pytest.mark.skipif(shutil.which("openssl") is None, reason="needs openssl")
def test_cookie_file_is_decrypted_like_chromium_basic_store(tmp_path):
    def encrypt(value: str) -> bytes:
        plain = hashlib.sha256(b".fbref.com").digest() + value.encode()
        out = subprocess.run(
            ["openssl", "enc", "-e", "-aes-128-cbc", "-K", cw.chromium_cookie_key(), "-iv", "20" * 16],
            input=plain, capture_output=True, check=True)
        return b"v10" + out.stdout

    path = tmp_path / "Cookies"
    db = sqlite3.connect(path)
    db.execute("CREATE TABLE cookies (host_key TEXT, name TEXT, encrypted_value BLOB)")
    db.execute("INSERT INTO cookies VALUES ('.fbref.com', 'cf_clearance', ?)", (encrypt("pass-123"),))
    db.execute("INSERT INTO cookies VALUES ('.fbref.com', 'plain', ?)", (b"not-encrypted",))
    db.commit()
    db.close()

    assert cw.cookie_present(str(path), "cf_clearance") is True
    assert cw.cookie_present(str(path), "missing") is False
    assert cw.read_cookie_file(str(path)) == {"cf_clearance": "pass-123"}
    assert cw.read_cookie_file(str(tmp_path / "absent")) == {}


def test_fetcher_builds_the_chromium_transport_from_the_profile(monkeypatch):
    monkeypatch.setenv(cw.firefox.WARMUP_LAUNCH_PROFILE_ENV, "chromium")
    fetcher = FBrefFetcher.__new__(FBrefFetcher)
    fetcher._max_browser_requests = 160
    fetcher._max_browser_bytes = 64 * 1024 * 1024
    fetcher._lease_client = None
    fetcher._next_proxy = lambda: None

    assert isinstance(fetcher._create_transport(), cw.ChromiumWarmupTransport)

    monkeypatch.setenv(cw.firefox.WARMUP_LAUNCH_PROFILE_ENV, "native")
    assert not isinstance(fetcher._create_transport(), cw.ChromiumWarmupTransport)


class _FakeSession:
    def __init__(self, **kwargs):
        self.kwargs = kwargs
        self.headers = {}
        self.cookies = _FakeCookies()

    def close(self):
        pass


class _FakeCookies(dict):
    def set(self, name, value, **_kwargs):
        self[name] = value


@pytest.fixture
def fake_curl(monkeypatch):
    import sys
    import types

    requests_module = types.ModuleType("curl_cffi.requests")
    requests_module.Session = _FakeSession
    package = types.ModuleType("curl_cffi")
    package.requests = requests_module
    monkeypatch.setitem(sys.modules, "curl_cffi", package)
    monkeypatch.setitem(sys.modules, "curl_cffi.requests", requests_module)


def test_fast_path_session_carries_chromium_fingerprint_and_hints(fake_curl):
    session = FBrefFetcher._create_http_session({
        "cookies": {"cf_clearance": "c"},
        "user_agent": SIGNATURES["user-agent"],
        "browser_headers": dict(SIGNATURES),
        "impersonate": cw.CHROMIUM_IMPERSONATE,
    })
    try:
        headers = {name.lower(): value for name, value in session.headers.items()}
        assert headers["user-agent"] == SIGNATURES["user-agent"]
        for name in cw.CLIENT_HINT_HEADERS:
            assert headers[name] == SIGNATURES[name]
        assert session.kwargs["impersonate"] == cw.CHROMIUM_IMPERSONATE
    finally:
        session.close()


def test_firefox_fast_path_session_has_no_client_hints(fake_curl):
    session = FBrefFetcher._create_http_session({
        "cookies": {"cf_clearance": "c"},
        "user_agent": "Mozilla/5.0 (X11; Linux x86_64; rv:152.0) Gecko/20100101 Firefox/152.0",
        "browser_headers": {"accept": "text/html"},
    })
    try:
        headers = {name.lower() for name in session.headers}
        assert not headers & set(cw.CLIENT_HINT_HEADERS)
        assert session.kwargs["impersonate"] != cw.CHROMIUM_IMPERSONATE
    finally:
        session.close()


# -- the relay -------------------------------------------------------------- #
class _FakeProxy:
    """Upstream proxy: records the CONNECT head, then echoes the tunnel."""

    def __init__(self):
        self.heads = []
        self.sock = socket.socket()
        self.sock.bind(("127.0.0.1", 0))
        self.sock.listen(8)
        self.port = self.sock.getsockname()[1]
        threading.Thread(target=self._serve, daemon=True).start()

    def _serve(self):
        while True:
            try:
                conn, _ = self.sock.accept()
            except OSError:
                return
            threading.Thread(target=self._one, args=(conn,), daemon=True).start()

    def _one(self, conn):
        head = b""
        while b"\r\n\r\n" not in head:
            chunk = conn.recv(4096)
            if not chunk:
                return
            head += chunk
        self.heads.append(head.decode("latin-1"))
        conn.sendall(b"HTTP/1.1 200 Connection established\r\n\r\n")
        while True:
            data = conn.recv(65536)
            if not data:
                break
            conn.sendall(data)
        conn.close()

    def close(self):
        self.sock.close()


def _tunnel(port: int, head: bytes, payload: bytes = b"") -> bytes:
    with socket.create_connection(("127.0.0.1", port), timeout=5) as conn:
        conn.sendall(head)
        reply = conn.recv(4096)
        if payload and reply.startswith(b"HTTP/1.1 200"):
            conn.sendall(payload)
            got = b""
            while len(got) < len(payload):
                chunk = conn.recv(65536)
                if not chunk:
                    break
                got += chunk
            return reply + got
        return reply


@pytest.fixture
def proxy():
    upstream = _FakeProxy()
    yield upstream
    upstream.close()


def _relay(proxy, **kwargs):
    relay = cw.ConnectRelay(
        proxy={"server": f"http://127.0.0.1:{proxy.port}", "username": "lease", "password": "secret"},
        **kwargs)
    return relay, relay.start()


def test_relay_adds_the_lease_authorization_and_counts_bytes(proxy):
    relay, port = _relay(proxy)
    try:
        reply = _tunnel(port, b"CONNECT fbref.com:443 HTTP/1.1\r\nHost: fbref.com:443\r\n\r\n", b"x" * 1000)
        assert reply.startswith(b"HTTP/1.1 200")
        assert reply.endswith(b"x" * 1000)
        assert "Proxy-Authorization: Basic bGVhc2U6c2VjcmV0" in proxy.heads[0]
        assert proxy.heads[0].startswith("CONNECT fbref.com:443 ")
        assert relay.tunnels == 1
    finally:
        relay.stop()
    assert relay.bytes_downloaded == 1000
    assert relay.take()[:2] == (1000, 1)


def test_relay_refuses_other_hosts_and_plain_requests(proxy):
    relay, port = _relay(proxy)
    try:
        assert _tunnel(port, b"CONNECT www.google.com:443 HTTP/1.1\r\n\r\n").startswith(b"HTTP/1.1 403")
        assert _tunnel(port, b"GET http://fbref.com/ HTTP/1.1\r\n\r\n").startswith(b"HTTP/1.1 405")
        assert relay.blocked == 2
        assert proxy.heads == []
    finally:
        relay.stop()


def test_relay_tunnel_cap_refuses_the_next_tunnel(proxy):
    relay, port = _relay(proxy, max_tunnels=1)
    try:
        assert _tunnel(port, b"CONNECT fbref.com:443 HTTP/1.1\r\n\r\n", b"a").startswith(b"HTTP/1.1 200")
        # The cap fails the relay closed: the next tunnel gets no 200.
        assert not _tunnel(port, b"CONNECT fbref.com:443 HTTP/1.1\r\n\r\n").startswith(b"HTTP/1.1 200")
        assert relay.failure == "request_budget_exhausted"
        assert len(proxy.heads) == 1
    finally:
        relay.stop()


def test_relay_byte_cap_cuts_the_tunnel(proxy):
    relay, port = _relay(proxy, max_bytes=500)
    try:
        reply = _tunnel(port, b"CONNECT fbref.com:443 HTTP/1.1\r\n\r\n", b"y" * 2000)
        assert not reply.endswith(b"y" * 2000)
        assert relay.failure == "byte_budget_exhausted"
    finally:
        relay.stop()


def test_relay_failed_dial_returns_its_tunnel_reservation():
    relay = cw.ConnectRelay(proxy={"server": "http://127.0.0.1:1", "username": "lease", "password": "s"})
    port = relay.start()
    try:
        assert _tunnel(port, b"CONNECT fbref.com:443 HTTP/1.1\r\n\r\n").startswith(b"HTTP/1.1 502")
        assert relay.tunnels == 0
        assert relay.upstream_failures == 1
    finally:
        relay.stop()


def test_relay_needs_full_proxy_credentials_for_authorization():
    assert cw._proxy_authorization({"server": "http://p:1", "username": "u"}) is None
    assert cw._proxy_authorization({}) is None
