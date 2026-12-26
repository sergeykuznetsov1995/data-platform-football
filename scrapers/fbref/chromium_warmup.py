"""FBref warm-up without an automation protocol: Chromium as a plain program.

Since 22.12.2026 Cloudflare's challenge on FBref loops for any browser that an
automation protocol is attached to, on every exit (#2842): 0 of 6 paid attempts
for Camoufox under Playwright, the same for Chromium under Playwright. The same
Chromium started as an ordinary program, with real software graphics and no
protocol, passes the challenge with one click from the operating system's
input, and its cookies carry the fast HTTP path through (#2877).

So nothing here talks to the browser. The page is read from the screen, the
checkbox is clicked through the X server, the cookies come from the browser's
own cookie file once it has closed, and the request signatures come from one
request the browser makes to a local echo page. Chromium cannot carry proxy
credentials, so it talks to a local CONNECT relay that adds the lease's
authorization; the relay is also where the warm-up's bytes and tunnels are
counted and cut when a cap is passed.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import logging
import os
import shutil
import sqlite3
import subprocess
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Callable, Dict, FrozenSet, NamedTuple, Optional
from urllib.parse import urlsplit

from scrapers.fbref import camoufox_fetch as firefox
from scrapers.fbref.camoufox_fetch import (
    FBREF_CAMOUFOX_GEOIP_DATABASE_PATH,
    GEOIP_BYTE_RESERVATION_BYTES,
    GEOIP_REQUEST_RESERVATION,
    GeoIPTransportError,
    NativeInputScreen,
    _exit_country,
    _exit_identity_hash,
    _proxy_url_with_credentials,
    resolve_geoip_without_redirects,
)

logger = logging.getLogger(__name__)

# The warm-up engine is chosen by the same profile name the DAG already
# carries (``dag_run.conf["camoufox_profile"]``); every other name or none
# stays with the Camoufox transport.
CHROMIUM_PROFILE = "chromium"

CHROMIUM_EXECUTABLE = "/usr/bin/chromium"
# Chromium of the image is 143; this is curl_cffi's nearest TLS fingerprint.
CHROMIUM_IMPERSONATE = "chrome142"
CHROMIUM_WINDOW = (1280, 800)
CHROMIUM_SCREEN = (1920, 1080)
# The browser may reach the site and its challenge, nothing else.
WARMUP_ALLOWED_HOSTS = frozenset({"fbref.com", "challenges.cloudflare.com"})
WARMUP_BOOTSTRAP_HOST = "fbref.com"
PASS_COOKIE = "cf_clearance"
COOKIE_DOMAIN_SUFFIX = "fbref.com"

CHROMIUM_SOLVE_TIMEOUT_S = 75.0
CHROMIUM_POLL_S = 1.5
CHROMIUM_WIDGET_SETTLE_S = 3.0
CHROMIUM_CLICK_ATTEMPTS = 2
# Chromium keeps a new cookie in memory for up to 30 s before its file shows it.
CHROMIUM_COOKIE_WAIT_S = 40.0
CHROMIUM_STOP_TIMEOUT_S = 15.0
SIGNATURE_TIMEOUT_S = 20.0
RELAY_START_TIMEOUT_S = 10.0
# Screen area read on every poll: the browser window and nothing below it.
_SCAN_REGION = (0, 0, CHROMIUM_WINDOW[0], CHROMIUM_WINDOW[1] - 100)
# The checkbox is a dark square outline of about 24 px with a white centre.
CHECKBOX_SIZE = 24
_CHECKBOX_INK = 420          # r+g+b below this is the outline
_CHECKBOX_PAPER = 690        # r+g+b above this is the white inside
# The site's logo is the pass signal: dark green, and the interstitial has
# no green at all (measured 0 against 1037 four seconds after the click).
_LOGO_REGION = (4, 60, 1260, 700)
_LOGO_GREEN = 300

_SIGNATURE_HEADERS = (
    "user-agent", "accept", "accept-language", "accept-encoding",
    "sec-ch-ua", "sec-ch-ua-mobile", "sec-ch-ua-platform",
)
# Header names that only a Chromium hand-off carries; the Firefox one has none.
CLIENT_HINT_HEADERS = ("sec-ch-ua", "sec-ch-ua-mobile", "sec-ch-ua-platform")

# The image has no setuid sandbox helper and the host keeps unprivileged
# user namespaces from the container, so Chromium will not start sandboxed.
CHROMIUM_ARGS = (
    "--no-sandbox",
    "--disable-gpu-sandbox",
    "--no-first-run",
    "--no-default-browser-check",
    "--password-store=basic",
    "--use-angle=gl",
    "--ignore-gpu-blocklist",
    "--disable-dev-shm-usage",
    "--disable-features=TranslateUI",
)


def chromium_warmup_requested(raw: object) -> bool:
    """True when the warm-up profile names ``chromium`` first."""

    names = [name.strip() for name in str(raw or "").split(",") if name.strip()]
    return bool(names) and names[0] == CHROMIUM_PROFILE


# --------------------------------------------------------------------------- #
#  The local CONNECT relay                                                    #
# --------------------------------------------------------------------------- #
class ConnectRelay:
    """A local HTTP CONNECT relay for the warm-up browser.

    The browser talks to it on ``127.0.0.1``; the relay opens each tunnel
    directly or through the lease proxy, adding the proxy's authorization.
    Bytes and tunnels are counted here, and a cap that is passed closes every
    tunnel and refuses the next one: nothing above the cap reaches the wire.
    """

    REQUEST_HEAD_LIMIT = 65536

    def __init__(
        self,
        *,
        proxy: Optional[dict] = None,
        max_bytes: Optional[int] = None,
        max_tunnels: Optional[int] = None,
        allowed_hosts: FrozenSet[str] = WARMUP_ALLOWED_HOSTS,
    ) -> None:
        self._proxy = dict(proxy or {})
        self._authorization = _proxy_authorization(self._proxy)
        self._max_bytes = max_bytes
        self._max_tunnels = max_tunnels
        self._allowed_hosts = frozenset(allowed_hosts)
        self.port: Optional[int] = None
        self.bytes_downloaded = 0
        self.bytes_uploaded = 0
        self.tunnels = 0
        self.blocked = 0
        # An upstream that could not be reached is the exit's failure, not a
        # policy one; the solve reports it the way a failed navigation was.
        self.upstream_failures = 0
        self._taken_downloaded = 0
        self._taken_tunnels = 0
        self._taken_blocked = 0
        # ``byte_budget_exhausted``, ``request_budget_exhausted`` or
        # ``network_policy:<reason>`` once a cap or the relay itself failed.
        self.failure: Optional[str] = None
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._server: Optional[asyncio.AbstractServer] = None
        self._thread: Optional[threading.Thread] = None
        self._open: set = set()

    def start(self) -> int:
        if self._thread is not None:
            raise RuntimeError("warm-up relay is already started")
        ready = threading.Event()
        error: list = []

        def run() -> None:
            loop = asyncio.new_event_loop()
            self._loop = loop
            asyncio.set_event_loop(loop)
            try:
                loop.run_until_complete(self._serve(ready))
            except BaseException as exc:  # noqa: BLE001 — reported through start()
                error.append(exc)
            finally:
                ready.set()
                # Tunnels still open at stop end here, not as pending tasks.
                pending = asyncio.all_tasks(loop)
                for task in pending:
                    task.cancel()
                if pending:
                    loop.run_until_complete(
                        asyncio.gather(*pending, return_exceptions=True))
                loop.close()

        self._thread = threading.Thread(target=run, name="fbref-warmup-relay", daemon=True)
        self._thread.start()
        if not ready.wait(RELAY_START_TIMEOUT_S) or self.port is None:
            self.stop()
            raise RuntimeError(
                "warm-up relay did not start"
                + (f": {type(error[0]).__name__}" if error else "")
            )
        return self.port

    async def _serve(self, ready: threading.Event) -> None:
        server = await asyncio.start_server(self._handle, "127.0.0.1", 0)
        self._server = server
        self.port = server.sockets[0].getsockname()[1]
        ready.set()
        async with server:
            await server.serve_forever()

    def take(self) -> tuple:
        """Bytes, tunnels and refusals since the previous call."""

        deltas = (
            self.bytes_downloaded - self._taken_downloaded,
            self.tunnels - self._taken_tunnels,
            self.blocked - self._taken_blocked,
        )
        self._taken_downloaded = self.bytes_downloaded
        self._taken_tunnels = self.tunnels
        self._taken_blocked = self.blocked
        return deltas

    def stop(self) -> None:
        """Never raises: a cleanup must not hide the failure that led to it."""

        loop, thread = self._loop, self._thread
        if loop is not None and thread is not None and thread.is_alive():
            loop.call_soon_threadsafe(self._close)
            thread.join(timeout=5.0)
        self._thread = None
        self._server = None
        self._open.clear()

    def _close(self) -> None:
        for writer in tuple(self._open):
            self._shut(writer)
        if self._server is not None:
            self._server.close()

    @staticmethod
    def _shut(writer) -> None:
        try:
            writer.close()
        except Exception:  # noqa: BLE001 — a tunnel already gone is fine
            pass

    async def _refuse(self, writer, status: bytes) -> None:
        try:
            writer.write(b"HTTP/1.1 " + status + b"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            await writer.drain()
        except Exception:  # noqa: BLE001 — the browser may already be gone
            pass
        self._shut(writer)

    async def _handle(self, reader, writer) -> None:
        self._open.add(writer)
        upstream = None
        try:
            head = await reader.readuntil(b"\r\n\r\n")
            method, authority = _connect_target(head)
            if method != "CONNECT":
                self.blocked += 1
                await self._refuse(writer, b"405 Method Not Allowed")
                return
            if _host_of(authority) not in self._allowed_hosts:
                self.blocked += 1
                await self._refuse(writer, b"403 Forbidden")
                return
            if self._max_tunnels is not None and self.tunnels >= self._max_tunnels:
                self._fail("request_budget_exhausted")
                await self._refuse(writer, b"502 Bad Gateway")
                return
            if self.failure is not None:
                await self._refuse(writer, b"502 Bad Gateway")
                return
            # Reserved before the dial: parallel CONNECTs cannot all pass the cap.
            self.tunnels += 1
            upstream = await self._dial(authority)
            if upstream is None:
                # Nothing was carried: the reservation is returned.
                self.tunnels -= 1
                await self._refuse(writer, b"502 Bad Gateway")
                return
            if self.failure is not None:
                await self._refuse(writer, b"502 Bad Gateway")
                return
            writer.write(b"HTTP/1.1 200 Connection established\r\n\r\n")
            await writer.drain()
            await self._pipe(reader, writer, upstream[0], upstream[1])
        except Exception:  # noqa: BLE001 — a tunnel that broke is closed, not logged
            pass
        finally:
            self._open.discard(writer)
            self._shut(writer)
            if upstream is not None:
                self._shut(upstream[1])

    async def _dial(self, authority: str):
        """The upstream pair, through the lease proxy when there is one."""

        up_writer = None
        try:
            server = str(self._proxy.get("server") or "")
            if server:
                parts = urlsplit(server if "://" in server else "http://" + server)
                up_reader, up_writer = await asyncio.open_connection(
                    parts.hostname, parts.port or 80)
                request = f"CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\n"
                if self._authorization:
                    request += f"Proxy-Authorization: {self._authorization}\r\n"
                up_writer.write((request + "\r\n").encode("latin-1"))
                await up_writer.drain()
                status_line = (await up_reader.readuntil(b"\r\n\r\n")).split(b"\r\n", 1)[0]
                if status_line.split(b" ")[1:2] != [b"200"]:
                    self._shut(up_writer)
                    raise ConnectionError("proxy refused the tunnel")
            else:
                host, port = _split_authority(authority)
                up_reader, up_writer = await asyncio.open_connection(host, port)
            return up_reader, up_writer
        except Exception:  # noqa: BLE001 — counted, the caller refuses the tunnel
            if up_writer is not None:
                self._shut(up_writer)
            self.upstream_failures += 1
            return None

    def _fail(self, reason: str) -> None:
        if self.failure is None:
            self.failure = reason
        for writer in tuple(self._open):
            self._shut(writer)
        if self._server is not None:
            self._server.close()

    async def _pipe(self, reader, writer, up_reader, up_writer) -> None:
        async def pump(source, sink, downloaded: bool) -> None:
            while True:
                chunk = await source.read(65536)
                if not chunk:
                    break
                if downloaded:
                    self.bytes_downloaded += len(chunk)
                else:
                    self.bytes_uploaded += len(chunk)
                total = self.bytes_downloaded + self.bytes_uploaded
                if self._max_bytes is not None and total > self._max_bytes:
                    self._fail("byte_budget_exhausted")
                    return
                sink.write(chunk)
                await sink.drain()

        await asyncio.gather(
            pump(up_reader, writer, True), pump(reader, up_writer, False),
            return_exceptions=True,
        )


def _proxy_authorization(proxy: dict) -> Optional[str]:
    """The lease proxy's ``Proxy-Authorization`` value, or None without one."""

    server = str(proxy.get("server") or "")
    username = str(proxy.get("username") or "")
    password = str(proxy.get("password") or "")
    if not server or not username or not password:
        return None
    if _proxy_url_with_credentials(proxy) is None:
        return None
    encoded = base64.b64encode(f"{username}:{password}".encode("ascii")).decode("ascii")
    return f"Basic {encoded}"


def _connect_target(head: bytes) -> tuple:
    """Method and authority of a proxy request head."""

    line = head.split(b"\r\n", 1)[0].decode("latin-1")
    parts = line.split(" ")
    if len(parts) < 3 or not parts[1]:
        raise ValueError("not a proxy request")
    return parts[0], parts[1]


def _split_authority(authority: str) -> tuple:
    host, _, port = authority.rpartition(":")
    if not host or not port.isdigit():
        raise ValueError("not host:port")
    return host.strip("[]"), int(port)


def _host_of(authority: str) -> str:
    return _split_authority(authority)[0].lower()


# --------------------------------------------------------------------------- #
#  The echo page: the browser's own request signatures                        #
# --------------------------------------------------------------------------- #
class EchoServer:
    """One local page that remembers the headers the browser asked it with."""

    def __init__(self) -> None:
        self.port: Optional[int] = None
        self.headers: Dict[str, str] = {}
        self._server: Optional[HTTPServer] = None
        self._thread: Optional[threading.Thread] = None

    def start(self) -> int:
        if self._thread is not None:
            raise RuntimeError("echo server is already started")
        seen = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                seen.headers.update(
                    {name.lower(): value for name, value in self.headers.items()})
                body = b"ok"
                self.send_response(200)
                self.send_header("Content-Type", "text/plain")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *_args) -> None:
                pass

        self._server = HTTPServer(("127.0.0.1", 0), Handler)
        self.port = self._server.server_address[1]
        self._thread = threading.Thread(
            target=self._server.serve_forever, name="fbref-warmup-echo", daemon=True)
        self._thread.start()
        return self.port

    def stop(self) -> None:
        server, thread = self._server, self._thread
        self._server = self._thread = None
        if server is not None:
            server.shutdown()
            server.server_close()
        if thread is not None:
            thread.join(timeout=5.0)

    def signatures(self) -> Dict[str, str]:
        return {
            name: self.headers[name] for name in _SIGNATURE_HEADERS if name in self.headers
        }


_SIGNATURES: Dict[str, Dict[str, str]] = {}


def browser_signatures(
    chromium: str,
    *,
    home: str,
    display: str,
    zone: Optional[str] = None,
    echo_factory: Callable[[], EchoServer] = EchoServer,
    timeout: float = SIGNATURE_TIMEOUT_S,
) -> Dict[str, str]:
    """How this Chromium signs a page request, read once per process.

    A second, short launch opens only the local echo page: no site is
    contacted, and the headers it sees are the ones the warm-up browser sends.
    """
    cached = _SIGNATURES.get(chromium)
    if cached is not None:
        return dict(cached)
    echo = echo_factory()
    echo_port = echo.start()
    browser = None
    try:
        browser = subprocess.Popen(  # nosec — fixed argv, no shell
            [
                chromium, *CHROMIUM_ARGS,
                "--user-data-dir=" + os.path.join(home, "signature-profile"),
                "--window-size=640,480",
                "--lang=en-US",
                "http://127.0.0.1:%d/" % echo_port,
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            env=dict(os.environ, HOME=home, DISPLAY=display, TZ=zone or "UTC"),
            cwd=home,
        )
        deadline = time.monotonic() + timeout
        while not echo.headers and time.monotonic() < deadline:
            if browser.poll() is not None:
                break
            time.sleep(0.25)
    finally:
        if browser is not None and browser.poll() is None:
            browser.terminate()
            try:
                browser.wait(timeout=CHROMIUM_STOP_TIMEOUT_S)
            except Exception:  # noqa: BLE001 — best-effort cleanup
                browser.kill()
        echo.stop()
    signatures = echo.signatures()
    if any(name not in signatures for name in ("user-agent", "accept", *CLIENT_HINT_HEADERS)):
        raise RuntimeError("Chromium did not show its request signatures")
    _SIGNATURES[chromium] = signatures
    return dict(signatures)


# --------------------------------------------------------------------------- #
#  The screen                                                                 #
# --------------------------------------------------------------------------- #
class Frame(NamedTuple):
    """One captured rectangle as BGRX pixels; ``x0``/``y0`` place it on screen."""

    width: int
    height: int
    x0: int
    y0: int
    data: bytes

    def ink(self, x: int, y: int) -> int:
        """r+g+b of one pixel, without division."""

        at = (y * self.width + x) * 4
        return self.data[at] + self.data[at + 1] + self.data[at + 2]


def _is_checkbox(frame: Frame, x: int, y: int) -> bool:
    """Whether ``(x, y)`` is the top-left pixel of the checkbox's outline."""

    ink = frame.ink
    far = CHECKBOX_SIZE - 1
    if ink(x - 4, y) < _CHECKBOX_PAPER or ink(x, y - 4) < _CHECKBOX_PAPER:
        return False
    for edge in (far - 1, far):
        if ink(x + edge, y + far // 2) < _CHECKBOX_INK and ink(x + far // 2, y + edge) < _CHECKBOX_INK:
            break
    else:
        return False
    # A thin outline with white on both sides; bold heading glyphs (an "o")
    # have strokes several pixels thick and are not white just inside.
    mid = far // 2
    if (
        ink(x + 5, y + mid) < _CHECKBOX_PAPER or ink(x + mid, y + 5) < _CHECKBOX_PAPER
        or ink(x + far + 4, y + mid) < _CHECKBOX_PAPER
        or ink(x + mid, y + far + 4) < _CHECKBOX_PAPER
    ):
        return False
    if any(
        ink(x + dx, y + dy) < _CHECKBOX_PAPER
        for dx in range(8, far - 7, 4) for dy in range(8, far - 7, 4)
    ):
        return False
    return True


def checkbox_center(frame: Frame) -> Optional[tuple]:
    """Screen coordinates of the challenge checkbox's centre, or None.

    The checkbox is a dark square outline with a white centre. Dark pixels
    are visited every other pixel; each one stands for its 2x2 square, so a
    corner on an odd coordinate is found as well.
    """

    limit_x = min(frame.width, 640) - CHECKBOX_SIZE - 4
    limit_y = min(frame.height, 900) - CHECKBOX_SIZE - 4
    ink = frame.ink
    for y in range(150, limit_y, 2):
        for x in range(100, limit_x, 2):
            if ink(x, y) >= _CHECKBOX_INK:
                continue
            for cx, cy in ((x, y), (x - 1, y), (x, y - 1), (x - 1, y - 1)):
                if _is_checkbox(frame, cx, cy):
                    return frame.x0 + cx + (CHECKBOX_SIZE - 1) // 2, frame.y0 + cy + (CHECKBOX_SIZE - 1) // 2
    return None


def site_logo_visible(frame: Frame) -> bool:
    """True when the site's green logo is on screen: the page came through."""

    x0, y0, x1, y1 = _LOGO_REGION
    green = 0
    data = frame.data
    width = frame.width
    for y in range(y0, min(y1, frame.height), 2):
        row = y * width
        for x in range(x0, min(x1, frame.width), 2):
            at = (row + x) * 4
            blue, green_, red = data[at], data[at + 1], data[at + 2]
            if green_ > red + 30 and green_ > blue + 20 and red + green_ + blue < 420:
                green += 1
                if green > _LOGO_GREEN:
                    return True
    return False


class XScreen:
    """The session's own X screen: what it shows, and clicks into it."""

    def __init__(self, display: str) -> None:
        from Xlib import X  # lazy: only the warm-up host has it
        from Xlib import display as xdisplay
        from Xlib.ext import xtest

        self._X = X
        self._xtest = xtest
        self._display = xdisplay.Display(display)

    def grab(self) -> Frame:
        x0, y0, width, height = _SCAN_REGION
        raw = self._display.screen().root.get_image(
            x0, y0, width, height, self._X.ZPixmap, 0xFFFFFFFF)
        return Frame(width, height, x0, y0, bytes(raw.data))

    def click(self, x: int, y: int) -> None:
        """One left click at a screen point: approach in steps, press, release."""

        display, xtest, X = self._display, self._xtest, self._X
        display.sync()
        xtest.fake_input(display, X.MotionNotify, x=x + 70, y=y + 50)
        display.sync()
        time.sleep(0.15)
        for step in range(1, 11):
            xtest.fake_input(display, X.MotionNotify, x=x + 70 - 7 * step, y=y + 50 - 5 * step)
            display.sync()
            time.sleep(0.02)
        time.sleep(0.3)
        xtest.fake_input(display, X.ButtonPress, 1)
        display.sync()
        time.sleep(0.09)
        xtest.fake_input(display, X.ButtonRelease, 1)
        display.sync()

    def close(self) -> None:
        try:
            self._display.close()
        except Exception:  # noqa: BLE001 — best-effort cleanup
            pass


# --------------------------------------------------------------------------- #
#  The browser's cookies                                                      #
# --------------------------------------------------------------------------- #
def chromium_cookie_key() -> str:
    """Chromium's Linux basic store derives its key from this fixed password."""

    return hashlib.pbkdf2_hmac("sha1", b"peanuts", b"saltysalt", 1, 16).hex()


def decrypt_chromium_value(encrypted: bytes) -> Optional[str]:
    """One value of Chromium's cookie file, as the browser would send it."""

    if encrypted[:3] not in (b"v10", b"v11"):
        return None
    out = subprocess.run(
        ["openssl", "enc", "-d", "-aes-128-cbc", "-K", chromium_cookie_key(),
         "-iv", "20" * 16],
        input=bytes(encrypted[3:]), capture_output=True, timeout=10, check=False,
    )
    if out.returncode != 0:
        return None
    # Chromium 130 and later put a 32-byte hash of the domain in front.
    return out.stdout[32:].decode("utf-8", "replace")


def read_cookie_file(
    path: str, *, decrypt: Callable[[bytes], Optional[str]] = decrypt_chromium_value,
) -> Dict[str, str]:
    """Name and value of every cookie the browser stored for the site."""

    if not os.path.exists(path):
        return {}
    try:
        rows = sqlite3.connect("file:" + path + "?mode=ro", uri=True).execute(
            "SELECT name, encrypted_value FROM cookies").fetchall()
    except sqlite3.Error:
        return {}
    cookies: Dict[str, str] = {}
    for name, encrypted in rows:
        value = decrypt(bytes(encrypted or b""))
        if isinstance(name, str) and value is not None:
            cookies[name] = value
    return cookies


def cookie_present(path: str, name: str) -> bool:
    """Whether the browser's cookie file holds ``name`` yet (no values read)."""

    if not os.path.exists(path):
        return False
    try:
        row = sqlite3.connect("file:" + path + "?mode=ro", uri=True).execute(
            "SELECT 1 FROM cookies WHERE name = ? LIMIT 1", (name,)).fetchone()
    except sqlite3.Error:
        return False
    return row is not None


def _exit_timezone(address: object) -> Optional[str]:
    """IANA zone of the exit from the pinned local GeoLite file (best effort)."""

    try:
        import maxminddb  # lazy: diagnostic only

        record = maxminddb.open_database(
            str(FBREF_CAMOUFOX_GEOIP_DATABASE_PATH)).get(str(address or "").strip()) or {}
    except Exception:  # noqa: BLE001 — a missing zone is the browser's default
        return None
    return (record.get("location") or {}).get("time_zone") or None


# --------------------------------------------------------------------------- #
#  The transport                                                              #
# --------------------------------------------------------------------------- #
class ChromiumWarmupTransport:
    """Warm-up that earns the site's clearance in Chromium and hands it over.

    Same contract as :class:`~scrapers.fbref.camoufox_fetch.CamoufoxFbrefTransport`
    for the fetcher: ``fetch`` returns a marker once the browser was let
    through, ``get_clearance`` exports what the fast HTTP path needs,
    ``traffic_delta`` bills the browser's traffic once, ``close`` stops
    everything. Constructor arguments are accepted by name so the fetcher can
    build either transport the same way; the ones that only configure
    Camoufox are ignored.
    """

    MAX_PROXY_ROTATIONS = 3

    def __init__(
        self,
        proxy_provider: Optional[Callable[[], Optional[dict]]] = None,
        proxy: Optional[dict] = None,
        proxy_result_callback: Optional[Callable[[bool, Optional[str]], None]] = None,
        geoip: bool = True,
        headless: object = True,
        humanize: bool = True,
        block_resources: bool = True,
        nav_timeout_ms: int = 90000,
        max_network_requests: Optional[int] = None,
        max_network_bytes: Optional[int] = None,
        geoip_resolver: Callable[[Optional[dict]], str] = resolve_geoip_without_redirects,
        geoip_database_check: Callable[[], None] = firefox.require_camoufox_geoip_database,
        preemptive_proxy_auth: bool = False,
        max_proxy_rotations: Optional[int] = None,
        *,
        chromium: str = CHROMIUM_EXECUTABLE,
        screen_factory: Callable[[str], object] = XScreen,
        relay_factory: Callable[..., ConnectRelay] = ConnectRelay,
        echo_factory: Callable[[], EchoServer] = EchoServer,
        signature_timeout: float = SIGNATURE_TIMEOUT_S,
    ) -> None:
        if proxy_provider is None and proxy is not None:
            proxy_provider = lambda: proxy  # noqa: E731
        self._proxy_provider = proxy_provider
        self._proxy_result_callback = proxy_result_callback
        self._geoip = geoip
        self._max_network_requests = (
            None if max_network_requests is None else int(max_network_requests))
        self._max_network_bytes = (
            None if max_network_bytes is None else int(max_network_bytes))
        self._geoip_resolver = geoip_resolver
        self._geoip_database_check = geoip_database_check
        if max_proxy_rotations is not None:
            if isinstance(max_proxy_rotations, bool) or int(max_proxy_rotations) < 0:
                raise ValueError("max_proxy_rotations must be non-negative")
            self.MAX_PROXY_ROTATIONS = min(self.MAX_PROXY_ROTATIONS, int(max_proxy_rotations))
        self._chromium = chromium
        self._screen_factory = screen_factory
        self._relay_factory = relay_factory
        self._echo_factory = echo_factory
        self._signature_timeout = signature_timeout

        self._proxy = None
        self._screen: Optional[object] = None
        self._display: Optional[NativeInputScreen] = None
        self._relay: Optional[ConnectRelay] = None
        self._browser: Optional[subprocess.Popen] = None
        self._home: Optional[tempfile.TemporaryDirectory] = None
        self._cookie_file: Optional[str] = None
        self._bootstrap_url = ""
        self._cookies: Dict[str, str] = {}
        self._signatures: Dict[str, str] = {}
        self._last_clicks = 0
        self._last_challenge_seen = False
        self._last_looped = False
        self._last_solve_seconds: Optional[float] = None

        # Counters, cumulative for the transport and billed once per fetch.
        self._bytes_total = 0
        self._network_requests_started = 0
        self._browser_start_attempts = 0
        self._navigation_attempts = 0
        self._blocked_count = 0
        self._unobserved_reserved_bytes = 0
        self._billed_traffic: Dict[str, object] = {}
        self._browser_watchdog_kills = 0

        self._byte_budget_exhausted = False
        self._byte_budget_failure: Optional[str] = None
        self._request_budget_exhausted = False
        self._network_policy_failed = False
        self._network_policy_failure: Optional[str] = None
        self._geoip_lookup_failed = False
        self._geoip_transport_failure = False
        self._exit_hash: Optional[str] = None
        self._exit_country: Optional[str] = None
        self._attempt_index = 0
        self._last_solve_failure: Optional[str] = None
        self.cf_challenge_attempts = 0
        self.cf_challenges_passed = 0
        self.cf_challenges_failed = 0

    # -- lifecycle --------------------------------------------------------- #
    def _start(self) -> None:
        self._browser_start_attempts += 1
        self._navigation_attempts += 1
        self._proxy = self._proxy_provider() if self._proxy_provider else None
        self._exit_hash = None
        self._exit_country = None
        zone = self._resolve_exit()
        if self._network_policy_failed or self._geoip_lookup_failed:
            raise RuntimeError("warm-up exit is not usable")
        if not shutil.which(self._chromium) and not os.path.isfile(self._chromium):
            raise RuntimeError("Chromium is not installed: the chromium warm-up needs it")

        self._display = NativeInputScreen(size=CHROMIUM_SCREEN)
        try:
            display = self._display.start()
            self._home = tempfile.TemporaryDirectory(prefix="fbref-chromium-home-", dir="/tmp")
            self._signatures = browser_signatures(
                self._chromium, home=self._home.name, display=display, zone=zone,
                echo_factory=self._echo_factory, timeout=self._signature_timeout,
            )
            remaining_bytes, remaining_tunnels = self._remaining_budget()
            self._relay = self._relay_factory(
                proxy=self._proxy,
                max_bytes=remaining_bytes,
                max_tunnels=remaining_tunnels,
            )
            relay_port = self._relay.start()
            profile = os.path.join(self._home.name, "profile")
            self._cookie_file = os.path.join(profile, "Default", "Cookies")
            self._screen = self._screen_factory(display)
            self._browser = subprocess.Popen(  # nosec — fixed argv, no shell
                [
                    self._chromium, *CHROMIUM_ARGS,
                    "--user-data-dir=" + profile,
                    "--window-size=%d,%d" % CHROMIUM_WINDOW,
                    "--window-position=0,0",
                    "--lang=en-US",
                    "--proxy-server=http://127.0.0.1:%d" % relay_port,
                    self._bootstrap_url,
                ],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                env=dict(
                    os.environ, HOME=self._home.name,
                    XDG_CACHE_HOME=os.path.join(self._home.name, ".cache"),
                    DISPLAY=display, TZ=zone or "UTC",
                ),
                cwd=self._home.name,
            )
        except BaseException:
            self._stop()
            raise

    def _remaining_budget(self) -> tuple:
        """What this attempt's relay may still spend: the caps cover all attempts."""

        remaining_bytes = remaining_tunnels = None
        if self._max_network_bytes is not None:
            remaining_bytes = (
                self._max_network_bytes - self._bytes_total - self._unobserved_reserved_bytes)
            if remaining_bytes <= 0:
                self._byte_budget_exhausted = True
                self._byte_budget_failure = "byte_budget_exhausted"
                raise RuntimeError("warm-up byte budget is spent")
        if self._max_network_requests is not None:
            remaining_tunnels = self._max_network_requests - self._network_requests_started
            if remaining_tunnels <= 0:
                self._request_budget_exhausted = True
                raise RuntimeError("warm-up request budget is spent")
        return remaining_bytes, remaining_tunnels

    def _resolve_exit(self) -> Optional[str]:
        """One bounded lookup of the exit through the lease, as before.

        Returns the exit's time zone, which the browser is then started in.
        """

        if not self._geoip:
            return None
        self._geoip_database_check()
        if self._max_network_requests is not None and not self._proxy:
            self._request_budget_exhausted = True
            raise RuntimeError("bounded geo-IP requires its paid lease proxy")
        projected = self._network_requests_started + GEOIP_REQUEST_RESERVATION
        if self._max_network_requests is not None and projected > self._max_network_requests:
            self._request_budget_exhausted = True
            raise RuntimeError("geo-IP request admission exceeds request cap")
        if (
            self._max_network_bytes is not None
            and self._bytes_total + self._unobserved_reserved_bytes + GEOIP_BYTE_RESERVATION_BYTES
            > self._max_network_bytes
        ):
            self._byte_budget_exhausted = True
            self._byte_budget_failure = "geoip_admission_exceeds_byte_cap"
            raise RuntimeError("geo-IP byte admission exceeds byte cap")
        # Charged before the lookup opens its socket; a failed one is not refunded.
        self._network_requests_started = projected
        self._unobserved_reserved_bytes += GEOIP_BYTE_RESERVATION_BYTES
        try:
            address = self._geoip_resolver(self._proxy)
        except Exception as exc:  # noqa: BLE001 — typed below, message never logged
            self._geoip_lookup_failed = True
            self._geoip_transport_failure = isinstance(exc, GeoIPTransportError)
            raise
        self._exit_hash = _exit_identity_hash(address)
        self._exit_country = _exit_country(address)
        return _exit_timezone(address)

    def _stop(self) -> None:
        """Stops the browser and everything started for it; never raises.

        The browser goes first and is waited for: it writes its cookie file
        on exit, and the hand-off is read before the files are removed.
        """
        browser, self._browser = self._browser, None
        if browser is not None and browser.poll() is None:
            try:
                browser.terminate()
                browser.wait(timeout=CHROMIUM_STOP_TIMEOUT_S)
            except Exception:  # noqa: BLE001 — best-effort cleanup
                try:
                    browser.kill()
                    self._browser_watchdog_kills += 1
                    browser.wait(timeout=5.0)
                except Exception:  # noqa: BLE001
                    pass
        self._collect_relay()
        if self._cookie_file is not None:
            try:
                self._cookies = read_cookie_file(self._cookie_file)
            except Exception:  # noqa: BLE001 — read again never; None is the answer
                self._cookies = {}
        relay, self._relay = self._relay, None
        if relay is not None:
            relay.stop()
        screen, self._screen = self._screen, None
        if screen is not None:
            try:
                screen.close()
            except Exception:  # noqa: BLE001
                pass
        home, self._home = self._home, None
        if home is not None:
            try:
                home.cleanup()
            except Exception:  # noqa: BLE001 — best-effort cleanup
                pass
        display, self._display = self._display, None
        if display is not None:
            display.stop()

    def _collect_relay(self) -> None:
        """Charges what the browser moved through the relay since last time."""

        relay = self._relay
        if relay is None:
            return
        downloaded, tunnels, blocked = relay.take()
        self._bytes_total += downloaded
        self._network_requests_started += tunnels
        self._blocked_count += blocked
        if relay.failure == "byte_budget_exhausted":
            self._byte_budget_exhausted = True
            self._byte_budget_failure = "byte_budget_exhausted"
        elif relay.failure == "request_budget_exhausted":
            self._request_budget_exhausted = True
        elif relay.failure is not None:
            self._network_policy_failed = True
            self._network_policy_failure = "unexpected_network"

    def close(self) -> None:
        self._stop()

    # -- one warm-up -------------------------------------------------------- #
    def fetch(self, url: str) -> Optional[str]:
        """Earn the clearance for ``url``; returns a marker, or None.

        A refused challenge rotates onto the next proxy, as the Camoufox
        transport does; a cap that was passed ends the fetch.
        """
        if urlsplit(url).hostname != WARMUP_BOOTSTRAP_HOST:
            raise ValueError("the chromium warm-up only opens " + WARMUP_BOOTSTRAP_HOST)
        self._bootstrap_url = url
        for attempt in range(self.MAX_PROXY_ROTATIONS + 1):
            self._attempt_index = attempt
            self._last_solve_failure = None
            self._cookies = {}
            self._signatures = {}
            try:
                self._start()
            except Exception as exc:  # noqa: BLE001 — classified by the flags
                self._classify_start_failure(exc)
                self._log_warmup_verdict(self._last_solve_failure or "start_failed")
                if self._fatal():
                    break
                continue
            try:
                solved = self._solve()
            finally:
                self._stop()
            if solved and PASS_COOKIE in self._cookies:
                self.cf_challenges_passed += 1
                self._record_proxy_result(True)
                self._log_warmup_verdict("passed")
                return "chromium-warmup-ok"
            if solved:
                # Let through, but nothing to hand over: another exit would
                # not change that, so no paid rotation.
                self._log_warmup_verdict("cookie_missing")
                break
            self._log_warmup_verdict(self._last_solve_failure or "page_contract")
            if self._fatal():
                break
            if self._last_solve_failure in {"cloudflare", "network"}:
                self._record_proxy_result(False, self._last_solve_failure)
        return None

    def _classify_start_failure(self, exc: Exception) -> None:
        name = type(exc).__name__
        if self._network_policy_failed:
            self._last_solve_failure = "network_policy"
        elif self._geoip_lookup_failed:
            self._last_solve_failure = "geoip_lookup_failed"
        elif self._request_budget_exhausted:
            self._last_solve_failure = "network_policy"
        elif self._byte_budget_exhausted:
            self._last_solve_failure = "network_policy"
        else:
            # A browser or Xvfb that would not start: nobody's network failed.
            logger.warning("Chromium warm-up start failed: %s", name)
            self._last_solve_failure = "start_failed"

    def _fatal(self) -> bool:
        return bool(
            self._network_policy_failed or self._geoip_lookup_failed
            or self._request_budget_exhausted or self._byte_budget_exhausted
        )

    def _solve(self) -> bool:
        """Waits for the checkbox, clicks it, waits for the site. True on pass."""

        started = time.monotonic()
        deadline = started + CHROMIUM_SOLVE_TIMEOUT_S
        clicks = 0
        challenge_seen = False
        center = None
        seen_at: Optional[float] = None
        passed_polls = 0
        looped = False
        was_gone = False
        while time.monotonic() < deadline:
            time.sleep(CHROMIUM_POLL_S)
            self._collect_relay()
            if self._fatal():
                break
            if self._browser is None or self._browser.poll() is not None:
                self._last_solve_failure = "browser_exited"
                return False
            frame = self._screen.grab()
            found = checkbox_center(frame)
            if found is not None:
                challenge_seen = True
                if was_gone and clicks:
                    # The site asked again after taking the click.
                    looped = True
                    break
                if found != center:
                    center, seen_at = found, time.monotonic()
                    continue
                if (
                    clicks < CHROMIUM_CLICK_ATTEMPTS
                    and seen_at is not None
                    and time.monotonic() - seen_at >= CHROMIUM_WIDGET_SETTLE_S
                ):
                    self._screen.click(*center)
                    clicks += 1
                    seen_at = None
                    center = None
                    time.sleep(CHROMIUM_POLL_S)
                continue
            center, seen_at = None, None
            was_gone = True
            passed_polls = passed_polls + 1 if site_logo_visible(frame) else 0
            if passed_polls >= 2:
                self._remember_solve(clicks, challenge_seen, False, started)
                if challenge_seen:
                    self.cf_challenge_attempts += 1
                return self._wait_for_pass_cookie()
        if challenge_seen:
            self.cf_challenge_attempts += 1
            self.cf_challenges_failed += 1
        if self._last_solve_failure is None:
            self._last_solve_failure = (
                "network" if self._relay_upstream_failed() and not challenge_seen
                else "cloudflare" if challenge_seen or looped
                else "page_contract"
            )
        self._remember_solve(clicks, challenge_seen, looped, started)
        return False

    def _remember_solve(self, clicks: int, seen: bool, looped: bool, started: float) -> None:
        self._last_clicks = clicks
        self._last_challenge_seen = seen
        self._last_looped = looped
        self._last_solve_seconds = round(time.monotonic() - started, 1)

    def _relay_upstream_failed(self) -> bool:
        relay = self._relay
        return bool(
            self._proxy and relay is not None
            and relay.upstream_failures > 0 and relay.tunnels == 0
        )

    def _wait_for_pass_cookie(self) -> bool:
        """Gives the browser a moment to write the clearance into its file.

        The file is written in batches. What is not there by the end of the
        grace period the browser's own exit is given a chance to write; the
        hand-off is read after that exit and refuses an incomplete one.
        """
        deadline = time.monotonic() + CHROMIUM_COOKIE_WAIT_S
        while time.monotonic() < deadline:
            if cookie_present(self._cookie_file, PASS_COOKIE):
                return True
            time.sleep(1.0)
        found = cookie_present(self._cookie_file, PASS_COOKIE)
        if not found:
            # The browser's exit may still write it; fetch decides after stop.
            logger.info("Chromium warm-up: pass cookie not in the file before stop")
        return True

    # -- the hand-off ------------------------------------------------------- #
    def get_clearance(self) -> Optional[dict]:
        """The site's cookies and the browser's signatures for the fast path.

        Read by the stop that closed the browser, so its cookie file was
        complete. None without a stored clearance or a complete signature.
        """
        if self._fatal():
            return None
        signatures = dict(self._signatures)
        if PASS_COOKIE not in self._cookies or not signatures.get("user-agent"):
            return None
        if any(name not in signatures for name in CLIENT_HINT_HEADERS):
            return None
        return {
            "cookies": dict(self._cookies),
            "user_agent": signatures["user-agent"],
            "browser_headers": signatures,
            "proxy": self._proxy,
            "impersonate": CHROMIUM_IMPERSONATE,
        }

    # -- accounting ---------------------------------------------------------- #
    def traffic_stats(self) -> Dict[str, object]:
        """Same counters as the Camoufox transport; tunnels are its requests."""

        return {
            "real_bytes_downloaded": self._bytes_total,
            "real_requests_count": self._network_requests_started,
            "completed_requests_count": self._network_requests_started,
            "browser_bootstrap_attempts": self._browser_start_attempts,
            "browser_start_attempts": self._browser_start_attempts,
            "browser_watchdog_kills": self._browser_watchdog_kills,
            "browser_navigation_attempts": self._navigation_attempts,
            "budget_blocked_count": self._blocked_count,
            "reservation_overruns": 0,
            "reservation_overrun_bytes": 0,
            "inflight_reserved_bytes": 0,
            "unobserved_reserved_bytes": self._unobserved_reserved_bytes,
            "budget_unobserved_bytes": self._unobserved_reserved_bytes,
            "budget_bytes_consumed": self._bytes_total + self._unobserved_reserved_bytes,
            "byte_budget_exhausted": self._byte_budget_exhausted,
            "byte_budget_failure": self._byte_budget_failure,
            "request_budget_exhausted": self._request_budget_exhausted,
            "network_policy_failed": self._network_policy_failed,
            "network_policy_failure": self._network_policy_failure,
            "geoip_lookup_failed": self._geoip_lookup_failed,
            "geoip_transport_failure": self._geoip_transport_failure,
            "redirect_blocked": False,
            # The relay sees tunnels, not pages: every byte is booked as an
            # asset so the document count never claims more than is known.
            "real_bytes_by_resource_type": {"other": self._bytes_total},
            "blocked_count": self._blocked_count,
            "cloudflare_challenge_websockets": 0,
            "cf_challenge_attempts": self.cf_challenge_attempts,
            "cf_challenges_passed": self.cf_challenges_passed,
            "cf_challenges_failed": self.cf_challenges_failed,
        }

    def traffic_delta(self) -> Dict[str, object]:
        """Traffic since the previous call: one warm-up, billed exactly once."""

        stats = self.traffic_stats()
        baseline = self._billed_traffic
        delta: Dict[str, object] = {}
        for key, value in stats.items():
            delta[key] = (
                max(0, value - int(baseline.get(key, 0) or 0))
                if isinstance(value, int) and not isinstance(value, bool) else value
            )
        delta["real_bytes_by_resource_type"] = {
            name: max(0, total - int((baseline.get("real_bytes_by_resource_type") or {}).get(name, 0) or 0))
            for name, total in (stats["real_bytes_by_resource_type"] or {}).items()
        }
        self._billed_traffic = stats
        return delta

    def _record_proxy_result(self, success: bool, error_type: Optional[str] = None) -> None:
        if self._proxy_result_callback is None:
            return
        try:
            self._proxy_result_callback(success, error_type)
        except Exception:  # noqa: BLE001 — diagnostics must not break fetches
            logger.debug("proxy result callback failed", exc_info=True)

    # -- diagnostics ---------------------------------------------------------- #
    def _log_warmup_verdict(self, verdict: str) -> None:
        """One structured line per warm-up attempt; hosts and counters only."""

        relay = self._relay
        try:
            payload = {
                "attempt": self._attempt_index + 1,
                "verdict": verdict,
                "launch_profile": CHROMIUM_PROFILE,
                "warmup_engine": "chromium",
                "click_input": "system",
                "exit_hash": self._exit_hash,
                "exit_country": self._exit_country,
                "challenge_seen": self._last_challenge_seen,
                "clicks": self._last_clicks,
                "challenge_looped": self._last_looped,
                "solve_seconds": self._last_solve_seconds,
                "attempt_requests": self._network_requests_started,
                "attempt_bytes": self._bytes_total,
                "attempt_tunnels": relay.tunnels if relay is not None else None,
                "attempt_blocked": self._blocked_count,
                "network_policy_failure": self._network_policy_failure,
                "byte_budget_exhausted": self._byte_budget_exhausted,
                "request_budget_exhausted": self._request_budget_exhausted,
                "geoip_lookup_failed": self._geoip_lookup_failed,
            }
            logger.info(
                "CAMOUFOX_WARMUP_VERDICT:%s",
                json.dumps(payload, ensure_ascii=True, sort_keys=True),
            )
        except Exception:  # noqa: BLE001 — diagnostics stay non-fatal
            logger.debug("warm-up verdict diagnostic failed", exc_info=True)
