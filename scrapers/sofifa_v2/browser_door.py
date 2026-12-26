"""One plain-Chromium door for SoFIFA. No proxy and no automation protocol.

The browser is an ordinary program. The screen is read as pixels, one checkbox
click comes from the X server, and the cookie file is read only after the
browser has closed. A flickering widget after that click is not a new
challenge: the door waits for the page instead of closing. Cookie values stay
in memory for the following requests and are never written to a log.
"""

from __future__ import annotations

import hashlib
import logging
import os
import select
import signal
import sqlite3
import subprocess
import tempfile
import time
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Callable, Mapping

logger = logging.getLogger(__name__)

CHROMIUM = os.environ.get("CHROME_BIN", "/usr/bin/chromium")
IMPERSONATE = "chrome142"
WINDOW = (1280, 800)
SCREEN = (1920, 1080)
SOLVE_S = 75.0
POLL_S = 1.5
SETTLE_S = 3.0
COOKIE_WAIT_S = 40.0
STOP_S = 15.0
SIGNATURE_S = 25.0
SCAN = (0, 0, WINDOW[0], WINDOW[1] - 100)
CHECKBOX = 24
INK = 420
PAPER = 690
PASS_COOKIE = "cf_clearance"
HINTS = ("sec-ch-ua", "sec-ch-ua-mobile", "sec-ch-ua-platform")
SIGNATURE_NAMES = (
    "user-agent",
    "accept",
    "accept-language",
    "accept-encoding",
    *HINTS,
)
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
XVFB_ARGS = (
    "-ac",
    "-nolisten",
    "tcp",
    "-extension",
    "RENDER",
    "+extension",
    "GLX",
    "-extension",
    "COMPOSITE",
    "-extension",
    "XVideo",
    "-extension",
    "XVideo-MotionCompensation",
    "-extension",
    "XINERAMA",
    "-fp",
    "built-ins",
    "-nocursor",
    "-br",
)
_PROXY_ENV = ("http_proxy", "https_proxy", "all_proxy", "no_proxy")


class BrowserDoorError(RuntimeError):
    """The door did not open. ``reason`` is a short code, never a cookie."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


@dataclass
class BrowserClearance:
    """In-memory pass for the requests that follow the door."""

    cookies: dict[str, str]
    headers: dict[str, str] = field(default_factory=dict)


@dataclass
class Frame:
    width: int
    height: int
    x0: int
    y0: int
    data: bytes | bytearray

    def ink(self, x: int, y: int) -> int:
        at = (y * self.width + x) * 4
        return self.data[at] + self.data[at + 1] + self.data[at + 2]


def is_checkbox(frame: Frame, x: int, y: int) -> bool:
    ink = frame.ink
    far = CHECKBOX - 1
    if ink(x - 4, y) < PAPER or ink(x, y - 4) < PAPER:
        return False
    for edge in (far - 1, far):
        if ink(x + edge, y + far // 2) < INK and ink(x + far // 2, y + edge) < INK:
            break
    else:
        return False
    mid = far // 2
    if (
        ink(x + 5, y + mid) < PAPER
        or ink(x + mid, y + 5) < PAPER
        or ink(x + far + 4, y + mid) < PAPER
        or ink(x + mid, y + far + 4) < PAPER
    ):
        return False
    if any(
        ink(x + dx, y + dy) < PAPER
        for dx in range(8, far - 7, 4)
        for dy in range(8, far - 7, 4)
    ):
        return False
    return True


def checkbox_center(frame: Frame) -> tuple[int, int] | None:
    limit_x = min(frame.width, 640) - CHECKBOX - 4
    limit_y = min(frame.height, 900) - CHECKBOX - 4
    ink = frame.ink
    for y in range(150, limit_y, 2):
        for x in range(100, limit_x, 2):
            if ink(x, y) >= INK:
                continue
            for cx, cy in ((x, y), (x - 1, y), (x, y - 1), (x - 1, y - 1)):
                if is_checkbox(frame, cx, cy):
                    return (
                        frame.x0 + cx + (CHECKBOX - 1) // 2,
                        frame.y0 + cy + (CHECKBOX - 1) // 2,
                    )
    return None


def watch_challenge(
    screen,
    *,
    alive: Callable[[], bool],
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
    solve_s: float = SOLVE_S,
    poll_s: float = POLL_S,
    settle_s: float = SETTLE_S,
) -> dict:
    """Wait out the check. One click, then keep waiting if the widget flickers."""

    started = clock()
    deadline = started + solve_s
    clicks = 0
    seen = False
    center = None
    seen_at = None
    cleared = 0
    reason = None
    while clock() < deadline:
        sleep(poll_s)
        if not alive():
            reason = "browser_exited"
            break
        found = checkbox_center(screen.grab())
        if found is not None:
            seen = True
            if clicks:
                continue
            if found != center:
                center, seen_at = found, clock()
                continue
            if seen_at is not None and clock() - seen_at >= settle_s:
                screen.click(*center)
                clicks += 1
                seen_at = None
                center = None
            continue
        center, seen_at = None, None
        if clicks:
            cleared += 1
        else:
            cleared = 0
        if cleared >= 2:
            return {
                "clicks": clicks,
                "challenge_seen": seen,
                "cleared": True,
                "reason": None,
                "seconds": round(clock() - started, 1),
            }
    if reason is None:
        reason = "cloudflare" if seen else "checkbox_never_found"
    return {
        "clicks": clicks,
        "challenge_seen": seen,
        "cleared": bool(clicks),
        "reason": None if clicks else reason,
        "seconds": round(clock() - started, 1),
    }


class XScreen:
    def __init__(self, display: str) -> None:
        from Xlib import X
        from Xlib import display as xdisplay
        from Xlib.ext import xtest

        self._X = X
        self._xtest = xtest
        self._display = xdisplay.Display(display)

    def grab(self) -> Frame:
        x0, y0, width, height = SCAN
        self._display.sync()
        raw = self._display.screen().root.get_image(
            x0, y0, width, height, self._X.ZPixmap, 0xFFFFFFFF
        )
        data = raw.data
        if isinstance(data, str):
            data = data.encode("latin1")
        return Frame(width, height, x0, y0, bytes(data))

    def click(self, x: int, y: int) -> None:
        display, xtest, X = self._display, self._xtest, self._X
        display.sync()
        xtest.fake_input(display, X.MotionNotify, x=x + 70, y=y + 50)
        display.sync()
        time.sleep(0.15)
        for step in range(1, 11):
            xtest.fake_input(
                display, X.MotionNotify, x=x + 70 - 7 * step, y=y + 50 - 5 * step
            )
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
        except Exception:
            pass


def _browser_env(home: str, display: str) -> dict[str, str]:
    env = dict(os.environ)
    for key in list(env):
        if key.lower() in _PROXY_ENV:
            env.pop(key, None)
    env["HOME"] = home
    env["XDG_CACHE_HOME"] = os.path.join(home, ".cache")
    env["DISPLAY"] = display
    env["TZ"] = "UTC"
    return env


class _Echo:
    def __init__(self) -> None:
        self.headers: dict[str, str] = {}
        self._server: HTTPServer | None = None

    def start(self) -> int:
        seen = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:  # noqa: N802
                seen.headers.update({k.lower(): v for k, v in self.headers.items()})
                body = b"ok"
                self.send_response(200)
                self.send_header("Content-Type", "text/plain")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *_args) -> None:
                return None

        self._server = HTTPServer(("127.0.0.1", 0), Handler)
        port = int(self._server.server_address[1])
        import threading

        threading.Thread(target=self._server.serve_forever, name="sofifa-door-echo", daemon=True).start()
        return port

    def stop(self) -> None:
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None


def _start_xvfb() -> subprocess.Popen:
    read_fd, write_fd = os.pipe()
    try:
        proc = subprocess.Popen(
            [
                "/usr/bin/Xvfb",
                "-displayfd",
                str(write_fd),
                "-screen",
                "0",
                "%dx%dx24" % SCREEN,
                *XVFB_ARGS,
            ],
            pass_fds=(write_fd,),
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
    except Exception:
        os.close(read_fd)
        os.close(write_fd)
        raise
    os.close(write_fd)
    chunks = []
    deadline = time.monotonic() + 8
    try:
        while time.monotonic() < deadline:
            remaining = deadline - time.monotonic()
            ready, _, _ = select.select([read_fd], [], [], max(0.0, remaining))
            if not ready:
                break
            chunk = os.read(read_fd, 16)
            chunks.append(chunk)
            if not chunk or b"\n" in chunk:
                break
    finally:
        os.close(read_fd)
    number = b"".join(chunks).decode("ascii", "replace").strip()
    if not number.isdigit() or proc.poll() is not None:
        _stop_proc(proc)
        raise BrowserDoorError("xvfb_failed")
    proc.display = ":" + number  # type: ignore[attr-defined]
    return proc


def _launch(home: str, display: str, args: list[str]) -> subprocess.Popen:
    return subprocess.Popen(
        [CHROMIUM, *args],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        env=_browser_env(home, display),
        cwd=home,
        start_new_session=True,
    )


def _stop_proc(proc: subprocess.Popen | None) -> None:
    if proc is None or proc.poll() is not None:
        return
    try:
        os.killpg(proc.pid, signal.SIGTERM)
        proc.wait(timeout=STOP_S)
    except Exception:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
            proc.wait(timeout=5)
        except Exception:
            pass


def _signatures(home: str, display: str) -> dict[str, str]:
    echo = _Echo()
    port = echo.start()
    proc = None
    try:
        proc = _launch(
            home,
            display,
            [
                *CHROMIUM_ARGS,
                "--user-data-dir=" + os.path.join(home, "signature-profile"),
                "--window-size=640,480",
                "--lang=en-US",
                "http://127.0.0.1:%d/" % port,
            ],
        )
        deadline = time.monotonic() + SIGNATURE_S
        while not echo.headers and time.monotonic() < deadline:
            if proc.poll() is not None:
                break
            time.sleep(0.25)
    finally:
        _stop_proc(proc)
        echo.stop()
    found = {name: echo.headers[name] for name in SIGNATURE_NAMES if name in echo.headers}
    missing = [name for name in ("user-agent", "accept", *HINTS) if name not in found]
    if missing:
        raise BrowserDoorError("signatures_missing")
    return found


def _cookie_key() -> str:
    return hashlib.pbkdf2_hmac("sha1", b"peanuts", b"saltysalt", 1, 16).hex()


def _decrypt_value(encrypted: bytes) -> str | None:
    if encrypted[:3] not in (b"v10", b"v11"):
        return None
    out = subprocess.run(
        ["openssl", "enc", "-d", "-aes-128-cbc", "-K", _cookie_key(), "-iv", "20" * 16],
        input=bytes(encrypted[3:]),
        capture_output=True,
        timeout=10,
        check=False,
    )
    if out.returncode != 0 or len(out.stdout) < 32:
        return None
    return out.stdout[32:].decode("utf-8", "replace")


def _cookie_paths(profile: str) -> list[str]:
    return [
        os.path.join(profile, "Default", "Cookies"),
        os.path.join(profile, "Default", "Network", "Cookies"),
    ]


def _cookie_rows(profile: str, columns: str) -> list[tuple]:
    rows: list[tuple] = []
    for path in _cookie_paths(profile):
        if not os.path.exists(path):
            continue
        try:
            conn = sqlite3.connect("file:" + path + "?mode=ro", uri=True)
        except sqlite3.Error:
            continue
        try:
            rows.extend(conn.execute("SELECT " + columns + " FROM cookies").fetchall())
        except sqlite3.Error:
            continue
        finally:
            conn.close()
    return rows


def _cookie_names(profile: str) -> set[str]:
    return {str(row[0]) for row in _cookie_rows(profile, "name") if row and row[0]}


def _read_cookies(profile: str) -> dict[str, str]:
    cookies: dict[str, str] = {}
    for name, encrypted in _cookie_rows(profile, "name, encrypted_value"):
        value = _decrypt_value(bytes(encrypted or b""))
        if isinstance(name, str) and value:
            cookies[name] = value
    return cookies


def _wait_cookie(profile: str, browser: subprocess.Popen) -> bool:
    deadline = time.monotonic() + COOKIE_WAIT_S
    while time.monotonic() < deadline:
        if PASS_COOKIE in _cookie_names(profile):
            return True
        if browser.poll() is not None:
            return False
        time.sleep(1.0)
    return PASS_COOKIE in _cookie_names(profile)


def _request_headers(sigs: Mapping[str, str]) -> dict[str, str]:
    headers = {
        "User-Agent": sigs.get("user-agent", ""),
        "Accept": sigs.get("accept")
        or "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": sigs.get("accept-language") or "en-US,en;q=0.9",
        "Accept-Encoding": sigs.get("accept-encoding") or "gzip, deflate, br, zstd",
        "Sec-Fetch-Dest": "document",
        "Sec-Fetch-Mode": "navigate",
        "Sec-Fetch-Site": "none",
    }
    for name in HINTS:
        if sigs.get(name):
            headers[name] = sigs[name]
    return headers


def open_browser_door(url: str) -> BrowserClearance:
    """Open ``url`` once in plain Chromium and return the in-memory pass."""

    home = tempfile.TemporaryDirectory(prefix="sofifa-door-")
    screen: XScreen | None = None
    browser: subprocess.Popen | None = None
    xvfb: subprocess.Popen | None = None
    try:
        try:
            xvfb = _start_xvfb()
        except BrowserDoorError:
            raise
        except Exception as exc:
            raise BrowserDoorError("xvfb_failed") from exc
        display = xvfb.display  # type: ignore[attr-defined]
        try:
            screen = XScreen(display)
        except Exception as exc:
            raise BrowserDoorError("screen_failed") from exc
        blank = screen.grab()
        if len(blank.data) < blank.width * blank.height * 4:
            raise BrowserDoorError("grab_short")
        sigs = _signatures(home.name, display)
        profile = os.path.join(home.name, "profile")
        browser = _launch(
            home.name,
            display,
            [
                *CHROMIUM_ARGS,
                "--user-data-dir=" + profile,
                "--window-size=%d,%d" % WINDOW,
                "--window-position=0,0",
                "--lang=en-US",
                url,
            ],
        )
        outcome = watch_challenge(screen, alive=lambda: browser.poll() is None)
        if outcome.get("cleared"):
            _wait_cookie(profile, browser)
        _stop_proc(browser)
        browser = None
        time.sleep(0.4)
        cookies = _read_cookies(profile)
        if PASS_COOKIE not in cookies:
            reason = outcome.get("reason") or "cookie_missing"
            logger.info("sofifa browser door shut: %s", reason)
            raise BrowserDoorError(str(reason))
        logger.info("sofifa browser door opened")
        return BrowserClearance(cookies=cookies, headers=_request_headers(sigs))
    finally:
        _stop_proc(browser)
        if screen is not None:
            screen.close()
        _stop_proc(xvfb)
        home.cleanup()
