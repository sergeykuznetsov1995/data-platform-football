"""Browser-issued pass for FotMob's Turnstile gate (``HTTP 403 TURNSTILE_SILENT``).

Since 2026-12-15 07:02 UTC the CDN edge in front of ``www.fotmob.com/api/data/*``
answers a request without a valid ``turnstile_verified`` cookie with ``403`` and
the body ``{"code":"TURNSTILE_SILENT"}``.  The web client earns that cookie by
running Cloudflare Turnstile; its last part is the site's signature, so the
transport cannot compute one — it has to come from a browser.  The client keeps
``3.<issued unix time>.<g|s>.<id>.<signature>`` for one day (``g``) or seven
days (``s``).

:class:`TurnstilePassProvider` earns one pass per lifetime with plain Chromium
and no automation protocol, the same way FBref's warm-up does (#2877).  On
2026-12-29 the site rejected the Camoufox/Playwright solver
(:func:`solve_with_camoufox`) with ``challenge_failed`` while that plain
browser was accepted.  The cookie is kept in an atomic JSON state file shared
by every process of the contour.  A refresh holds a file lock, so one browser
runs at a time, and a failed solve is not repeated before its backoff has
passed.

The browser imports stay inside the solve functions, so importing this module
costs nothing for DAG parsing and offline replay.
"""

from __future__ import annotations

import fcntl
import json
import math
import os
import tempfile
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable, Iterator, Optional

from scrapers.base.atomic_state import atomic_write_json
from scrapers.fotmob.request_signature import MAS_HOMEPAGE_URL


TURNSTILE_COOKIE_NAME = "turnstile_verified"
TURNSTILE_REJECTION_CODE = "TURNSTILE_SILENT"
# The web client's own reading of the cookie: ``3.<issued>.<g|s>.<id>.<signature>``.
COOKIE_FORMAT_VERSION = "3"
COOKIE_PARTS = 5
WIDGET_VALIDITY_SECONDS = {"g": 24 * 3600, "s": 7 * 24 * 3600}

STATE_VERSION = 1
STATE_PATH_ENV = "FOTMOB_TURNSTILE_STATE_PATH"
DEFAULT_STATE_PATH = Path(tempfile.gettempdir()) / "fotmob-turnstile-pass" / "pass.json"

# A pass is replaced before the source can see it expire.
EXPIRY_MARGIN_SECONDS = 6 * 3600.0
# Equals the transport's ban pause: a failed solve stops the wave the way a ban
# does, and the next wave is the one that tries the browser again.
FAILURE_BACKOFF_SECONDS = 15 * 60.0
# The source refusing a pass the browser has just earned is not cured by
# another browser session, so that counts as a failed solve too.
FRESH_PASS_SECONDS = 5 * 60.0
# Another process may have replaced the stored pass; the file is read again at
# most this often, and always inside a refresh.
RELOAD_SECONDS = 60.0
# A solve is bounded by the launch and solve timeouts; a waiter gives up after
# as long as a solve can take, plus the click and close time.
LOCK_TIMEOUT_SECONDS = 240.0

LAUNCH_TIMEOUT_SECONDS = 60.0
SOLVE_TIMEOUT_SECONDS = 75.0
POLL_INTERVAL_SECONDS = 1.5
CLICK_ATTEMPTS = 3
# The owner's rule for heavy runs is 8 GiB free; the browser needs less than
# one, so it stays out of the way whenever the host is already close to that.
MIN_AVAILABLE_MEMORY_BYTES = 6 * 1024**3

# The overlay the web client puts over the page while it runs the check.
OVERLAY_STATE_JS = """() => {
  const titles = [...document.querySelectorAll('h1')]
    .map(e => (e.textContent || '').trim()).filter(Boolean);
  return {titles};
}"""
CLICK_TITLE = "Confirm you're human"
FAILED_TITLE = "We couldn't check your browser"


class TurnstileSolveError(RuntimeError):
    """No pass could be earned; ``reason`` names the step that gave up."""

    def __init__(self, reason: str, detail: Optional[str] = None) -> None:
        super().__init__(reason if detail is None else f"{reason}: {detail}")
        self.reason = reason


def is_turnstile_rejection(body: bytes) -> bool:
    """Whether a decoded ``403`` body is the edge's answer to a missing pass."""
    try:
        payload = json.loads(body)
    except (UnicodeDecodeError, ValueError):
        return False
    return isinstance(payload, dict) and payload.get("code") == TURNSTILE_REJECTION_CODE


@dataclass(frozen=True)
class TurnstilePass:
    """One issued cookie value and the time the web client would drop it."""

    value: str
    issued_at: datetime
    expires_at: datetime

    @property
    def widget(self) -> str:
        return self.value.split(".")[2]

    @property
    def cookie_header(self) -> str:
        return f"{TURNSTILE_COOKIE_NAME}={self.value}"


def pass_from_cookie(value: str, expires: Optional[float] = None) -> Optional[TurnstilePass]:
    """The pass carried by a browser cookie, or ``None`` for any other value.

    ``expires`` is the browser's own expiry of the cookie, a unix time in
    seconds; the web client's validity for the widget comes on top of it.
    """
    parts = str(value).split(".")
    if (
        len(parts) != COOKIE_PARTS
        or parts[0] != COOKIE_FORMAT_VERSION
        or parts[2] not in WIDGET_VALIDITY_SECONDS
        or not parts[1].isdigit()
        or not parts[3]
        or not parts[4]
    ):
        return None
    issued_at = datetime.fromtimestamp(int(parts[1]), tz=timezone.utc)
    expires_at = issued_at + timedelta(seconds=WIDGET_VALIDITY_SECONDS[parts[2]])
    if expires is not None and math.isfinite(expires) and expires > 0:
        expires_at = min(expires_at, datetime.fromtimestamp(expires, tz=timezone.utc))
    return TurnstilePass(value=str(value), issued_at=issued_at, expires_at=expires_at)


def parse_meminfo_available(text: str) -> Optional[int]:
    """``MemAvailable`` of a ``/proc/meminfo`` text, in bytes."""
    for line in text.splitlines():
        if line.startswith("MemAvailable:"):
            fields = line.split()
            if len(fields) >= 2 and fields[1].isdigit():
                return int(fields[1]) * 1024
    return None


def available_memory_bytes() -> Optional[float]:
    try:
        return parse_meminfo_available(Path("/proc/meminfo").read_text(encoding="ascii"))
    except (OSError, UnicodeDecodeError):
        return None


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _iso(moment: Optional[datetime]) -> Optional[str]:
    return None if moment is None else moment.astimezone(timezone.utc).isoformat()


def _parse_iso(value: object) -> Optional[datetime]:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=timezone.utc)


@dataclass(frozen=True)
class RefreshOutcome:
    """What one refresh ended with.

    ``issued`` is the pass to use after the call.  ``attempted`` tells whether
    this call ran the browser; ``cancelled`` that the wave asked it to stop,
    which is not a verdict of the source.
    """

    issued: Optional[TurnstilePass]
    attempted: bool = False
    cancelled: bool = False


@dataclass
class _State:
    pass_: Optional[TurnstilePass] = None
    last_failure_at: Optional[datetime] = None
    last_error: Optional[str] = None


def _kill_browser_children() -> int:
    """Kill the Camoufox processes this process spawned, and only those.

    Runs on a watchdog thread, so it must not touch Playwright objects: the
    browser's death is what makes a blocked call raise.  Playwright's driver is
    spared for the reason FBref's transport records: killing it breaks every
    later session of this process.
    """
    import psutil

    try:
        children = psutil.Process().children(recursive=True)
    except psutil.Error:
        return 0
    killed = 0
    for child in children:
        try:
            name = (child.name() or "").casefold()
            if "camoufox" in name or "firefox" in name:
                child.kill()
                killed += 1
        except psutil.Error:
            continue
    return killed


def solve_with_camoufox(
    *,
    launch_timeout_seconds: float = LAUNCH_TIMEOUT_SECONDS,
    timeout_seconds: float = SOLVE_TIMEOUT_SECONDS,
    click_attempts: int = CLICK_ATTEMPTS,
    cancel_check: Optional[Callable[[], bool]] = None,
) -> TurnstilePass:
    """Earn one pass by opening the homepage the way a visitor's browser does.

    The launch follows FBref's transport: the pinned Camoufox build with the
    Windows fingerprint and its font set, ``humanize``, a private home, and one
    click on the Turnstile checkbox when the site asks for it.
    """
    if cancel_check is not None and cancel_check():
        raise TurnstileSolveError("cancelled")
    memory = available_memory_bytes()
    if memory is not None and memory < MIN_AVAILABLE_MEMORY_BYTES:
        raise TurnstileSolveError("low_memory", f"MemAvailable={int(memory)}")
    try:
        from camoufox.addons import DefaultAddons
        from camoufox.sync_api import Camoufox
        from scrapers.fbref.browser_runtime import (
            CAMOUFOX_FIREFOX_MAJOR,
            CAMOUFOX_TARGET_OS,
            EXECUTABLE_PATH,
            FONTCONFIG_FILE,
            FONTCONFIG_PATH,
        )
    except ImportError as exc:
        raise TurnstileSolveError("browser_unavailable", str(exc)) from exc

    runtime_home = tempfile.TemporaryDirectory(prefix="fotmob-camoufox-home-")
    cache_home = os.path.join(runtime_home.name, ".cache")
    os.mkdir(cache_home, mode=0o700)
    # Give Firefox a private writable home: the image seals ``/home/airflow``
    # read-only, and fontconfig would otherwise wait out the launch timeout.
    env = {
        "FONTCONFIG_FILE": FONTCONFIG_FILE.name,
        "FONTCONFIG_PATH": str(FONTCONFIG_PATH),
        "HOME": runtime_home.name,
        "XDG_CACHE_HOME": cache_home,
    }
    watchdog = threading.Timer(
        launch_timeout_seconds + timeout_seconds + 15.0, _kill_browser_children
    )
    watchdog.daemon = True
    watchdog.start()
    try:
        with Camoufox(
            headless="virtual",
            humanize=True,
            exclude_addons=list(DefaultAddons),
            executable_path=EXECUTABLE_PATH,
            ff_version=CAMOUFOX_FIREFOX_MAJOR,
            os=CAMOUFOX_TARGET_OS,
            i_know_what_im_doing=True,
            env=env,
            geoip=False,
        ) as browser:
            context = browser.new_context(service_workers="block")
            # FBref's resource policy: heavy static assets are dropped, the
            # check and its scripts reach the page untouched.
            context.route(
                "**/*",
                lambda route: (
                    route.abort()
                    if route.request.resource_type in {"image", "media", "font"}
                    else route.continue_()
                ),
            )
            page = context.new_page()
            started = time.monotonic()
            page.goto(MAS_HOMEPAGE_URL, wait_until="domcontentloaded", timeout=launch_timeout_seconds * 1000)
            value: Optional[str] = None
            expires: Optional[float] = None
            clicks = 0
            while time.monotonic() - started < timeout_seconds:
                if cancel_check is not None and cancel_check():
                    raise TurnstileSolveError("cancelled")
                time.sleep(POLL_INTERVAL_SECONDS)
                try:
                    titles = page.evaluate(OVERLAY_STATE_JS)["titles"]
                except Exception:  # the page may be navigating
                    titles = []
                if FAILED_TITLE in titles:
                    raise TurnstileSolveError("challenge_failed")
                cookie = next(
                    (
                        item
                        for item in context.cookies([MAS_HOMEPAGE_URL])
                        if item["name"] == TURNSTILE_COOKIE_NAME and item.get("value")
                    ),
                    None,
                )
                if cookie is not None:
                    value = str(cookie["value"])
                    browser_expires = cookie.get("expires")
                    expires = (
                        float(browser_expires)
                        if isinstance(browser_expires, (int, float))
                        else None
                    )
                    break
                if CLICK_TITLE in titles and clicks < click_attempts:
                    for frame in page.frames:
                        if "challenges.cloudflare.com" in (frame.url or ""):
                            # The checkbox sits about 30 px in from the widget's
                            # left edge, vertically centered.
                            box = frame.locator("body").bounding_box()
                            if box is not None:
                                page.mouse.click(box["x"] + 30, box["y"] + box["height"] / 2)
                                clicks += 1
                            break
    except TurnstileSolveError:
        raise
    except Exception as exc:
        raise TurnstileSolveError("browser_failed", type(exc).__name__) from exc
    finally:
        watchdog.cancel()
        runtime_home.cleanup()

    if value is None:
        raise TurnstileSolveError("timeout", f"clicks={clicks}")
    issued = pass_from_cookie(value, expires)
    if issued is None:
        raise TurnstileSolveError("unexpected_cookie")
    return issued


# Same flags as FBref's plain-Chromium warm-up.  No debugging port and no
# automation protocol: the site treats those as a remote control and refuses
# the checkbox.  Kept equal to ``chromium_warmup.CHROMIUM_ARGS``.
_PLAIN_CHROMIUM_ARGS = (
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
_CHROMIUM_WINDOW = (1280, 800)
_CHROMIUM_SCREEN = (1920, 1080)
_CHROMIUM_SOLVE_TIMEOUT_SECONDS = 80.0
_CHROMIUM_COOKIE_WAIT_SECONDS = 25.0
_CHROMIUM_SETTLE_SECONDS = 3.0
_CHROMIUM_CLICK_ATTEMPTS = 2
_CHROMIUM_POLL_SECONDS = 1.5


def _cookie_paths(profile: str) -> tuple:
    """Where Chromium writes the site's cookies, old layout and current one."""

    return (
        os.path.join(profile, "Default", "Cookies"),
        os.path.join(profile, "Default", "Network", "Cookies"),
    )


def _cookie_file_with(profile: str, present) -> Optional[str]:
    for path in _cookie_paths(profile):
        try:
            found = present(path, TURNSTILE_COOKIE_NAME)
        except Exception:
            found = False
        if found:
            return path
    return None


def _stop_plain_browser(browser) -> None:
    """Ask the browser to exit so it flushes its cookie file, then kill it."""

    if browser is None:
        return
    try:
        running = browser.poll() is None
    except Exception:
        running = True
    if not running:
        return
    try:
        browser.terminate()
        browser.wait(timeout=12)
    except Exception:
        killer = getattr(browser, "kill", None)
        if not callable(killer):
            return
        try:
            killer()
            browser.wait(timeout=5)
        except Exception:
            pass


def solve_with_chromium(
    *,
    cancel_check: Optional[Callable[[], bool]] = None,
    timeout_seconds: float = _CHROMIUM_SOLVE_TIMEOUT_SECONDS,
    cookie_wait_seconds: float = _CHROMIUM_COOKIE_WAIT_SECONDS,
    settle_seconds: float = _CHROMIUM_SETTLE_SECONDS,
    click_attempts: int = _CHROMIUM_CLICK_ATTEMPTS,
    poll_seconds: float = _CHROMIUM_POLL_SECONDS,
    chromium: Optional[str] = None,
    display_factory: Optional[Callable[[], object]] = None,
    screen_factory: Optional[Callable[[str], object]] = None,
    popen: Optional[Callable[..., object]] = None,
    cookie_present_fn: Optional[Callable[[str, str], bool]] = None,
    cookie_reader: Optional[Callable[[str], dict]] = None,
    checkbox_finder: Optional[Callable[[object], Optional[tuple]]] = None,
    sleep: Callable[[float], None] = time.sleep,
    monotonic: Callable[[], float] = time.monotonic,
) -> TurnstilePass:
    """Earn one pass by opening the homepage in plain Chromium.

    Nothing attaches to the browser.  The checkbox is read off the screen and
    clicked through the X server, and the cookie is read from Chromium's own
    file after the process has been asked to exit.  Callers that only need a
    different browser pass the pieces in; the contour uses the defaults.
    """

    if cancel_check is not None and cancel_check():
        raise TurnstileSolveError("cancelled")
    memory = available_memory_bytes()
    if memory is not None and memory < MIN_AVAILABLE_MEMORY_BYTES:
        raise TurnstileSolveError("low_memory", f"MemAvailable={int(memory)}")

    import shutil
    import subprocess

    if (
        chromium is None
        or display_factory is None
        or screen_factory is None
        or cookie_present_fn is None
        or cookie_reader is None
        or checkbox_finder is None
    ):
        from scrapers.fbref.camoufox_fetch import NativeInputScreen
        from scrapers.fbref.chromium_warmup import (
            CHROMIUM_EXECUTABLE,
            XScreen,
            checkbox_center,
            cookie_present,
            read_cookie_file,
        )

        chromium = chromium or CHROMIUM_EXECUTABLE
        display_factory = display_factory or (lambda: NativeInputScreen(size=_CHROMIUM_SCREEN))
        screen_factory = screen_factory or XScreen
        cookie_present_fn = cookie_present_fn or cookie_present
        cookie_reader = cookie_reader or read_cookie_file
        checkbox_finder = checkbox_finder or checkbox_center
    if not os.path.isfile(chromium) and shutil.which(chromium) is None:
        raise TurnstileSolveError("browser_unavailable", chromium)
    popen = popen or subprocess.Popen

    display = None
    screen = None
    browser = None
    home = None
    profile: Optional[str] = None
    clicks = 0
    value: Optional[str] = None
    try:
        assert display_factory is not None and screen_factory is not None
        assert cookie_present_fn is not None and cookie_reader is not None
        assert checkbox_finder is not None
        display = display_factory()
        display_name = display.start()
        # The image seals /home/airflow.  Keep the profile on the writable temp dir.
        home = tempfile.TemporaryDirectory(prefix="fotmob-chromium-home-", dir="/tmp")
        profile = os.path.join(home.name, "profile")
        os.mkdir(profile, mode=0o700)
        cache = os.path.join(home.name, ".cache")
        os.mkdir(cache, mode=0o700)
        screen = screen_factory(display_name)
        env = dict(os.environ)
        env.update(
            HOME=home.name,
            XDG_CACHE_HOME=cache,
            DISPLAY=display_name,
            TZ="UTC",
        )
        browser = popen(
            [
                chromium,
                *_PLAIN_CHROMIUM_ARGS,
                "--user-data-dir=" + profile,
                "--window-size=%d,%d" % _CHROMIUM_WINDOW,
                "--window-position=0,0",
                "--lang=en-US",
                MAS_HOMEPAGE_URL,
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            env=env,
            cwd=home.name,
        )
        started = monotonic()
        center = None
        seen_at: Optional[float] = None
        while monotonic() - started < timeout_seconds:
            if cancel_check is not None and cancel_check():
                raise TurnstileSolveError("cancelled")
            sleep(poll_seconds)
            if browser.poll() is not None:
                raise TurnstileSolveError("browser_failed", "exited")
            if _cookie_file_with(profile, cookie_present_fn) is not None:
                break
            found = checkbox_finder(screen.grab())
            if found is None:
                center = None
                seen_at = None
                continue
            if found != center:
                center = found
                seen_at = monotonic()
                continue
            if (
                clicks >= click_attempts
                or seen_at is None
                or monotonic() - seen_at < settle_seconds
            ):
                continue
            screen.click(found[0], found[1])
            clicks += 1
            # Do not hammer the same settled box on the next poll.
            seen_at = monotonic()
        else:
            # The checkbox wait ended.  Chromium may still be flushing the cookie.
            deadline = monotonic() + cookie_wait_seconds
            while monotonic() < deadline:
                if cancel_check is not None and cancel_check():
                    raise TurnstileSolveError("cancelled")
                if _cookie_file_with(profile, cookie_present_fn) is not None:
                    break
                sleep(poll_seconds)
    except TurnstileSolveError:
        raise
    except Exception as exc:
        raise TurnstileSolveError("browser_failed", type(exc).__name__) from exc
    finally:
        _stop_plain_browser(browser)
        if profile is not None and cookie_reader is not None and cookie_present_fn is not None:
            path = _cookie_file_with(profile, cookie_present_fn)
            if path is not None:
                try:
                    found_cookies = cookie_reader(path)
                except Exception:
                    found_cookies = None
                if isinstance(found_cookies, dict):
                    raw = found_cookies.get(TURNSTILE_COOKIE_NAME)
                    if isinstance(raw, str):
                        value = raw
        if screen is not None:
            closer = getattr(screen, "close", None)
            if callable(closer):
                try:
                    closer()
                except Exception:
                    pass
        if home is not None:
            try:
                home.cleanup()
            except Exception:
                pass
        if display is not None:
            stopper = getattr(display, "stop", None)
            if callable(stopper):
                try:
                    stopper()
                except Exception:
                    pass

    # ``finally`` stops the browser first, which is what flushes the cookie file.
    if not isinstance(value, str):
        reason = "challenge_failed" if clicks else "timeout"
        raise TurnstileSolveError(reason, f"clicks={clicks}")
    issued = pass_from_cookie(value)
    if issued is None:
        raise TurnstileSolveError("unexpected_cookie")
    return issued


class TurnstilePassProvider:
    """One stored pass for every worker of the contour, refreshed on demand."""

    def __init__(
        self,
        state_path: Optional[os.PathLike] = None,
        *,
        solve: Callable[..., TurnstilePass] = solve_with_chromium,
        clock: Callable[[], datetime] = _utc_now,
        expiry_margin_seconds: float = EXPIRY_MARGIN_SECONDS,
        failure_backoff_seconds: float = FAILURE_BACKOFF_SECONDS,
        reload_seconds: float = RELOAD_SECONDS,
        lock_timeout_seconds: float = LOCK_TIMEOUT_SECONDS,
    ) -> None:
        self._state_path = Path(state_path if state_path is not None else DEFAULT_STATE_PATH)
        self._lock_path = self._state_path.with_name(self._state_path.name + ".lock")
        self._solve = solve
        self._clock = clock
        self._expiry_margin = timedelta(seconds=max(0.0, float(expiry_margin_seconds)))
        self._failure_backoff = timedelta(seconds=max(0.0, float(failure_backoff_seconds)))
        self._reload_seconds = max(0.0, float(reload_seconds))
        self._lock_timeout_seconds = max(0.0, float(lock_timeout_seconds))
        self._lock = threading.Lock()
        self._state = _State()
        self._loaded_at: Optional[datetime] = None
        self.solve_failures = 0
        self.last_error: Optional[str] = None

    @classmethod
    def from_env(cls, environ: Optional[dict] = None, **kwargs) -> "TurnstilePassProvider":
        source = os.environ if environ is None else environ
        configured = source.get(STATE_PATH_ENV)
        return cls(Path(configured) if configured else None, **kwargs)

    @property
    def state_path(self) -> Path:
        return self._state_path

    def current(self) -> Optional[TurnstilePass]:
        """The stored pass while the source should still accept it."""
        now = self._clock()
        with self._lock:
            if self._loaded_at is None or now - self._loaded_at >= timedelta(seconds=self._reload_seconds):
                self._state = self._read_state()
                self._loaded_at = now
            stored = self._state.pass_
            return stored if stored is not None and self._accepted(stored, now) else None

    def refresh(
        self, stale: Optional[TurnstilePass], *, cancel_check: Optional[Callable[[], bool]] = None
    ) -> RefreshOutcome:
        """A pass other than ``stale``, running the browser at most once.

        Workers that reach a refresh while another one is already solving get
        that solve's result: in this process through the lock, in another one
        through the stored pass.
        """
        with self._lock:
            with self._file_lock() as locked:
                now = self._clock()
                self._state = self._read_state()
                self._loaded_at = now
                stored = self._state.pass_
                if stored is not None and stored != stale and self._accepted(stored, now):
                    return RefreshOutcome(stored)
                if not locked or self._in_backoff(now):
                    self.last_error = self._state.last_error
                    return RefreshOutcome(None)
                if (
                    stored is not None
                    and stored == stale
                    and now - stored.issued_at < timedelta(seconds=FRESH_PASS_SECONDS)
                ):
                    self.last_error = "fresh pass rejected"
                    self._state.last_failure_at = now
                    self._state.last_error = self.last_error
                    self._write_state()
                    return RefreshOutcome(None)
                try:
                    issued = self._solve(cancel_check=cancel_check)
                except TurnstileSolveError as exc:
                    if exc.reason == "cancelled":
                        return RefreshOutcome(None, attempted=True, cancelled=True)
                    self.solve_failures += 1
                    self.last_error = str(exc)
                    self._state.last_failure_at = now
                    self._state.last_error = str(exc)
                    self._write_state()
                    return RefreshOutcome(None, attempted=True)
                self._state.pass_ = issued
                self._state.last_failure_at = None
                self._state.last_error = None
                self.last_error = None
                self._write_state()
                return RefreshOutcome(issued, attempted=True)

    def diagnostics(self) -> tuple[int, Optional[str]]:
        return self.solve_failures, self.last_error

    @contextmanager
    def _file_lock(self) -> Iterator[bool]:
        """Yield whether the contour-wide lock is held; never raises on contention."""
        self._state_path.parent.mkdir(parents=True, exist_ok=True)
        descriptor = os.open(self._lock_path, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            deadline = time.monotonic() + self._lock_timeout_seconds
            while True:
                try:
                    fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except OSError:
                    if time.monotonic() >= deadline:
                        yield False
                        return
                    time.sleep(0.2)
            try:
                yield True
            finally:
                fcntl.flock(descriptor, fcntl.LOCK_UN)
        finally:
            os.close(descriptor)

    def _accepted(self, issued: TurnstilePass, now: datetime) -> bool:
        return now + self._expiry_margin < issued.expires_at

    def _in_backoff(self, now: datetime) -> bool:
        failed_at = self._state.last_failure_at
        return failed_at is not None and now - failed_at < self._failure_backoff

    def _read_state(self) -> _State:
        try:
            payload = json.loads(self._state_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return _State()
        if not isinstance(payload, dict) or payload.get("version") != STATE_VERSION:
            return _State()
        state = _State(
            last_failure_at=_parse_iso(payload.get("last_failure_at")),
            last_error=payload.get("last_error") if isinstance(payload.get("last_error"), str) else None,
        )
        issued_at = _parse_iso(payload.get("issued_at"))
        expires_at = _parse_iso(payload.get("expires_at"))
        value = payload.get("value")
        if isinstance(value, str) and issued_at is not None and expires_at is not None:
            state.pass_ = TurnstilePass(value=value, issued_at=issued_at, expires_at=expires_at)
        return state

    def _write_state(self) -> None:
        issued = self._state.pass_
        atomic_write_json(
            self._state_path,
            {
                "version": STATE_VERSION,
                "value": issued.value if issued is not None else None,
                "issued_at": _iso(issued.issued_at) if issued is not None else None,
                "expires_at": _iso(issued.expires_at) if issued is not None else None,
                "last_failure_at": _iso(self._state.last_failure_at),
                "last_error": self._state.last_error,
            },
        )
        # The value opens the source to whoever holds it.
        os.chmod(self._state_path, 0o600)
