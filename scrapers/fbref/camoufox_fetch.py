"""
Camoufox transport for FBref (Cloudflare Turnstile bypass).
====================================================================

FBref now serves a Cloudflare **managed interstitial** ("Just a moment…")
that nodriver + Chromium 149 cannot pass — Cloudflare detects the automated
Chromium regardless of proxy, WebGL renderer, click, or stealth (diagnosed
2026-07-01). The project's SofaScore transport already beats Turnstile with
**Camoufox** (anti-detect Firefox, C++-level fingerprint spoofing + geoip);
the same engine passes FBref's harder interstitial when driven with
``humanize=True`` and an explicit click on the Turnstile checkbox
(live-proven on 3/3 residential exit IPs).

This module wraps a warm Camoufox session:
- one Firefox instance per session, cf_clearance reused across pages
- Turnstile solver: locate the challenges.cloudflare.com iframe and click
  its checkbox, poll until the real page (a ``<table>``) appears
- resource blocking (image/media/font/stylesheet + analytics) to cut proxy
  bytes, always passing Cloudflare/Turnstile assets so the challenge renders
- rx+tx byte accounting from ``request.sizes()`` for the traffic guard

Requirements (already in the image, do NOT bump):
- camoufox 0.4.11 + pinned Camoufox 152.0.4-beta.26 binary
- playwright < 1.60 (1.60 crashes Camoufox on page errors — camoufox#617)
- a residential proxy (Turnstile 403s on a datacenter IP)
"""

import asyncio
import base64
import hashlib
import importlib
import ipaddress
import json
import logging
import os
import re
import select
import shutil
import stat
import subprocess
import threading
import time
from collections import Counter
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Callable, Dict, Literal, NoReturn, Optional, Union
from urllib.parse import quote, urljoin, urlsplit, urlunsplit

from scrapers.fbref.browser_runtime import (
    CAMOUFOX_FIREFOX_MAJOR,
    CAMOUFOX_TARGET_OS,
    EXECUTABLE_PATH,
    FONTCONFIG_FILE,
    FONTCONFIG_PATH,
)
from scrapers.fbref.constants import FBREF_UNCOMMENT_TABLES_JS

logger = logging.getLogger(__name__)


# Non-essential resource types aborted to cut proxy bytes. FBref is static
# HTML parsed server-side (BeautifulSoup + comment extraction), so it never
# needs images/media/fonts/CSS; blocking them materially reduces proxy spend.
_BLOCK_RESOURCE_TYPES = frozenset({"image", "media", "font", "stylesheet"})

# Cloudflare / Turnstile assets — ALWAYS pass (even css/font/img the challenge
# iframe pulls), or the bare type-block starves a visible challenge and breaks
# the bypass. Checked BEFORE the type block.
_ALLOW_URL_SUBSTRINGS = (
    "challenges.cloudflare.com",
    "turnstile.cloudflare.com",
    "/cdn-cgi/challenge-platform/",
)

# Analytics / tracking hosts aborted regardless of type. Do NOT add
# challenges/turnstile.cloudflare.com here — they are required for the bypass.
_BLOCK_URL_SUBSTRINGS = (
    # FBref autocomplete cache (~1.65 MB, top per-URL consumer in the #616
    # audit). CDP-pattern blocking missed it (activated after first load);
    # Playwright route() is registered before the first navigation, so the
    # block is effective here.
    "fbref.com/short/inc/",
    "google-analytics.com", "googletagmanager.com", "doubleclick.net",
    "googlesyndication.com", "googleadservices.com", "googletagservices.com",
    "facebook.net", "facebook.com/tr", "twitter.com/i/", "platform.twitter.com",
    "amazon-adsystem.com", "adsafeprotected.com", "adsrvr.org",
    "scorecardresearch.com", "quantserve.com", "cloudflareinsights.com",
    "newrelic.com", "nr-data.net", "hotjar.com", "segment.io", "mixpanel.com",
    "snap.licdn.com", "bat.bing.com", "hs-scripts.com", "hs-analytics.net",
)

# Cloudflare interstitial markers shared by the raw-response contract.
_CF_MARKERS = (
    "just a moment", "checking your browser", "cf-browser-verification",
    "challenge-running", "cf_chl_opt",
)

# Facts of a Cloudflare interstitial, read when a warm-up attempt ran out
# (#2819): the challenge type, whether a Turnstile widget is rendered and asks
# for a click, the stage heading and the error block. Hostnames, sizes and
# short texts only — never a path, query, address or challenge token.
_CHALLENGE_SHELL_FACTS_JS = """() => {
  const text = (sel) => {
    const el = document.querySelector(sel);
    return el ? (el.innerText || el.textContent || '') : null;
  };
  const opt = globalThis._cf_chl_opt;
  let timezone = null;
  try { timezone = Intl.DateTimeFormat().resolvedOptions().timeZone || null; } catch (e) {}
  return {
    cType: opt && typeof opt.cType === 'string' ? opt.cType : null,
    cvId: opt && /^\\d{1,20}$/.test(String(opt.cvId)) ? String(opt.cvId) : null,
    optKeys: opt && typeof opt === 'object' ? Object.keys(opt).slice(0, 40) : null,
    stageTitle: text('.spacer-title') || text('#challenge-stage h1') || text('h1'),
    errorText: ['#challenge-error-text', '.cf-error-code']
      .map(text).filter(Boolean).join(' | '),
    containers: Array.from(document.querySelectorAll('.cf-turnstile'))
      .slice(0, 3).map((el) => ({
        size: el.getAttribute('data-size') || null,
        width: el.clientWidth,
        height: el.clientHeight,
      })),
    userAgent: navigator.userAgent,
    webdriver: navigator.webdriver === true,
    timezone,
    cookieNames: document.cookie.split(';').map((c) => c.split('=')[0].trim())
      .filter(Boolean).slice(0, 6),
  };
}"""

_CHALLENGE_WIDGET_FACTS_JS = """() => {
  const body = document.body;
  return {
    checkbox: !!document.querySelector('input[type=checkbox], [role=checkbox]'),
    text: body ? (body.innerText || body.textContent || '') : '',
    width: document.documentElement ? document.documentElement.scrollWidth : 0,
    height: document.documentElement ? document.documentElement.scrollHeight : 0,
  };
}"""

_CHALLENGE_FRAME_HOSTS = frozenset({
    "challenges.cloudflare.com", "turnstile.cloudflare.com",
})
_DIAGNOSTIC_IPV4_RE = re.compile(r"\b\d{1,3}(?:\.\d{1,3}){3}\b")
_DIAGNOSTIC_LONG_TOKEN_RE = re.compile(r"[A-Za-z0-9_\-]{16,}")
_DIAGNOSTIC_ERROR_CODE_RE = re.compile(r"\b(\d{3,7})\b")
_DIAGNOSTIC_FIREFOX_RE = re.compile(r"Firefox/(\d+)")
_DIAGNOSTIC_KEY_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,23}")
# A word a challenge reply may carry into the log: lowercase, no dot and
# no colon, so no address and no dotted host can pass as one.
_DIAGNOSTIC_WORD_RE = re.compile(r"[a-z][a-z0-9_-]{0,23}")
_DIAGNOSTIC_HEX_ID_RE = re.compile(r"[0-9a-f]{8,}")
# Site challenge replies kept as shapes per attempt, and the largest body
# read for that.
_CHALLENGE_REPLY_LIMIT = 4
_CHALLENGE_REPLY_BYTES_LIMIT = 262144

# One sample of the interstitial per poll. The challenge type is a word from
# a fixed vocabulary (managed, non-interactive, interactive); it can be gone
# by the time the attempt ends.
_CHALLENGE_STAGE_FACTS_JS = """() => {
  const el = document.querySelector('.spacer-title')
    || document.querySelector('#challenge-stage h1') || document.querySelector('h1');
  const opt = globalThis._cf_chl_opt;
  const cType = opt && typeof opt.cType === 'string' && /^[a-z-]{1,24}$/.test(opt.cType)
    ? opt.cType : null;
  return {stage: el ? (el.innerText || el.textContent || '') : null, cType};
}"""

# Profile ``native`` (#2842). Camoufox's own virtual screen is one pixel wide,
# so a pointer driven by the operating system never reaches the page. This
# screen holds the 1280x720 window with its browser chrome.
NATIVE_INPUT_SCREEN = (1920, 1080)
XVFB_START_TIMEOUT_S = 10.0
# The interstitial draws a spinner first and the checkbox widget a few seconds
# later; the widget took a system click 12.8 s after its box appeared (direct
# probes 24-25.12.2026) and was not tried sooner.
NATIVE_WIDGET_SETTLE_S = 10.0
# The checkbox centre, in pixels from the left edge of the widget's box.
TURNSTILE_CHECKBOX_OFFSET_PX = 22
SYSTEM_CLICK_STEP_SLEEP_S = 0.018
SYSTEM_CLICK_APPROACH_SLEEP_S = 0.15
SYSTEM_CLICK_PRESS_SLEEP_S = 0.09
SYSTEM_CLICK_PAUSE_S = 0.3
# A clicked warm-up waits longer than the production one: the widget appears
# about 12 s after the navigation and answers about 15 s after the click.
NATIVE_SOLVE_TIMEOUT_S = 90.0
# After the site answers a click with another challenge, the browser may close
# only over an idle page: a download cut short leaves the paid lease's byte
# accounting uncertain. The interstitial starts its next challenge at once, so
# the requests already admitted are few and short.
PAGE_DRAIN_TIMEOUT_S = 12.0

# Opt-in warm-up launch profiles (#2823), named by FBREF_CAMOUFOX_WARMUP_PROFILE
# (comma-separated; every browser start takes the next one). Unset or empty is
# the production launch, unchanged.
WARMUP_LAUNCH_PROFILE_ENV = "FBREF_CAMOUFOX_WARMUP_PROFILE"

# The metered preferences leave Firefox without an RTCPeerConnection at all
# (media.peerconnection.enabled=false). A desktop Firefox always has one, so
# the missing API is an easy way to tell this browser from a person's. The
# profile brings the API back through Camoufox's own switch, and the ICE
# guards keep it from opening one socket below the routing. Checked on the
# pinned build: the page sees only the candidates Camoufox makes up for the
# exit address, real gathering never starts, and the browser tree opens no
# UDP or outbound TCP socket.
WARMUP_LAUNCH_PROFILES = {
    "webrtc": {
        "launch": {"block_webrtc": False},
        "prefs": {
            "media.peerconnection.enabled": True,
            "media.peerconnection.ice.proxy_only": True,
            "media.peerconnection.ice.no_host": True,
            "media.peerconnection.ice.default_address_only": True,
            "media.peerconnection.ice.tcp": False,
            "media.peerconnection.ice.link_local": False,
        },
    },
    # A full-size screen of the browser's own and a click from the operating
    # system. Playwright's pointer events reach the page tagged "no input
    # device" (mozInputSource 0, empty pointerType) and the interstitial's
    # checkbox ignores them; an X server event arrives as a mouse and the
    # checkbox takes it. The widget's frame is also missing from Playwright's
    # frame list on this interstitial, so the checkbox is looked up by the
    # layout of the page. Nothing changes in the launch options themselves.
    "native": {
        "launch": {},
        "prefs": {},
        "screen": NATIVE_INPUT_SCREEN,
    },
}

# Xvfb arguments of Camoufox's own virtual display, without the screen size and
# without shared memory (the container's segment limit is easily exhausted).
XVFB_SCREEN_ARGS = (
    "-ac",
    "-nolisten", "tcp",
    "-extension", "RENDER",
    "+extension", "GLX",
    "-extension", "COMPOSITE",
    "-extension", "XVideo",
    "-extension", "XVideo-MotionCompensation",
    "-extension", "XINERAMA",
    "-fp", "built-ins",
    "-nocursor",
    "-br",
)


class NativeInputScreen:
    """A private X screen of ``NATIVE_INPUT_SCREEN`` for one browser session.

    Xvfb reports the display it picked through ``-displayfd``. Nothing else is
    told that name, so input injected into the screen reaches only the window
    of this session's browser.
    """

    def __init__(self, *, size: tuple, xvfb_path: Optional[str] = None) -> None:
        self.size = (int(size[0]), int(size[1]))
        self._xvfb_path = xvfb_path
        self._proc: Optional[subprocess.Popen] = None
        self.display: Optional[str] = None

    def start(self) -> str:
        if self._proc is not None:
            raise RuntimeError("native input screen is already started")
        executable = self._xvfb_path or shutil.which("Xvfb")
        if not executable:
            raise RuntimeError(
                "Xvfb is not installed: the native warm-up profile needs it"
            )
        read_fd, write_fd = os.pipe()
        try:
            self._proc = subprocess.Popen(  # nosec — fixed argv, no shell
                [
                    executable, "-displayfd", str(write_fd),
                    "-screen", "0",
                    f"{self.size[0]}x{self.size[1]}x24",
                    *XVFB_SCREEN_ARGS,
                ],
                pass_fds=(write_fd,),
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
        except BaseException:
            os.close(read_fd)
            os.close(write_fd)
            self._proc = None
            raise
        os.close(write_fd)
        chunks: list[bytes] = []
        try:
            deadline = time.monotonic() + XVFB_START_TIMEOUT_S
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                ready, _, _ = select.select([read_fd], [], [], remaining)
                if not ready:
                    break
                chunk = os.read(read_fd, 16)
                chunks.append(chunk)
                if not chunk or b"\n" in chunk:
                    break
            number = b"".join(chunks).decode("ascii", "replace").strip()
            if not number.isdigit() or self._proc.poll() is not None:
                raise RuntimeError(
                    "Xvfb did not report a display "
                    f"(exit={self._proc.returncode}, reported={number[:8]!r})"
                )
        except BaseException:
            self.stop()
            raise
        finally:
            os.close(read_fd)
        self.display = ":" + number
        return self.display

    def stop(self) -> None:
        """Never raises: a cleanup must not hide the failure that led to it."""

        proc, self._proc, self.display = self._proc, None, None
        if proc is None:
            return
        try:
            if proc.poll() is None:
                proc.terminate()
                proc.wait(timeout=5.0)
        except Exception:  # noqa: BLE001 — best-effort cleanup
            try:
                proc.kill()
                proc.wait(timeout=2.0)
            except Exception:  # noqa: BLE001
                pass


# The checkbox widget of the Cloudflare interstitial, by layout. While the
# challenge is still preparing, its box holds a small spinner; once the widget
# is in, the box is 55-80 px high with no such square inside.
_TURNSTILE_WIDGET_BOX_JS = """() => {
  const root = document.querySelector('.main-content')
    || document.querySelector('#challenge-stage');
  if (!root) return null;
  for (const el of root.querySelectorAll('div')) {
    const r = el.getBoundingClientRect();
    if (r.width < 200 || r.height < 55 || r.height > 80) continue;
    // The widget's words sit in a frame the page cannot read: a box with
    // text of its own is something else.
    if ((el.innerText || '').trim()) continue;
    const spinner = Array.from(el.querySelectorAll('div')).some((child) => {
      const c = child.getBoundingClientRect();
      return c.width > 0 && c.width <= 32 && c.height > 0 && c.height <= 32;
    });
    // A widget still loading. Nothing further down is the widget either.
    if (spinner) return null;
    return {x: r.x, y: r.y, width: r.width, height: r.height};
  }
  return null;
}"""

# Where Firefox puts the top-left corner of the viewport on the screen, in CSS
# pixels, and the ratio between CSS and screen pixels.
_VIEWPORT_SCREEN_ORIGIN_JS = """() => ({
  x: window.mozInnerScreenX, y: window.mozInnerScreenY,
  scale: window.devicePixelRatio || 1,
})"""

_HTTP_HANDOFF_HEADER_NAMES = (
    "accept",
    "accept-language",
    "accept-encoding",
    "sec-fetch-dest",
    "sec-fetch-mode",
    "sec-fetch-site",
)

# Every request reserves its full body ceiling in route() before transport.
# This fixed allowance covers request/response headers and framing, which
# Playwright only reports exactly after completion.  The allowance is per
# in-flight request and is released when that request finishes or fails.
BROWSER_REQUEST_FIXED_OVERHEAD_BYTES = 64 * 1024

# Cloudflare answers over HTTP/2, and chunked HTTP/1.1 responses carry no
# Content-Length at all, so an undeclared body is the norm on the clearance
# path rather than an attack. A declared smaller body shrinks the reservation
# after response headers; an undeclared body keeps the ceiling. A body that
# outgrows its reservation is an overrun charged to the session budget (#1385):
# the session aborts only when the overrun no longer fits max_network_bytes,
# and a ceiling that does not fit the remaining budget aborts in route() before
# any socket is opened.
BROWSER_UNDECLARED_BODY_RESERVATION_BYTES = 512 * 1024
UNEXPECTED_BROWSER_NETWORK_RESERVATION_BYTES = (
    BROWSER_REQUEST_FIXED_OVERHEAD_BYTES
    + BROWSER_UNDECLARED_BODY_RESERVATION_BYTES
)

# Cloudflare's managed Turnstile challenge upgrades a small WebSocket on
# challenges.cloudflare.com during warm-up (14/14 observed unrouted 101s in
# production). Firefox reports the HTTP 101 upgrade outside context.route(),
# while fbref_proxy_filter still meters every wire byte on the TLS tunnel and
# FBrefFetcher closes the browser before waiting for drain. Admit only exact
# Cloudflare challenge hosts up to strict per-attempt/per-session caps,
# conservatively reserving UNEXPECTED_BROWSER_NETWORK_RESERVATION_BYTES and
# 1 request against the client-side budget; every other host or cap overrun
# remains fail-closed.
CLOUDFLARE_CHALLENGE_WEBSOCKET_HOSTS = frozenset({
    "challenges.cloudflare.com",
    "turnstile.cloudflare.com",
})
MAX_CLOUDFLARE_CHALLENGE_WEBSOCKETS_PER_ATTEMPT = 2
MAX_CLOUDFLARE_CHALLENGE_WEBSOCKETS_PER_SESSION = 4

# Firefox is kept at zero automatic redirects because it does not re-enter
# context.route() for server-redirect hops. The bootstrap may still follow one
# proved same-origin HTTPS Location by issuing a second explicit page.goto();
# that request passes the normal request/byte admission guard before transport.
MANUAL_SERVER_REDIRECT_HOPS = 1
_SERVER_REDIRECT_STATUSES = frozenset({301, 302, 303, 307, 308})

# Camoufox 0.4.11 resolves ``geoip=True`` before Playwright exists.  Its helper
# follows redirects and can try six public-IP services, so routing cannot admit
# those paid requests.  Production performs exactly one bounded request through
# the sticky lease, with redirects and transport retries disabled, and charges
# it before opening the socket.  A failed lookup is still one spent request.
GEOIP_REQUEST_RESERVATION = 1
GEOIP_LOOKUP_URL = "https://api.ipify.org"
GEOIP_RESPONSE_LIMIT_BYTES = 64
# Each deadline must outlast the proxy hop in front of the lookup. At its
# defaults fbref_proxy_filter gives a lease 5.0s to connect upstream and then
# 4.0s for the provider to answer with headers (9.0s together); a 3.0s client
# deadline gave up while the filter was still willing to serve the lease and
# filed a slow-but-live exit as ``geo-ip-transport``. One dead exit now costs at
# most 20s; how many of those a target and a run may spend is bounded
# separately in the pipeline.
GEOIP_CONNECT_TIMEOUT_SECONDS = 10.0
GEOIP_READ_TIMEOUT_SECONDS = 10.0
GEOIP_BYTE_RESERVATION_BYTES = (
    BROWSER_REQUEST_FIXED_OVERHEAD_BYTES + GEOIP_RESPONSE_LIMIT_BYTES
)

# Camoufox's Python package points at a mutable package-local GeoLite file by
# default.  Production instead binds one operator-provisioned, content-pinned
# database outside every image trust path.  The path is fixed so neither an
# environment override nor Python import precedence can redirect locale reads.
FBREF_CAMOUFOX_GEOIP_DATABASE_ENV = "FBREF_CAMOUFOX_GEOIP_DATABASE_PATH"
FBREF_CAMOUFOX_GEOIP_DATABASE_PATH = Path(
    "/opt/airflow/secure/fbref-geoip/GeoLite2-City.mmdb"
)
FBREF_CAMOUFOX_GEOIP_DATABASE_SHA256 = (
    "0772278c513e6ab3c65e9ae53d6861f137ab696f91eec763a2e6fe76befd83b2"
)
FBREF_CAMOUFOX_GEOIP_DATABASE_SIZE = 66_164_133
FBREF_CAMOUFOX_GEOIP_DATABASE_UID = 0
FBREF_CAMOUFOX_GEOIP_DATABASE_GID = 0
FBREF_CAMOUFOX_GEOIP_DATABASE_MODE = 0o444


def _reject_camoufox_geoip_download() -> NoReturn:
    """Keep upstream's mutable release lookup unreachable in production."""

    raise RuntimeError("Camoufox runtime GeoLite download is disabled")


# These Firefox transports can create a proxy connection without producing a
# Playwright Request (for example ``<link rel=preconnect>`` or a 103 Early
# Hints preconnect). A metered session disables them at the browser boundary;
# normal document/fetch/script traffic continues through context.route().
FIREFOX_METERED_NETWORK_PREFS = {
    # WebRTC creates ICE/STUN/DTLS sockets below Playwright routing. FBref's
    # static clearance page does not need it, so disable it before any source
    # document can run.
    "media.peerconnection.enabled": False,
    # WebTransport/HTTP3 can open QUIC sockets below context.route(). The
    # static FBref challenge does not need either transport.
    "network.webtransport.enabled": False,
    "network.http.http3.enable": False,
    "network.http.redirection-limit": 0,
    # Never send origin traffic (or its context headers) directly when the
    # explicit paid proxy is unavailable.
    "network.proxy.failover_direct": False,
    "network.http.speculative-parallel-limit": 0,
    "network.preconnect": False,
    "network.early-hints.enabled": False,
    "network.early-hints.preconnect.enabled": False,
    "network.prefetch-next": False,
    "network.dns.disablePrefetch": True,
    "network.predictor.enabled": False,
}

def _proxy_url_with_credentials(proxy: Optional[dict]) -> Optional[str]:
    if not proxy or not str(proxy.get("server") or "").strip():
        return None
    parsed = urlsplit(str(proxy["server"]).strip())
    if (
        parsed.scheme not in {"http", "https"}
        or not parsed.hostname
        or parsed.username is not None
        or parsed.password is not None
        or parsed.path not in {"", "/"}
        or parsed.query
        or parsed.fragment
    ):
        raise ValueError("Camoufox geo-IP proxy URL is invalid")
    username = str(proxy.get("username") or "")
    password = str(proxy.get("password") or "")
    if username != "lease" or not password:
        raise ValueError("Camoufox geo-IP requires its authenticated lease proxy")
    credentials = ""
    if username:
        credentials = quote(username, safe="")
        if password:
            credentials += ":" + quote(password, safe="")
        credentials += "@"
    host = parsed.hostname
    if ":" in host:
        host = f"[{host}]"
    netloc = credentials + host
    if parsed.port is not None:
        netloc += f":{parsed.port}"
    return urlunsplit((parsed.scheme, netloc, "", "", ""))


def _diagnostic_hostname(url: Optional[str]) -> Optional[str]:
    """Hostname only — never a path, query or credential — for diagnostics."""

    if not isinstance(url, str) or not url:
        return None
    try:
        host = urlsplit(url).hostname
    except ValueError:
        return None
    return host.lower()[:253] if host else None


def _diagnostic_text(value: object, limit: int) -> Optional[str]:
    """Short page text for diagnostics, without addresses or long tokens."""

    text = _DIAGNOSTIC_IPV4_RE.sub("<ip>", str(value or ""))
    text = _DIAGNOSTIC_LONG_TOKEN_RE.sub("<id>", text)
    return " ".join(text.split())[:limit] or None


def _diagnostic_header(value: object, limit: int) -> Optional[str]:
    """One response header value for diagnostics, whitespace-collapsed."""

    return " ".join(str(value or "").split())[:limit] or None


def _diagnostic_box(mapping: object) -> Optional[list]:
    """``[width, height]`` of a rendered element, or None when unknown."""

    if not isinstance(mapping, dict):
        return None
    try:
        width, height = int(mapping.get("width")), int(mapping.get("height"))
    except (TypeError, ValueError):
        return None
    if not (0 <= width <= 100000 and 0 <= height <= 100000):
        return None
    return [width, height]


def _diagnostic_shape(value: object, depth: int = 0) -> object:
    """Keys and short scalars of a challenge-flow document.

    A string stays only as a short lowercase word (``success``, ``reload``):
    addresses, tokens, identifiers and hex request ids all become ``<s>``.
    A number stays only below ten million. A list is shown by its first
    element only.
    """

    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return value if abs(value) < 10 ** 7 else "<n>"
    if isinstance(value, str):
        if (
            len(value) <= 24
            and _DIAGNOSTIC_WORD_RE.fullmatch(value)
            and not _DIAGNOSTIC_IPV4_RE.search(value)
            and not _DIAGNOSTIC_LONG_TOKEN_RE.search(value)
            and not _DIAGNOSTIC_HEX_ID_RE.fullmatch(value)
        ):
            return value
        return "<s>"
    if depth >= 3:
        return "<...>"
    if isinstance(value, list):
        return [_diagnostic_shape(value[0], depth + 1)] if value else []
    if isinstance(value, dict):
        return {
            key if _DIAGNOSTIC_KEY_RE.fullmatch(key) else "<k>": (
                _diagnostic_shape(item, depth + 1)
            )
            for key, item in list(value.items())[:24]
        }
    return "<s>"


def _warmup_launch_profiles(raw: object) -> list:
    """Profile names from an environment value; empty is the production launch.

    Only names from the allowlist pass. An unknown value is refused before a
    browser starts and is never replaced by the production launch.
    """

    text = str(raw or "").strip()
    if not text:
        return []
    names = [name.strip() for name in text.split(",")]
    unknown = [name for name in names if name not in WARMUP_LAUNCH_PROFILES]
    if unknown:
        raise ValueError(
            "unknown FBref Camoufox warm-up launch profile: "
            + ", ".join(repr(name[:32]) for name in unknown[:3])
        )
    return names


def warmup_launch_preferences(
    metered: bool, launch_profile: Optional[str]
) -> tuple:
    """Firefox preferences and Camoufox options for one warm-up launch.

    ``metered`` selects the production network preferences. A profile is
    looked up in the allowlist and may only add to or override them.
    """

    if launch_profile is not None and launch_profile not in WARMUP_LAUNCH_PROFILES:
        raise ValueError(
            "unknown FBref Camoufox warm-up launch profile: "
            + repr(str(launch_profile)[:32])
        )
    prefs: Dict[str, object] = dict(FIREFOX_METERED_NETWORK_PREFS) if metered else {}
    options: Dict[str, object] = {}
    if launch_profile is not None:
        profile = WARMUP_LAUNCH_PROFILES[launch_profile]
        prefs.update(profile["prefs"])
        options.update(profile["launch"])
    return prefs, options


def _cf_ray_colo(value: object) -> Optional[str]:
    """Three-letter data-centre code of a ``cf-ray`` header; the id is dropped."""

    parts = str(value or "").rsplit("-", 1)
    if len(parts) == 2 and re.fullmatch(r"[A-Za-z]{3}", parts[1]):
        return parts[1].upper()
    return None


def _exit_identity_hash(address: object) -> Optional[str]:
    """SHA-256 prefix of an exit address; the address itself stays out of logs."""

    try:
        normalized = ipaddress.ip_address(
            str(address or "").strip()
        ).compressed
    except ValueError:
        return None
    return hashlib.sha256(normalized.encode("ascii")).hexdigest()[:16]


_EXIT_COUNTRY_READER: Optional[object] = None
_EXIT_COUNTRY_CACHE: Dict[str, Optional[str]] = {}


def _exit_country(address: object) -> Optional[str]:
    """Best-effort ISO country of the exit from the pinned local GeoLite file.

    Purely diagnostic: a missing reader or database yields ``None`` and never
    affects the warm-up verdict. The file is opened once per process, and only
    answered lookups are cached, so an unreadable database is retried rather
    than remembered as "unknown".
    """

    global _EXIT_COUNTRY_READER

    key = str(address or "").strip()
    if not key:
        return None
    if key in _EXIT_COUNTRY_CACHE:
        return _EXIT_COUNTRY_CACHE[key]
    try:
        if _EXIT_COUNTRY_READER is None:
            import maxminddb  # lazy: diagnostic only, never on the verdict path

            _EXIT_COUNTRY_READER = maxminddb.open_database(
                str(FBREF_CAMOUFOX_GEOIP_DATABASE_PATH)
            )
        record = _EXIT_COUNTRY_READER.get(key) or {}
    except Exception:  # noqa: BLE001 — diagnostics must not break a warm-up
        return None
    country = (record.get("country") or {}).get("iso_code") or None
    _EXIT_COUNTRY_CACHE[key] = country
    return country


class GeoIPTransportError(RuntimeError):
    """The paid exit could not be reached at all for the geo-IP lookup.

    Separated from every other geo-IP failure because the two demand opposite
    verdicts: an exit that refuses to connect is a dead lease the wave can
    re-solve on a fresh proxy, while a lookup that *answered* with a redirect,
    a non-200, or an unparsable body is evidence about the geo policy itself
    and must still end the wave (#1188).
    """


def resolve_geoip_without_redirects(proxy: Optional[dict]) -> str:
    """Resolve one exit IP using exactly one bounded, non-redirecting attempt."""

    import requests
    import urllib3
    from requests.adapters import HTTPAdapter

    proxy_url = _proxy_url_with_credentials(proxy)
    if proxy_url is None:
        raise RuntimeError("Camoufox paid geo-IP lookup requires its lease proxy")
    proxies = {"http": proxy_url, "https": proxy_url}
    session = requests.Session()
    session.trust_env = False
    session.mount("http://", HTTPAdapter(max_retries=0))
    session.mount("https://", HTTPAdapter(max_retries=0))
    try:
        response = session.get(
            GEOIP_LOOKUP_URL,
            proxies=proxies,
            timeout=(
                GEOIP_CONNECT_TIMEOUT_SECONDS,
                GEOIP_READ_TIMEOUT_SECONDS,
            ),
            allow_redirects=False,
            headers={
                "Connection": "close",
                "Accept": "text/plain",
                # An IP address is 15 bytes; compressing it buys nothing and
                # would make the declared length incomparable with the decoded
                # one, which is the only truncation detector this lookup has.
                "Accept-Encoding": "identity",
            },
            stream=True,
        )
        try:
            if int(response.status_code) != 200:
                raise RuntimeError("Camoufox geo-IP lookup returned non-200")
            raw_length = str(response.headers.get("content-length") or "").strip()
            if raw_length and (
                not raw_length.isascii()
                or not raw_length.isdigit()
                or int(raw_length) > GEOIP_RESPONSE_LIMIT_BYTES
            ):
                raise RuntimeError("Camoufox geo-IP response is oversized")
            payload = response.raw.read(
                GEOIP_RESPONSE_LIMIT_BYTES + 1,
                decode_content=True,
            )
            if len(payload) > GEOIP_RESPONSE_LIMIT_BYTES:
                raise RuntimeError("Camoufox geo-IP response is oversized")
            encoding = str(
                response.headers.get("content-encoding") or ""
            ).strip().lower()
            if (
                raw_length
                # "identity" is the spelled-out absence of a coding, so it must
                # not switch the detector off the way gzip has to.
                and encoding in ("", "identity")
                and len(payload) < int(raw_length)
            ):
                # urllib3 1.26 — the runtime the wave actually uses — leaves
                # `enforce_content_length` off, so a connection cut mid-body
                # returns the short bytes and raises nothing at all.  The parse
                # below would then reject "1.2" as an invalid *answer* and end
                # the wave for a geo-policy breach that never happened.  A body
                # shorter than the length its own headers declared is a dead
                # tunnel, and only this comparison can see it (#1188).
                raise GeoIPTransportError(
                    "Camoufox geo-IP lookup was truncated: "
                    f"{len(payload)} of {int(raw_length)} declared bytes"
                )
            try:
                value = payload.decode("ascii").strip()
            except UnicodeDecodeError as exc:
                raise RuntimeError("Camoufox geo-IP response is not ASCII") from exc
            try:
                return str(ipaddress.ip_address(value))
            except ValueError as exc:
                raise RuntimeError("Camoufox geo-IP response is invalid") from exc
        finally:
            response.close()
    except (
        requests.RequestException,
        # The body is read straight off the urllib3 response, which is the one
        # place `requests` does not wrap: a tunnel that dies after the headers
        # arrives here as a bare urllib3 error and would otherwise be filed as
        # an *answered* geo-policy breach.  Only the connection-death classes
        # belong here; DecodeError stays out on purpose, because a body that
        # arrived and would not decode is evidence about the answer itself.
        #
        # The list is written against the runtime that actually runs the wave —
        # /opt/legacy-scraper-venv, urllib3 1.26.20 — not against the scheduler
        # interpreter.  There `_error_catcher` splits a dying read four ways:
        # a socket timeout becomes ReadTimeoutError, a truncated body becomes
        # ProtocolError or IncompleteRead, and any other TLS failure becomes
        # urllib3's own SSLError, which is neither of the first three and is not
        # a RequestException either.
        urllib3.exceptions.TimeoutError,
        urllib3.exceptions.ProtocolError,
        urllib3.exceptions.IncompleteRead,
        urllib3.exceptions.SSLError,
    ) as exc:
        # Name the transport failure in the message itself.  This verdict ends
        # the whole wave through hard_transport_policy, and only the caller's
        # log survives to explain it: a dead pool exit (ProxyError), a refused
        # CONNECT and a plain ReadTimeout must not collapse into one string
        # (#1188).  The URL is fixed and credential-free, so the exception text
        # carries no lease secret.
        raise GeoIPTransportError(
            f"Camoufox geo-IP lookup failed: {type(exc).__name__}: {exc}"
        ) from exc
    finally:
        session.close()


def require_camoufox_geoip_database() -> None:
    """Attest and select the immutable production GeoLite database.

    This runs before a paid lease is acquired.  The bind is independently
    admitted on the host, but the runner repeats an fd-pinned byte proof so a
    missing, replaced, writable, or mis-mounted database fails before Camoufox
    can resolve locale data or try any package download path.
    """

    configured = os.environ.get(FBREF_CAMOUFOX_GEOIP_DATABASE_ENV, "")
    expected_path = FBREF_CAMOUFOX_GEOIP_DATABASE_PATH
    if configured != str(expected_path):
        raise RuntimeError("Camoufox production GeoLite database is unavailable")

    descriptor = -1
    try:
        descriptor = os.open(
            expected_path,
            os.O_RDONLY | os.O_CLOEXEC | os.O_NOFOLLOW,
        )
        before = os.fstat(descriptor)
        if (
            not stat.S_ISREG(before.st_mode)
            or before.st_uid != FBREF_CAMOUFOX_GEOIP_DATABASE_UID
            or before.st_gid != FBREF_CAMOUFOX_GEOIP_DATABASE_GID
            or before.st_nlink != 1
            or stat.S_IMODE(before.st_mode)
            != FBREF_CAMOUFOX_GEOIP_DATABASE_MODE
            or before.st_size != FBREF_CAMOUFOX_GEOIP_DATABASE_SIZE
        ):
            raise RuntimeError("Camoufox production GeoLite database is unavailable")
        digest = hashlib.sha256()
        while chunk := os.read(descriptor, 1024 * 1024):
            digest.update(chunk)
        after = os.fstat(descriptor)
        entry = os.stat(expected_path, follow_symlinks=False)
    except OSError as exc:
        raise RuntimeError(
            "Camoufox production GeoLite database is unavailable"
        ) from exc
    finally:
        if descriptor >= 0:
            os.close(descriptor)

    identity_fields = (
        "st_dev",
        "st_ino",
        "st_mode",
        "st_uid",
        "st_gid",
        "st_nlink",
        "st_size",
        "st_mtime_ns",
        "st_ctime_ns",
    )
    if (
        any(getattr(before, field) != getattr(after, field) for field in identity_fields)
        or any(getattr(after, field) != getattr(entry, field) for field in identity_fields)
        or digest.hexdigest() != FBREF_CAMOUFOX_GEOIP_DATABASE_SHA256
    ):
        raise RuntimeError("Camoufox production GeoLite database is unavailable")

    try:
        locale = importlib.import_module("camoufox.locale")
    except (ImportError, AttributeError) as exc:
        raise RuntimeError("Camoufox production GeoLite database is unavailable") from exc
    locale.download_mmdb = _reject_camoufox_geoip_download
    locale.MMDB_FILE = expected_path


def should_block_request(
    resource_type: str, url: str, block_scripts: bool = False
) -> bool:
    """True → abort this request to save proxy bytes.

    Never blocks document/xhr/fetch (FBref's page itself), nor any
    Cloudflare/Turnstile asset — the allow-guard runs before the type block.
    ``block_scripts=True`` (the transport default; disable with
    FBREF_CAMOUFOX_BLOCK_SCRIPTS=0)
    additionally aborts script resources: the Python parser reads tables from
    HTML comments server-side, so FBref's own JS is not needed for content,
    and challenge JS is covered by the allow-list.
    """
    low = url.lower()
    if any(s in low for s in _ALLOW_URL_SUBSTRINGS):
        return False
    if resource_type in _BLOCK_RESOURCE_TYPES:
        return True
    if block_scripts and resource_type == "script":
        return True
    return any(s in low for s in _BLOCK_URL_SUBSTRINGS)


def is_cloudflare_blocked(html: str, title: str = "") -> bool:
    """True while the page is still the Cloudflare challenge, not real content."""
    if not html:
        return True
    blob = f"{title}\n{html}".lower()
    return any(m in blob for m in _CF_MARKERS)


def _navigation_error_type(exc: Exception) -> str:
    """Classify page.goto failures without immediately banning good proxies."""
    message = f"{type(exc).__name__}: {exc}".lower()
    if "ns_error_redirect_loop" in message:
        # Native redirects are deliberately disabled so they cannot skip the
        # request-admission route. This is a policy stop, not a bad proxy.
        return "redirect_blocked"
    hard_proxy_markers = (
        'err_proxy_connection_failed', 'err_tunnel_connection_failed',
    )
    if any(marker in message for marker in hard_proxy_markers):
        return 'timeout'
    transient_network_markers = (
        'timeout', 'timed out', 'err_connection_reset',
        'err_connection_timed_out', 'ns_error_proxy_bad_gateway',
    )
    if any(marker in message for marker in transient_network_markers):
        return 'network'
    return 'browser_error'


class CamoufoxFbrefTransport:
    """Warm Camoufox session that fetches FBref HTML through a Turnstile solve.

    Usage::

        transport = CamoufoxFbrefTransport(proxy_provider=pm_next_proxy)
        html = transport.fetch(url)   # solves Turnstile on the first page
        html2 = transport.fetch(url2) # reuses cf_clearance, no challenge
        transport.close()

    ``proxy_provider`` is a zero-arg callable returning a Playwright proxy dict
    (``{"server","username","password"}``) or ``None``. It is called once per
    (re)start so a solve-timeout can rotate to a fresh exit IP.
    """

    # Turnstile solve budget per page (seconds) and poll cadence.
    CF_SOLVE_TIMEOUT_S = 45.0
    POLL_INTERVAL_S = 1.5
    # How many polls to wait before the first checkbox click (let the widget
    # render); then re-click at most CLICK_ATTEMPTS times.
    CLICK_AFTER_POLLS = 2
    CLICK_ATTEMPTS = 3
    # Browser restarts (each on a fresh proxy) before giving up on a page.
    MAX_PROXY_ROTATIONS = 3
    # Camoufox's launch has no timeout of its own.  On an exit IP that accepts
    # the connection but never answers, it waits forever inside Playwright's
    # event loop, and no navigation timeout applies because navigation never
    # starts — a production fetch wave then hangs until its own kill deadline.
    # A healthy launch (Firefox start plus the geoip lookup through the proxy)
    # completes in seconds.
    BROWSER_START_TIMEOUT_S = 120.0
    # Playwright's own timeouts (nav_timeout_ms, and the poll deadline in
    # _solve_current_page) only fire while its driver still answers.  A proxy
    # that stalls mid-navigation can wedge the driver connection itself: goto
    # never returns, its timeout never fires, and the solve loop's evaluate()
    # blocks before it can check its deadline.  Bound the whole attempt —
    # navigation plus solve — with a deadline of our own; killing the browser
    # is what makes the blocked call raise, back into the rotation path.
    BROWSER_ATTEMPT_TIMEOUT_S = 240.0

    def __init__(
        self,
        proxy_provider: Optional[Callable[[], Optional[dict]]] = None,
        proxy: Optional[dict] = None,
        proxy_result_callback: Optional[
            Callable[[bool, Optional[str]], None]
        ] = None,
        geoip: bool = True,
        headless: Union[bool, Literal["virtual"]] = True,
        humanize: bool = True,
        block_resources: bool = True,
        nav_timeout_ms: int = 90000,
        max_network_requests: Optional[int] = None,
        max_network_bytes: Optional[int] = None,
        geoip_resolver: Callable[[Optional[dict]], str] = (
            resolve_geoip_without_redirects
        ),
        geoip_database_check: Callable[[], None] = (
            require_camoufox_geoip_database
        ),
        preemptive_proxy_auth: bool = False,
        max_proxy_rotations: Optional[int] = None,
    ):
        # Either a rotating provider or a single fixed proxy dict.
        if proxy_provider is None and proxy is not None:
            proxy_provider = lambda: proxy  # noqa: E731
        self._proxy_provider = proxy_provider
        self._proxy_result_callback = proxy_result_callback
        self._geoip = geoip
        self._headless = headless
        self._humanize = humanize
        self._block_resources = block_resources
        self._nav_timeout_ms = nav_timeout_ms
        if max_network_requests is not None and int(max_network_requests) <= 0:
            raise ValueError("max_network_requests must be positive")
        if max_network_bytes is not None and int(max_network_bytes) <= 0:
            raise ValueError("max_network_bytes must be positive")
        if max_proxy_rotations is not None:
            if isinstance(max_proxy_rotations, bool) or int(max_proxy_rotations) < 0:
                raise ValueError("max_proxy_rotations must be non-negative")
            # A caller may tighten rotations to match its funded solve budget
            # (e.g., 0 rotations for a 1-solve canary), never exceed the class ceiling.
            self.MAX_PROXY_ROTATIONS = min(
                self.MAX_PROXY_ROTATIONS, int(max_proxy_rotations)
            )
        self._max_network_requests = (
            None if max_network_requests is None else int(max_network_requests)
        )
        self._max_network_bytes = (
            None if max_network_bytes is None else int(max_network_bytes)
        )
        self._geoip_resolver = geoip_resolver
        self._geoip_database_check = geoip_database_check
        self._preemptive_proxy_auth = bool(preemptive_proxy_auth)

        self._cm = None
        self._browser = None
        self._context = None
        self._page = None
        self._proxy = None
        self._browser_runtime_home: Optional[TemporaryDirectory] = None

        # rx+tx byte accounting (#842 pattern) — survives restarts.
        self._bytes_total = 0
        self._bytes_by_type: Counter = Counter()
        self._blocked_count = 0
        self._requests_count = 0
        self._network_requests_started = 0
        self._billed_traffic: Dict[str, object] = {}
        self._browser_start_attempts = 0
        # Opt-in launch profiles for a warm-up experiment (#2823); an empty
        # list is the production launch.
        self._launch_profiles = _warmup_launch_profiles(
            os.environ.get(WARMUP_LAUNCH_PROFILE_ENV)
        )
        self._launch_profile_name: Optional[str] = None
        # Profile ``native``: the session's own screen, and when its checkbox
        # widget was last seen with which geometry.
        self._native_screen: Optional[NativeInputScreen] = None
        self._native_widget_seen_at: Optional[float] = None
        self._native_widget_geometry: Optional[tuple] = None
        # True while the page is refused every new request and the admitted
        # ones are left to finish, before the browser is closed.
        self._page_draining = False
        self._browser_watchdog_kills = 0
        self._navigation_attempts = 0
        self._budget_blocked_count = 0
        # #1385: responses that outgrew their per-request reservation and were
        # absorbed by the session byte budget instead of aborting the session.
        self._reservation_overruns = 0
        self._reservation_overrun_bytes = 0
        self._inflight_byte_reservations: Dict[int, int] = {}
        # Playwright/Firefox may hand a *different* Request wrapper to later
        # callbacks. Stable Playwright GUID is the primary identity; URL is a
        # fail-closed compatibility fallback only when neither side has one.
        self._inflight_request_urls: Dict[int, str] = {}
        self._inflight_ids_by_url: Dict[str, list] = {}
        self._inflight_request_guids: Dict[int, str] = {}
        self._inflight_ids_by_guid: Dict[str, list] = {}
        # route.abort() produces a normal Playwright requestfailed event. Keep
        # those request identities so that callback is not mistaken for HTTP
        # traffic that bypassed route admission. URL queues cover Playwright
        # re-wrapping and preserve multiplicity for duplicate URLs.
        self._intentional_abort_request_urls: Dict[int, Optional[str]] = {}
        self._intentional_abort_ids_by_url: Dict[str, list] = {}
        # An unrouted response is charged immediately; remember it until its
        # terminal callback so requestfinished/requestfailed cannot charge the
        # same escaped request a second time.
        self._unrouted_response_request_urls: Dict[int, Optional[str]] = {}
        self._unrouted_response_ids_by_url: Dict[str, list] = {}
        # Admitted Cloudflare challenge WebSockets stay open until teardown, so
        # retain their exact GUID/object identity (no URL fallback) for the
        # browser session to absorb duplicate 101/finish/fail callbacks without
        # letting any other unrouted request reuse the URL or object id().
        self._admitted_cf_ws_request_urls: Dict[int, Optional[str]] = {}
        self._admitted_cf_ws_ids_by_url: Dict[str, list] = {}
        self._admitted_cf_ws_request_guids: Dict[int, str] = {}
        self._admitted_cf_ws_request_objects: Dict[int, object] = {}
        # Firefox can emit requestfailed just before the response callback for
        # the same routed request. Keep that settled identity until the late
        # response arrives so it cannot be mistaken for a routing bypass.
        self._settled_failed_request_urls: Dict[int, Optional[str]] = {}
        self._settled_failed_ids_by_url: Dict[str, list] = {}
        self._settled_failed_request_guids: Dict[int, str] = {}
        self._settled_failed_request_objects: Dict[int, object] = {}
        self._settled_failed_reserved_bytes: Dict[int, int] = {}
        self._settled_failed_charged_bytes: Dict[int, int] = {}
        self._settled_failed_response_seen: Dict[int, bool] = {}
        # Firefox may also dispatch requestfinished before its response event.
        # Keep the admitted identity so that only that exact late response is
        # accepted; another request for the same URL must still fail closed.
        self._settled_finished_request_urls: Dict[int, Optional[str]] = {}
        self._settled_finished_ids_by_url: Dict[str, list] = {}
        self._settled_finished_request_guids: Dict[int, str] = {}
        self._settled_finished_request_objects: Dict[int, object] = {}
        self._settled_finished_reserved_bytes: Dict[int, int] = {}
        self._settled_finished_charged_bytes: Dict[int, int] = {}
        self._settled_finished_response_seen: Dict[int, bool] = {}
        self._routed_failed_request_guids: set[str] = set()
        self._late_response_request_guids: set[str] = set()
        self._late_response_request_urls_by_guid: Dict[
            str, Optional[str]
        ] = {}
        self._late_response_accounting_by_guid: Dict[
            str, tuple[int, bool, int]
        ] = {}
        self._responded_request_urls: Dict[int, Optional[str]] = {}
        self._responded_ids_by_url: Dict[str, list] = {}
        self._responded_request_guids: Dict[int, str] = {}
        self._navigation_source_url: Optional[str] = None
        self._pending_manual_redirect_url: Optional[str] = None
        self._browser_navigation_headers: Dict[str, str] = {}
        # An __exit__ failure is a permanent phase-boundary failure. The
        # Camoufox context-manager handle stays available for a cleanup retry,
        # but this transport may never start another browser afterwards.
        self._browser_finalize_error: Optional[Exception] = None
        self._inflight_reserved_bytes = 0
        self._unobserved_reserved_bytes = 0
        self._byte_budget_exhausted = False
        self._byte_budget_failure: Optional[str] = None
        self._request_budget_exhausted = False
        self._redirect_blocked = False
        self._geoip_lookup_failed = False
        self._geoip_transport_failure = False
        self._network_policy_failed = False
        self._network_policy_failure: Optional[str] = None
        # CF solve counters (feed the traffic guard / diagnostics).
        self.cf_challenge_attempts = 0
        self.cf_challenges_passed = 0
        self.cf_challenges_failed = 0
        self._last_solve_failure: Optional[str] = None
        # Warm-up verdict diagnostics: one structured line per attempt. The
        # exit is a hash plus an ISO country, never an address.
        self._exit_hash: Optional[str] = None
        self._exit_country: Optional[str] = None
        self._attempt_index = 0
        self._attempt_baseline: Optional[tuple] = None
        self._attempt_websocket_hosts: set = set()
        self._attempt_cloudflare_websockets = 0
        self._cloudflare_challenge_websockets = 0
        self._attempt_document_statuses: list = []
        self._attempt_document_facts: list = []
        # Main-frame challenge answers of the attempt (#2842): the first is the
        # page the warm-up opened, one more after a click is a loop.
        self._attempt_main_challenges = 0
        self._attempt_challenge_http: Dict[str, int] = {}
        self._attempt_challenge_timeline: list = []
        self._attempt_challenge_replies: list = []
        self._attempt_challenge_issued = 0
        self._last_solve_diagnostics: Optional[dict] = None
        # Env-tunables: script blocking + page-count restart
        # (Firefox memory creep on 380+-page backfills). A restart costs a
        # full CF cold-start (~4 MB measured) — keep the limit high.
        self._block_scripts = os.environ.get(
            "FBREF_CAMOUFOX_BLOCK_SCRIPTS", "1").strip() != "0"
        try:
            self._max_pages_per_session = int(
                os.environ.get("FBREF_CAMOUFOX_MAX_PAGES") or 200)
        except ValueError:
            self._max_pages_per_session = 200
        self._pages_this_session = 0

    def _record_proxy_result(
        self, success: bool, error_type: Optional[str] = None
    ) -> None:
        """Notify the owner while the attempted proxy is still current."""
        if self._proxy_result_callback is None:
            return
        try:
            self._proxy_result_callback(success, error_type)
        except Exception:  # noqa: BLE001 — diagnostics must not break fetches
            logger.debug("proxy result callback failed", exc_info=True)

    # -- lifecycle -------------------------------------------------------- #
    def _new_browser_environment(self) -> Dict[str, str]:
        """Give Firefox a private writable home without weakening the image.

        The scheduler image deliberately seals ``/home/airflow`` read-only.
        Firefox 152 otherwise waits for Playwright's full launch timeout while
        fontconfig and desktop helpers try to create caches there. Keep the
        parent process immutable and give only this browser session a private
        mode-0700 directory under ``/tmp``.
        """

        if self._browser_runtime_home is not None:
            raise RuntimeError("Camoufox browser runtime home is already active")
        runtime_home = TemporaryDirectory(
            prefix="fbref-camoufox-home-",
            dir="/tmp",
        )
        cache_home = os.path.join(runtime_home.name, ".cache")
        try:
            os.mkdir(cache_home, mode=0o700)
        except BaseException:
            runtime_home.cleanup()
            raise
        self._browser_runtime_home = runtime_home
        # Keep the direct child environment narrow as launch hygiene. This is
        # not process isolation: Firefox, Playwright, and the task share the
        # scheduler UID/PID namespace, which remains the trusted boundary.
        return {
            "FONTCONFIG_FILE": FONTCONFIG_FILE.name,
            "FONTCONFIG_PATH": str(FONTCONFIG_PATH),
            "HOME": runtime_home.name,
            "XDG_CACHE_HOME": cache_home,
        }

    def _cleanup_browser_environment(self) -> None:
        runtime_home = self._browser_runtime_home
        self._browser_runtime_home = None
        if runtime_home is not None:
            runtime_home.cleanup()

    def _proxy_authorization_header(self) -> Optional[str]:
        """Build the lease proxy header without exposing it to logs."""

        if not self._preemptive_proxy_auth:
            return None
        proxy = self._proxy or {}
        username = str(proxy.get("username") or "")
        password = str(proxy.get("password") or "")
        invalid = False
        try:
            invalid = _proxy_url_with_credentials(proxy) is None
        except (TypeError, ValueError, UnicodeError):
            invalid = True
        invalid = bool(
            invalid
            or username != "lease"
            or not password
            or len(password) > 512
            or not password.isascii()
            or any(
                ord(character) < 32 or ord(character) == 127
                for character in password
            )
        )
        if invalid:
            self._network_policy_failed = True
            self._network_policy_failure = "invalid_proxy_credential"
            self._last_solve_failure = "network_policy"
            raise RuntimeError("Camoufox paid proxy credential is invalid")
        encoded = base64.b64encode(
            f"{username}:{password}".encode("ascii")
        ).decode("ascii")
        return f"Basic {encoded}"

    def _next_launch_profile(self) -> Optional[str]:
        """The opt-in profile of this browser start, cycling through the list."""

        if not self._launch_profiles:
            self._launch_profile_name = None
            return None
        self._launch_profile_name = self._launch_profiles[
            (self._browser_start_attempts - 1) % len(self._launch_profiles)
        ]
        return self._launch_profile_name

    def _start(self) -> None:
        """Start a browser. The native profile's own screen never outlives a
        start that failed, whoever called it."""
        try:
            self._start_browser()
        except BaseException:
            self._stop_native_screen()
            raise

    def _start_browser(self) -> None:
        # Headers are fingerprint facts from one exact browser/proxy session.
        # Never let a restart hand an old session's headers to a fresh cookie.
        self._browser_navigation_headers = {}
        self._page_draining = False
        # A restart is a new lease: no exit of the previous attempt carries
        # over into the next verdict line.
        self._exit_hash = None
        self._exit_country = None
        if self._browser_finalize_error is not None:
            raise RuntimeError(
                "Camoufox browser finalization previously failed; reuse disabled"
            ) from self._browser_finalize_error
        if self._geoip_lookup_failed:
            raise RuntimeError(
                "Camoufox geo-IP lookup already failed; automatic retry disabled"
            )
        self._browser_start_attempts += 1
        launch_profile = self._next_launch_profile()
        screen = (
            WARMUP_LAUNCH_PROFILES[launch_profile].get("screen")
            if launch_profile is not None else None
        )
        if screen:
            # Before the paid lease: a host without Xvfb fails here with no
            # lease taken and no browser to roll back.
            self._start_native_screen(screen)

        # Recover from a poisoned thread. camoufox's ``Camoufox.__exit__`` calls
        # an UNGUARDED ``browser.close()`` before playwright's event-loop
        # teardown; when a prior session's browser is dead/hung (e.g. a failed
        # Turnstile solve), that close() raises and playwright never closes its
        # sync loop, leaving it bound-and-running on this thread. playwright's
        # sync ``__enter__`` then hits ``get_running_loop().is_running()`` and
        # raises "Sync API inside the asyncio loop", which cascades to every
        # remaining fetch in the process (observed poisoning combined_season_stats
        # after a single failed Turnstile). Detaching the stale running-loop flag
        # here lets this start build a fresh loop. No-op on the normal path
        # (no running loop -> RuntimeError -> pass).
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            pass
        else:
            logger.warning(
                "Stale running asyncio loop detected before Camoufox start "
                "(prior teardown left it bound); detaching so the session can "
                "start clean."
            )
            asyncio.events._set_running_loop(None)

        if self._geoip is True:
            # Prove this before acquiring a paid lease. Passing an explicit IP
            # later makes Camoufox skip public_ip() and use this local DB only.
            self._geoip_database_check()

        self._proxy = self._proxy_provider() if self._proxy_provider else None
        proxy_authorization = self._proxy_authorization_header()
        if not self._proxy:
            logger.warning(
                "CamoufoxFbrefTransport starting WITHOUT a proxy — Turnstile "
                "403s on a datacenter IP; the fetch will not solve."
            )
        geoip = self._geoip
        if geoip is True:
            if self._max_network_requests is not None and not self._proxy:
                self._request_budget_exhausted = True
                self._budget_blocked_count += 1
                raise RuntimeError(
                    "Camoufox bounded geo-IP requires its paid lease proxy"
                )
            projected = (
                self._network_requests_started + GEOIP_REQUEST_RESERVATION
            )
            projected_bytes = (
                self._bytes_total
                + self._unobserved_reserved_bytes
                + self._inflight_reserved_bytes
                + GEOIP_BYTE_RESERVATION_BYTES
            )
            if (
                self._max_network_requests is not None
                and projected > self._max_network_requests
            ):
                self._request_budget_exhausted = True
                self._budget_blocked_count += 1
                raise RuntimeError(
                    "Camoufox geo-IP request admission exceeds request cap"
                )
            if (
                self._max_network_bytes is not None
                and projected_bytes > self._max_network_bytes
            ):
                self._byte_budget_exhausted = True
                self._byte_budget_failure = "geoip_admission_exceeds_byte_cap"
                self._budget_blocked_count += 1
                raise RuntimeError(
                    "Camoufox geo-IP byte admission exceeds byte cap"
                )
            # Charge the one allowed lookup and its bounded response before the
            # resolver can open its paid socket. Failed lookups are not refunded.
            self._network_requests_started = projected
            self._unobserved_reserved_bytes += GEOIP_BYTE_RESERVATION_BYTES
            try:
                geoip = self._geoip_resolver(self._proxy)
                self._remember_exit(geoip)
            except Exception as exc:
                # A lookup failure already spent its one paid request. Do not
                # rotate leases and silently repeat it inside this transport.
                # Name the failure by exception type, not by message: this one
                # verdict ends the whole wave via hard_transport_policy, and
                # without the type a dead pool exit reads exactly like a
                # transient timeout (#1188).
                self._geoip_lookup_failed = True
                # Record WHY separately from the latch: the latch still bars an
                # automatic retry inside this transport (one paid lookup per
                # lease), but an unreachable exit lets the caller re-solve on a
                # fresh proxy instead of discarding the wave.
                self._geoip_transport_failure = isinstance(
                    exc, GeoIPTransportError
                )
                logger.warning(
                    "Camoufox geo-IP lookup failed for this lease: %s: %s",
                    type(exc).__name__,
                    exc,
                )
                raise

        from camoufox.addons import DefaultAddons
        from camoufox.sync_api import Camoufox  # lazy: heavy (Firefox)

        kwargs = {
            "headless": self._headless,
            "humanize": self._humanize,
            # The default UBO addon is downloaded from a moving "latest" URL
            # and can perform background traffic outside page routing. FBref's
            # explicit resource policy replaces it.
            "exclude_addons": list(DefaultAddons),
        }
        if self._proxy:
            kwargs["proxy"] = self._proxy
            kwargs["geoip"] = geoip  # locale/timezone matched to exit IP
        elif geoip:
            kwargs["geoip"] = geoip
        launch_prefs, launch_options = warmup_launch_preferences(
            self._max_network_requests is not None
            or self._max_network_bytes is not None,
            launch_profile,
        )
        if launch_prefs:
            # Firefox otherwise follows an HTTP 3xx without re-entering the
            # route handler.  Zero makes that navigation fail closed; JS/meta
            # navigations are new requests and are admitted by _maybe_block.
            kwargs["firefox_user_prefs"] = launch_prefs
        kwargs.update(launch_options)
        if self._native_screen is not None:
            # Camoufox's own virtual display is one pixel wide; the screen
            # started above is handed to the browser by name instead.
            kwargs["headless"] = False
            kwargs["virtual_display"] = self._native_screen.display
        # The launch itself is unbounded (see BROWSER_START_TIMEOUT_S), so kill
        # the browser it spawned if it overruns: Playwright then raises out of
        # the launch and the caller rotates onto a fresh exit IP.
        with self._browser_deadline(self.BROWSER_START_TIMEOUT_S, "start"):
            kwargs["executable_path"] = EXECUTABLE_PATH
            # The Python package otherwise reads SofaScore's separate v135
            # version document while generating FBref's browser fingerprint.
            kwargs["ff_version"] = CAMOUFOX_FIREFOX_MAJOR
            # Keep the spoofed browser OS and its bundled font set together.
            # A random OS fingerprint with another OS's fonts is detectable.
            kwargs["os"] = CAMOUFOX_TARGET_OS
            # This is not version rotation: the executable and readiness
            # document above are both hard-pinned to that exact major.
            kwargs["i_know_what_im_doing"] = True
            kwargs["env"] = self._new_browser_environment()
            try:
                self._cm = Camoufox(**kwargs)
                self._browser = self._cm.__enter__()
                # Service workers bypass ordinary Playwright routing, so
                # disable them at the context boundary. Do not use
                # ``bypass_csp`` or inject main-world constructor shims:
                # FBref's current managed challenge refuses to initialize
                # when its CSP is disabled or native browser constructors are
                # replaced. Dedicated-worker fetches still pass through
                # ``context.route``; WebSocket handshakes are rejected by
                # ``route_web_socket`` below; WebRTC/preconnect/direct
                # failover are disabled by the Firefox preferences above.
                context_options = {
                    "service_workers": "block",
                }
                if proxy_authorization is not None:
                    # Firefox otherwise waits for a 407 and retries below
                    # context.route(). Proxy-Authorization is hop-by-hop: the
                    # lease filter consumes it on CONNECT and strips it from
                    # HTTP forwarding, so the FBref origin never receives the
                    # token.
                    context_options["extra_http_headers"] = {
                        "Proxy-Authorization": proxy_authorization,
                    }
                self._context = self._browser.new_context(
                    **context_options,
                )
                if (
                    self._block_resources
                    or self._max_network_requests is not None
                    or self._max_network_bytes is not None
                ):
                    # Context routing covers every page in the browser
                    # context. Native redirects are disabled above, so every
                    # allowed HTTP request must pass admission before
                    # transport.
                    self._context.route("**/*", self._maybe_block)
                # A WebSocket is not part of FBref's static clearance
                # contract. Reject it explicitly and latch the session before
                # any target HTTP fetch can begin.
                self._context.route_web_socket(
                    "**/*",
                    self._on_unexpected_websocket,
                )
                # Context events account popups and every other page in this
                # context; page-only callbacks leave their traffic
                # unobserved.
                self._context.on("response", self._on_response)
                self._context.on(
                    "requestfinished",
                    self._on_request_finished,
                )
                self._context.on("requestfailed", self._on_request_failed)
                self._page = self._context.new_page()
            except BaseException:
                # ``__enter__`` is not followed by ``__exit__`` when it
                # raises. Roll back every partially-created browser object and
                # its private HOME here, including failures after the browser
                # itself started but before the first page became usable.
                self._stop()
                raise
        self._pages_this_session = 0
        server = (self._proxy or {}).get("server", "direct")
        logger.info("Camoufox session started (proxy=%s, humanize=%s)",
                    server, self._humanize)

    @contextmanager
    def _browser_deadline(self, timeout_s: float, phase: str):
        """Bound a blocking Playwright call: on overrun, kill the browser."""
        watchdog = threading.Timer(
            timeout_s, self._kill_browser_processes, args=(phase, timeout_s)
        )
        watchdog.daemon = True
        watchdog.start()
        try:
            yield
        finally:
            watchdog.cancel()

    def _kill_browser_processes(
        self, phase: str = "start", timeout_s: Optional[float] = None
    ) -> None:
        """Kill the browser this transport spawned, and only the browser.

        Runs on a watchdog thread, so it must not touch Playwright objects:
        the browser's death is what makes the blocked call raise. Playwright's
        node driver is deliberately spared — killing it severs the connection
        every later session in this process depends on, and every subsequent
        navigation then failed instantly with NS_ERROR_FAILURE (observed in
        production: three fresh proxies "failed" 150ms after launch).
        """
        import psutil

        try:
            children = psutil.Process().children(recursive=True)
        except psutil.Error:  # the process tree can vanish mid-walk
            return
        killed = 0
        for child in children:
            try:
                name = (child.name() or "").casefold()
                if "camoufox" in name or "firefox" in name:
                    child.kill()
                    killed += 1
            except psutil.Error:
                continue
        if killed:
            self._browser_watchdog_kills += 1
            logger.warning(
                "Camoufox %s exceeded %.0fs (stalled exit IP?) — killed %d "
                "browser process(es) to force a proxy rotation",
                phase,
                timeout_s if timeout_s is not None
                else self.BROWSER_START_TIMEOUT_S,
                killed,
            )

    def _start_native_screen(self, size) -> None:
        """The session's own X screen for profile ``native`` (#2842)."""

        self._stop_native_screen()
        screen = NativeInputScreen(size=size)
        try:
            screen.start()
        except Exception as exc:
            logger.warning("Camoufox native input screen failed: %s", exc)
            raise
        self._native_screen = screen
        logger.info(
            "Camoufox native input screen started (%dx%d)",
            screen.size[0], screen.size[1],
        )

    def _stop_native_screen(self) -> None:
        screen, self._native_screen = self._native_screen, None
        self._native_widget_seen_at = None
        self._native_widget_geometry = None
        if screen is not None:
            screen.stop()

    def _stop(self) -> None:
        cm = self._cm
        prior_finalize_error = self._browser_finalize_error
        if cm is not None:
            # A browser close cancels admitted requests. Remember their
            # identities before __exit__ so its requestfailed callbacks remain
            # distinguishable from routing bypasses.
            self._remember_all_inflight_as_intentional_aborts()
            try:
                cm.__exit__(None, None, None)
            except Exception as exc:  # noqa: BLE001 — lifecycle boundary
                # Never turn a failed lifecycle boundary into success. Retain
                # the context-manager handle so a later close can retry its
                # cleanup, but make the browser/page unusable immediately.
                if self._browser_finalize_error is None:
                    self._browser_finalize_error = exc
                logger.error("Camoufox teardown failed", exc_info=True)
                try:
                    self._kill_browser_processes("teardown", None)
                except Exception:  # noqa: BLE001 — preserve __exit__ failure
                    logger.exception("Camoufox emergency teardown kill failed")
                self._clear_inflight_tracking(charge_unobserved=True)
                self._browser = self._context = self._page = None
                self._stop_native_screen()
                self._cleanup_browser_environment()
                self._clear_request_callback_tracking()
                raise self._browser_finalize_error
        # Any request that produced no finished/failed callback may have
        # crossed an unknown fraction of its reservation. Charge the full
        # remainder before allowing a restart to reuse capacity.
        self._clear_inflight_tracking(charge_unobserved=True)
        self._cm = self._browser = self._context = self._page = None
        self._stop_native_screen()
        self._page_draining = False
        self._cleanup_browser_environment()
        self._clear_request_callback_tracking()
        # A retry may finish the physical cleanup, but the original failed
        # boundary must still reach FBrefFetcher. It is what prevents lease
        # extension and construction of the unmetered HTTP phase.
        if prior_finalize_error is not None:
            raise prior_finalize_error

    def _restart(self) -> None:
        """Tear down and start fresh on the next proxy (rotation on failure)."""
        self._stop()
        self._start()

    def close(self) -> None:
        top = ", ".join(f"{t}={b // 1024}KB"
                        for t, b in self._bytes_by_type.most_common(4))
        logger.info("Camoufox fbref session total=%.1fMB blocked=%d top=[%s]",
                    self._bytes_total / 1_048_576, self._blocked_count, top)
        self._stop()

    def __enter__(self) -> "CamoufoxFbrefTransport":
        self._start()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> bool:
        self.close()
        return False

    # -- byte accounting / blocking --------------------------------------- #
    @staticmethod
    def _request_url(req) -> Optional[str]:
        try:
            url = req.url
        except Exception:  # noqa: BLE001 — detached requests have no url
            return None
        return str(url) if url else None

    def _remember_intentional_abort(self, req) -> None:
        """Remember one pre-network route abort until requestfailed arrives."""

        self._remember_request_marker(
            req,
            self._intentional_abort_request_urls,
            self._intentional_abort_ids_by_url,
        )

    def _remember_request_marker(
        self,
        req,
        request_urls: Dict[int, Optional[str]],
        ids_by_url: Dict[str, list],
        request_guids: Optional[Dict[int, str]] = None,
        request_objects: Optional[Dict[int, object]] = None,
    ) -> None:
        key = id(req)
        if key in request_urls:
            return
        url = self._request_url(req)
        # ``None`` is a real marker value: an exact wrapper callback can still
        # be recognized when a detached Request no longer exposes its URL.
        request_urls[key] = url
        if url is not None:
            ids_by_url.setdefault(url, []).append(key)
        guid = self._request_guid(req)
        if request_guids is not None:
            if guid is not None:
                request_guids[key] = guid
        # Retaining settled wrappers prevents id() reuse from overwriting a
        # still-live tombstone. The set is bounded by the browser session (and
        # by the hard request cap in production) and is cleared on _stop().
        if request_objects is not None:
            request_objects[key] = req

    def _remember_all_inflight_as_intentional_aborts(self) -> None:
        for key in self._inflight_byte_reservations:
            if key in self._intentional_abort_request_urls:
                continue
            url = self._inflight_request_urls.get(key)
            self._intentional_abort_request_urls[key] = url
            if url is not None:
                self._intentional_abort_ids_by_url.setdefault(url, []).append(key)

    @staticmethod
    def _forget_request_marker(
        key: int,
        request_urls: Dict[int, Optional[str]],
        ids_by_url: Dict[str, list],
        request_guids: Optional[Dict[int, str]] = None,
        request_objects: Optional[Dict[int, object]] = None,
    ) -> None:
        if request_guids is not None:
            request_guids.pop(key, None)
        if request_objects is not None:
            request_objects.pop(key, None)
        url = request_urls.pop(key, None)
        if url is None:
            return
        keys = ids_by_url.get(url)
        if keys:
            try:
                keys.remove(key)
            except ValueError:
                pass
            if not keys:
                ids_by_url.pop(url, None)

    def _consume_request_marker(
        self,
        req,
        request_urls: Dict[int, Optional[str]],
        ids_by_url: Dict[str, list],
        request_guids: Optional[Dict[int, str]] = None,
        request_objects: Optional[Dict[int, object]] = None,
        allow_url_fallback: bool = True,
    ) -> bool:
        if request_guids is None:
            key = id(req)
            if key not in request_urls:
                url = self._request_url(req)
                keys = ids_by_url.get(url or "")
                if not keys:
                    return False
                key = keys[0]
        else:
            key = self._request_marker_key(
                req,
                request_urls,
                ids_by_url,
                request_guids,
                request_objects=request_objects,
                allow_url_fallback=allow_url_fallback,
            )
        if key is None:
            return False
        self._forget_request_marker(
            key,
            request_urls,
            ids_by_url,
            request_guids,
            request_objects,
        )
        return True

    def _request_marker_key(
        self,
        req,
        request_urls: Dict[int, Optional[str]],
        ids_by_url: Dict[str, list],
        request_guids: Dict[int, str],
        *,
        request_objects: Optional[Dict[int, object]] = None,
        allow_url_fallback: bool = True,
    ) -> Optional[int]:
        """Match by GUID or exact wrapper; optionally fall back to URL."""

        key = id(req)
        guid = self._request_guid(req)
        current_url = self._request_url(req)
        if key in request_urls:
            if request_guids.get(key) != guid:
                return None
            if (
                guid is None
                and request_objects is not None
                and request_objects.get(key) is not req
            ):
                return None
            known_url = request_urls.get(key)
            if known_url is not None and current_url != known_url:
                return None
            return key
        if guid is not None:
            for known_key, known_guid in request_guids.items():
                if known_guid != guid:
                    continue
                known_url = request_urls.get(known_key)
                if known_url is not None and current_url != known_url:
                    return None
                return known_key
            return None
        if not allow_url_fallback:
            return None
        if current_url is None:
            return None
        for known_key in ids_by_url.get(current_url, ()):
            if known_key not in request_guids:
                return known_key
        return None

    def _consume_intentional_abort(self, req) -> bool:
        """Consume an abort marker, tolerating a re-wrapped Request object."""

        return self._consume_request_marker(
            req,
            self._intentional_abort_request_urls,
            self._intentional_abort_ids_by_url,
        )

    def _remember_unrouted_response(self, req) -> None:
        self._remember_request_marker(
            req,
            self._unrouted_response_request_urls,
            self._unrouted_response_ids_by_url,
        )

    def _consume_unrouted_response(self, req) -> bool:
        return self._consume_request_marker(
            req,
            self._unrouted_response_request_urls,
            self._unrouted_response_ids_by_url,
        )

    def _remember_admitted_cloudflare_websocket(self, req) -> None:
        self._remember_request_marker(
            req,
            self._admitted_cf_ws_request_urls,
            self._admitted_cf_ws_ids_by_url,
            self._admitted_cf_ws_request_guids,
            self._admitted_cf_ws_request_objects,
        )

    def _is_admitted_cloudflare_websocket(self, req) -> bool:
        return (
            self._request_marker_key(
                req,
                self._admitted_cf_ws_request_urls,
                self._admitted_cf_ws_ids_by_url,
                self._admitted_cf_ws_request_guids,
                request_objects=self._admitted_cf_ws_request_objects,
                allow_url_fallback=False,
            )
            is not None
        )

    def _remember_settled_failed_request(
        self,
        req,
        *,
        reserved: int,
        charged: int,
        response_seen: bool,
    ) -> None:
        self._remember_request_marker(
            req,
            self._settled_failed_request_urls,
            self._settled_failed_ids_by_url,
            self._settled_failed_request_guids,
            self._settled_failed_request_objects,
        )
        key = id(req)
        self._settled_failed_reserved_bytes[key] = max(0, int(reserved))
        self._settled_failed_charged_bytes[key] = max(0, int(charged))
        self._settled_failed_response_seen[key] = bool(response_seen)

    @staticmethod
    def _request_guid(req) -> Optional[str]:
        """Return Playwright's stable request identity when it is available."""

        try:
            guid = getattr(getattr(req, "_impl_obj", None), "_guid", None)
        except Exception:  # noqa: BLE001 — detached request diagnostics
            return None
        if not isinstance(guid, str) or not guid.startswith("request@"):
            return None
        return guid

    def _settled_failed_marker_key(
        self,
        req,
    ) -> Optional[int]:
        return self._request_marker_key(
            req,
            self._settled_failed_request_urls,
            self._settled_failed_ids_by_url,
            self._settled_failed_request_guids,
            request_objects=self._settled_failed_request_objects,
            allow_url_fallback=False,
        )

    def _forget_settled_failed_marker(self, key: int) -> None:
        self._settled_failed_reserved_bytes.pop(key, None)
        self._settled_failed_charged_bytes.pop(key, None)
        self._settled_failed_response_seen.pop(key, None)
        self._forget_request_marker(
            key,
            self._settled_failed_request_urls,
            self._settled_failed_ids_by_url,
            self._settled_failed_request_guids,
            self._settled_failed_request_objects,
        )

    def _consume_settled_failed_request(
        self,
        req,
    ) -> Optional[tuple[int, bool, int]]:
        key = self._settled_failed_marker_key(req)
        if key is None:
            return None
        accounting = (
            self._settled_failed_reserved_bytes.get(key, 0),
            self._settled_failed_response_seen.get(key, False),
            self._settled_failed_charged_bytes.get(key, 0),
        )
        guid = self._settled_failed_request_guids.get(key)
        if guid is not None:
            self._late_response_request_guids.add(guid)
            self._late_response_request_urls_by_guid[guid] = (
                self._settled_failed_request_urls.get(key)
            )
            self._late_response_accounting_by_guid[guid] = accounting
        if guid is not None:
            self._forget_settled_failed_marker(key)
        return accounting

    def _is_duplicate_settled_failure(self, req) -> bool:
        """Recognize only the same routed request, never merely the same URL."""

        return self._settled_failed_marker_key(req) is not None

    def _remember_settled_finished_request(
        self,
        req,
        *,
        reserved: int,
        charged: int,
        response_seen: bool,
    ) -> None:
        self._remember_request_marker(
            req,
            self._settled_finished_request_urls,
            self._settled_finished_ids_by_url,
            self._settled_finished_request_guids,
            self._settled_finished_request_objects,
        )
        key = id(req)
        self._settled_finished_reserved_bytes[key] = max(0, int(reserved))
        self._settled_finished_charged_bytes[key] = max(0, int(charged))
        self._settled_finished_response_seen[key] = bool(response_seen)

    def _settled_finished_marker_key(self, req) -> Optional[int]:
        return self._request_marker_key(
            req,
            self._settled_finished_request_urls,
            self._settled_finished_ids_by_url,
            self._settled_finished_request_guids,
            request_objects=self._settled_finished_request_objects,
            allow_url_fallback=False,
        )

    def _consume_settled_finished_request(
        self,
        req,
    ) -> Optional[tuple[int, bool, int]]:
        key = self._settled_finished_marker_key(req)
        if key is None:
            return None
        accounting = (
            self._settled_finished_reserved_bytes.get(key, 0),
            self._settled_finished_response_seen.get(key, False),
            self._settled_finished_charged_bytes.get(key, 0),
        )
        guid = self._settled_finished_request_guids.get(key)
        if guid is not None:
            self._late_response_request_guids.add(guid)
            self._late_response_request_urls_by_guid[guid] = (
                self._settled_finished_request_urls.get(key)
            )
            self._late_response_accounting_by_guid[guid] = accounting
        if guid is not None:
            self._settled_finished_reserved_bytes.pop(key, None)
            self._settled_finished_charged_bytes.pop(key, None)
            self._settled_finished_response_seen.pop(key, None)
            self._forget_request_marker(
                key,
                self._settled_finished_request_urls,
                self._settled_finished_ids_by_url,
                self._settled_finished_request_guids,
                self._settled_finished_request_objects,
            )
        return accounting

    def _is_duplicate_settled_finish(self, req) -> bool:
        return self._settled_finished_marker_key(req) is not None

    def _is_known_late_response_request(self, req) -> bool:
        guid = self._request_guid(req)
        if (
            guid is None
            or guid not in self._late_response_request_guids
            or guid not in self._late_response_accounting_by_guid
        ):
            return False
        known_url = self._late_response_request_urls_by_guid.get(guid)
        return known_url is None or self._request_url(req) == known_url

    def _remember_responded_request(self, req) -> None:
        self._remember_request_marker(
            req,
            self._responded_request_urls,
            self._responded_ids_by_url,
            self._responded_request_guids,
        )

    def _consume_responded_request(self, req) -> bool:
        return self._consume_request_marker(
            req,
            self._responded_request_urls,
            self._responded_ids_by_url,
            self._responded_request_guids,
        )

    def _clear_request_callback_tracking(self) -> None:
        self._intentional_abort_request_urls.clear()
        self._intentional_abort_ids_by_url.clear()
        self._unrouted_response_request_urls.clear()
        self._unrouted_response_ids_by_url.clear()
        self._admitted_cf_ws_request_urls.clear()
        self._admitted_cf_ws_ids_by_url.clear()
        self._admitted_cf_ws_request_guids.clear()
        self._admitted_cf_ws_request_objects.clear()
        self._settled_failed_request_urls.clear()
        self._settled_failed_ids_by_url.clear()
        self._settled_failed_request_guids.clear()
        self._settled_failed_request_objects.clear()
        self._settled_failed_reserved_bytes.clear()
        self._settled_failed_charged_bytes.clear()
        self._settled_failed_response_seen.clear()
        self._settled_finished_request_urls.clear()
        self._settled_finished_ids_by_url.clear()
        self._settled_finished_request_guids.clear()
        self._settled_finished_request_objects.clear()
        self._settled_finished_reserved_bytes.clear()
        self._settled_finished_charged_bytes.clear()
        self._settled_finished_response_seen.clear()
        self._routed_failed_request_guids.clear()
        self._late_response_request_guids.clear()
        self._late_response_request_urls_by_guid.clear()
        self._late_response_accounting_by_guid.clear()
        self._responded_request_urls.clear()
        self._responded_ids_by_url.clear()
        self._responded_request_guids.clear()

    def _track_reservation(self, req, reservation: int) -> None:
        key = id(req)
        self._inflight_byte_reservations[key] = reservation
        self._inflight_reserved_bytes += reservation
        self._index_inflight_request(key, req)

    def _index_inflight_request(self, key: int, req) -> None:
        url = self._request_url(req)
        if url is not None:
            self._inflight_request_urls[key] = url
            self._inflight_ids_by_url.setdefault(url, []).append(key)
        guid = self._request_guid(req)
        if guid is not None:
            self._inflight_request_guids[key] = guid
            self._inflight_ids_by_guid.setdefault(guid, []).append(key)

    def _clear_inflight_tracking(self, *, charge_unobserved: bool) -> None:
        """Atomically discard every index for the current in-flight set."""

        if charge_unobserved:
            self._unobserved_reserved_bytes += self._inflight_reserved_bytes
        self._inflight_byte_reservations.clear()
        self._inflight_request_urls.clear()
        self._inflight_ids_by_url.clear()
        self._inflight_request_guids.clear()
        self._inflight_ids_by_guid.clear()
        self._inflight_reserved_bytes = 0

    def _forget_reservation(self, key: int) -> int:
        reserved = self._inflight_byte_reservations.pop(key, 0)
        url = self._inflight_request_urls.pop(key, None)
        if url is not None:
            keys = self._inflight_ids_by_url.get(url)
            if keys:
                try:
                    keys.remove(key)
                except ValueError:
                    pass
                if not keys:
                    self._inflight_ids_by_url.pop(url, None)
        guid = self._inflight_request_guids.pop(key, None)
        if guid is not None:
            keys = self._inflight_ids_by_guid.get(guid)
            if keys:
                try:
                    keys.remove(key)
                except ValueError:
                    pass
                if not keys:
                    self._inflight_ids_by_guid.pop(guid, None)
        return reserved

    def _reservation_key(self, req) -> Optional[int]:
        """Reservation key for ``req``, re-keying a re-wrapped request.

        Different Python wrappers for the same in-flight request share a
        Playwright GUID. URL fallback is allowed only for legacy/detached
        wrappers where the admitted request also had no stable GUID.
        """
        key = id(req)
        guid = self._request_guid(req)
        if key in self._inflight_byte_reservations:
            known_guid = self._inflight_request_guids.get(key)
            if known_guid != guid:
                return None
            if guid is None and self._inflight_request_urls.get(key) != (
                self._request_url(req)
            ):
                return None
            return key
        if guid is not None:
            keys = self._inflight_ids_by_guid.get(guid)
            if not keys:
                return None
            stale_key = keys[0]
        else:
            url = self._request_url(req)
            if url is None:
                return None
            keys = self._inflight_ids_by_url.get(url)
            if not keys:
                return None
            stale_key = keys[0]
            if stale_key in self._inflight_request_guids:
                return None
        reserved = self._forget_reservation(stale_key)
        self._inflight_byte_reservations[key] = reserved
        self._index_inflight_request(key, req)
        return key

    def _release_byte_reservation(self, req) -> int:
        key = self._reservation_key(req)
        if key is None:
            return 0
        reserved = self._forget_reservation(key)
        self._inflight_reserved_bytes = max(
            0, self._inflight_reserved_bytes - reserved
        )
        return reserved

    @staticmethod
    def _observed_request_bytes(req) -> int:
        sizes = req.sizes()
        names = (
            "responseBodySize",
            "responseHeadersSize",
            "requestBodySize",
            "requestHeadersSize",
        )
        values = [int(sizes.get(name, 0) or 0) for name in names]
        if any(value < 0 for value in values):
            raise ValueError("Playwright returned a negative request size")
        return sum(values)

    def _record_observed_request_bytes(self, req, size: int) -> None:
        observed = max(0, int(size))
        self._bytes_by_type[req.resource_type] += observed
        self._bytes_total += observed

    def _charge_failed_request(self, req, reserved: int) -> int:
        try:
            observed = self._observed_request_bytes(req)
        except Exception:  # noqa: BLE001 — failed requests often lack sizes
            observed = 0
        if observed > 0:
            self._record_observed_request_bytes(req, observed)
            charged = observed
        else:
            self._unobserved_reserved_bytes += max(0, int(reserved))
            charged = max(0, int(reserved))

        if (
            self._max_network_bytes is not None
            and self._bytes_total
            + self._unobserved_reserved_bytes
            + self._inflight_reserved_bytes
            > self._max_network_bytes
        ):
            self._abort_session_for_byte_budget(
                "failed_request_consumed_byte_cap"
            )
        return charged

    def _abort_session_for_byte_budget(self, reason: str) -> None:
        if self._byte_budget_exhausted:
            return
        self._byte_budget_exhausted = True
        self._byte_budget_failure = reason
        self._budget_blocked_count += 1
        self._last_solve_failure = "byte_budget"
        logger.error("Camoufox byte budget aborted the session: %s", reason)
        # Charge every in-flight reservation in full: those requests may have
        # crossed an unknown fraction of the wire, and the cap must stay
        # conservative even though the browser is still up for a moment.
        self._remember_all_inflight_as_intentional_aborts()
        self._clear_inflight_tracking(charge_unobserved=True)
        # The browser is NOT closed here.  This runs inside a Playwright event
        # callback (`response` / `requestfinished`), and the sync API deadlocks
        # if the browser is torn down from one: the callback waits for the
        # close, the close waits for the callback to return, and the wave hangs
        # forever holding its leases.  `route()` refuses every further request
        # while the flag is set, and `fetch()` closes the session on its way out.

    def _absorb_reservation_overrun(
        self,
        req,
        *,
        needed: int,
        reserved: int,
        reason: str,
        reservation_key: Optional[int] = None,
    ) -> bool:
        """Charge a response that outgrew its reservation to the session cap.

        The per-request reservation is an admission estimate, not a cap: one
        bootstrap XHR of 592 492 bytes against a 589 824-byte reservation killed
        the whole 23.09 run while the 16 MiB session budget was 5 % spent
        (#1385). The overrun is kept only while the session total still fits
        ``max_network_bytes``; otherwise the session aborts as before.

        With ``reservation_key`` the request is still in flight: its reservation
        grows to ``needed`` and the fit check adds the growth. Without it the
        caller has already booked the bytes, so the current total is checked.
        """

        extra = needed - reserved
        if extra <= 0:
            return True
        unbooked = extra if reservation_key is not None else 0
        if (
            self._bytes_total
            + self._unobserved_reserved_bytes
            + self._inflight_reserved_bytes
            + unbooked
            > self._max_network_bytes
        ):
            self._abort_session_for_byte_budget(f"{reason}:{needed}>{reserved}")
            return False
        if reservation_key is not None:
            self._inflight_byte_reservations[reservation_key] = needed
            self._inflight_reserved_bytes += extra
        self._reservation_overruns += 1
        self._reservation_overrun_bytes += extra
        logger.warning(
            "Camoufox response outgrew its reservation and was absorbed: "
            "%s>%s (session total %d/%d)",
            needed,
            reserved,
            self._bytes_total
            + self._unobserved_reserved_bytes
            + self._inflight_reserved_bytes,
            self._max_network_bytes,
        )
        return True

    def _on_unexpected_websocket(self, websocket) -> None:
        """Fail closed if content requests a WebSocket connection.

        Firefox reports this callback after the handshake may have reached the
        proxy. Treat it as an accounting tripwire, not as a free blocker: one
        request and a conservative unknown-body ceiling stay permanently spent.
        """

        self._latch_unexpected_network("unexpected_websocket_handshake")
        self._remember_websocket_host(getattr(websocket, "url", None))
        logger.error(
            "Camoufox unexpected WebSocket handshake aborted the session "
            "(host=%s)",
            _diagnostic_hostname(getattr(websocket, "url", None)) or "-",
        )
        try:
            websocket.close(
                code=1008, reason="FBref websocket traffic is disabled"
            )
        except Exception:  # noqa: BLE001 — the tripwire stays latched
            logger.debug("WebSocket tripwire close failed", exc_info=True)

    def _remember_websocket_host(self, url: Optional[str]) -> None:
        """Note the hostname of a WebSocket the page asked for (diagnostics)."""

        host = _diagnostic_hostname(url)
        if host:
            self._attempt_websocket_hosts.add(host)

    @staticmethod
    def _is_cloudflare_challenge_websocket_url(url: Optional[str]) -> bool:
        """True only for standard-port ASCII TLS WebSocket upgrades to Cloudflare challenge hosts."""

        if not isinstance(url, str) or not url.strip():
            return False
        try:
            parsed = urlsplit(url.strip())
            port = parsed.port
        except (TypeError, ValueError, UnicodeError):
            return False
        raw_scheme = parsed.scheme or ""
        raw_hostname = parsed.hostname or ""
        if not raw_scheme.isascii() or not raw_hostname.isascii():
            return False
        if raw_scheme.lower() not in {"https", "wss"}:
            return False
        if parsed.username is not None or parsed.password is not None:
            return False
        if port not in (None, 443):
            return False
        return raw_hostname.lower() in CLOUDFLARE_CHALLENGE_WEBSOCKET_HOSTS

    def _try_admit_cloudflare_challenge_websocket(
        self, req, url: Optional[str]
    ) -> bool:
        """Charge and admit a bounded Cloudflare challenge 101 WebSocket upgrade.

        Returns True when the upgrade is handled (either admitted under the
        session budgets or cleanly stopped by request/byte budget exhaustion).
        Returns False for any non-Cloudflare host, redirected request, existing
        policy/budget latch, or count cap overrun so the caller falls through
        to the fail-closed ``unrouted_websocket_upgrade`` latch.
        """

        if (
            self._network_policy_failed
            or self._byte_budget_exhausted
            or self._request_budget_exhausted
        ):
            return False
        if not self._is_cloudflare_challenge_websocket_url(url):
            return False
        try:
            redirected_from = getattr(req, "redirected_from", None)
        except Exception:  # noqa: BLE001 — detached request is not proof
            return False
        if redirected_from is not None:
            return False
        if (
            self._attempt_cloudflare_websockets
            >= MAX_CLOUDFLARE_CHALLENGE_WEBSOCKETS_PER_ATTEMPT
            or self._cloudflare_challenge_websockets
            >= MAX_CLOUDFLARE_CHALLENGE_WEBSOCKETS_PER_SESSION
        ):
            return False

        self._remember_admitted_cloudflare_websocket(req)
        self._network_requests_started += 1
        self._unobserved_reserved_bytes += (
            UNEXPECTED_BROWSER_NETWORK_RESERVATION_BYTES
        )
        self._attempt_cloudflare_websockets += 1
        self._cloudflare_challenge_websockets += 1

        request_exceeded = (
            self._max_network_requests is not None
            and self._network_requests_started > self._max_network_requests
        )
        byte_exceeded = False
        total = (
            self._bytes_total
            + self._unobserved_reserved_bytes
            + self._inflight_reserved_bytes
        )
        if self._max_network_bytes is not None and total > self._max_network_bytes:
            byte_exceeded = True

        if request_exceeded:
            self._request_budget_exhausted = True
            self._blocked_count += 1
            if not byte_exceeded:
                self._budget_blocked_count += 1
            self._last_solve_failure = "request_budget"
            logger.error(
                "Camoufox request budget aborted the session on Cloudflare "
                "challenge WebSocket upgrade (%d>%d)",
                self._network_requests_started,
                self._max_network_requests,
            )

        if byte_exceeded:
            self._abort_session_for_byte_budget(
                "cloudflare_websocket_budget_exceeded:"
                f"{total}>{self._max_network_bytes}"
            )

        if not request_exceeded and not byte_exceeded:
            logger.info(
                "Camoufox admitted Cloudflare challenge WebSocket upgrade "
                "(host=%s attempt=%d/%d session=%d/%d reserved_bytes=%d)",
                _diagnostic_hostname(url) or "-",
                self._attempt_cloudflare_websockets,
                MAX_CLOUDFLARE_CHALLENGE_WEBSOCKETS_PER_ATTEMPT,
                self._cloudflare_challenge_websockets,
                MAX_CLOUDFLARE_CHALLENGE_WEBSOCKETS_PER_SESSION,
                UNEXPECTED_BROWSER_NETWORK_RESERVATION_BYTES,
            )
        return True

    def _snapshot_attempt_baseline(self) -> None:
        """Start this attempt's own traffic: the next lease's geo-IP lookup
        included when the snapshot precedes the restart that creates it."""

        self._attempt_baseline = (
            self._network_requests_started,
            self._bytes_total,
            self._blocked_count,
            self._budget_blocked_count,
        )

    def _remember_exit(self, geoip: object) -> None:
        """Keep a hash and the country of this lease's exit for the verdict line."""

        try:
            self._exit_hash = _exit_identity_hash(geoip)
            self._exit_country = _exit_country(geoip)
        except Exception:  # noqa: BLE001 — diagnostics never fail a lease
            self._exit_hash = None
            self._exit_country = None

    def _page_diagnostic_facts(self) -> dict:
        """What the page looked like when an attempt ended: title and hostnames."""

        facts: dict = {"title": None, "host": None, "frame_hosts": []}
        try:
            title = self._page.title()
            facts["title"] = title[:80] if isinstance(title, str) and title else None
        except Exception:  # noqa: BLE001 — page may be closing
            pass
        try:
            facts["host"] = _diagnostic_hostname(self._page.url)
        except Exception:  # noqa: BLE001 — page may be closing
            pass
        try:
            hosts = {
                host
                for host in (
                    _diagnostic_hostname(getattr(frame, "url", None))
                    for frame in self._page.frames
                )
                if host
            }
            facts["frame_hosts"] = sorted(hosts)[:8]
        except Exception:  # noqa: BLE001 — frames can detach mid-navigation
            pass
        return facts

    def _challenge_diagnostic_facts(self) -> dict:
        """What the Cloudflare interstitial showed when the attempt ran out.

        Read only for a failed ``cloudflare`` verdict on a page that is still
        answering. A widget that is rendered and holds a checkbox means the
        site now waits for a click; a shell without any widget, or an error
        code, means the challenge itself refused the browser or the exit.
        Unreadable facts stay empty and never fail the verdict.
        """

        facts: dict = {
            "c_type": None, "cv_id": None, "opt_keys": None,
            "stage_title": None, "error_code": None, "error_text": None,
            "containers": [], "widgets": [], "ua_firefox": None,
            "webdriver": None, "timezone": None, "cookie_names": [],
            "replies": [], "issued_replies": 0,
        }
        try:
            shell = self._page.evaluate(_CHALLENGE_SHELL_FACTS_JS)
        except Exception:  # noqa: BLE001 — page may be closing
            shell = None
        if isinstance(shell, dict):
            error_text = str(shell.get("errorText") or "")
            code = _DIAGNOSTIC_ERROR_CODE_RE.search(error_text)
            firefox = _DIAGNOSTIC_FIREFOX_RE.search(
                str(shell.get("userAgent") or "")
            )
            facts.update({
                "c_type": _diagnostic_text(shell.get("cType"), 32),
                "cv_id": (
                    int(shell["cvId"])
                    if isinstance(shell.get("cvId"), str) and shell["cvId"].isdigit()
                    else None
                ),
                "opt_keys": [
                    key
                    if _DIAGNOSTIC_KEY_RE.fullmatch(key)
                    and not _DIAGNOSTIC_IPV4_RE.search(key)
                    and not _DIAGNOSTIC_LONG_TOKEN_RE.search(key)
                    else "<k>"
                    for key in (shell.get("optKeys") or [])[:40]
                    if isinstance(key, str) and 1 <= len(key) <= 40
                ],
                "stage_title": _diagnostic_text(shell.get("stageTitle"), 120),
                "error_code": code.group(1) if code else None,
                "error_text": _diagnostic_text(error_text, 160),
                "ua_firefox": firefox.group(1) if firefox else None,
                "webdriver": shell.get("webdriver") is True,
                "timezone": _diagnostic_text(shell.get("timezone"), 40),
                "cookie_names": sorted(
                    name for name in shell.get("cookieNames") or []
                    if isinstance(name, str) and 1 <= len(name) <= 40
                )[:6],
            })
            for container in (shell.get("containers") or [])[:3]:
                if isinstance(container, dict):
                    facts["containers"].append({
                        "size": _diagnostic_text(container.get("size"), 16),
                        "box": _diagnostic_box(container),
                    })
        # The interstitial can drop its options object before the attempt ends.
        if facts["c_type"] is None:
            for point in reversed(self._attempt_challenge_timeline):
                if point.get("c_type"):
                    facts["c_type"] = point["c_type"]
                    break
        facts["widgets"] = self._challenge_widget_facts()
        facts["replies"] = list(self._attempt_challenge_replies)
        facts["issued_replies"] = self._attempt_challenge_issued
        return facts

    def _challenge_frames(self):
        """The Cloudflare frames of the page now, with their hostnames."""

        try:
            frames = list(self._page.frames)
        except Exception:  # noqa: BLE001 — frames can detach mid-navigation
            frames = []
        for frame in frames:
            try:
                host = _diagnostic_hostname(getattr(frame, "url", None))
            except Exception:  # noqa: BLE001 — a detached frame is not a fact
                continue
            if host in _CHALLENGE_FRAME_HOSTS:
                yield frame, host

    def _challenge_frame_box(self, frame) -> Optional[list]:
        """``[width, height]`` of a challenge frame's rendered body."""

        try:
            box = frame.locator("body").bounding_box()
        except Exception:  # noqa: BLE001 — frame can detach mid-read
            box = None
        if not box:
            return None
        return _diagnostic_box({"width": box["width"], "height": box["height"]})

    def _challenge_frame_facts(self) -> list:
        """Cloudflare frames on the page now: host and rendered size only.

        One layout read per frame, from Playwright's isolated world: between
        the polls no script runs inside the challenge frame.
        """

        facts = []
        for frame, host in self._challenge_frames():
            box = self._challenge_frame_box(frame)
            facts.append({"host": host, "rendered": box is not None, "box": box})
            if len(facts) >= 3:
                break
        return facts

    def _challenge_widget_facts(self) -> list:
        """Cloudflare frames on the page now, with what each one shows."""

        widgets = []
        for frame, host in self._challenge_frames():
            try:
                widget = frame.evaluate(_CHALLENGE_WIDGET_FACTS_JS)
                widget = widget if isinstance(widget, dict) else {}
                box = self._challenge_frame_box(frame)
                widgets.append({
                    "host": host,
                    "rendered": box is not None,
                    "box": box,
                    "checkbox": widget.get("checkbox") is True,
                    "text": _diagnostic_text(widget.get("text"), 120),
                    "size": _diagnostic_box(widget),
                })
            except Exception:  # noqa: BLE001 — a detached frame is not a fact
                continue
            if len(widgets) >= 3:
                break
        return widgets

    def _note_challenge_timeline_point(self, polls: int) -> None:
        """Remember each change of the interstitial while the attempt waits."""

        try:
            sample = self._page.evaluate(_CHALLENGE_STAGE_FACTS_JS)
            sample = sample if isinstance(sample, dict) else {}
            point = {
                "poll": polls,
                "stage": _diagnostic_text(sample.get("stage"), 80),
                "c_type": _diagnostic_text(sample.get("cType"), 24),
                "frames": self._challenge_frame_facts(),
            }
        except Exception:  # noqa: BLE001 — page may be closing
            return
        timeline = self._attempt_challenge_timeline
        previous = timeline[-1] if timeline else None
        if len(timeline) < 12 and (
            previous is None
            or (previous["stage"], previous["c_type"], previous["frames"])
            != (point["stage"], point["c_type"], point["frames"])
        ):
            timeline.append(point)

    def _note_document_status(self, req, response) -> None:
        """HTTP statuses of this attempt's document responses (diagnostics)."""

        try:
            if req.resource_type == "document":
                status = self._response_status(response)
                if (
                    isinstance(status, int)
                    and len(self._attempt_document_statuses) < 6
                ):
                    self._attempt_document_statuses.append(status)
                self._note_main_frame_challenge(req, response)
        except Exception:  # noqa: BLE001 — diagnostics never touch accounting
            pass
        self._note_challenge_response(req, response)

    def _note_main_frame_challenge(self, req, response) -> None:
        """Count the main frame answering a challenge page (#2842).

        The first count is the page the warm-up opened. One more after the
        checkbox was clicked is the site refusing clearance: the widget took
        the click and the answer was another challenge. The widget's own
        document is a navigation of a child frame and is not counted.
        """

        page = self._page
        frame = getattr(req, "frame", None)
        if (
            page is None
            or frame is None
            or frame is not page.main_frame
            or not self._is_navigation_request(req)
            or self._response_status(response) != 403
        ):
            return
        mitigated = self._response_headers(response).get("cf-mitigated")
        if str(mitigated or "").casefold() == "challenge":
            self._attempt_main_challenges += 1

    def _note_challenge_response(self, req, response) -> None:
        """Per-document response facts and challenge-platform status counts.

        A stuck warm-up says only that the shell stayed. Whether Cloudflare
        answered the challenge flow, with which status and from which host, is
        what tells a tightened threshold from a widget that waits for a click.
        Hostnames, statuses and three Cloudflare headers only — never a path,
        query, address or response body.
        """

        try:
            url = urlsplit(str(self._request_url(req) or ""))
            host = (url.hostname or "").lower()
            if not host:
                return
            status = self._response_status(response)
            if (
                req.resource_type == "document"
                and len(self._attempt_document_facts) < 6
            ):
                headers = self._response_headers(response)
                self._attempt_document_facts.append({
                    "status": status,
                    "host": host,
                    "cf_mitigated": _diagnostic_header(
                        headers.get("cf-mitigated"), 24
                    ),
                    "server": _diagnostic_header(headers.get("server"), 32),
                    "colo": _cf_ray_colo(headers.get("cf-ray")),
                })
            if (
                url.path.startswith("/cdn-cgi/challenge-platform/")
                and isinstance(status, int)
            ):
                key = f"{host}:{status}"
                if (
                    len(self._attempt_challenge_http) < 12
                    or key in self._attempt_challenge_http
                ):
                    self._attempt_challenge_http[key] = (
                        self._attempt_challenge_http.get(key, 0) + 1
                    )
        except Exception:  # noqa: BLE001 — diagnostics never touch accounting
            pass

    def _log_warmup_verdict(self, verdict: str, *, page_alive: bool = False) -> None:
        """One structured line per warm-up attempt.

        Carries the facts that the "did not satisfy" wording cannot: whether a
        challenge shell was seen, the final title and hostnames, the WebSocket
        hosts the page asked for, and the lease exit as a hash and country.
        Hostnames and counters only — no address, path, query or challenge
        token. Page facts are read only for a page that is still answering:
        after a failed navigation or a killed browser a ``title()`` call could
        hang on the wedged renderer. Logging failures never change the verdict.
        """

        try:
            solve = self._last_solve_diagnostics or {}
            baseline = self._attempt_baseline
            payload = {
                "attempt": self._attempt_index + 1,
                "verdict": verdict,
                "exit_hash": self._exit_hash,
                "exit_country": self._exit_country,
                "challenge_seen": solve.get("challenge_seen"),
                "polls": solve.get("polls"),
                "clicks": solve.get("clicks"),
                "solve_seconds": solve.get("solve_seconds"),
                "has_table": solve.get("has_table"),
                "cf_markers": solve.get("cf_markers"),
                "document_statuses": list(self._attempt_document_statuses),
                "document_facts": list(self._attempt_document_facts),
                "challenge_http": dict(
                    sorted(self._attempt_challenge_http.items())
                ),
                "challenge_timeline": list(self._attempt_challenge_timeline),
                "launch_profile": self._launch_profile_name,
                "click_input": solve.get("click_input"),
                "challenge_looped": solve.get("challenge_looped"),
                "websocket_hosts": sorted(self._attempt_websocket_hosts)[:4],
                "network_policy_failure": self._network_policy_failure,
                # This attempt's own traffic, then the transport totals.
                "attempt_requests": (
                    self._network_requests_started - baseline[0]
                    if baseline is not None else None
                ),
                "attempt_bytes": (
                    self._bytes_total - baseline[1]
                    if baseline is not None else None
                ),
                "attempt_blocked": (
                    self._blocked_count - baseline[2]
                    if baseline is not None else None
                ),
                "transport_requests_started": self._network_requests_started,
                "transport_blocked": self._blocked_count,
                "transport_budget_blocked": self._budget_blocked_count,
                "transport_bytes_total": self._bytes_total,
            }
            if page_alive:
                payload.update(self._page_diagnostic_facts())
                if verdict == "cloudflare":
                    payload["challenge"] = self._challenge_diagnostic_facts()
            else:
                payload.update({"title": None, "host": None, "frame_hosts": []})
            logger.info(
                "CAMOUFOX_WARMUP_VERDICT:%s",
                json.dumps(payload, ensure_ascii=True, sort_keys=True),
            )
        except Exception:  # noqa: BLE001 — diagnostics stay non-fatal
            logger.debug("warm-up verdict diagnostic failed", exc_info=True)

    def _latch_unexpected_network(self, reason: str) -> None:
        """Permanently charge and reject traffic outside context routing."""

        self._network_requests_started += 1
        self._unobserved_reserved_bytes += (
            UNEXPECTED_BROWSER_NETWORK_RESERVATION_BYTES
        )
        self._network_policy_failed = True
        # A later upgrade must not hide a different transport-policy bypass.
        if self._network_policy_failure in {None, "unrouted_websocket_upgrade"}:
            self._network_policy_failure = reason
        self._last_solve_failure = "network_policy"
        self._blocked_count += 1
        self._budget_blocked_count += 1

    def _hard_network_failure_latched(self) -> bool:
        return bool(
            self._byte_budget_exhausted
            or self._request_budget_exhausted
            or self._network_policy_failed
        )

    def _capture_browser_navigation_headers(self, request) -> None:
        """Retain exact Firefox headers needed by the warm HTTP handoff."""

        if str(getattr(request, "resource_type", "")) != "document":
            return
        try:
            host = (urlsplit(str(request.url)).hostname or "").casefold()
        except (TypeError, ValueError, UnicodeError):
            return
        if host != "fbref.com" and not host.endswith(".fbref.com"):
            return
        try:
            source = request.all_headers()
        except Exception:  # noqa: BLE001 - request can detach during routing
            source = getattr(request, "headers", {})
        if not isinstance(source, dict):
            return
        normalized = {
            str(name).casefold(): str(value)
            for name, value in source.items()
            if str(value).strip()
        }
        selected = {
            name: normalized[name]
            for name in _HTTP_HANDOFF_HEADER_NAMES
            if name in normalized
        }
        if len(selected) == len(_HTTP_HANDOFF_HEADER_NAMES):
            self._browser_navigation_headers = selected

    def _maybe_block(self, route) -> None:
        req = None
        try:
            req = route.request
            self._capture_browser_navigation_headers(req)
            if self._page_draining:
                # Nothing new may start: each new tunnel would be cut short by
                # the close that follows (#2842).
                self._blocked_count += 1
                self._remember_intentional_abort(req)
                route.abort()
                return
            if (
                self._block_resources
                and should_block_request(
                    req.resource_type, req.url, self._block_scripts
                )
            ):
                self._blocked_count += 1
                self._remember_intentional_abort(req)
                route.abort()
                return
            request_cap_reached = (
                self._max_network_requests is not None
                and self._network_requests_started >= self._max_network_requests
            )
            admission_reservation = (
                BROWSER_REQUEST_FIXED_OVERHEAD_BYTES
                + BROWSER_UNDECLARED_BODY_RESERVATION_BYTES
            )
            byte_cap_reached = (
                self._max_network_bytes is not None
                and (
                    self._byte_budget_exhausted
                    or self._bytes_total
                    + self._unobserved_reserved_bytes
                    + self._inflight_reserved_bytes
                    + admission_reservation
                    > self._max_network_bytes
                )
            )
            if (
                request_cap_reached
                or byte_cap_reached
                or self._network_policy_failed
            ):
                self._blocked_count += 1
                byte_was_exhausted = self._byte_budget_exhausted
                if byte_cap_reached:
                    self._abort_session_for_byte_budget(
                        "request_admission_exceeds_byte_cap"
                    )
                if not byte_cap_reached or byte_was_exhausted:
                    self._budget_blocked_count += 1
                if request_cap_reached:
                    self._request_budget_exhausted = True
                self._remember_intentional_abort(req)
                route.abort()
                return
            # Count before handing the request to Playwright. Failed and
            # interrupted requests still consumed one global network attempt.
            self._network_requests_started += 1
            self._track_reservation(
                req,
                admission_reservation
                if self._max_network_bytes is not None
                else 0,
            )
            route.continue_()
        except Exception:  # noqa: BLE001 — fail closed at the proxy boundary
            if req is not None:
                reserved = self._release_byte_reservation(req)
                if reserved:
                    self._charge_failed_request(req, reserved)
                self._remember_intentional_abort(req)
            try:
                self._blocked_count += 1
                route.abort()
            except Exception:
                pass

    @staticmethod
    def _response_status(response) -> Optional[int]:
        try:
            raw = response.status
            raw = raw() if callable(raw) else raw
            status = int(raw)
        except Exception:  # noqa: BLE001 — detached response is not proof
            return None
        return status if 100 <= status <= 599 else None

    @staticmethod
    def _is_navigation_request(req) -> bool:
        try:
            value = req.is_navigation_request
            value = value() if callable(value) else value
        except Exception:  # noqa: BLE001 — detached request is not navigation
            return False
        return value is True

    @staticmethod
    def _normalized_https_url(value: object) -> Optional[str]:
        try:
            parsed = urlsplit(str(value or ""))
            port = parsed.port
        except (TypeError, ValueError):
            return None
        if (
            parsed.scheme.casefold() != "https"
            or not parsed.hostname
            or parsed.username is not None
            or parsed.password is not None
            or port not in (None, 443)
        ):
            return None
        host = parsed.hostname.casefold()
        return urlunsplit(
            ("https", host, parsed.path or "/", parsed.query, "")
        )

    def _manual_redirect_target(
        self,
        source_url: object,
        location: object,
    ) -> Optional[str]:
        source = self._normalized_https_url(source_url)
        raw_location = str(location or "").strip()
        if source is None or not raw_location:
            return None
        target = self._normalized_https_url(urljoin(source, raw_location))
        if target is None:
            return None
        if urlsplit(source).netloc != urlsplit(target).netloc:
            return None
        return target

    def _capture_manual_redirect(
        self,
        response,
        req,
        headers: Dict[str, str],
    ) -> None:
        source = self._navigation_source_url
        if source is None or not self._is_navigation_request(req):
            return
        if self._normalized_https_url(self._request_url(req)) != source:
            return
        if self._response_status(response) not in _SERVER_REDIRECT_STATUSES:
            return
        self._pending_manual_redirect_url = self._manual_redirect_target(
            source,
            headers.get("location"),
        )

    @staticmethod
    def _response_headers(response) -> Dict[str, str]:
        try:
            raw = response.headers
            if callable(raw):
                raw = raw()
            return {
                str(name).casefold(): str(value)
                for name, value in dict(raw or {}).items()
            }
        except Exception:  # noqa: BLE001 — fail closed in _on_response
            return {}

    @staticmethod
    def _declared_response_body_bytes(
        headers: Dict[str, str],
    ) -> Optional[int]:
        transfer_encoding = headers.get("transfer-encoding", "")
        chunked = "chunked" in {
            token.strip().casefold()
            for token in transfer_encoding.split(",")
        }
        raw_length = headers.get("content-length", "").strip()
        if not (
            not chunked
            and raw_length
            and raw_length.isascii()
            and raw_length.isdigit()
        ):
            return None
        return int(raw_length)

    @classmethod
    def _desired_response_reservation(cls, headers: Dict[str, str]) -> int:
        declared = cls._declared_response_body_bytes(headers)
        body_reservation = (
            declared
            if declared is not None
            else BROWSER_UNDECLARED_BODY_RESERVATION_BYTES
        )
        return BROWSER_REQUEST_FIXED_OVERHEAD_BYTES + body_reservation

    def _handle_settled_response(
        self,
        response,
        req,
        accounting: tuple[int, bool, int],
    ) -> None:
        """Validate an exact late/duplicate response without double counting."""

        reserved, response_seen, charged = accounting
        headers = self._response_headers(response)
        self._capture_manual_redirect(response, req, headers)
        if (
            response_seen
            or self._max_network_bytes is None
            or self._byte_budget_exhausted
        ):
            validated = True
        else:
            desired = self._desired_response_reservation(headers)
            fits_reservation = desired <= reserved
            # Missing/undeclared headers keep the tombstone open: a later
            # duplicate may expose a Content-Length that this callback lacked.
            validated = bool(
                fits_reservation
                and self._declared_response_body_bytes(headers) is not None
            )
            if not fits_reservation:
                # Bring total accounting up to the newly proven response size.
                # ``sizes()`` may have charged an observed value smaller than
                # the reservation, while an unknown request charged it all.
                self._unobserved_reserved_bytes += max(0, desired - charged)
                if self._absorb_reservation_overrun(
                    req,
                    needed=desired,
                    reserved=reserved,
                    reason="late_declared_body_exceeds_settled_reservation",
                ):
                    # The proven size is now booked: a duplicate of this
                    # response must neither charge nor count it again.
                    reserved = desired
                    charged = max(charged, desired)
                    validated = True
        guid = self._request_guid(req)
        if validated and guid in self._late_response_accounting_by_guid:
            self._late_response_accounting_by_guid[guid] = (
                reserved,
                True,
                charged,
            )

    def _reject_unrouted_request(self) -> None:
        """Reject a response that appeared without route admission.

        Native redirects are disabled and every context page is routed before
        creation. A missing reservation is therefore a transport-policy bypass,
        never an HTTP request that may be silently adopted.
        """

        self._latch_unexpected_network("unrouted_http_response")

    def _log_unrouted_response(self, response, req) -> None:
        """Log safe callback facts without exposing URLs or challenge tokens."""

        url = self._request_url(req)
        guid = self._request_guid(req)
        try:
            resource_type = str(req.resource_type or "unknown")[:32]
        except Exception:  # noqa: BLE001 — detached request diagnostics
            resource_type = "unknown"
        try:
            redirected_from = req.redirected_from
        except Exception:  # noqa: BLE001 — detached request diagnostics
            redirected_from = None
        source = self._navigation_source_url
        headers = self._response_headers(response)
        logger.error(
            "Camoufox response missed route admission "
            "(status=%s resource=%s navigation=%s host=%s "
            "same_url_inflight=%d same_url_settled=%d "
            "same_guid_inflight=%s same_guid_settled=%s "
            "same_guid_routed_failure=%s same_guid_late_response=%s "
            "source_active=%s source_match=%s "
            "redirected_from_present=%s redirected_from_source=%s "
            "redirect_blocked=%s "
            "location_present=%s location_safe=%s)",
            self._response_status(response),
            resource_type,
            self._is_navigation_request(req),
            _diagnostic_hostname(url) or "-",
            len(self._inflight_ids_by_url.get(url or "", ())),
            len(self._settled_failed_ids_by_url.get(url or "", ())),
            bool(
                guid is not None
                and guid in self._inflight_request_guids.values()
            ),
            bool(
                guid is not None
                and guid in self._settled_failed_request_guids.values()
            ),
            bool(
                guid is not None
                and guid in self._routed_failed_request_guids
            ),
            bool(
                guid is not None
                and guid in self._late_response_request_guids
            ),
            source is not None,
            self._normalized_https_url(url) == source,
            redirected_from is not None,
            source is not None and self._normalized_https_url(
                self._request_url(redirected_from)
                if redirected_from is not None
                else None
            )
            == source,
            self._redirect_blocked,
            bool(headers.get("location")),
            bool(
                source is not None
                and self._manual_redirect_target(
                    source,
                    headers.get("location"),
                )
            ),
        )

    def _on_response(self, response) -> None:
        """Reserve the declared body before any response can cross the cap."""

        if self._byte_budget_exhausted:
            # A prior hard abort charged and cleared every known in-flight
            # reservation. Late callbacks belong to those requests and must
            # not be misclassified or counted a second time as unrouted.
            return
        req = getattr(response, "request", None)
        if req is None:
            self._latch_unexpected_network("response_without_request")
            return
        self._note_document_status(req, response)
        reservation_key = self._reservation_key(req)
        if reservation_key is None:
            accounting = self._consume_settled_failed_request(req)
            if accounting is not None:
                self._handle_settled_response(response, req, accounting)
                return
            accounting = self._consume_settled_finished_request(req)
            if accounting is not None:
                self._handle_settled_response(response, req, accounting)
                return
            if self._is_known_late_response_request(req):
                guid = self._request_guid(req)
                self._handle_settled_response(
                    response,
                    req,
                    self._late_response_accounting_by_guid[guid],
                )
                return
            if self._is_admitted_cloudflare_websocket(req):
                return
            try:
                navigation = req.is_navigation_request
                navigation = navigation() if callable(navigation) else navigation
                websocket_upgrade = (
                    self._response_status(response) == 101
                    and req.resource_type == "websocket"
                    and navigation is False
                )
            except Exception:  # noqa: BLE001 — detached request is not proof
                websocket_upgrade = False
            if websocket_upgrade:
                req_url = self._request_url(req)
                self._remember_websocket_host(req_url)
                if self._try_admit_cloudflare_challenge_websocket(req, req_url):
                    return
                self._remember_unrouted_response(req)
                self._latch_unexpected_network("unrouted_websocket_upgrade")
            else:
                self._remember_unrouted_response(req)
                self._reject_unrouted_request()
            try:
                self._log_unrouted_response(response, req)
            except Exception:  # noqa: BLE001 — policy latch must survive logs
                logger.error("Camoufox unrouted response diagnostic failed")
            return
        headers = self._response_headers(response)
        self._remember_responded_request(req)
        self._capture_manual_redirect(response, req, headers)
        if (
            self._network_policy_failed
            or self._max_network_bytes is None
            or self._byte_budget_exhausted
        ):
            return
        admitted = self._inflight_byte_reservations[reservation_key]

        desired = self._desired_response_reservation(headers)
        if desired > admitted:
            # Grows the reservation to the declared size, or aborts when the
            # session budget cannot fit the growth.
            self._absorb_reservation_overrun(
                req,
                needed=desired,
                reserved=admitted,
                reason="declared_body_exceeds_admission_reservation",
                reservation_key=reservation_key,
            )
            return
        self._inflight_byte_reservations[reservation_key] = desired
        self._inflight_reserved_bytes -= admitted - desired

    def _note_challenge_flow(self, req) -> None:
        """Shape of a finished challenge-flow reply from the site's own host.

        A stuck warm-up cannot say whether the widget failed or passed and the
        site still said no. The site's flow replies carry that decision, so
        the keys and short words of the first few are kept. The body is read
        when its request has finished: complete, so the read cannot wait on
        the network. Keys and lowercase words only — never a token.
        """

        try:
            url = urlsplit(str(self._request_url(req) or ""))
            host = (url.hostname or "").lower()
            if (
                not url.path.startswith("/cdn-cgi/challenge-platform/")
                or host in _CHALLENGE_FRAME_HOSTS
            ):
                return
            response = req.response()
            if response is None:
                return
            headers = self._response_headers(response)
            # The site sends this header with the reply that lets the page
            # through; its value stays out of the log. Counted for every reply.
            issued = "cf-chl-gen" in headers
            self._attempt_challenge_issued += int(issued)
            if len(self._attempt_challenge_replies) >= _CHALLENGE_REPLY_LIMIT:
                return
            reply = {
                "status": self._response_status(response),
                "shape": None,
                "issued": issued,
                "redirects": "location" in headers,
                "content_type": _diagnostic_text(headers.get("content-type"), 40),
                "set_cookie_names": sorted(
                    name.split("=", 1)[0].strip()
                    for name in headers.get("set-cookie", "").split(",")
                    if "=" in name and _DIAGNOSTIC_KEY_RE.fullmatch(
                        name.split("=", 1)[0].strip()
                    )
                )[:6],
            }
            self._attempt_challenge_replies.append(reply)
            # Read only a reply that declares a small body: one without a
            # length or above the cap keeps its shape unread.
            length = str(headers.get("content-length") or "")
            if not (
                length.isdigit()
                and int(length) <= _CHALLENGE_REPLY_BYTES_LIMIT
            ):
                return
            body = response.text()
            if len(body) > _CHALLENGE_REPLY_BYTES_LIMIT:
                return
            try:
                reply["shape"] = _diagnostic_shape(json.loads(body))
            except ValueError:
                reply["shape"] = {"non_json_chars": len(body)}
        except Exception:  # noqa: BLE001 — diagnostics never touch accounting
            pass

    def _on_request_finished(self, req) -> None:
        self._note_challenge_flow(req)
        if self._byte_budget_exhausted:
            self._consume_intentional_abort(req)
            self._consume_unrouted_response(req)
            return
        reservation_key = self._reservation_key(req)
        if reservation_key is None:
            if (
                self._consume_intentional_abort(req)
                or self._is_admitted_cloudflare_websocket(req)
                or self._consume_unrouted_response(req)
                or self._is_duplicate_settled_failure(req)
                or self._is_duplicate_settled_finish(req)
                or self._is_known_late_response_request(req)
            ):
                return
            self._latch_unexpected_network("unrouted_http_completion")
            return
        response_seen = self._consume_responded_request(req)
        reserved = self._release_byte_reservation(req)
        self._consume_intentional_abort(req)
        charged = max(0, int(reserved))
        try:
            n = self._observed_request_bytes(req)
            self._requests_count += 1
            if self._max_network_bytes is not None and n == 0:
                self._unobserved_reserved_bytes += max(0, int(reserved))
            else:
                charged = n
                # Order (#1385): the reservation is already released and the
                # exact size is booked, so the session total below includes the
                # overrun exactly once; only a total over the cap aborts.
                self._record_observed_request_bytes(req, n)
                if self._max_network_bytes is not None:
                    self._absorb_reservation_overrun(
                        req,
                        needed=n,
                        reserved=reserved,
                        reason="completed_size_exceeded_reservation",
                    )
                    total = (
                        self._bytes_total
                        + self._unobserved_reserved_bytes
                        + self._inflight_reserved_bytes
                    )
                    if total > self._max_network_bytes:
                        self._abort_session_for_byte_budget(
                            "session_byte_cap_exceeded:"
                            f"{total}>{self._max_network_bytes}"
                        )
        except Exception:  # noqa: BLE001 — sizes() can race on teardown
            self._unobserved_reserved_bytes += max(0, int(reserved))
        finally:
            self._remember_settled_finished_request(
                req,
                # An absorbed overrun grew the reservation to the observed
                # size; a late duplicate response must not count it again.
                reserved=max(reserved, charged),
                charged=charged,
                response_seen=response_seen,
            )

    def _on_request_failed(self, req) -> None:
        try:
            failure = getattr(req, "failure", None)
            failure = failure() if callable(failure) else failure
        except Exception:  # noqa: BLE001 — detached request diagnostics
            failure = None
        redirect_blocked = (
            "ns_error_redirect_loop" in str(failure or "").casefold()
        )
        if redirect_blocked:
            self._redirect_blocked = True
        if self._byte_budget_exhausted:
            # The hard abort already charged and cleared every admitted
            # reservation. Its late cancellation callbacks are not new traffic.
            self._consume_intentional_abort(req)
            self._consume_unrouted_response(req)
            return
        reservation_key = self._reservation_key(req)
        if reservation_key is not None:
            guid = self._request_guid(req)
            if guid is not None:
                self._routed_failed_request_guids.add(guid)
            response_seen = self._consume_responded_request(req)
            reserved = self._release_byte_reservation(req)
            self._consume_intentional_abort(req)
            charged = self._charge_failed_request(req, reserved)
            self._remember_settled_failed_request(
                req,
                reserved=reserved,
                charged=charged,
                response_seen=response_seen,
            )
            return
        if self._consume_intentional_abort(req):
            # Browser-owned cancellation happened before another socket could
            # be opened. Any original routed request was counted at admission.
            return
        if self._is_admitted_cloudflare_websocket(req):
            return
        if self._consume_unrouted_response(req):
            return
        if self._is_duplicate_settled_failure(req):
            # Firefox can report the same routed transport failure twice. The
            # first callback already charged and settled its reservation. Keep
            # the marker for a possible late response (notably a blocked 3xx)
            # instead of misclassifying the duplicate as a routing bypass.
            return
        if self._is_duplicate_settled_finish(req):
            # A duplicate terminal callback for an admitted request cannot be
            # a new socket. Keep its marker for a possible late response.
            return
        if self._is_known_late_response_request(req):
            return
        if redirect_blocked:
            return
        # A requestfailed event with no route reservation and no intentional
        # abort marker proves that an HTTP transport escaped context.route().
        # Charge it once, conservatively, and make the session terminal.
        self._latch_unexpected_network("unrouted_http_failure")

    # -- Turnstile solve -------------------------------------------------- #
    def _challenge_frame_present(self) -> bool:
        """True when the challenges.cloudflare.com iframe is on the page."""
        try:
            return any(
                "challenges.cloudflare.com" in (f.url or "")
                for f in self._page.frames
            )
        except Exception:  # noqa: BLE001 — frames can detach mid-nav
            return False

    def _challenge_shell_present(self) -> bool:
        """Recognize the managed shell before its iframe has been created."""

        if self._challenge_frame_present():
            return True
        try:
            return bool(
                self._page.evaluate(
                    """() => {
                      const title = (document.title || '').toLowerCase();
                      return title.includes('just a moment') ||
                        title.includes('checking your browser') ||
                        typeof globalThis._cf_chl_opt === 'object' ||
                        document.documentElement?.classList.contains(
                          'no-js'
                        ) && !!document.querySelector(
                          'script[src*="/cdn-cgi/challenge-platform/"]'
                        );
                    }"""
                )
            )
        except Exception:  # noqa: BLE001 — page may be navigating
            return False

    def _click_input(self) -> str:
        """How this session's solve clicks the checkbox (diagnostics)."""

        return "system" if self._native_screen is not None else "playwright"

    def _click_turnstile(self) -> bool:
        """Click the Turnstile checkbox. Returns True if a click was
        dispatched."""
        if self._native_screen is not None:
            return self._click_turnstile_on_screen()
        try:
            for frame in self._page.frames:
                if "challenges.cloudflare.com" in (frame.url or ""):
                    box = frame.locator("body").bounding_box()
                    if box:
                        # Checkbox sits ~30px from the widget's left edge,
                        # vertically centered.
                        self._page.mouse.click(
                            box["x"] + 30, box["y"] + box["height"] / 2
                        )
                        return True
                    break
        except Exception as e:  # noqa: BLE001 — frame can detach mid-solve
            logger.debug("Turnstile click skipped: %s", e)
        return False

    def _turnstile_widget_geometry(self) -> Optional[tuple]:
        """``(x, y, width, height)`` of the interstitial's checkbox widget.

        None while the challenge still shows its spinner, once the widget is
        gone, or while the page is not answering.
        """

        try:
            box = self._page.evaluate(_TURNSTILE_WIDGET_BOX_JS)
            if not isinstance(box, dict):
                return None
            return tuple(  # type: ignore[return-value]
                int(round(float(box[key])))
                for key in ("x", "y", "width", "height")
            )
        except Exception as e:  # noqa: BLE001 — page may be navigating
            logger.debug("Turnstile widget box skipped: %s", e)
            return None

    def _click_turnstile_on_screen(self) -> bool:
        """Click the interstitial's checkbox from the operating system
        (#2842), once its box has stayed in place for NATIVE_WIDGET_SETTLE_S."""

        geometry = self._turnstile_widget_geometry()
        now = time.monotonic()
        if geometry is None or geometry != self._native_widget_geometry:
            # A first sighting or another box starts the wait over.
            self._native_widget_geometry = geometry
            self._native_widget_seen_at = now if geometry is not None else None
            return False
        if (
            self._native_widget_seen_at is None
            or now - self._native_widget_seen_at < NATIVE_WIDGET_SETTLE_S
        ):
            return False
        # Clicked or not, the next click waits for the box again: a widget
        # that is still there must not be hammered poll after poll.
        self._native_widget_seen_at = None
        self._native_widget_geometry = None
        try:
            self._system_click(
                geometry[0] + TURNSTILE_CHECKBOX_OFFSET_PX,
                geometry[1] + geometry[3] / 2,
            )
        except Exception as e:  # noqa: BLE001 — the X connection can fail
            logger.warning("Camoufox system click failed: %s", type(e).__name__)
            return False
        return True

    def _system_click(self, x: float, y: float) -> None:
        """One left click at viewport point ``(x, y)`` from the X server.

        The pointer approaches the point in small steps, presses and releases.
        The page sees a mouse; Playwright's own pointer events arrive tagged
        as no input device, and the challenge widget ignores those.
        """

        from Xlib import X  # lazy: only the native profile's host needs it
        from Xlib import display as xdisplay
        from Xlib.ext import xtest

        origin = self._page.evaluate(_VIEWPORT_SCREEN_ORIGIN_JS)
        scale = float(origin["scale"]) or 1.0
        target_x = int(round((float(origin["x"]) + x) * scale))
        target_y = int(round((float(origin["y"]) + y) * scale))
        display = xdisplay.Display(self._native_screen.display)
        try:
            xtest.fake_input(
                display, X.MotionNotify, x=target_x + 70, y=target_y + 50
            )
            display.sync()
            time.sleep(SYSTEM_CLICK_APPROACH_SLEEP_S)
            for step in range(1, 11):
                xtest.fake_input(
                    display, X.MotionNotify,
                    x=target_x + 70 - 7 * step,
                    y=target_y + 50 - 5 * step,
                )
                display.sync()
                time.sleep(SYSTEM_CLICK_STEP_SLEEP_S)
            time.sleep(SYSTEM_CLICK_PAUSE_S)
            xtest.fake_input(display, X.ButtonPress, 1)
            released = False
            try:
                display.sync()
                time.sleep(SYSTEM_CLICK_PRESS_SLEEP_S)
                xtest.fake_input(display, X.ButtonRelease, 1)
                released = True
                display.sync()
            except BaseException:
                # A button left pressed turns the next approach into a drag.
                if not released:
                    try:
                        xtest.fake_input(display, X.ButtonRelease, 1)
                        display.sync()
                    except Exception:  # noqa: BLE001 — the first failure stands
                        pass
                raise
        finally:
            display.close()

    def _solve_current_page(self) -> Optional[str]:
        """Poll the current page until the real content appears, clicking the
        Turnstile checkbox as needed. Returns HTML or None.

        Success is keyed on a real ``<table>`` in the DOM: every FBref page we
        fetch (schedule / stats / match) has one, and the Cloudflare
        interstitial has none — this is the signal the live 3/3 solve relied
        on. A bare title check is NOT used: mid-navigation the title briefly
        goes empty and would spuriously read as "solved" (returning the 27 KB
        challenge shell instead of the ~500 KB page).
        """
        self._last_solve_failure = None
        self._last_solve_diagnostics = None
        # A widget seen on an earlier page does not count as settled here.
        self._native_widget_seen_at = None
        self._native_widget_geometry = None
        started = time.monotonic()
        # A solve on the session's own screen waits for the widget and for the
        # site's answer to the click (#2842).
        on_screen = self._native_screen is not None
        deadline = time.time() + (
            NATIVE_SOLVE_TIMEOUT_S if on_screen else self.CF_SOLVE_TIMEOUT_S
        )
        clicks = 0
        polls = 0
        has_table = False
        # A challenge "attempt" is counted only when a CF shell is actually
        # observed (iframe or interstitial markers) — a plain warm-page nav
        # is NOT an attempt, so passed/attempts stays a real solve rate.
        challenge_seen = False
        # Main-frame challenge answers when the checkbox was last clicked, and
        # whether the site then answered with another challenge.
        challenges_at_click: Optional[int] = None
        looped = False
        while time.time() < deadline:
            time.sleep(self.POLL_INTERVAL_S)
            polls += 1
            if self._hard_network_failure_latched():
                # fetch() discards this attempt whatever the DOM shows next:
                # waiting out the deadline only spends wall time on a session
                # that is already fatal.
                break
            if not challenge_seen and self._challenge_shell_present():
                challenge_seen = True
                self.cf_challenge_attempts += 1
            try:
                has_table = self._page.evaluate(
                    "!!document.querySelector('table')")
            except Exception as e:  # noqa: BLE001 — navigation mid-poll
                logger.debug("poll eval failed (navigating?): %s", e)
                continue
            if challenge_seen:
                self._note_challenge_timeline_point(polls)
            if has_table:
                # Uncomment FBref's comment-wrapped tables before snapshotting
                # (belt-and-suspenders — the Python parser also handles them).
                try:
                    self._page.evaluate(FBREF_UNCOMMENT_TABLES_JS)
                except Exception:  # noqa: BLE001
                    pass
                html = self._page.content()
                if self._hard_network_failure_latched():
                    # The session turned fatal while the DOM was read. This is
                    # not a challenge to count, click or wait for.
                    break
                # Sanity: never return a challenge shell as success.
                if not is_cloudflare_blocked(html):
                    if challenge_seen:
                        self.cf_challenges_passed += 1
                    self._last_solve_diagnostics = {
                        "challenge_seen": challenge_seen,
                        "polls": polls,
                        "clicks": clicks,
                        "has_table": True,
                        "solve_seconds": round(time.monotonic() - started, 1),
                        "click_input": self._click_input(),
                        "challenge_looped": False,
                    }
                    self._log_warmup_verdict("passed", page_alive=True)
                    return html
                if not challenge_seen:
                    # Shell markers without the iframe still mean a challenge.
                    challenge_seen = True
                    self.cf_challenge_attempts += 1
            if (
                on_screen
                and challenges_at_click is not None
                and self._attempt_main_challenges > challenges_at_click
            ):
                # The widget took the click and the site answered the new
                # navigation with another challenge page. Clicking again only
                # downloads the challenge script once more; fetch() rotates.
                looped = True
                self._drain_page()
                break
            if polls >= self.CLICK_AFTER_POLLS and clicks < self.CLICK_ATTEMPTS:
                if self._click_turnstile():
                    clicks += 1
                    challenges_at_click = self._attempt_main_challenges
        if self._hard_network_failure_latched():
            # The latch already names the failure. A session killed by policy
            # or budget is not a Cloudflare verdict and is not counted as one.
            pass
        elif challenge_seen:
            self.cf_challenges_failed += 1
            self._last_solve_failure = 'cloudflare'
        else:
            self._last_solve_failure = 'page_contract'
        self._last_solve_diagnostics = {
            "challenge_seen": challenge_seen,
            "polls": polls,
            "clicks": clicks,
            "has_table": has_table,
            "solve_seconds": round(time.monotonic() - started, 1),
            "cf_markers": self._page_cf_markers(),
            "click_input": self._click_input(),
            "challenge_looped": looped,
        }
        self._log_warmup_verdict(
            "network_policy"
            if self._hard_network_failure_latched()
            else self._last_solve_failure,
            page_alive=True,
        )
        return None

    def _drain_page(self) -> None:
        """Refuse every new request and let the admitted ones finish.

        The proxy filter cannot prove what the provider still held for a
        tunnel that the browser closed mid-download, and revokes such a lease
        as uncertain. Events that mark a request finished arrive only while a
        Playwright call waits, so the wait is a cheap call per round.
        """

        self._page_draining = True
        deadline = time.monotonic() + PAGE_DRAIN_TIMEOUT_S
        while self._inflight_byte_reservations and time.monotonic() < deadline:
            try:
                self._page.evaluate("() => true")
            except Exception:  # noqa: BLE001 — the page may be navigating
                pass
            time.sleep(0.1)

    def _page_cf_markers(self) -> list:
        """Names of the Cloudflare markers in the current DOM (diagnostics)."""

        try:
            html = (self._page.content() or "").lower()
        except Exception:  # noqa: BLE001 — page may be closing
            return []
        return [marker for marker in _CF_MARKERS if marker in html]

    def _lifecycle_action(self, action, label: str) -> bool:
        """Start/restart under the same bounded failure policy as navigation."""
        try:
            action()
            return True
        except Exception as exc:  # noqa: BLE001 — browser process boundary
            error_type = _navigation_error_type(exc)
            logger.warning("Camoufox %s failed: %s", label, exc)
            if self._browser_finalize_error is not None:
                # A failed __exit__ is not a rotatable proxy problem. Let the
                # fetcher observe the phase-boundary failure and refuse HTTP.
                raise
            # Only failures with a network/proxy signature affect proxy
            # health. Local browser crashes must not burn a healthy exit IP.
            if error_type in {'timeout', 'network'}:
                self._record_proxy_result(False, error_type)
            self._stop()
            return False

    def _navigate_with_one_manual_redirect(self, url: str) -> None:
        """Navigate with one explicit, routed server-redirect continuation."""

        current_url = url
        for hop in range(MANUAL_SERVER_REDIRECT_HOPS + 1):
            self._pending_manual_redirect_url = None
            self._navigation_source_url = self._normalized_https_url(
                current_url
            )
            self._navigation_attempts += 1
            try:
                with self._browser_deadline(
                    self.BROWSER_ATTEMPT_TIMEOUT_S, "navigation"
                ):
                    self._page.goto(
                        current_url,
                        wait_until="domcontentloaded",
                        timeout=self._nav_timeout_ms,
                    )
            except Exception as exc:
                error_type = _navigation_error_type(exc)
                redirect_url = self._pending_manual_redirect_url
                self._pending_manual_redirect_url = None
                if (
                    (self._redirect_blocked or error_type == "redirect_blocked")
                    and redirect_url is not None
                    and hop < MANUAL_SERVER_REDIRECT_HOPS
                    and not self._hard_network_failure_latched()
                ):
                    # network.http.redirection-limit=0 stopped Firefox before
                    # the hop. The explicit continuation is a fresh route(),
                    # so its request and byte caps are checked before transport.
                    self._redirect_blocked = False
                    current_url = redirect_url
                    logger.info("Camoufox following one admitted server redirect")
                    continue
                raise
            finally:
                self._navigation_source_url = None
            self._pending_manual_redirect_url = None
            return

    # -- public fetch ----------------------------------------------------- #
    def fetch(self, url: str) -> Optional[str]:
        """Navigate to ``url``, solve Turnstile if present, return page HTML.

        Reuses the warm session (cf_clearance) across calls; on a solve-timeout
        it restarts on a fresh proxy up to ``MAX_PROXY_ROTATIONS`` times.
        """
        if self._hard_network_failure_latched():
            return None
        if self._geoip_lookup_failed:
            return None
        self._redirect_blocked = False
        if (
            self._page is not None
            and self._pages_this_session >= self._max_pages_per_session
        ):
            logger.info(
                "Camoufox session page limit reached (%d) — restarting to cap "
                "Firefox memory", self._pages_this_session)
            self._lifecycle_action(self._restart, 'page-limit restart')
        self._snapshot_attempt_baseline()

        for attempt in range(self.MAX_PROXY_ROTATIONS + 1):
            self._attempt_index = attempt
            # Every fact in the verdict line belongs to this attempt alone.
            self._last_solve_diagnostics = None
            self._attempt_websocket_hosts = set()
            self._attempt_cloudflare_websockets = 0
            self._attempt_document_statuses = []
            self._attempt_document_facts = []
            self._attempt_main_challenges = 0
            self._attempt_challenge_http = {}
            self._attempt_challenge_timeline = []
            self._attempt_challenge_replies = []
            self._attempt_challenge_issued = 0
            if self._page is None:
                if not self._lifecycle_action(self._start, 'start'):
                    if (
                        self._hard_network_failure_latched()
                        or self._geoip_lookup_failed
                    ):
                        self._log_warmup_verdict(
                            "network_policy"
                            if self._hard_network_failure_latched()
                            else "geoip_lookup_failed"
                        )
                        break
                    self._log_warmup_verdict("start_failed")
                    continue
            try:
                # FBrefFetcher uses Camoufox only for its clearance bootstrap,
                # so this is one bootstrap plus at most one explicit, routed
                # same-origin server-redirect continuation.
                self._navigate_with_one_manual_redirect(url)
            except Exception as e:  # noqa: BLE001 — browser/network boundary
                logger.warning("Camoufox goto failed (attempt %d): %s",
                               attempt + 1, e)
                error_type = _navigation_error_type(e)
                self._log_warmup_verdict(
                    "network_policy"
                    if self._hard_network_failure_latched()
                    else "redirect_blocked"
                    if self._redirect_blocked or error_type == "redirect_blocked"
                    else "goto_failed"
                )
                if self._hard_network_failure_latched():
                    break
                if self._redirect_blocked or error_type == "redirect_blocked":
                    self._redirect_blocked = True
                    self._last_solve_failure = "redirect_blocked"
                    break
                if error_type in {'timeout', 'network'}:
                    self._record_proxy_result(False, error_type)
                if attempt < self.MAX_PROXY_ROTATIONS:
                    self._snapshot_attempt_baseline()
                    self._lifecycle_action(self._restart, 'restart')
                continue

            if self._hard_network_failure_latched():
                self._log_warmup_verdict("network_policy")
                break
            if self._redirect_blocked:
                self._last_solve_failure = "redirect_blocked"
                self._log_warmup_verdict("redirect_blocked")
                break

            # CF challenge counters live in _solve_current_page — only navs
            # that actually surfaced a challenge shell count as attempts.
            try:
                with self._browser_deadline(
                    self.BROWSER_ATTEMPT_TIMEOUT_S, "challenge solve"
                ):
                    html = self._solve_current_page()
            except Exception as e:  # noqa: BLE001 — killed browser raises here
                logger.warning("Camoufox solve failed (attempt %d): %s",
                               attempt + 1, e)
                self._log_warmup_verdict(
                    "network_policy"
                    if self._hard_network_failure_latched()
                    else "redirect_blocked"
                    if self._redirect_blocked
                    else "solve_failed"
                )
                if self._redirect_blocked:
                    self._last_solve_failure = "redirect_blocked"
                    break
                if self._hard_network_failure_latched():
                    break
                if attempt < self.MAX_PROXY_ROTATIONS:
                    self._snapshot_attempt_baseline()
                    self._lifecycle_action(self._restart, 'restart')
                continue
            if self._hard_network_failure_latched():
                break
            if self._redirect_blocked:
                self._last_solve_failure = "redirect_blocked"
                break
            if html is not None:
                self._pages_this_session += 1
                self._record_proxy_result(True)
                logger.info("Camoufox fetched %s (%d bytes html)", url, len(html))
                return html

            failure_type = self._last_solve_failure or 'page_contract'
            logger.warning(
                "Camoufox page did not satisfy %s for %s (attempt %d/%d)",
                failure_type, url, attempt + 1,
                self.MAX_PROXY_ROTATIONS + 1)
            if self._redirect_blocked:
                self._last_solve_failure = "redirect_blocked"
                break
            if failure_type == 'cloudflare':
                self._record_proxy_result(False, failure_type)
            if attempt < self.MAX_PROXY_ROTATIONS:
                self._snapshot_attempt_baseline()
                self._lifecycle_action(self._restart, 'restart')

        if self._hard_network_failure_latched() and self._cm is not None:
            # The cap fired inside a Playwright callback, which may not close
            # the browser (see _abort_session_for_byte_budget).  Do it here,
            # back on the main thread, so no parallel response keeps spending
            # proxy bytes after the budget failed.
            self._stop()
        return None

    # -- clearance export (HTTP fast-path) --------------------------------- #
    def get_clearance(self) -> Optional[dict]:
        """Export cf_clearance + fingerprint facts for the curl_cffi fast-path.

        Returns ``{'cookies': {name: value}, 'user_agent': str,
        'proxy': <playwright proxy dict or None>}`` from the live Firefox
        session, or ``None`` when there is no session / no cf_clearance yet.
        cf_clearance is bound to the exit IP and the browser fingerprint —
        the caller must reuse the same proxy and a Firefox impersonation.
        """
        if (
            self._page is None
            or self._hard_network_failure_latched()
            or self._redirect_blocked
            or self._geoip_lookup_failed
        ):
            return None
        try:
            cookies = {
                c.get("name"): c.get("value")
                for c in self._page.context.cookies("https://fbref.com/")
                if c.get("name")
            }
            if "cf_clearance" not in cookies:
                return None
            user_agent = self._page.evaluate("navigator.userAgent")
            browser_headers = dict(self._browser_navigation_headers)
            if len(browser_headers) != len(_HTTP_HANDOFF_HEADER_NAMES):
                return None
            return {
                "cookies": cookies,
                "user_agent": user_agent,
                "browser_headers": browser_headers,
                "proxy": self._proxy,
            }
        except Exception as e:  # noqa: BLE001 — session may be tearing down
            logger.debug("get_clearance failed: %s", e)
            return None

    # -- traffic stats ---------------------------------------------------- #
    def traffic_delta(self) -> Dict[str, object]:
        """Traffic since the previous call — one bootstrap, billed exactly once.

        The counters are cumulative for the whole session, and the caller
        charges what it reads to the target that triggered the bootstrap.
        Charging the running totals made every later target of a wave pay again
        for the same browser traffic: a wave with a failing clearance billed 140
        requests for ~20 real ones and exhausted the run's request budget.
        """
        stats = self.traffic_stats()
        baseline = self._billed_traffic
        delta: Dict[str, object] = {}
        for key, value in stats.items():
            if isinstance(value, int) and not isinstance(value, bool):
                # Not every number is a counter: the in-flight reservations are
                # a gauge that falls when requests settle, so a plain difference
                # can go negative and bill a fetch a negative byte count.
                delta[key] = max(0, value - int(baseline.get(key, 0) or 0))
            else:
                delta[key] = value
        by_type = dict(stats.get("real_bytes_by_resource_type") or {})
        billed_by_type = dict(baseline.get("real_bytes_by_resource_type") or {})
        delta["real_bytes_by_resource_type"] = {
            name: max(0, total - int(billed_by_type.get(name, 0) or 0))
            for name, total in by_type.items()
        }
        self._billed_traffic = stats
        return delta

    def traffic_stats(self) -> Dict[str, object]:
        """Snapshot for the scraper's _stats / traffic guard."""
        return {
            "real_bytes_downloaded": self._bytes_total,
            "real_requests_count": max(
                self._requests_count, self._network_requests_started
            ),
            "completed_requests_count": self._requests_count,
            "browser_bootstrap_attempts": max(
                self._browser_start_attempts, self._navigation_attempts
            ),
            "browser_start_attempts": self._browser_start_attempts,
            "browser_watchdog_kills": self._browser_watchdog_kills,
            "browser_navigation_attempts": self._navigation_attempts,
            "budget_blocked_count": self._budget_blocked_count,
            "reservation_overruns": self._reservation_overruns,
            "reservation_overrun_bytes": self._reservation_overrun_bytes,
            "inflight_reserved_bytes": self._inflight_reserved_bytes,
            "unobserved_reserved_bytes": self._unobserved_reserved_bytes,
            "budget_unobserved_bytes": (
                self._unobserved_reserved_bytes
                + self._inflight_reserved_bytes
            ),
            "budget_bytes_consumed": (
                self._bytes_total
                + self._unobserved_reserved_bytes
                + self._inflight_reserved_bytes
            ),
            "byte_budget_exhausted": self._byte_budget_exhausted,
            "byte_budget_failure": self._byte_budget_failure,
            "request_budget_exhausted": self._request_budget_exhausted,
            "network_policy_failed": self._network_policy_failed,
            "network_policy_failure": self._network_policy_failure,
            "geoip_lookup_failed": self._geoip_lookup_failed,
            "geoip_transport_failure": self._geoip_transport_failure,
            "redirect_blocked": self._redirect_blocked,
            "real_bytes_by_resource_type": dict(self._bytes_by_type),
            "blocked_count": self._blocked_count,
            "cloudflare_challenge_websockets": self._cloudflare_challenge_websockets,
            "cf_challenge_attempts": self.cf_challenge_attempts,
            "cf_challenges_passed": self.cf_challenges_passed,
            "cf_challenges_failed": self.cf_challenges_failed,
        }
