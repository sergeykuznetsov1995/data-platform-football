"""SoFIFA v2 transport: one plain browser door, then fail-closed HTTP.

There is no proxy. The first live request opens a normal browser once. If that
door does not open, collection stops. Injected ``http_get`` never opens it.
"""

from __future__ import annotations

import random
import re
import time
from datetime import datetime, timezone
from typing import Any, Callable, Mapping
from urllib.parse import urljoin

import requests
from lxml import html as lxml_html

from scrapers.base.raw_pipeline import FetchedResponse, PlanItem
from scrapers.base.safe_raw import safe_gzip_decompress
from scrapers.sofifa_v2.browser_door import (
    IMPERSONATE,
    BrowserClearance,
    BrowserDoorError,
    open_browser_door,
)
from scrapers.sofifa_v2.planner import force_english_mens_url
from scrapers.sofifa_v2.raw_store import detect_error_payload

_PAGINATED_ENDPOINTS = frozenset({"players_list", "teams_list"})
_PLAYER_HREF_RE = re.compile(r"/player/(\d+)/")
_TEAM_HREF_RE = re.compile(r"/team/(\d+)/")


class SoFIFATransportError(RuntimeError):
    """Raised when a SoFIFA HTTP fetch or pagination walk fails."""


class SoFIFATransportBlockedError(SoFIFATransportError):
    """Raised fail-closed when SoFIFA returns a block, challenge, or error page."""


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def detect_block_or_error_page(
    status_code: int,
    body: bytes,
    headers: Mapping[str, str] | None = None,
) -> str | None:
    """Return a non-None reason string when response is blocked or invalid."""
    return detect_error_payload(status_code, body, headers)


def _extract_row_ids(body: bytes, endpoint: str) -> tuple[str, ...]:
    text = body.decode("utf-8", "replace")
    tree = lxml_html.fromstring(text)
    rows = tree.xpath("//table/tbody/tr")
    pattern = _PLAYER_HREF_RE if endpoint == "players_list" else _TEAM_HREF_RE
    ids: list[str] = []
    for tr in rows:
        found = None
        for href in tr.xpath(".//a/@href"):
            m = pattern.search(href)
            if m:
                found = m.group(1)
                break
        if found is not None:
            ids.append(found)
    return tuple(ids)


def _extract_next_url(body: bytes, current_url: str) -> str | None:
    text = body.decode("utf-8", "replace")
    tree = lxml_html.fromstring(text)
    links = tree.xpath(
        "//div[contains(@class,'pagination')]//a[contains(translate(normalize-space(.),'NEXT','next'),'next')]/@href"
    )
    if not links:
        return None
    href = str(links[0]).strip()
    if not href:
        return None
    return urljoin(current_url, href)


class SoFIFATransport:
    """Clean HTTP transport implementing TransportProtocol with polite pacing."""

    def __init__(
        self,
        *,
        http_get: Callable[[str, float], tuple[int, bytes, Mapping[str, str]]] | None = None,
        session: requests.Session | None = None,
        timeout_s: float = 30.0,
        min_interval_s: float = 6.0,
        jitter_s: float = 2.0,
        max_pages: int = 400,
        page_step: int = 75,
        stop_at_max_pages: bool = False,
        max_gzip_bytes: int = 64 * 1024 * 1024,
        on_page: Callable[[PlanItem, FetchedResponse, int], None] | None = None,
        resume_raw_store: Any | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
        clock_fn: Callable[[], float] = time.monotonic,
        rng: random.Random | None = None,
        door: Callable[[str], BrowserClearance] | None = None,
        session_factory: Callable[[], Any] | None = None,
        use_browser_door: bool | None = None,
    ) -> None:
        self._http_get = http_get
        self._door = door
        self._session_factory = session_factory
        if use_browser_door is None:
            use_browser_door = http_get is None and session is None
        self._use_browser_door = bool(use_browser_door)
        self._door_ready = False
        self._owns_session = False
        if session is not None:
            self._session: requests.Session | None = session
        elif http_get is None:
            self._session = requests.Session()
            # Never inherit HTTP(S)_PROXY / ALL_PROXY from the environment.
            self._session.trust_env = False
            self._owns_session = True
        else:
            self._session = None
        self.timeout_s = float(timeout_s)
        self.min_interval_s = float(min_interval_s)
        self.jitter_s = float(jitter_s)
        self.max_pages = int(max_pages)
        self.page_step = int(page_step)
        self.stop_at_max_pages = bool(stop_at_max_pages)
        self.max_gzip_bytes = int(max_gzip_bytes)
        self._on_page = on_page
        self._resume_raw_store = resume_raw_store
        self._sleep_fn = sleep_fn
        self._clock_fn = clock_fn
        self._rng = rng or random.Random()
        self._last_request_at: float | None = None

    def close(self) -> None:
        if self._owns_session and self._session is not None:
            self._session.close()
            self._session = None

    def __enter__(self) -> "SoFIFATransport":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> bool:
        self.close()
        return False

    def _pace(self) -> None:
        if self._last_request_at is None or self.min_interval_s <= 0:
            return
        elapsed = self._clock_fn() - self._last_request_at
        extra = self._rng.random() * self.jitter_s if self.jitter_s > 0 else 0.0
        wait = (self.min_interval_s + extra) - elapsed
        if wait > 0:
            self._sleep_fn(wait)

    def _curl_session(self) -> Any:
        from curl_cffi.requests import Session

        return Session(impersonate=IMPERSONATE, trust_env=False, retry=0)

    def _install_clearance(self, clearance: BrowserClearance) -> None:
        try:
            factory = self._session_factory or self._curl_session
            session = factory()
            session.trust_env = False
            session.cookies.update(dict(clearance.cookies))
            session.headers.update(dict(clearance.headers))
            previous = self._session
            self._session = session
            self._owns_session = True
            if previous is not None and previous is not session:
                previous.close()
        finally:
            clearance.cookies.clear()

    def _ensure_browser_door(self, url: str) -> None:
        if self._http_get is not None or self._door_ready or not self._use_browser_door:
            return
        opener = self._door or open_browser_door
        try:
            clearance = opener(url)
        except BrowserDoorError as exc:
            raise SoFIFATransportBlockedError(
                f"SoFIFA browser door did not open: {exc.reason}"
            ) from None
        self._install_clearance(clearance)
        self._door_ready = True

    def _get_one(self, url: str) -> FetchedResponse:
        self._pace()
        final_url = url
        if self._http_get is not None:
            status_code, raw_body, headers = self._http_get(url, self.timeout_s)
        else:
            self._ensure_browser_door(url)
            if self._session is None:
                raise SoFIFATransportError("SoFIFATransport session is closed")
            resp = self._session.get(url, timeout=self.timeout_s)
            status_code = int(resp.status_code)
            raw_body = bytes(resp.content or b"")
            headers = {str(k): str(v) for k, v in resp.headers.items()}
            if getattr(resp, "url", None):
                final_url = str(resp.url)
        self._last_request_at = self._clock_fn()

        body = raw_body
        if body[:2] == b"\x1f\x8b":
            body = safe_gzip_decompress(body, max_bytes=self.max_gzip_bytes)

        reason = detect_block_or_error_page(int(status_code), body, headers)
        if reason is not None:
            raise SoFIFATransportBlockedError(
                f"SoFIFA fetch blocked/invalid for {final_url}: {reason}"
            )
        content_type = None
        for k, v in headers.items():
            if str(k).lower() == "content-type":
                content_type = str(v)
                break
        return FetchedResponse(
            url=final_url,
            status_code=int(status_code),
            body=body,
            headers={str(k): str(v) for k, v in headers.items()},
            fetched_at=_utc_now_iso(),
            content_type=content_type,
        )

    def _load_resumed_page(self, url: str, roster_id: str | None) -> FetchedResponse | None:
        if self._resume_raw_store is None or not roster_id or roster_id == "bootstrap":
            return None
        if not self._resume_raw_store.has_url_and_roster(url, roster_id):
            return None
        rec = self._resume_raw_store.load_by_url_and_roster(url, roster_id)
        is_json = rec.body.lstrip().startswith((b"{", b"["))
        return FetchedResponse(
            url=rec.url,
            status_code=rec.status_code,
            body=rec.body,
            headers={},
            fetched_at=rec.fetched_at,
            content_type="application/json" if is_json else "text/html; charset=utf-8",
        )

    def fetch(self, item: PlanItem) -> tuple[FetchedResponse, ...]:
        include_gender = item.endpoint in {"rosters", "players_list", "teams_list"}
        scope_roster = str(item.scope.get("roster_id") or "").strip() or None
        can_resume = item.endpoint != "rosters" and scope_roster != "bootstrap"
        current_url: str | None = force_english_mens_url(
            item.url,
            include_gender_men=include_gender,
        )
        if item.endpoint not in _PAGINATED_ENDPOINTS:
            resumed = self._load_resumed_page(current_url, scope_roster) if can_resume else None
            if resumed is not None:
                return (resumed,)
            response = self._get_one(current_url)
            if self._on_page is not None:
                self._on_page(item, response, 0)
            return (response,)

        responses: list[FetchedResponse] = []
        visited_urls: set[str] = set()
        previous_ids: tuple[str, ...] | None = None

        while current_url is not None:
            if current_url in visited_urls:
                raise SoFIFATransportError(f"Pagination cycle detected at {current_url}")
            visited_urls.add(current_url)

            resumed = self._load_resumed_page(current_url, scope_roster) if can_resume else None
            from_cache = resumed is not None
            response = resumed if resumed is not None else self._get_one(current_url)
            row_ids = _extract_row_ids(response.body, item.endpoint)
            if previous_ids is not None and row_ids and row_ids == previous_ids:
                # SoFIFA repeats the final page beyond its offset cap; stop cleanly without saving dupe.
                break
            page_idx = len(responses)
            if not from_cache and self._on_page is not None:
                self._on_page(item, response, page_idx)
            responses.append(response)
            previous_ids = row_ids

            if item.endpoint == "players_list" and len(row_ids) < self.page_step:
                break

            next_url = _extract_next_url(response.body, current_url)
            if next_url is None:
                break
            if len(responses) >= self.max_pages:
                if self.stop_at_max_pages:
                    break
                raise SoFIFATransportError(
                    f"Pagination exceeded max_pages={self.max_pages} for {item.item_id}"
                )
            current_url = force_english_mens_url(next_url, include_gender_men=True)

        return tuple(responses)
