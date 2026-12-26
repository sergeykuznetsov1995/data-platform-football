"""The SoFIFA browser door waits after one click and does not keep the cookie."""

from __future__ import annotations

from scrapers.base.raw_pipeline import PlanItem
from scrapers.sofifa_v2.browser_door import (
    CHECKBOX,
    BrowserClearance,
    BrowserDoorError,
    Frame,
    watch_challenge,
)
from scrapers.sofifa_v2.transport import SoFIFATransport, SoFIFATransportBlockedError


def _blank(width: int = 1280, height: int = 700) -> Frame:
    pixel = bytes((255, 255, 255, 255))
    return Frame(width, height, 0, 0, bytearray(pixel * (width * height)))


def _with_checkbox(x: int = 200, y: int = 300) -> Frame:
    frame = _blank()
    data = frame.data
    assert isinstance(data, bytearray)
    for row in range(CHECKBOX):
        for col in range(CHECKBOX):
            edge = row < 2 or col < 2 or row >= CHECKBOX - 2 or col >= CHECKBOX - 2
            at = ((y + row) * frame.width + (x + col)) * 4
            data[at : at + 3] = b"\x00\x00\x00" if edge else b"\xff\xff\xff"
    return frame


class _Screen:
    def __init__(self, frames: list[Frame]) -> None:
        self.frames = frames
        self.index = 0
        self.clicks: list[tuple[int, int]] = []

    def grab(self) -> Frame:
        frame = self.frames[min(self.index, len(self.frames) - 1)]
        self.index += 1
        return frame

    def click(self, x: int, y: int) -> None:
        self.clicks.append((x, y))


def _clock(now: list[float]):
    def clock() -> float:
        return now[0]

    def sleep(seconds: float) -> None:
        now[0] += seconds

    return clock, sleep


def test_checkbox_is_found_on_a_white_page():
    frame = _with_checkbox()
    assert watch_center(frame) == (200 + (CHECKBOX - 1) // 2, 300 + (CHECKBOX - 1) // 2)


def watch_center(frame: Frame):
    from scrapers.sofifa_v2.browser_door import checkbox_center

    return checkbox_center(frame)


def test_one_click_then_a_flicker_still_opens():
    box = _with_checkbox()
    blank = _blank()
    screen = _Screen([box, box, box, blank, box, blank, blank])
    now = [0.0]
    clock, sleep = _clock(now)
    outcome = watch_challenge(
        screen, alive=lambda: True, sleep=sleep, clock=clock, solve_s=30
    )
    assert outcome["cleared"] is True
    assert outcome["clicks"] == 1
    assert len(screen.clicks) == 1


def test_no_checkbox_does_not_open():
    screen = _Screen([_blank()])
    now = [0.0]
    clock, sleep = _clock(now)
    outcome = watch_challenge(
        screen, alive=lambda: True, sleep=sleep, clock=clock, solve_s=6
    )
    assert outcome["cleared"] is False
    assert outcome["clicks"] == 0
    assert outcome["reason"] == "checkbox_never_found"
    assert screen.clicks == []


def test_click_then_widget_stays_still_counts_as_opened():
    screen = _Screen([_with_checkbox()])
    now = [0.0]
    clock, sleep = _clock(now)
    outcome = watch_challenge(
        screen, alive=lambda: True, sleep=sleep, clock=clock, solve_s=8
    )
    assert outcome["cleared"] is True
    assert outcome["clicks"] == 1
    assert outcome["reason"] is None


class _Jar(dict):
    pass


class _Response:
    def __init__(self, url: str, body: bytes) -> None:
        self.status_code = 200
        self.content = body
        self.headers = {"Content-Type": "text/html"}
        self.url = url


class _Session:
    def __init__(self) -> None:
        self.trust_env = True
        self.cookies = _Jar()
        self.headers: dict[str, str] = {}
        self.urls: list[str] = []
        self.closed = False

    def get(self, url: str, timeout: float):
        self.urls.append(url)
        body = (
            "<html><body><table><tbody>"
            "<tr><td><a href=\"/player/1/a/270012/\">A</a></td></tr>"
            "</tbody></table></body></html>"
        ).encode("utf-8")
        return _Response(url, body)

    def close(self) -> None:
        self.closed = True


def test_live_fetch_opens_the_door_once_and_forgets_the_cookie():
    secret = "not-a-real-cookie"
    held: dict[str, BrowserClearance] = {}
    opened: list[str] = []

    def door(url: str) -> BrowserClearance:
        opened.append(url)
        clearance = BrowserClearance(
            cookies={"cf_clearance": secret},
            headers={"User-Agent": "TestBrowser"},
        )
        held["clearance"] = clearance
        return clearance

    session = _Session()
    transport = SoFIFATransport(
        door=door,
        session_factory=lambda: session,
        use_browser_door=True,
        min_interval_s=0.0,
        jitter_s=0.0,
    )
    item = PlanItem(
        item_id="rosters",
        endpoint="rosters",
        url="https://sofifa.com/?hl=en-US",
        scope={"roster_id": "bootstrap"},
    )
    first = transport.fetch(item)
    second = transport.fetch(item)
    assert len(first) == 1 and len(second) == 1
    assert b"/player/1/" in first[0].body
    assert opened == ["https://sofifa.com/?gender=0&hl=en-US"]
    assert held["clearance"].cookies == {}
    assert session.cookies["cf_clearance"] == secret
    assert session.trust_env is False
    assert secret not in repr(first[0].headers)
    transport.close()
    assert session.closed is True


def test_injected_pages_do_not_open_the_door():
    def door(_url: str) -> BrowserClearance:
        raise AssertionError("door opened")

    body = b"<html><body><table><tbody><tr><td>ok</td></tr></tbody></table></body></html>"
    transport = SoFIFATransport(
        http_get=lambda _url, _timeout: (200, body, {"Content-Type": "text/html"}),
        door=door,
        min_interval_s=0.0,
        jitter_s=0.0,
    )
    item = PlanItem(
        item_id="rosters",
        endpoint="rosters",
        url="https://sofifa.com/",
        scope={"roster_id": "bootstrap"},
    )
    page = transport.fetch(item)
    assert page[0].body == body


def test_shut_door_stops_the_fetch_without_the_cookie():
    def door(_url: str) -> BrowserClearance:
        raise BrowserDoorError("door_shut")

    transport = SoFIFATransport(
        door=door,
        use_browser_door=True,
        min_interval_s=0.0,
        jitter_s=0.0,
    )
    item = PlanItem(
        item_id="rosters",
        endpoint="rosters",
        url="https://sofifa.com/",
        scope={"roster_id": "bootstrap"},
    )
    try:
        transport.fetch(item)
    except SoFIFATransportBlockedError as exc:
        text = str(exc)
    else:
        raise AssertionError("fetch continued")
    assert "door_shut" in text
    assert "cf_clearance" not in text
