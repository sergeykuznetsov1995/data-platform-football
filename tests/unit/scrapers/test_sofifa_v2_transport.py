"""Unit tests for SoFIFA v2 clean HTTP transport (fail-closed, no bypass)."""

from __future__ import annotations

import gzip

import pytest

from scrapers.base.raw_pipeline import PlanItem
from scrapers.sofifa_v2 import SoFIFATransport, SoFIFATransportBlockedError, SoFIFATransportError


def _page(player_ids: list[int], *, next_href: str | None = None) -> bytes:
    rows = "".join(
        f'<tr><td><a href="/player/{pid}/p-{pid}/270012/">P{pid}</a></td></tr>'
        for pid in player_ids
    )
    pag = f'<div class="pagination"><a href="{next_href}">Next</a></div>' if next_href else ""
    return f"<html><body><table><tbody>{rows}</tbody></table>{pag}</body></html>".encode("utf-8")


class TestSoFIFATransport:
    def test_pagination_walks_and_stops_on_short_page_with_pacing(self):
        pages = {
            "https://sofifa.com/players?gender=0&hl=en-US&r=270012": _page(
                [1, 2], next_href="/players?r=270012&offset=2"
            ),
            "https://sofifa.com/players?gender=0&hl=en-US&offset=2&r=270012": _page([3]),
        }
        sleeps: list[float] = []
        clock = [100.0]

        def fake_get(url: str, _timeout: float):
            assert "hl=en-US" in url
            body = pages[url]
            return 200, gzip.compress(body), {"Content-Type": "text/html"}

        def fake_sleep(dt: float):
            sleeps.append(dt)
            clock[0] += dt

        transport = SoFIFATransport(
            http_get=fake_get,
            min_interval_s=5.0,
            jitter_s=0.0,
            page_step=2,
            sleep_fn=fake_sleep,
            clock_fn=lambda: clock[0],
        )
        item = PlanItem(
            item_id="players_list:270012",
            endpoint="players_list",
            url="https://sofifa.com/players?r=270012",
            scope={"roster_id": "270012"},
        )
        res = transport.fetch(item)
        assert len(res) == 2
        assert sleeps == [5.0]

    def test_stops_cleanly_on_repeated_identical_row_ids(self):
        pages = {
            "https://sofifa.com/players?gender=0&hl=en-US&r=270012": _page(
                [1, 2], next_href="/players?r=270012&offset=2"
            ),
            "https://sofifa.com/players?gender=0&hl=en-US&offset=2&r=270012": _page(
                [1, 2], next_href="/players?r=270012&offset=4"
            ),
        }
        transport = SoFIFATransport(
            http_get=lambda url, _t: (200, pages[url], {}),
            min_interval_s=0.0,
            jitter_s=0.0,
            page_step=2,
        )
        item = PlanItem(
            item_id="p",
            endpoint="players_list",
            url="https://sofifa.com/players?r=270012",
            scope={"roster_id": "270012"},
        )
        res = transport.fetch(item)
        assert len(res) == 1

    def test_detects_pagination_cycle(self):
        pages = {
            "https://sofifa.com/players?gender=0&hl=en-US&r=270012": _page(
                [1, 2], next_href="/players?r=270012&offset=2"
            ),
            "https://sofifa.com/players?gender=0&hl=en-US&offset=2&r=270012": _page(
                [3, 4], next_href="/players?r=270012"
            ),
        }
        transport = SoFIFATransport(
            http_get=lambda url, _t: (200, pages[url], {}),
            min_interval_s=0.0,
            jitter_s=0.0,
            page_step=2,
        )
        item = PlanItem(
            item_id="p",
            endpoint="players_list",
            url="https://sofifa.com/players?r=270012",
            scope={"roster_id": "270012"},
        )
        with pytest.raises(SoFIFATransportError, match="Pagination cycle"):
            transport.fetch(item)

    def test_raises_when_max_pages_exceeded(self):
        def fake_get(url: str, _t: float):
            offset = 0 if "offset=" not in url else int(url.split("offset=")[1].split("&")[0])
            return 200, _page([offset + 1, offset + 2], next_href=f"/players?r=270012&offset={offset + 2}"), {}

        transport = SoFIFATransport(
            http_get=fake_get,
            min_interval_s=0.0,
            jitter_s=0.0,
            page_step=2,
            max_pages=2,
        )
        item = PlanItem(
            item_id="p",
            endpoint="players_list",
            url="https://sofifa.com/players?r=270012",
            scope={"roster_id": "270012"},
        )
        with pytest.raises(SoFIFATransportError, match="exceeded max_pages=2"):
            transport.fetch(item)

    @pytest.mark.parametrize(
        "status,body,headers",
        [
            (403, b"<html>Just a moment...</html>", {"Cf-Mitigated": "challenge"}),
            (429, b"<html>too many</html>", {}),
            (200, b"", {}),
            (200, b"<html>chrome-error://dino/</html>", {}),
        ],
    )
    def test_fails_closed_on_blocked_or_error_response(self, status, body, headers):
        transport = SoFIFATransport(
            http_get=lambda _u, _t: (status, body, headers),
            min_interval_s=0.0,
            jitter_s=0.0,
        )
        item = PlanItem(
            item_id="r",
            endpoint="rosters",
            url="https://sofifa.com/",
            scope={"roster_id": "bootstrap"},
        )
        with pytest.raises(SoFIFATransportBlockedError):
            transport.fetch(item)

    def test_context_manager_closes_owned_session(self):
        transport = SoFIFATransport()
        with transport as t:
            assert t._session is not None
        assert transport._session is None

    def test_owned_session_disables_trust_env_for_zero_proxy_guarantee(self):
        with SoFIFATransport() as transport:
            assert transport._session is not None
            assert transport._session.trust_env is False
