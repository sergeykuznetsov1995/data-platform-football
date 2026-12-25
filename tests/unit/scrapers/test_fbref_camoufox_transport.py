"""Network-free tests for the single FBref Camoufox clearance transport."""

import base64
import hashlib
import json
import os
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, call as mock_call

import pytest
import urllib3

from scrapers.fbref import camoufox_fetch as camoufox_runtime
from scrapers.fbref.camoufox_fetch import (
    BROWSER_REQUEST_FIXED_OVERHEAD_BYTES,
    BROWSER_UNDECLARED_BODY_RESERVATION_BYTES,
    CamoufoxFbrefTransport,
    FIREFOX_METERED_NETWORK_PREFS,
    GEOIP_BYTE_RESERVATION_BYTES,
    GEOIP_CONNECT_TIMEOUT_SECONDS,
    GEOIP_LOOKUP_URL,
    GEOIP_READ_TIMEOUT_SECONDS,
    GEOIP_REQUEST_RESERVATION,
    GeoIPTransportError,
    UNEXPECTED_BROWSER_NETWORK_RESERVATION_BYTES,
    _navigation_error_type,
    warmup_launch_preferences,
    is_cloudflare_blocked,
    require_camoufox_geoip_database,
    resolve_geoip_without_redirects,
    should_block_request,
)


def _install_camoufox_mocks(monkeypatch, camoufox):
    modules = __import__("sys").modules
    monkeypatch.setitem(
        modules,
        "camoufox.sync_api",
        MagicMock(Camoufox=camoufox),
    )
    monkeypatch.setitem(
        modules,
        "camoufox.addons",
        MagicMock(DefaultAddons=(SimpleNamespace(name="UBO"),)),
    )


@pytest.mark.unit
@pytest.mark.parametrize("resource_type", ["image", "media", "font", "stylesheet"])
def test_blocks_nonessential_assets(resource_type):
    assert should_block_request(resource_type, "https://fbref.com/x") is True


@pytest.mark.unit
def test_never_blocks_turnstile_assets():
    assert should_block_request(
        "stylesheet", "https://challenges.cloudflare.com/turnstile/x.css"
    ) is False


@pytest.mark.unit
def test_blocks_known_autocomplete_payload():
    assert should_block_request(
        "xhr", "https://fbref.com/short/inc/players_search_list.csv"
    ) is True


@pytest.mark.unit
@pytest.mark.parametrize(
    "html",
    ["", "<html>Just a moment...</html>", "<html>cf_chl_opt</html>"],
)
def test_cloudflare_shell_detection(html):
    assert is_cloudflare_blocked(html) is True


@pytest.mark.unit
def test_real_table_page_is_not_cloudflare_shell():
    assert is_cloudflare_blocked("<html><table id='stats'></table></html>") is False


@pytest.mark.unit
def test_budget_arguments_must_be_positive():
    with pytest.raises(ValueError, match="max_network_requests"):
        CamoufoxFbrefTransport(max_network_requests=0)
    with pytest.raises(ValueError, match="max_network_bytes"):
        CamoufoxFbrefTransport(max_network_bytes=0)


@pytest.mark.unit
def test_metered_browser_disables_every_pre_route_browser_transport():
    assert FIREFOX_METERED_NETWORK_PREFS == {
        "media.peerconnection.enabled": False,
        "network.webtransport.enabled": False,
        "network.http.http3.enable": False,
        "network.http.redirection-limit": 0,
        "network.proxy.failover_direct": False,
        "network.http.speculative-parallel-limit": 0,
        "network.preconnect": False,
        "network.early-hints.enabled": False,
        "network.early-hints.preconnect.enabled": False,
        "network.prefetch-next": False,
        "network.dns.disablePrefetch": True,
        "network.predictor.enabled": False,
    }


class _Route:
    def __init__(self, resource_type="document", url="https://fbref.com/en/"):
        self.request = MagicMock(resource_type=resource_type, url=url)
        self.aborted = 0
        self.continued = 0

    def abort(self):
        self.aborted += 1

    def continue_(self):
        self.continued += 1


class _Response:
    def __init__(self, request, headers, status=200):
        self.request = request
        self.headers = headers
        self.status = status


@pytest.mark.parametrize("setting,blocked", [(None, True), ("0", False), ("1", True)])
def test_script_default_blocks_before_admission_and_allows_challenge(monkeypatch, setting, blocked):
    monkeypatch.delenv("FBREF_CAMOUFOX_BLOCK_SCRIPTS", raising=False)
    if setting is not None:
        monkeypatch.setenv("FBREF_CAMOUFOX_BLOCK_SCRIPTS", setting)
    transport = CamoufoxFbrefTransport(max_network_requests=10)
    script = _Route("script", "https://fbref.com/static/site.js")
    transport._maybe_block(script)
    assert script.aborted == int(blocked)
    assert transport.traffic_stats()["real_requests_count"] == int(not blocked)
    if blocked:
        assert transport._inflight_reserved_bytes == 0
    challenge = _Route("script", "https://challenges.cloudflare.com/turnstile/x.js")
    transport._maybe_block(challenge)
    assert challenge.continued == 1
    document = _Route()
    transport._maybe_block(document)
    assert document.continued == 1


class _ReplayPage:
    """Small DOM model, not a JS engine: only explicit resource effects run."""

    def __init__(self, html, resources=()):
        from bs4 import BeautifulSoup

        self.dom = BeautifulSoup(html, "html.parser")
        self.resources = resources
        self.routes = []

    def navigate(self, transport, url):
        document = _Route("document", url)
        transport._maybe_block(document)
        self.routes.append(document)
        if not document.continued:
            self.dom.clear()
            return
        for resource_url, effect in self.resources:
            route = _Route("script", resource_url)
            transport._maybe_block(route)
            self.routes.append(route)
            if route.continued:
                effect(self.dom)

    def evaluate(self, expression):
        from bs4 import BeautifulSoup, Comment
        from scrapers.fbref.constants import FBREF_UNCOMMENT_TABLES_JS

        if expression == "!!document.querySelector('table')":
            return self.dom.find("table") is not None
        if expression == FBREF_UNCOMMENT_TABLES_JS:
            for comment in list(self.dom.find_all(string=lambda node: isinstance(node, Comment))):
                if "<table" in str(comment):
                    fragment = BeautifulSoup(str(comment), "html.parser")
                    comment.replace_with(*list(fragment.contents))
            return None
        raise AssertionError(f"Unsupported replay expression: {expression}")

    def content(self):
        return str(self.dom)


def _replay_fetch(monkeypatch, html, setting, resources=()):
    monkeypatch.setenv("FBREF_CAMOUFOX_BLOCK_SCRIPTS", setting)
    transport = CamoufoxFbrefTransport()
    page = _ReplayPage(html, resources)
    transport._page = page
    monkeypatch.setattr(transport, "POLL_INTERVAL_S", 0)
    monkeypatch.setattr(transport, "CF_SOLVE_TIMEOUT_S", 0.02)
    monkeypatch.setattr(transport, "MAX_PROXY_ROTATIONS", 0)
    monkeypatch.setattr(transport, "_challenge_shell_present", lambda: False)
    monkeypatch.setattr(transport, "_click_turnstile", lambda: False)
    monkeypatch.setattr(
        transport, "_navigate_with_one_manual_redirect",
        lambda url: page.navigate(transport, url),
    )
    return transport.fetch("https://fbref.com/en/"), page, transport


def _table_inventory(page):
    # DOM serialization/uncommenting changes hashes and source locations.
    # Compare the data contract, including every row and cell, instead.
    return [(
        table.table_id, table.availability, table.header_paths,
        [(row.source_row_index, row.entity_ids, [(
            cell.cell_index, cell.data_stat, cell.raw_header_path,
            cell.raw_value, cell.entity_ids,
        ) for cell in row.cells]) for row in table.rows],
    ) for table in page.tables]


@pytest.mark.parametrize("fixture,kind,comment_table", [
    ("matches/0701e218.html.gz", "match", False),
    ("matches/0701e218.html.gz", "match", True),
    ("report_observations/schedule-70.html", "schedule", False),
    ("proxy_waste/season.html", "season_stats", False),
])
def test_script_blocking_preserves_saved_page_inventory(monkeypatch, fixture, kind, comment_table):
    import gzip
    from bs4 import BeautifulSoup, Comment
    from scrapers.fbref.page_document import parse_page_document

    path = Path(__file__).parents[2] / "fixtures" / "fbref" / fixture
    html = gzip.decompress(path.read_bytes()).decode() if path.suffix == ".gz" else path.read_text()
    if comment_table:
        soup = BeautifulSoup(html, "html.parser")
        # Leave a real DOM table, as required by the solve contract.
        tables = soup.find_all("table")
        assert len(tables) > 1
        assert tables[-1].get("id")
        tables[-1].replace_with(Comment(str(tables[-1])))
        html = str(soup)
    baseline = parse_page_document(html, target_id=fixture, page_kind=kind)
    assert baseline.tables
    if comment_table:
        assert any(table.source_location.startswith("comment") for table in baseline.tables)

    def decorate(dom):
        dom.append(BeautifulSoup('<span id="script-ran">loaded</span>', "html.parser"))

    inventories = []
    for setting in ("0", "1"):
        fetched, replay, _ = _replay_fetch(monkeypatch, html, setting, [
            ("https://fbref.com/static/site.js", decorate),
        ])
        assert fetched is not None
        assert replay.routes[0].continued == 1
        assert replay.routes[1].continued == int(setting == "0")
        assert ('id="script-ran"' in fetched) == (setting == "0")
        page = parse_page_document(fetched, target_id=fixture, page_kind=kind)
        assert page.errors == baseline.errors == ()
        assert _table_inventory(page) == _table_inventory(baseline)
        inventories.append(_table_inventory(page))
    assert inventories[0] == inventories[1]


@pytest.mark.parametrize("script_dependent", [False, True])
def test_inventory_replay_rejects_missing_dom_tables(monkeypatch, script_dependent):
    from bs4 import BeautifulSoup

    def insert_table(dom):
        dom.append(BeautifulSoup(
            '<table id="stats_standard"><tr><td>required JS</td></tr></table>',
            "html.parser",
        ))

    resources = [("https://fbref.com/static/site.js", insert_table)] if script_dependent else []
    for setting in ("0", "1"):
        fetched, replay, transport = _replay_fetch(
            monkeypatch, "<html><body>no server tables</body></html>", setting, resources,
        )
        if script_dependent and setting == "0":
            assert fetched is not None
            assert replay.dom.find("table") is not None
        else:
            assert fetched is None
            assert transport._last_solve_failure == "page_contract"


class _StatusFailsResponse:
    def __init__(self, request, headers):
        self.request = request
        self.headers = headers

    @property
    def status(self):
        raise RuntimeError("response detached")


class _ContinueFailsRoute(_Route):
    def continue_(self):
        self.continued += 1
        raise RuntimeError("continue failed after request handoff")


@pytest.mark.unit
def test_intentionally_aborted_duplicate_urls_do_not_latch_unrouted_failure():
    transport = CamoufoxFbrefTransport(
        max_network_requests=5,
        max_network_bytes=3 * UNEXPECTED_BROWSER_NETWORK_RESERVATION_BYTES,
    )
    url = "https://fbref.com/static/badge.png"
    first = _Route(resource_type="image", url=url)
    second = _Route(resource_type="image", url=url)

    transport._maybe_block(first)
    transport._maybe_block(second)

    # Firefox can re-wrap both Request objects before requestfailed. URL queue
    # multiplicity must still consume exactly the two intentional aborts.
    for _ in range(2):
        failed = MagicMock(resource_type="image", url=url)
        failed.failure = "NS_BINDING_ABORTED"
        transport._on_request_failed(failed)

    stats = transport.traffic_stats()
    assert first.aborted == second.aborted == 1
    assert first.continued == second.continued == 0
    assert stats["real_requests_count"] == 0
    assert stats["budget_unobserved_bytes"] == 0
    assert stats["network_policy_failed"] is False
    assert transport._intentional_abort_request_urls == {}
    assert transport._intentional_abort_ids_by_url == {}


@pytest.mark.unit
def test_unknown_request_failure_latches_and_charges_once():
    transport = CamoufoxFbrefTransport(
        max_network_requests=5,
        max_network_bytes=3 * UNEXPECTED_BROWSER_NETWORK_RESERVATION_BYTES,
    )
    failed = MagicMock(
        resource_type="document",
        url="https://fbref.com/unrouted",
    )
    failed.failure = "NS_ERROR_NET_RESET"

    transport._on_request_failed(failed)

    stats = transport.traffic_stats()
    assert stats["real_requests_count"] == 1
    assert stats["budget_unobserved_bytes"] == (
        UNEXPECTED_BROWSER_NETWORK_RESERVATION_BYTES
    )
    assert stats["network_policy_failed"] is True
    assert stats["network_policy_failure"] == "unrouted_http_failure"


@pytest.mark.unit
def test_duplicate_routed_failure_stays_settled_for_late_response():
    admission = (
        BROWSER_REQUEST_FIXED_OVERHEAD_BYTES
        + BROWSER_UNDECLARED_BODY_RESERVATION_BYTES
    )
    transport = CamoufoxFbrefTransport(
        max_network_requests=5,
        max_network_bytes=3 * admission,
    )
    route = _Route(url="https://fbref.com/en/")
    route.request._impl_obj._guid = "request@bootstrap"
    route.request.sizes.side_effect = RuntimeError("sizes unavailable")
    transport._navigation_source_url = "https://fbref.com/en/"
    transport._maybe_block(route)

    route.request.failure = "NS_ERROR_PROXY_BAD_GATEWAY"
    transport._on_request_failed(route.request)
    duplicate = MagicMock(
        resource_type="document",
        url=route.request.url,
        is_navigation_request=True,
    )
    duplicate.failure = "NS_ERROR_PROXY_BAD_GATEWAY"
    duplicate._impl_obj._guid = "request@bootstrap"
    transport._on_request_failed(duplicate)

    stats = transport.traffic_stats()
    assert stats["real_requests_count"] == 1
    assert stats["unobserved_reserved_bytes"] == admission
    assert stats["network_policy_failed"] is False
    assert len(transport._settled_failed_request_urls) == 1

    late = MagicMock(
        resource_type="document",
        url=route.request.url,
        is_navigation_request=True,
    )
    late._impl_obj._guid = "request@bootstrap"
    transport._on_response(
        _Response(
            late,
            {"content-length": "0", "location": "/next"},
            status=302,
        )
    )

    assert transport._pending_manual_redirect_url == "https://fbref.com/next"
    assert transport.traffic_stats()["network_policy_failed"] is False
    assert transport._settled_failed_request_urls == {}
    assert transport._settled_failed_request_guids == {}
    assert transport._late_response_request_guids == {"request@bootstrap"}


@pytest.mark.unit
def test_routed_finish_before_response_accepts_only_that_late_response():
    admission = (
        BROWSER_REQUEST_FIXED_OVERHEAD_BYTES
        + BROWSER_UNDECLARED_BODY_RESERVATION_BYTES
    )
    transport = CamoufoxFbrefTransport(
        max_network_requests=5,
        max_network_bytes=3 * admission,
    )
    route = _Route(url="https://fbref.com/en/")
    route.request._impl_obj._guid = "request@bootstrap"
    route.request.sizes.return_value = {
        "responseBodySize": 100,
        "responseHeadersSize": 20,
        "requestBodySize": 0,
        "requestHeadersSize": 10,
    }
    transport._navigation_source_url = "https://fbref.com/en/"
    transport._maybe_block(route)

    # This is the order observed from the real Firefox canary: the admitted
    # request settles, then its response callback is dispatched.
    transport._on_request_finished(route.request)
    late = MagicMock(
        resource_type="document",
        url=route.request.url,
        is_navigation_request=True,
    )
    late._impl_obj._guid = "request@bootstrap"
    transport._on_response(_Response(late, {}, status=403))

    stats = transport.traffic_stats()
    assert stats["real_requests_count"] == 1
    assert stats["real_bytes_downloaded"] == 130
    assert stats["network_policy_failed"] is False
    assert transport._settled_finished_request_urls == {}
    assert transport._settled_finished_request_guids == {}
    assert transport._late_response_request_guids == {"request@bootstrap"}


@pytest.mark.unit
def test_duplicate_response_after_normal_finish_is_accepted_once():
    admission = (
        BROWSER_REQUEST_FIXED_OVERHEAD_BYTES
        + BROWSER_UNDECLARED_BODY_RESERVATION_BYTES
    )
    transport = CamoufoxFbrefTransport(
        max_network_requests=5,
        max_network_bytes=3 * admission,
    )
    route = _Route(url="https://fbref.com/en/")
    route.request._impl_obj._guid = "request@bootstrap"
    route.request.sizes.return_value = {
        "responseBodySize": 100,
        "responseHeadersSize": 20,
        "requestBodySize": 0,
        "requestHeadersSize": 10,
    }
    transport._maybe_block(route)
    transport._on_response(
        _Response(route.request, {"content-length": "100"}, status=403)
    )
    transport._on_request_finished(route.request)

    duplicate = MagicMock(resource_type="document", url=route.request.url)
    duplicate._impl_obj._guid = "request@bootstrap"
    transport._on_response(_Response(duplicate, {}, status=403))
    transport._on_request_finished(duplicate)
    transport._on_response(_Response(duplicate, {}, status=403))
    duplicate.failure = "NS_ERROR_NET_RESET"
    transport._on_request_failed(duplicate)

    stats = transport.traffic_stats()
    assert stats["real_requests_count"] == 1
    assert stats["real_bytes_downloaded"] == 130
    assert stats["network_policy_failed"] is False
    assert transport._settled_finished_request_urls == {}


def _late_oversized_response_after_unknown_finish(cap):
    admission = (
        BROWSER_REQUEST_FIXED_OVERHEAD_BYTES
        + BROWSER_UNDECLARED_BODY_RESERVATION_BYTES
    )
    transport = CamoufoxFbrefTransport(
        max_network_requests=5,
        max_network_bytes=cap,
    )
    route = _Route(url="https://fbref.com/en/")
    route.request._impl_obj._guid = "request@bootstrap"
    route.request.sizes.side_effect = RuntimeError("sizes unavailable")
    transport._maybe_block(route)
    transport._on_request_finished(route.request)

    late = MagicMock(resource_type="document", url=route.request.url)
    late._impl_obj._guid = "request@bootstrap"
    transport._on_response(_Response(late, {}, status=200))
    assert transport.traffic_stats()["byte_budget_exhausted"] is False

    declared_body = BROWSER_UNDECLARED_BODY_RESERVATION_BYTES + 1
    transport._on_response(
        _Response(
            late,
            {"content-length": str(declared_body)},
            status=200,
        )
    )
    return transport, late, admission, (
        BROWSER_REQUEST_FIXED_OVERHEAD_BYTES + declared_body
    )


@pytest.mark.unit
def test_late_oversized_response_is_absorbed_after_unknown_finish_while_the_cap_fits():
    admission = (
        BROWSER_REQUEST_FIXED_OVERHEAD_BYTES
        + BROWSER_UNDECLARED_BODY_RESERVATION_BYTES
    )
    transport, late, admission, desired = (
        _late_oversized_response_after_unknown_finish(3 * admission)
    )

    stats = transport.traffic_stats()
    assert stats["byte_budget_exhausted"] is False
    assert stats["byte_budget_failure"] is None
    assert stats["unobserved_reserved_bytes"] == desired
    assert stats["reservation_overruns"] == 1
    assert stats["reservation_overrun_bytes"] == desired - admission

    # A duplicate of the same late response must not charge the overrun twice.
    transport._on_response(
        _Response(
            late,
            {"content-length": str(desired - BROWSER_REQUEST_FIXED_OVERHEAD_BYTES)},
            status=200,
        )
    )
    stats = transport.traffic_stats()
    assert stats["unobserved_reserved_bytes"] == desired
    assert stats["reservation_overruns"] == 1


@pytest.mark.unit
def test_late_oversized_response_trips_byte_cap_after_unknown_finish_when_the_cap_cannot_fit_it():
    admission = (
        BROWSER_REQUEST_FIXED_OVERHEAD_BYTES
        + BROWSER_UNDECLARED_BODY_RESERVATION_BYTES
    )
    transport, _late, admission, desired = (
        _late_oversized_response_after_unknown_finish(admission)
    )

    stats = transport.traffic_stats()
    assert stats["byte_budget_exhausted"] is True
    assert stats["byte_budget_failure"] == (
        "late_declared_body_exceeds_settled_reservation:"
        f"{desired}>{admission}"
    )
    assert stats["unobserved_reserved_bytes"] == desired
    assert stats["reservation_overruns"] == 0


@pytest.mark.unit
@pytest.mark.parametrize("cap_admissions, exhausted", [(3, False), (1, True)])
def test_late_oversized_response_tops_up_successful_size_accounting(
    cap_admissions, exhausted
):
    admission = (
        BROWSER_REQUEST_FIXED_OVERHEAD_BYTES
        + BROWSER_UNDECLARED_BODY_RESERVATION_BYTES
    )
    transport = CamoufoxFbrefTransport(
        max_network_requests=5,
        max_network_bytes=cap_admissions * admission,
    )
    route = _Route(url="https://fbref.com/en/")
    route.request._impl_obj._guid = "request@bootstrap"
    route.request.sizes.return_value = {
        "responseBodySize": 100,
        "responseHeadersSize": 20,
        "requestBodySize": 0,
        "requestHeadersSize": 10,
    }
    transport._maybe_block(route)
    transport._on_request_finished(route.request)

    late = MagicMock(resource_type="document", url=route.request.url)
    late._impl_obj._guid = "request@bootstrap"
    declared_body = BROWSER_UNDECLARED_BODY_RESERVATION_BYTES + 1
    desired = BROWSER_REQUEST_FIXED_OVERHEAD_BYTES + declared_body
    transport._on_response(
        _Response(
            late,
            {"content-length": str(declared_body)},
            status=200,
        )
    )

    stats = transport.traffic_stats()
    assert stats["byte_budget_exhausted"] is exhausted
    assert stats["reservation_overruns"] == (0 if exhausted else 1)
    if exhausted:
        assert stats["byte_budget_failure"] == (
            "late_declared_body_exceeds_settled_reservation:"
            f"{desired}>{admission}"
        )
    assert stats["real_bytes_downloaded"] == 130
    assert stats["unobserved_reserved_bytes"] == desired - 130
    assert stats["budget_bytes_consumed"] == desired


@pytest.mark.unit
def test_settled_marker_retains_wrapper_until_session_cleanup():
    transport = CamoufoxFbrefTransport(max_network_requests=5)
    route = _Route(url="https://fbref.com/en/")
    route.request._impl_obj._guid = "request@bootstrap"
    route.request.sizes.side_effect = RuntimeError("sizes unavailable")
    transport._maybe_block(route)
    transport._on_request_finished(route.request)

    key = id(route.request)
    assert transport._settled_finished_request_objects[key] is route.request

    transport._clear_request_callback_tracking()

    assert transport._settled_finished_request_objects == {}


@pytest.mark.unit
def test_no_guid_exact_wrapper_accepts_repeated_late_callbacks():
    transport = CamoufoxFbrefTransport(max_network_requests=5)
    route = _Route(url="https://fbref.com/en/")
    route.request.sizes.side_effect = RuntimeError("sizes unavailable")
    transport._maybe_block(route)
    transport._on_request_finished(route.request)

    response = _Response(route.request, {}, status=403)
    transport._on_response(response)
    transport._on_request_finished(route.request)
    transport._on_response(response)

    stats = transport.traffic_stats()
    assert stats["real_requests_count"] == 1
    assert stats["network_policy_failed"] is False


@pytest.mark.unit
def test_settled_finish_does_not_hide_same_url_response_with_different_guid():
    admission = (
        BROWSER_REQUEST_FIXED_OVERHEAD_BYTES
        + BROWSER_UNDECLARED_BODY_RESERVATION_BYTES
    )
    transport = CamoufoxFbrefTransport(
        max_network_requests=5,
        max_network_bytes=3 * admission,
    )
    admitted = _Route(url="https://fbref.com/en/")
    admitted.request._impl_obj._guid = "request@admitted"
    admitted.request.sizes.return_value = {
        "responseBodySize": 100,
        "responseHeadersSize": 20,
        "requestBodySize": 0,
        "requestHeadersSize": 10,
    }
    transport._maybe_block(admitted)
    transport._on_request_finished(admitted.request)

    escaped = MagicMock(
        resource_type="document",
        url=admitted.request.url,
    )
    escaped._impl_obj._guid = "request@escaped"
    transport._on_response(_Response(escaped, {}, status=403))

    stats = transport.traffic_stats()
    assert stats["real_requests_count"] == 2
    assert stats["network_policy_failed"] is True
    assert stats["network_policy_failure"] == "unrouted_http_response"


@pytest.mark.unit
def test_settled_finish_does_not_hide_same_guid_response_with_different_url():
    admission = (
        BROWSER_REQUEST_FIXED_OVERHEAD_BYTES
        + BROWSER_UNDECLARED_BODY_RESERVATION_BYTES
    )
    transport = CamoufoxFbrefTransport(
        max_network_requests=5,
        max_network_bytes=3 * admission,
    )
    admitted = _Route(url="https://fbref.com/en/")
    admitted.request._impl_obj._guid = "request@admitted"
    admitted.request.sizes.return_value = {
        "responseBodySize": 100,
        "responseHeadersSize": 20,
        "requestBodySize": 0,
        "requestHeadersSize": 10,
    }
    transport._maybe_block(admitted)
    transport._on_request_finished(admitted.request)

    escaped = MagicMock(
        resource_type="document",
        url="https://fbref.com/en/other",
    )
    escaped._impl_obj._guid = "request@admitted"
    transport._on_response(_Response(escaped, {}, status=403))

    stats = transport.traffic_stats()
    assert stats["real_requests_count"] == 2
    assert stats["network_policy_failed"] is True
    assert stats["network_policy_failure"] == "unrouted_http_response"


@pytest.mark.unit
def test_no_guid_settled_finish_does_not_hide_same_url_other_wrapper():
    admission = (
        BROWSER_REQUEST_FIXED_OVERHEAD_BYTES
        + BROWSER_UNDECLARED_BODY_RESERVATION_BYTES
    )
    transport = CamoufoxFbrefTransport(
        max_network_requests=5,
        max_network_bytes=3 * admission,
    )
    admitted = _Route(url="https://fbref.com/en/")
    admitted.request.sizes.return_value = {
        "responseBodySize": 100,
        "responseHeadersSize": 20,
        "requestBodySize": 0,
        "requestHeadersSize": 10,
    }
    transport._maybe_block(admitted)
    transport._on_request_finished(admitted.request)

    escaped = MagicMock(resource_type="document", url=admitted.request.url)
    transport._on_response(_Response(escaped, {}, status=403))

    stats = transport.traffic_stats()
    assert stats["real_requests_count"] == 2
    assert stats["network_policy_failed"] is True
    assert stats["network_policy_failure"] == "unrouted_http_response"


@pytest.mark.unit
def test_proxy_bad_gateway_is_a_rotatable_network_failure():
    assert _navigation_error_type(
        RuntimeError("Page.goto: NS_ERROR_PROXY_BAD_GATEWAY")
    ) == "network"

    callback = MagicMock()
    transport = CamoufoxFbrefTransport(
        geoip=False,
        proxy_result_callback=callback,
    )
    transport._page = MagicMock()
    transport._page.goto.side_effect = [
        RuntimeError("Page.goto: NS_ERROR_PROXY_BAD_GATEWAY"),
        None,
    ]
    transport._restart = MagicMock()  # type: ignore[method-assign]
    transport._solve_current_page = MagicMock(  # type: ignore[method-assign]
        return_value="<html><table></table></html>"
    )

    assert transport.fetch("https://fbref.com/en/") == (
        "<html><table></table></html>"
    )
    assert transport._page.goto.call_count == 2
    transport._restart.assert_called_once_with()
    assert callback.call_args_list == [
        mock_call(False, "network"),
        mock_call(True, None),
    ]


@pytest.mark.unit
def test_settled_failure_does_not_hide_same_url_with_a_different_guid():
    admission = (
        BROWSER_REQUEST_FIXED_OVERHEAD_BYTES
        + BROWSER_UNDECLARED_BODY_RESERVATION_BYTES
    )
    transport = CamoufoxFbrefTransport(
        max_network_requests=5,
        max_network_bytes=3 * admission,
    )
    admitted = _Route(url="https://fbref.com/admitted")
    admitted.request._impl_obj._guid = "request@admitted"
    admitted.request.sizes.side_effect = RuntimeError("sizes unavailable")
    transport._maybe_block(admitted)
    admitted.request.failure = "NS_ERROR_PROXY_BAD_GATEWAY"
    transport._on_request_failed(admitted.request)

    escaped = MagicMock(
        resource_type="document",
        url=admitted.request.url,
    )
    escaped._impl_obj._guid = "request@escaped"
    escaped.failure = "NS_ERROR_NET_RESET"
    transport._on_request_failed(escaped)

    stats = transport.traffic_stats()
    assert stats["real_requests_count"] == 2
    assert stats["network_policy_failed"] is True
    assert stats["network_policy_failure"] == "unrouted_http_failure"


@pytest.mark.unit
def test_settled_failure_does_not_hide_same_url_response_with_different_guid():
    admission = (
        BROWSER_REQUEST_FIXED_OVERHEAD_BYTES
        + BROWSER_UNDECLARED_BODY_RESERVATION_BYTES
    )
    transport = CamoufoxFbrefTransport(
        max_network_requests=5,
        max_network_bytes=3 * admission,
    )
    admitted = _Route(url="https://fbref.com/admitted")
    admitted.request._impl_obj._guid = "request@admitted"
    admitted.request.sizes.side_effect = RuntimeError("sizes unavailable")
    transport._maybe_block(admitted)
    admitted.request.failure = "NS_ERROR_PROXY_BAD_GATEWAY"
    transport._on_request_failed(admitted.request)

    escaped = MagicMock(
        resource_type="document",
        url=admitted.request.url,
    )
    escaped._impl_obj._guid = "request@escaped"
    transport._on_response(
        _Response(escaped, {"content-length": "0"}, status=200)
    )

    stats = transport.traffic_stats()
    assert stats["real_requests_count"] == 2
    assert stats["network_policy_failed"] is True
    assert stats["network_policy_failure"] == "unrouted_http_response"


@pytest.mark.unit
def test_request_budget_aborts_before_network():
    transport = CamoufoxFbrefTransport(max_network_requests=2)
    routes = [_Route(), _Route(), _Route()]

    for route in routes:
        transport._maybe_block(route)

    assert [route.continued for route in routes] == [1, 1, 0]
    assert routes[-1].aborted == 1
    stats = transport.traffic_stats()
    assert stats["real_requests_count"] == 2
    assert stats["budget_blocked_count"] == 1


@pytest.mark.unit
def test_byte_budget_aborts_subsequent_request():
    transport = CamoufoxFbrefTransport(max_network_bytes=100)
    transport._bytes_total = 100
    route = _Route()

    transport._maybe_block(route)

    assert route.aborted == 1
    assert route.continued == 0


@pytest.mark.unit
def test_continue_exception_keeps_unknown_reservation_charged():
    overhead = BROWSER_REQUEST_FIXED_OVERHEAD_BYTES
    ceiling = BROWSER_UNDECLARED_BODY_RESERVATION_BYTES
    transport = CamoufoxFbrefTransport(
        max_network_bytes=(2 * (overhead + ceiling)) - 1
    )
    failed = _ContinueFailsRoute()
    failed.request.sizes.side_effect = RuntimeError("sizes unavailable")

    transport._maybe_block(failed)
    # A later Playwright failure callback must not double-charge or release it.
    transport._on_request_failed(failed.request)
    next_route = _Route(url="https://fbref.com/next")
    transport._maybe_block(next_route)

    stats = transport.traffic_stats()
    assert failed.continued == 1
    assert failed.aborted == 1
    assert stats["unobserved_reserved_bytes"] == overhead + ceiling
    assert stats["inflight_reserved_bytes"] == 0
    assert next_route.aborted == 1
    assert next_route.continued == 0


@pytest.mark.unit
def test_browser_aborts_before_network_when_body_ceiling_cannot_fit():
    cap = BROWSER_REQUEST_FIXED_OVERHEAD_BYTES + 100
    transport = CamoufoxFbrefTransport(max_network_bytes=cap)
    route = _Route()
    transport._maybe_block(route)

    stats = transport.traffic_stats()
    assert route.continued == 0
    assert route.aborted == 1
    assert stats["byte_budget_exhausted"] is True
    assert stats["byte_budget_failure"] == "request_admission_exceeds_byte_cap"
    assert stats["inflight_reserved_bytes"] == 0
    assert stats["budget_unobserved_bytes"] == 0
    assert stats["budget_blocked_count"] == 1


@pytest.mark.unit
@pytest.mark.parametrize(
    "headers",
    [
        {},
        {"content-length": "not-a-number"},
        {"content-length": "10", "transfer-encoding": "chunked"},
    ],
)
def test_undeclared_body_reserves_the_ceiling_and_settles_to_observed(headers):
    """Cloudflare/HTTP-2 responses carry no usable Content-Length; the guard
    must reserve a ceiling instead of killing the clearance session."""
    overhead = BROWSER_REQUEST_FIXED_OVERHEAD_BYTES
    ceiling = BROWSER_UNDECLARED_BODY_RESERVATION_BYTES
    transport = CamoufoxFbrefTransport(
        max_network_bytes=overhead + ceiling + 1_000
    )
    route = _Route()
    transport._maybe_block(route)

    transport._on_response(_Response(route.request, headers))

    stats = transport.traffic_stats()
    assert stats["byte_budget_exhausted"] is False
    assert stats["inflight_reserved_bytes"] == overhead + ceiling

    route.request.sizes.return_value = {
        "responseBodySize": 40_000,
        "responseHeadersSize": 1_000,
        "requestBodySize": 0,
        "requestHeadersSize": 500,
    }
    transport._on_request_finished(route.request)

    stats = transport.traffic_stats()
    assert stats["byte_budget_exhausted"] is False
    assert stats["inflight_reserved_bytes"] == 0
    assert stats["real_bytes_downloaded"] == 41_500


def _finish_with_size(transport, route, size, *, resource_type=None):
    if resource_type is not None:
        route.request.resource_type = resource_type
    route.request.sizes.return_value = {
        "responseBodySize": size,
        "responseHeadersSize": 0,
        "requestBodySize": 0,
        "requestHeadersSize": 0,
    }
    transport._on_request_finished(route.request)


@pytest.mark.unit
def test_undeclared_body_that_outgrows_its_reservation_is_absorbed_while_the_cap_fits():
    """#1385: a response bigger than its per-request reservation is an overrun
    charged to the session budget, not a reason to kill the session."""
    overhead = BROWSER_REQUEST_FIXED_OVERHEAD_BYTES
    ceiling = BROWSER_UNDECLARED_BODY_RESERVATION_BYTES
    transport = CamoufoxFbrefTransport(
        max_network_bytes=overhead + ceiling + 1_000
    )
    route = _Route()
    transport._maybe_block(route)
    transport._on_response(_Response(route.request, {}))

    oversized = overhead + ceiling + 1
    _finish_with_size(transport, route, oversized)

    stats = transport.traffic_stats()
    assert stats["byte_budget_exhausted"] is False
    assert stats["byte_budget_failure"] is None
    assert stats["reservation_overruns"] == 1
    assert stats["reservation_overrun_bytes"] == 1
    assert stats["inflight_reserved_bytes"] == 0
    assert transport._bytes_total == oversized


@pytest.mark.unit
def test_late_response_after_an_absorbed_completion_overrun_is_not_counted_twice():
    """Firefox may report requestfinished before the response callback. Once
    the completed size was absorbed, a late response declaring that size is
    already paid for."""
    overhead = BROWSER_REQUEST_FIXED_OVERHEAD_BYTES
    ceiling = BROWSER_UNDECLARED_BODY_RESERVATION_BYTES
    transport = CamoufoxFbrefTransport(max_network_bytes=4 * 1024 * 1024)
    route = _Route()
    route.request._impl_obj._guid = "request@bootstrap-xhr"
    transport._maybe_block(route)
    oversized = overhead + ceiling + 1
    _finish_with_size(transport, route, oversized)

    transport._on_response(
        _Response(route.request, {"content-length": str(oversized - overhead)})
    )

    stats = transport.traffic_stats()
    assert stats["network_policy_failed"] is False
    assert stats["byte_budget_exhausted"] is False
    assert stats["reservation_overruns"] == 1
    assert stats["budget_bytes_consumed"] == oversized


@pytest.mark.unit
def test_one_600kb_undeclared_response_keeps_a_4mib_session_alive():
    cap = 4 * 1024 * 1024
    transport = CamoufoxFbrefTransport(max_network_bytes=cap)
    big = _Route(resource_type="xhr", url="https://fbref.com/cdn-cgi/big")
    transport._maybe_block(big)
    transport._on_response(_Response(big.request, {}))
    _finish_with_size(transport, big, 614_400)

    followers = [
        _Route(resource_type="xhr", url=f"https://fbref.com/cdn-cgi/{index}")
        for index in range(5)
    ]
    for route in followers:
        transport._maybe_block(route)
    for route in followers:
        _finish_with_size(transport, route, 80_000)

    stats = transport.traffic_stats()
    assert all(route.continued == 1 for route in followers)
    assert all(route.aborted == 0 for route in followers)
    assert stats["byte_budget_exhausted"] is False
    assert stats["reservation_overruns"] == 1
    assert stats["reservation_overrun_bytes"] == (
        614_400
        - BROWSER_REQUEST_FIXED_OVERHEAD_BYTES
        - BROWSER_UNDECLARED_BODY_RESERVATION_BYTES
    )
    assert stats["real_bytes_downloaded"] == 614_400 + 5 * 80_000
    assert stats["budget_bytes_consumed"] == 614_400 + 5 * 80_000


@pytest.mark.unit
def test_replay_of_20260923_xhr_592492_does_not_abort(monkeypatch):
    """Replay of the 23.09 bootstrap: seven browser requests, one XHR of
    592 492 bytes against a 589 824-byte reservation, 16 MiB transport cap.
    Before #1385 this aborted with
    ``completed_size_exceeded_reservation:592492>589824`` and killed the run."""
    monkeypatch.setenv("FBREF_CAMOUFOX_BLOCK_SCRIPTS", "0")
    cap = 16 * 1024 * 1024
    transport = CamoufoxFbrefTransport(max_network_bytes=cap)
    sizes = [
        ("document", 30_000),
        ("script", 45_000),
        ("xhr", 20_000),
        ("xhr", 592_492),
        ("xhr", 30_000),
        ("xhr", 25_000),
        ("document", 30_000),
    ]
    routes = []
    for index, (resource_type, _size) in enumerate(sizes):
        route = _Route(
            resource_type=resource_type,
            url=f"https://fbref.com/en/bootstrap/{index}",
        )
        transport._maybe_block(route)
        transport._on_response(_Response(route.request, {}))
        routes.append(route)
    for route, (_resource_type, size) in zip(routes, sizes):
        _finish_with_size(transport, route, size)

    stats = transport.traffic_stats()
    assert all(route.continued == 1 for route in routes)
    assert stats["byte_budget_exhausted"] is False
    assert stats["byte_budget_failure"] is None
    assert transport._byte_budget_exhausted is False
    assert stats["reservation_overruns"] == 1
    assert stats["reservation_overrun_bytes"] == 592_492 - 589_824
    assert stats["real_bytes_downloaded"] == sum(size for _t, size in sizes)
    assert stats["inflight_reserved_bytes"] == 0

    after = _Route(url="https://fbref.com/en/comps/")
    transport._maybe_block(after)
    assert after.continued == 1


@pytest.mark.unit
def test_declared_body_over_admission_is_absorbed_while_the_cap_fits():
    overhead = BROWSER_REQUEST_FIXED_OVERHEAD_BYTES
    admission = overhead + BROWSER_UNDECLARED_BODY_RESERVATION_BYTES
    transport = CamoufoxFbrefTransport(max_network_bytes=4 * 1024 * 1024)
    route = _Route(resource_type="xhr")
    transport._maybe_block(route)
    declared = 600 * 1024
    transport._on_response(
        _Response(route.request, {"content-length": str(declared)})
    )

    stats = transport.traffic_stats()
    assert stats["byte_budget_exhausted"] is False
    assert stats["inflight_reserved_bytes"] == overhead + declared
    assert stats["reservation_overruns"] == 1
    assert stats["reservation_overrun_bytes"] == overhead + declared - admission

    _finish_with_size(transport, route, declared + 1_000)
    stats = transport.traffic_stats()
    assert stats["byte_budget_exhausted"] is False
    assert stats["inflight_reserved_bytes"] == 0
    assert stats["real_bytes_downloaded"] == declared + 1_000
    assert stats["reservation_overruns"] == 1


@pytest.mark.unit
def test_declared_body_over_admission_aborts_when_the_cap_cannot_fit_it():
    overhead = BROWSER_REQUEST_FIXED_OVERHEAD_BYTES
    admission = overhead + BROWSER_UNDECLARED_BODY_RESERVATION_BYTES
    transport = CamoufoxFbrefTransport(max_network_bytes=640 * 1024)
    route = _Route(resource_type="xhr")
    transport._maybe_block(route)
    declared = 600 * 1024
    transport._on_response(
        _Response(route.request, {"content-length": str(declared)})
    )

    stats = transport.traffic_stats()
    assert stats["byte_budget_exhausted"] is True
    assert stats["byte_budget_failure"] == (
        "declared_body_exceeds_admission_reservation:"
        f"{overhead + declared}>{admission}"
    )
    assert stats["reservation_overruns"] == 0
    # The admitted reservation is charged in full, as before #1385.
    assert stats["unobserved_reserved_bytes"] == admission
    assert stats["inflight_reserved_bytes"] == 0


@pytest.mark.unit
def test_session_that_sums_past_the_cap_still_exhausts_the_budget():
    """Criterion 2 of #1385: the session total stays a hard cap. With a 1 MiB
    cap the first 600 KB response is absorbed; the second request cannot
    even be admitted — its reservation no longer fits next to the first
    response — so the exhaustion comes from the admission branch."""
    cap = 1024 * 1024
    transport = CamoufoxFbrefTransport(max_network_bytes=cap)
    first = _Route(resource_type="xhr", url="https://fbref.com/one")
    transport._maybe_block(first)
    _finish_with_size(transport, first, 600_000)
    assert transport.traffic_stats()["byte_budget_exhausted"] is False

    second = _Route(resource_type="xhr", url="https://fbref.com/two")
    transport._maybe_block(second)

    stats = transport.traffic_stats()
    assert second.continued == 0
    assert second.aborted == 1
    assert stats["byte_budget_exhausted"] is True
    assert stats["byte_budget_failure"] == "request_admission_exceeds_byte_cap"
    assert stats["real_bytes_downloaded"] == 600_000


@pytest.mark.unit
def test_completed_response_within_its_reservation_names_the_session_cap():
    """A total over the cap with ``n <= reserved`` is not an overrun: it gets
    its own label instead of ``completed_size_exceeded_reservation``."""
    overhead = BROWSER_REQUEST_FIXED_OVERHEAD_BYTES
    admission = overhead + BROWSER_UNDECLARED_BODY_RESERVATION_BYTES
    cap = admission + 1_000
    transport = CamoufoxFbrefTransport(max_network_bytes=cap)
    route = _Route()
    transport._maybe_block(route)
    # Accounting drift outside this request (e.g. an unobserved charge).
    transport._unobserved_reserved_bytes = cap
    _finish_with_size(transport, route, 100)

    stats = transport.traffic_stats()
    assert stats["byte_budget_exhausted"] is True
    assert stats["byte_budget_failure"] == (
        f"session_byte_cap_exceeded:{cap + 100}>{cap}"
    )
    assert stats["reservation_overruns"] == 0


@pytest.mark.unit
def test_parallel_overruns_cannot_overbook_the_cap():
    overhead = BROWSER_REQUEST_FIXED_OVERHEAD_BYTES
    admission = overhead + BROWSER_UNDECLARED_BODY_RESERVATION_BYTES
    cap = 2 * admission + 50_000
    transport = CamoufoxFbrefTransport(max_network_bytes=cap)
    first = _Route(resource_type="xhr", url="https://fbref.com/one")
    second = _Route(resource_type="xhr", url="https://fbref.com/two")
    transport._maybe_block(first)
    transport._maybe_block(second)
    transport._on_response(_Response(first.request, {}))
    transport._on_response(_Response(second.request, {}))

    _finish_with_size(transport, first, admission + 40_000)
    stats = transport.traffic_stats()
    assert stats["byte_budget_exhausted"] is False
    assert stats["reservation_overruns"] == 1

    _finish_with_size(transport, second, admission + 40_000)
    stats = transport.traffic_stats()
    assert stats["byte_budget_exhausted"] is True
    assert stats["byte_budget_failure"] == (
        "completed_size_exceeded_reservation:"
        f"{admission + 40_000}>{admission}"
    )
    assert stats["reservation_overruns"] == 1
    assert stats["real_bytes_downloaded"] == 2 * (admission + 40_000)


@pytest.mark.unit
def test_browser_parallel_requests_cannot_overbook_body_ceilings():
    overhead = BROWSER_REQUEST_FIXED_OVERHEAD_BYTES
    admission = overhead + BROWSER_UNDECLARED_BODY_RESERVATION_BYTES
    transport = CamoufoxFbrefTransport(
        max_network_bytes=2 * admission
    )
    first = _Route(url="https://fbref.com/one")
    second = _Route(url="https://fbref.com/two")
    third = _Route(url="https://fbref.com/three")
    transport._maybe_block(first)
    transport._maybe_block(second)
    transport._maybe_block(third)

    stats = transport.traffic_stats()
    assert first.continued == second.continued == 1
    assert third.continued == 0
    assert third.aborted == 1
    assert stats["byte_budget_exhausted"] is True
    assert stats["byte_budget_failure"] == "request_admission_exceeds_byte_cap"
    assert stats["inflight_reserved_bytes"] == 0
    assert stats["unobserved_reserved_bytes"] == 2 * admission


@pytest.mark.unit
def test_browser_releases_declared_reservation_after_finish_and_failure():
    overhead = BROWSER_REQUEST_FIXED_OVERHEAD_BYTES
    admission = overhead + BROWSER_UNDECLARED_BODY_RESERVATION_BYTES
    transport = CamoufoxFbrefTransport(
        max_network_bytes=(2 * admission) + 1000
    )
    finished = _Route(url="https://fbref.com/finished")
    failed = _Route(url="https://fbref.com/failed")
    finished.request.sizes.return_value = {
        "responseBodySize": 100,
        "responseHeadersSize": 20,
        "requestBodySize": 0,
        "requestHeadersSize": 10,
    }
    failed.request.sizes.side_effect = RuntimeError("sizes unavailable")
    transport._maybe_block(finished)
    transport._maybe_block(failed)
    transport._on_response(
        _Response(finished.request, {"content-length": "100"})
    )
    transport._on_response(
        _Response(failed.request, {"content-length": "200"})
    )

    transport._on_request_finished(finished.request)
    assert transport.traffic_stats()["inflight_reserved_bytes"] == (
        overhead + 200
    )
    transport._on_request_failed(failed.request)

    stats = transport.traffic_stats()
    assert stats["inflight_reserved_bytes"] == 0
    assert stats["real_bytes_downloaded"] == 130
    assert stats["unobserved_reserved_bytes"] == overhead + 200
    assert stats["byte_budget_exhausted"] is False


@pytest.mark.unit
def test_unrouted_response_latches_policy_and_conservative_charge():
    overhead = BROWSER_REQUEST_FIXED_OVERHEAD_BYTES
    admission = overhead + BROWSER_UNDECLARED_BODY_RESERVATION_BYTES
    transport = CamoufoxFbrefTransport(
        max_network_bytes=3 * admission,
        max_network_requests=5,
    )
    route = _Route()
    transport._maybe_block(route)
    transport._on_response(
        _Response(route.request, {"content-length": "50"})
    )

    hop_request = MagicMock(
        resource_type="document", url="https://fbref.com/en/?redirected=1"
    )
    hop_request.redirected_from = route.request
    transport._on_response(
        _Response(hop_request, {"content-length": "60"})
    )
    terminal_rewrap = MagicMock(
        resource_type="document", url=hop_request.url
    )
    terminal_rewrap.failure = "NS_ERROR_NET_RESET"
    transport._on_request_failed(terminal_rewrap)

    stats = transport.traffic_stats()
    assert stats["network_policy_failed"] is True
    assert stats["network_policy_failure"] == "unrouted_http_response"
    assert stats["inflight_reserved_bytes"] == overhead + 50
    assert stats["unobserved_reserved_bytes"] == admission
    assert stats["real_requests_count"] == 2
    assert stats["completed_requests_count"] == 0


@pytest.mark.unit
def test_same_url_response_with_different_guid_is_unrouted():
    admission = (
        BROWSER_REQUEST_FIXED_OVERHEAD_BYTES
        + BROWSER_UNDECLARED_BODY_RESERVATION_BYTES
    )
    transport = CamoufoxFbrefTransport(
        max_network_requests=5,
        max_network_bytes=3 * admission,
    )
    admitted = _Route(url="https://fbref.com/en/")
    admitted.request._impl_obj._guid = "request@admitted"
    transport._maybe_block(admitted)
    escaped = MagicMock(
        resource_type="document",
        url=admitted.request.url,
    )
    escaped._impl_obj._guid = "request@escaped"

    transport._on_response(
        _Response(escaped, {"content-length": "0"}, status=200)
    )

    stats = transport.traffic_stats()
    assert stats["network_policy_failed"] is True
    assert stats["network_policy_failure"] == "unrouted_http_response"
    assert stats["real_requests_count"] == 2


@pytest.mark.unit
def test_unrouted_response_diagnostic_is_useful_and_redacted(caplog):
    transport = CamoufoxFbrefTransport(
        max_network_requests=5,
        max_network_bytes=3 * UNEXPECTED_BROWSER_NETWORK_RESERVATION_BYTES,
    )
    transport._navigation_source_url = "https://fbref.com/en/"
    request = MagicMock(
        resource_type="document",
        url="https://fbref.com/en/?challenge_secret=do-not-log",
        is_navigation_request=True,
        redirected_from=None,
    )
    request._impl_obj._guid = "request@escaped"

    with caplog.at_level("ERROR"):
        transport._on_response(
            _Response(
                request,
                {"location": "/next?token=do-not-log"},
                status=302,
            )
        )

    assert "response missed route admission" in caplog.text
    assert "status=302" in caplog.text
    assert "resource=document" in caplog.text
    assert "same_guid_routed_failure=False" in caplog.text
    assert "same_guid_late_response=False" in caplog.text
    assert "location_present=True" in caplog.text
    assert "challenge_secret" not in caplog.text
    assert "do-not-log" not in caplog.text
    assert transport.traffic_stats()["network_policy_failed"] is True


@pytest.mark.unit
def test_unrouted_response_stays_fail_closed_when_diagnostic_raises(caplog):
    transport = CamoufoxFbrefTransport(
        max_network_requests=5,
        max_network_bytes=3 * UNEXPECTED_BROWSER_NETWORK_RESERVATION_BYTES,
    )
    transport._log_unrouted_response = MagicMock(  # type: ignore[method-assign]
        side_effect=RuntimeError("secret-url-token")
    )
    request = MagicMock(
        resource_type="document",
        url="https://fbref.com/en/escaped",
    )

    with caplog.at_level("ERROR"):
        transport._on_response(
            _Response(request, {"content-length": "0"}, status=200)
        )

    stats = transport.traffic_stats()
    assert stats["network_policy_failed"] is True
    assert stats["network_policy_failure"] == "unrouted_http_response"
    assert stats["real_requests_count"] == 1
    assert "secret-url-token" not in caplog.text


@pytest.mark.unit
def test_unrouted_request_completion_latches_and_charges_once():
    transport = CamoufoxFbrefTransport(
        max_network_requests=5,
        max_network_bytes=3 * UNEXPECTED_BROWSER_NETWORK_RESERVATION_BYTES,
    )
    completed = MagicMock(
        resource_type="document",
        url="https://fbref.com/unrouted-complete",
    )

    transport._on_request_finished(completed)

    stats = transport.traffic_stats()
    assert stats["real_requests_count"] == 1
    assert stats["completed_requests_count"] == 0
    assert stats["budget_unobserved_bytes"] == (
        UNEXPECTED_BROWSER_NETWORK_RESERVATION_BYTES
    )
    assert stats["network_policy_failed"] is True
    assert stats["network_policy_failure"] == "unrouted_http_completion"


@pytest.mark.unit
def test_rewrapped_request_reuses_its_route_reservation():
    """Firefox can deliver the response with a different Request wrapper for
    the request route() already reserved; it must not be charged twice."""
    overhead = BROWSER_REQUEST_FIXED_OVERHEAD_BYTES
    admission = overhead + BROWSER_UNDECLARED_BODY_RESERVATION_BYTES
    transport = CamoufoxFbrefTransport(
        max_network_bytes=(4 * admission) + 1000,
        max_network_requests=5,
    )
    route = _Route()
    route.request._impl_obj._guid = "request@rewrapped"
    transport._maybe_block(route)

    rewrapped = MagicMock(resource_type="document", url=route.request.url)
    rewrapped._impl_obj._guid = "request@rewrapped"
    rewrapped.redirected_from = None
    transport._on_response(_Response(rewrapped, {"content-length": "50"}))

    stats = transport.traffic_stats()
    assert stats["byte_budget_exhausted"] is False
    assert stats["real_requests_count"] == 1  # one slot, not two
    assert stats["inflight_reserved_bytes"] == overhead + 50

    rewrapped.sizes.return_value = {
        "responseBodySize": 50,
        "responseHeadersSize": 10,
        "requestBodySize": 0,
        "requestHeadersSize": 10,
    }
    transport._on_request_finished(rewrapped)

    stats = transport.traffic_stats()
    assert stats["inflight_reserved_bytes"] == 0
    assert stats["unobserved_reserved_bytes"] == 0
    assert stats["real_bytes_downloaded"] == 70
    assert transport._inflight_request_guids == {}
    assert transport._inflight_ids_by_guid == {}


@pytest.mark.unit
def test_late_callbacks_after_byte_abort_are_not_counted_as_unrouted():
    admission = (
        BROWSER_REQUEST_FIXED_OVERHEAD_BYTES
        + BROWSER_UNDECLARED_BODY_RESERVATION_BYTES
    )
    transport = CamoufoxFbrefTransport(max_network_bytes=admission)
    admitted = _Route(url="https://fbref.com/admitted")
    blocked = _Route(url="https://fbref.com/blocked")
    transport._maybe_block(admitted)
    transport._maybe_block(blocked)

    transport._on_response(
        _Response(admitted.request, {"content-length": "10"})
    )
    failed_rewrap = MagicMock(
        resource_type="document", url=admitted.request.url
    )
    failed_rewrap.failure = "NS_BINDING_ABORTED"
    transport._on_request_failed(failed_rewrap)

    stats = transport.traffic_stats()
    assert stats["real_requests_count"] == 1
    assert stats["network_policy_failed"] is False
    assert stats["byte_budget_exhausted"] is True
    assert stats["unobserved_reserved_bytes"] == admission


@pytest.mark.unit
def test_failed_request_unknown_bytes_keep_full_reservation_charged():
    overhead = BROWSER_REQUEST_FIXED_OVERHEAD_BYTES
    admission = overhead + BROWSER_UNDECLARED_BODY_RESERVATION_BYTES
    transport = CamoufoxFbrefTransport(
        max_network_bytes=overhead + 100 + admission - 1
    )
    failed = _Route(url="https://fbref.com/failed")
    failed.request.sizes.side_effect = RuntimeError("sizes unavailable")
    transport._maybe_block(failed)
    transport._on_response(
        _Response(failed.request, {"content-length": "100"})
    )

    transport._on_request_failed(failed.request)
    next_route = _Route(url="https://fbref.com/next")
    transport._maybe_block(next_route)

    stats = transport.traffic_stats()
    assert stats["unobserved_reserved_bytes"] == overhead + 100
    assert stats["inflight_reserved_bytes"] == 0
    assert next_route.aborted == 1
    assert next_route.continued == 0


@pytest.mark.unit
def test_failed_request_uses_observed_sizes_when_available():
    overhead = BROWSER_REQUEST_FIXED_OVERHEAD_BYTES
    admission = overhead + BROWSER_UNDECLARED_BODY_RESERVATION_BYTES
    transport = CamoufoxFbrefTransport(max_network_bytes=2 * admission)
    failed = _Route(url="https://fbref.com/failed")
    failed.request.sizes.return_value = {
        "responseBodySize": 10,
        "responseHeadersSize": 10,
        "requestBodySize": 0,
        "requestHeadersSize": 10,
    }
    transport._maybe_block(failed)

    transport._on_request_failed(failed.request)

    stats = transport.traffic_stats()
    assert stats["real_bytes_downloaded"] == 30
    assert stats["unobserved_reserved_bytes"] == 0


@pytest.mark.unit
def test_teardown_conservatively_charges_still_inflight_reservations():
    overhead = BROWSER_REQUEST_FIXED_OVERHEAD_BYTES
    admission = overhead + BROWSER_UNDECLARED_BODY_RESERVATION_BYTES
    transport = CamoufoxFbrefTransport(max_network_bytes=admission + 100)
    route = _Route()
    transport._maybe_block(route)
    transport._on_response(
        _Response(route.request, {"content-length": "100"})
    )

    transport._stop()

    stats = transport.traffic_stats()
    assert stats["inflight_reserved_bytes"] == 0
    assert stats["unobserved_reserved_bytes"] == overhead + 100
    assert stats["budget_bytes_consumed"] == overhead + 100


@pytest.mark.unit
def test_close_cancellation_settles_admitted_request_without_policy_latch():
    admission = (
        BROWSER_REQUEST_FIXED_OVERHEAD_BYTES
        + BROWSER_UNDECLARED_BODY_RESERVATION_BYTES
    )
    transport = CamoufoxFbrefTransport(max_network_bytes=2 * admission)
    route = _Route()
    route.request.sizes.side_effect = RuntimeError("sizes unavailable")
    transport._maybe_block(route)
    cm = MagicMock()

    def cancel_admitted(*_args):
        rewrapped = MagicMock(
            resource_type="document", url=route.request.url
        )
        rewrapped.failure = "NS_BINDING_ABORTED"
        rewrapped.sizes.side_effect = RuntimeError("sizes unavailable")
        transport._on_request_failed(rewrapped)

    cm.__exit__.side_effect = cancel_admitted
    transport._cm = cm

    transport.close()

    stats = transport.traffic_stats()
    assert stats["real_requests_count"] == 1
    assert stats["inflight_reserved_bytes"] == 0
    assert stats["unobserved_reserved_bytes"] == admission
    assert stats["network_policy_failed"] is False


@pytest.mark.unit
def test_teardown_failure_propagates_kills_and_retains_cleanup_handle():
    admission = (
        BROWSER_REQUEST_FIXED_OVERHEAD_BYTES
        + BROWSER_UNDECLARED_BODY_RESERVATION_BYTES
    )
    transport = CamoufoxFbrefTransport(max_network_bytes=2 * admission)
    route = _Route()
    transport._maybe_block(route)
    cm = MagicMock()
    cm.__exit__.side_effect = RuntimeError("browser close failed")
    transport._cm = cm
    transport._browser = MagicMock()
    transport._context = MagicMock()
    transport._page = MagicMock()
    transport._kill_browser_processes = MagicMock()  # type: ignore[method-assign]

    with pytest.raises(RuntimeError, match="browser close failed"):
        transport.close()

    # The active page cannot be reused, while the Camoufox manager remains for
    # an explicit cleanup retry. Unknown in-flight bytes are permanently spent.
    assert transport._cm is cm
    assert transport._browser is None
    assert transport._context is None
    assert transport._page is None
    transport._kill_browser_processes.assert_called_once_with(
        "teardown", None
    )
    assert transport.traffic_stats()["budget_unobserved_bytes"] == admission

    with pytest.raises(RuntimeError, match="reuse disabled"):
        transport._start()

    # A later successful physical cleanup does not hide the failed boundary.
    cm.__exit__.side_effect = None
    with pytest.raises(RuntimeError, match="browser close failed"):
        transport.close()
    assert cm.__exit__.call_count == 2
    assert transport._cm is None


@pytest.mark.unit
@pytest.mark.parametrize("cleanup", ["stop", "abort"])
def test_inflight_cleanup_clears_repeated_url_indexes(cleanup):
    overhead = BROWSER_REQUEST_FIXED_OVERHEAD_BYTES
    admission = overhead + BROWSER_UNDECLARED_BODY_RESERVATION_BYTES
    url = "https://fbref.com/en/repeated"
    transport = CamoufoxFbrefTransport(max_network_bytes=2 * admission)
    first = _Route(url=url)
    second = _Route(url=url)
    transport._maybe_block(first)
    transport._maybe_block(second)

    assert len(transport._inflight_ids_by_url[url]) == 2
    if cleanup == "stop":
        transport._stop()
    else:
        transport._abort_session_for_byte_budget("test_cleanup")

    assert transport._inflight_byte_reservations == {}
    assert transport._inflight_request_urls == {}
    assert transport._inflight_ids_by_url == {}
    stats = transport.traffic_stats()
    assert stats["inflight_reserved_bytes"] == 0
    assert stats["unobserved_reserved_bytes"] == 2 * admission


@pytest.mark.unit
def test_browser_rejects_request_before_network_when_ceiling_does_not_fit():
    overhead = BROWSER_REQUEST_FIXED_OVERHEAD_BYTES
    transport = CamoufoxFbrefTransport(max_network_bytes=overhead + 9)
    route = _Route()
    transport._maybe_block(route)

    transport._on_response(
        _Response(route.request, {"content-length": "10"})
    )

    stats = transport.traffic_stats()
    assert stats["byte_budget_exhausted"] is True
    assert route.continued == 0
    assert route.aborted == 1
    assert stats["byte_budget_failure"] == "request_admission_exceeds_byte_cap"


@pytest.mark.unit
def test_finished_request_accounts_rx_and_tx_bytes():
    transport = CamoufoxFbrefTransport()
    route = _Route(resource_type="document")
    request = route.request
    request.sizes.return_value = {
        "responseBodySize": 1000,
        "responseHeadersSize": 100,
        "requestBodySize": 10,
        "requestHeadersSize": 40,
    }

    transport._maybe_block(route)
    transport._on_request_finished(request)

    stats = transport.traffic_stats()
    assert stats["real_bytes_downloaded"] == 1150
    assert stats["real_requests_count"] == 1
    assert stats["real_bytes_by_resource_type"]["document"] == 1150


@pytest.mark.unit
def test_bootstrap_navigation_attempts_count_failed_rotation_exactly():
    transport = CamoufoxFbrefTransport()
    page = MagicMock()
    page.goto.side_effect = [RuntimeError("ERR_CONNECTION_RESET"), None]
    transport._page = page
    transport._lifecycle_action = MagicMock(return_value=True)
    transport._solve_current_page = MagicMock(
        return_value="<html><table></table></html>"
    )

    html = transport.fetch("https://fbref.com/en/")

    assert html is not None
    assert page.goto.call_count == 2
    assert transport.traffic_stats()["browser_bootstrap_attempts"] == 2


@pytest.mark.unit
def test_clearance_exports_cookie_fingerprint_and_bound_proxy():
    transport = CamoufoxFbrefTransport()
    transport._proxy = {
        "server": "http://proxy.example:8000",
        "username": "user",
        "password": "secret",
    }
    page = MagicMock()
    page.context.cookies.return_value = [
        {"name": "cf_clearance", "value": "token"},
        {"name": "other", "value": "value"},
    ]
    page.evaluate.return_value = "Mozilla/5.0 Firefox/152.0"
    transport._page = page
    route = _Route()
    route.request.all_headers.return_value = {
        "accept": "browser-accept",
        "accept-language": "en-DE,en;q=0.9",
        "accept-encoding": "gzip, deflate, br, zstd",
        "sec-fetch-dest": "document",
        "sec-fetch-mode": "navigate",
        "sec-fetch-site": "none",
    }
    transport._maybe_block(route)

    clearance = transport.get_clearance()

    assert clearance["cookies"]["cf_clearance"] == "token"
    assert clearance["user_agent"] == "Mozilla/5.0 Firefox/152.0"
    assert clearance["browser_headers"] == {
        "accept": "browser-accept",
        "accept-language": "en-DE,en;q=0.9",
        "accept-encoding": "gzip, deflate, br, zstd",
        "sec-fetch-dest": "document",
        "sec-fetch-mode": "navigate",
        "sec-fetch-site": "none",
    }
    assert clearance["proxy"] == transport._proxy


@pytest.mark.unit
def test_clearance_requires_cf_cookie():
    transport = CamoufoxFbrefTransport()
    page = MagicMock()
    page.context.cookies.return_value = [{"name": "other", "value": "value"}]
    transport._page = page

    assert transport.get_clearance() is None


@pytest.mark.unit
def test_restart_drops_previous_session_navigation_headers(monkeypatch):
    page = MagicMock()
    context = MagicMock()
    context.new_page.return_value = page
    browser = MagicMock()
    browser.new_context.return_value = context
    camoufox = MagicMock()
    camoufox.return_value.__enter__.return_value = browser
    _install_camoufox_mocks(monkeypatch, camoufox)
    transport = CamoufoxFbrefTransport(
        proxy={"server": "http://proxy.example:8000"},
        geoip=False,
    )

    transport._start()
    old_route = _Route()
    old_route.request.all_headers.return_value = {
        "accept": "old-accept",
        "accept-language": "old-language",
        "accept-encoding": "old-encoding",
        "sec-fetch-dest": "document",
        "sec-fetch-mode": "navigate",
        "sec-fetch-site": "none",
    }
    transport._maybe_block(old_route)
    transport._restart()
    page.context.cookies.return_value = [
        {"name": "cf_clearance", "value": "new-token"},
    ]
    page.evaluate.return_value = "Mozilla/5.0 Firefox/152.0"

    assert transport._browser_navigation_headers == {}
    assert transport.get_clearance() is None


class _FakeChild:
    def __init__(self, name: str) -> None:
        self._name = name
        self.killed = False

    def name(self) -> str:
        return self._name

    def kill(self) -> None:
        self.killed = True


def test_hung_browser_start_kills_only_its_own_browser_processes(monkeypatch):
    """Camoufox's launch never times out on a dead exit IP, so the watchdog
    kills the browser it spawned — that is what makes the launch raise and the
    caller rotate onto a fresh proxy."""
    import psutil

    transport = CamoufoxFbrefTransport(proxy={"server": "http://p:1"})
    browser = _FakeChild("camoufox-bin")
    driver = _FakeChild("node")  # playwright's driver — must survive
    unrelated = _FakeChild("postgres")

    process = MagicMock()
    process.children.return_value = [browser, driver, unrelated]
    monkeypatch.setattr(psutil, "Process", lambda: process)

    transport._kill_browser_processes()

    assert browser.killed
    # Killing playwright's driver severs the connection every later session in
    # this process needs: production then failed every navigation instantly.
    assert not driver.killed
    assert not unrelated.killed
    assert transport.traffic_stats()["browser_watchdog_kills"] == 1


def test_browser_start_watchdog_is_disarmed_once_the_browser_is_up(monkeypatch):
    """A healthy start must not leave a timer that kills a working session."""
    timers = []

    class _Timer:
        def __init__(self, interval, function, args=()):
            self.interval = interval
            self.function = function
            self.args = args
            self.cancelled = False
            self.daemon = False
            timers.append(self)

        def start(self):
            pass

        def cancel(self):
            self.cancelled = True

    monkeypatch.setattr(
        "scrapers.fbref.camoufox_fetch.threading.Timer", _Timer
    )
    page = MagicMock()
    page.evaluate.return_value = True
    context = MagicMock()
    context.new_page.return_value = page
    browser = MagicMock()
    browser.new_context.return_value = context
    camoufox = MagicMock()
    camoufox.return_value.__enter__.return_value = browser
    _install_camoufox_mocks(monkeypatch, camoufox)

    transport = CamoufoxFbrefTransport(
        proxy={"server": "http://p:1"}, geoip=False
    )
    transport._start()

    assert len(timers) == 1
    assert timers[0].cancelled is True
    assert timers[0].interval == transport.BROWSER_START_TIMEOUT_S


def test_browser_gets_private_writable_home_and_exact_fontconfig(monkeypatch):
    page = MagicMock()
    context = MagicMock()
    context.new_page.return_value = page
    browser = MagicMock()
    browser.new_context.return_value = context
    camoufox = MagicMock()
    camoufox.return_value.__enter__.return_value = browser
    _install_camoufox_mocks(monkeypatch, camoufox)
    monkeypatch.setenv("UNRELATED_PARENT_VALUE", "must-not-reach-firefox")
    original_home = os.environ.get("HOME")
    transport = CamoufoxFbrefTransport(geoip=False)

    transport._start()

    environment = camoufox.call_args.kwargs["env"]
    runtime_home = Path(environment["HOME"])
    assert runtime_home.parent == Path("/tmp")
    assert runtime_home.name.startswith("fbref-camoufox-home-")
    assert runtime_home.is_dir()
    assert Path(environment["XDG_CACHE_HOME"]) == runtime_home / ".cache"
    assert Path(environment["XDG_CACHE_HOME"]).is_dir()
    assert environment["FONTCONFIG_PATH"] == (
        "/opt/fbref-camoufox/fontconfig/windows"
    )
    assert environment["FONTCONFIG_FILE"] == "fonts.conf"
    assert camoufox.call_args.kwargs["os"] == "windows"
    assert "UNRELATED_PARENT_VALUE" not in environment
    assert os.environ.get("HOME") == original_home

    transport._stop()

    assert not runtime_home.exists()


def test_failed_browser_enter_rolls_back_private_home(monkeypatch):
    camoufox = MagicMock()
    camoufox.return_value.__enter__.side_effect = RuntimeError("launch failed")
    _install_camoufox_mocks(monkeypatch, camoufox)
    transport = CamoufoxFbrefTransport(geoip=False)

    with pytest.raises(RuntimeError, match="launch failed"):
        transport.__enter__()

    runtime_home = Path(camoufox.call_args.kwargs["env"]["HOME"])
    assert not runtime_home.exists()
    camoufox.return_value.__exit__.assert_called_once_with(None, None, None)
    assert transport._cm is None
    assert transport._browser_runtime_home is None


def test_failed_post_enter_setup_rolls_back_browser_and_private_home(monkeypatch):
    browser = MagicMock()
    browser.new_context.side_effect = RuntimeError("context failed")
    camoufox = MagicMock()
    camoufox.return_value.__enter__.return_value = browser
    _install_camoufox_mocks(monkeypatch, camoufox)
    transport = CamoufoxFbrefTransport(geoip=False)

    with pytest.raises(RuntimeError, match="context failed"):
        transport.__enter__()

    runtime_home = Path(camoufox.call_args.kwargs["env"]["HOME"])
    assert not runtime_home.exists()
    camoufox.return_value.__exit__.assert_called_once_with(None, None, None)
    assert transport._cm is None
    assert transport._browser is None
    assert transport._context is None
    assert transport._page is None
    assert transport._browser_runtime_home is None


def test_proxy_authorization_header_requires_explicit_lease_client_flag():
    transport = CamoufoxFbrefTransport(
        proxy={
            "server": "http://untrusted-proxy:8900",
            "username": "lease",
            "password": "secret-token",
        },
        geoip=False,
    )
    transport._proxy = transport._proxy_provider()

    assert transport._proxy_authorization_header() is None


@pytest.mark.parametrize(
    "proxy",
    [
        {},
        {"username": "lease", "password": "secret-token"},
        {
            "server": "",
            "username": "lease",
            "password": "secret-token",
        },
        {
            "server": "http://fbref_proxy_filter:8900",
            "username": "other",
            "password": "token",
        },
        {
            "server": "http://fbref_proxy_filter:8900",
            "username": "lease",
            "password": "",
        },
        {
            "server": "http://fbref_proxy_filter:8900",
            "username": "lease",
            "password": "токен",
        },
        {
            "server": "http://fbref_proxy_filter:8900",
            "username": "lease",
            "password": "x" * 513,
        },
    ],
)
def test_preemptive_proxy_auth_rejects_bad_lease_before_network(proxy):
    resolver = MagicMock(return_value="203.0.113.9")
    transport = CamoufoxFbrefTransport(
        proxy=proxy,
        max_network_requests=10,
        geoip_resolver=resolver,
        geoip_database_check=lambda: None,
        preemptive_proxy_auth=True,
    )

    with pytest.raises(
        RuntimeError, match="paid proxy credential is invalid"
    ) as raised:
        transport._start()

    resolver.assert_not_called()
    secret = str(proxy.get("password") or "")
    if secret:
        assert secret not in str(raised.value)
    stats = transport.traffic_stats()
    assert stats["real_requests_count"] == 0
    assert stats["network_policy_failed"] is True
    assert stats["network_policy_failure"] == "invalid_proxy_credential"


def test_geoip_resolver_names_the_transport_failure_it_wraps(monkeypatch):
    """The wrapper must not flatten every transport failure into one string.

    The verdict ends the wave through hard_transport_policy and only the
    caller's log survives, so a dead pool exit (ProxyError), a refused CONNECT
    and a plain read timeout have to stay distinguishable (#1188).
    """

    import requests

    session = MagicMock()
    session.get.side_effect = requests.exceptions.ProxyError(
        "Cannot connect to proxy: 10001 refused"
    )
    monkeypatch.setattr(requests, "Session", lambda: session)

    with pytest.raises(RuntimeError) as raised:
        resolve_geoip_without_redirects({
            "server": "http://fbref_proxy_filter:8900",
            "username": "lease",
            "password": "lease-token",
        })

    assert "ProxyError" in str(raised.value)
    assert "10001 refused" in str(raised.value)
    assert "lease-token" not in str(raised.value)


def test_geoip_failure_is_logged_with_its_exception_type(caplog):
    """A geo-IP failure ends the whole wave, so name what actually failed.

    The verdict travels as `hard_transport_policy`, which stops the wave and
    burns its paid Cloudflare bootstrap (#1188).  Logging only "lookup failed"
    makes a dead pool exit indistinguishable from a transient timeout, so the
    exception type has to reach the log.

    This covers the logging link only; that the resolver preserves the original
    transport failure at all is covered by
    ``test_geoip_resolver_names_the_transport_failure_it_wraps``.
    """

    import logging

    def resolver(_proxy):
        raise TimeoutError("read timed out")

    transport = CamoufoxFbrefTransport(
        proxy={
            "server": "http://fbref_proxy_filter:8900",
            "username": "lease",
            "password": "lease-token",
        },
        max_network_requests=10,
        geoip_resolver=resolver,
        geoip_database_check=lambda: None,
    )

    with caplog.at_level(
        logging.WARNING, logger="scrapers.fbref.camoufox_fetch"
    ):
        with pytest.raises(TimeoutError):
            transport._start()

    assert transport.traffic_stats()["geoip_lookup_failed"] is True
    assert "TimeoutError" in caplog.text
    assert "read timed out" in caplog.text


def test_unreachable_exit_and_answered_policy_breach_are_different_failures(
    monkeypatch,
):
    """An exit that never answered is a dead lease; one that answered is not.

    Both used to raise the same RuntimeError, so the wave could not tell a
    re-solvable dead proxy from real geo-policy evidence and discarded itself
    either way.  Measured 17-18.08: 3 of 3 geo-IP deaths with a recorded type
    were ProxyError "Cannot connect to proxy" (#1188).
    """

    import requests

    unreachable = MagicMock()
    unreachable.get.side_effect = requests.exceptions.ProxyError(
        "Cannot connect to proxy: 10001 refused"
    )
    monkeypatch.setattr(requests, "Session", lambda: unreachable)
    with pytest.raises(GeoIPTransportError):
        resolve_geoip_without_redirects({
            "server": "http://fbref_proxy_filter:8900",
            "username": "lease",
            "password": "lease-token",
        })

    answered = MagicMock()
    response = MagicMock()
    response.status_code = 407
    answered.get.return_value = response
    monkeypatch.setattr(requests, "Session", lambda: answered)
    with pytest.raises(RuntimeError) as raised:
        resolve_geoip_without_redirects({
            "server": "http://fbref_proxy_filter:8900",
            "username": "lease",
            "password": "lease-token",
        })
    assert not isinstance(raised.value, GeoIPTransportError)


def _geoip_session_whose_body_raises(read_error):
    session = MagicMock()
    response = MagicMock()
    response.status_code = 200
    response.headers = {"content-length": "11"}
    response.raw.read.side_effect = read_error
    session.get.return_value = response
    return session


_GEOIP_PROXY = {
    "server": "http://fbref_proxy_filter:8900",
    "username": "lease",
    "password": "lease-token",
}


@pytest.mark.parametrize(
    "read_error",
    [
        pytest.param(
            urllib3.exceptions.ReadTimeoutError(
                None, "https://api.ipify.org", "Read timed out."
            ),
            id="socket-timeout",
        ),
        pytest.param(
            urllib3.exceptions.ProtocolError(
                "Connection broken: InvalidChunkLength"
            ),
            id="truncated-body",
        ),
        pytest.param(
            urllib3.exceptions.IncompleteRead(3, 8),
            id="short-read",
        ),
        pytest.param(
            urllib3.exceptions.SSLError("TLS record layer failure"),
            id="tls-abort",
        ),
    ],
)
def test_a_tunnel_that_dies_mid_body_is_still_an_unreachable_exit(
    monkeypatch, read_error
):
    """`requests` does not wrap the streamed body, so urllib3 leaks through.

    The lookup reads the payload off ``response.raw``, which is the one call in
    this function `requests` never wraps.  A tunnel that dies after the headers
    therefore arrives as a bare urllib3 error, misses ``RequestException`` and
    used to be filed as an *answered* geo-policy breach — the exact confusion
    this pair of verdicts exists to prevent.

    Every case is enumerated because they are four separate classes on the
    runtime that actually runs the wave (urllib3 1.26.20 in
    /opt/legacy-scraper-venv): a single sample would keep passing while three
    of the four handlers were missing (#1188).
    """

    import requests

    monkeypatch.setattr(
        requests,
        "Session",
        lambda: _geoip_session_whose_body_raises(read_error),
    )
    with pytest.raises(GeoIPTransportError):
        resolve_geoip_without_redirects(_GEOIP_PROXY)


@pytest.mark.parametrize(
    "declared_encoding",
    [
        pytest.param(None, id="header-absent"),
        pytest.param("identity", id="header-identity"),
        pytest.param("IDENTITY", id="header-identity-uppercased"),
    ],
)
def test_a_body_cut_short_without_an_exception_is_still_a_dead_tunnel(
    monkeypatch, declared_encoding
):
    """The quietest truncation of all: short bytes and no exception at all.

    This one reads a genuine ``urllib3.HTTPResponse`` instead of injecting a
    ready-made error, because that is the whole point — on urllib3 1.26.20,
    the runtime the wave actually uses, ``enforce_content_length`` is off and
    a connection cut mid-body simply returns what arrived.  Nothing is raised,
    so every exception handler above is blind to it and the truncated "1.2"
    reaches the parser, which rejects it as an invalid *answer* and ends the
    wave for a geo-policy breach that never happened (#1188).

    The encodings are enumerated because only a *real* coding may switch the
    length comparison off: "identity" is the spelled-out absence of one, and
    an exit that spells it out must not thereby buy itself an exemption.
    """

    import io

    import requests

    body_headers = {"content-length": "11"}
    if declared_encoding is not None:
        body_headers["content-encoding"] = declared_encoding
    truncated = urllib3.HTTPResponse(
        body=io.BytesIO(b"1.2"),
        headers=body_headers,
        status=200,
        preload_content=False,
        # Pinned, not inherited: urllib3 2.x turns this on and raises a
        # ProtocolError before the short body is ever returned, so a test run
        # on a newer library than production would take the already-covered
        # exception path and leave the length check untested.
        enforce_content_length=False,
    )
    session = MagicMock()
    response = MagicMock()
    response.status_code = 200
    response.headers = dict(body_headers)
    response.raw = truncated
    session.get.return_value = response
    monkeypatch.setattr(requests, "Session", lambda: session)

    with pytest.raises(GeoIPTransportError) as raised:
        resolve_geoip_without_redirects(_GEOIP_PROXY)
    assert "3 of 11" in str(raised.value)


def test_a_body_that_arrived_and_would_not_decode_stays_an_answer(monkeypatch):
    """DecodeError is evidence about the answer, not about the transport.

    It is the one urllib3 read failure that proves the exit *did* respond, so
    it must keep ending the wave as a geo-policy breach instead of buying a
    fresh proxy and a second paid lease (#1188).
    """

    import requests

    monkeypatch.setattr(
        requests,
        "Session",
        lambda: _geoip_session_whose_body_raises(
            urllib3.exceptions.DecodeError("failed to decode content-encoding")
        ),
    )
    with pytest.raises(urllib3.exceptions.DecodeError):
        resolve_geoip_without_redirects(_GEOIP_PROXY)


def test_transport_reports_whether_the_geoip_exit_was_reachable():
    """The latch alone cannot tell the caller which verdict it earned.

    ``geoip_lookup_failed`` still bars an automatic retry inside this transport
    (one paid lookup per lease); the separate reachability flag is what lets the
    wave re-solve on a fresh proxy instead of dying (#1188).
    """

    def unreachable(_proxy):
        raise GeoIPTransportError("Camoufox geo-IP lookup failed: ProxyError: x")

    transport = CamoufoxFbrefTransport(
        proxy={
            "server": "http://fbref_proxy_filter:8900",
            "username": "lease",
            "password": "lease-token",
        },
        max_network_requests=10,
        geoip_resolver=unreachable,
        geoip_database_check=lambda: None,
    )
    with pytest.raises(GeoIPTransportError):
        transport._start()
    stats = transport.traffic_stats()
    assert stats["geoip_lookup_failed"] is True
    assert stats["geoip_transport_failure"] is True
    assert transport.traffic_delta()["geoip_transport_failure"] is True

    def answered_wrong(_proxy):
        raise RuntimeError("Camoufox geo-IP response is invalid")

    policy = CamoufoxFbrefTransport(
        proxy={
            "server": "http://fbref_proxy_filter:8900",
            "username": "lease",
            "password": "lease-token",
        },
        max_network_requests=10,
        geoip_resolver=answered_wrong,
        geoip_database_check=lambda: None,
    )
    with pytest.raises(RuntimeError):
        policy._start()
    assert policy.traffic_stats()["geoip_lookup_failed"] is True
    assert policy.traffic_stats()["geoip_transport_failure"] is False


def test_geoip_resolver_is_one_bounded_attempt_without_redirects(monkeypatch):
    import requests

    response = MagicMock(
        status_code=200,
        headers={"content-length": "12"},
    )
    response.raw.read.return_value = b"203.0.113.9\n"
    session = MagicMock()
    session.get.return_value = response
    monkeypatch.setattr(requests, "Session", lambda: session)

    result = resolve_geoip_without_redirects({
        "server": "http://fbref_proxy_filter:8900",
        "username": "lease",
        "password": "lease-token",
    })

    assert result == "203.0.113.9"
    session.get.assert_called_once()
    call = session.get.call_args
    assert call.args == (GEOIP_LOOKUP_URL,)
    assert call.kwargs["allow_redirects"] is False
    assert call.kwargs["stream"] is True
    assert call.kwargs["headers"]["Connection"] == "close"
    # Not cosmetic: a compressed body would make the decoded length
    # incomparable with the declared one, and that comparison is the only
    # detector this lookup has for a body cut short without an exception.
    assert call.kwargs["headers"]["Accept-Encoding"] == "identity"
    # The lookup is bounded by exactly these two deadlines, so the constants
    # below are what the transport really waits for -- not a documentation
    # figure.
    assert call.kwargs["timeout"] == (
        GEOIP_CONNECT_TIMEOUT_SECONDS,
        GEOIP_READ_TIMEOUT_SECONDS,
    )
    response.raw.read.assert_called_once_with(65, decode_content=True)
    response.close.assert_called_once_with()
    assert session.trust_env is False
    assert session.mount.call_count == 2
    session.close.assert_called_once_with()


@pytest.mark.unit
def test_geoip_timeouts_outlast_the_proxy_filter_lease_hop():
    """Each deadline must exceed what the proxy filter may spend on the lease.

    fbref_proxy_filter bounds a lease at LEASE_UPSTREAM_CONNECT_TIMEOUT_SECONDS
    to connect upstream plus LEASE_PROVIDER_HEAD_TIMEOUT_SECONDS for the
    provider to answer with headers. A client deadline under that sum gives up
    while the filter is still willing to serve the lease, and the lookup is
    then filed as ``geo-ip-transport`` -- indistinguishable from an exit that
    never answered at all.  The sum is read from the filter itself, so the two
    sides cannot drift apart unnoticed.
    """
    from scripts.fbref_proxy.filter_proxy import (
        LEASE_PROVIDER_HEAD_TIMEOUT_SECONDS,
        LEASE_UPSTREAM_CONNECT_TIMEOUT_SECONDS,
    )

    lease_hop = (
        LEASE_UPSTREAM_CONNECT_TIMEOUT_SECONDS + LEASE_PROVIDER_HEAD_TIMEOUT_SECONDS
    )
    # Pinned at the threshold rather than the current value: the constants may
    # only move away from it, never back under it.
    assert GEOIP_CONNECT_TIMEOUT_SECONDS >= lease_hop
    assert GEOIP_READ_TIMEOUT_SECONDS >= lease_hop


def _install_pinned_geoip_database(monkeypatch, tmp_path, raw=b"pinned-geolite"):
    path = tmp_path / "GeoLite2-City.mmdb"
    path.write_bytes(raw)
    path.chmod(0o444)
    monkeypatch.setattr(
        camoufox_runtime, "FBREF_CAMOUFOX_GEOIP_DATABASE_PATH", path
    )
    monkeypatch.setattr(
        camoufox_runtime, "FBREF_CAMOUFOX_GEOIP_DATABASE_SIZE", len(raw)
    )
    monkeypatch.setattr(
        camoufox_runtime,
        "FBREF_CAMOUFOX_GEOIP_DATABASE_SHA256",
        hashlib.sha256(raw).hexdigest(),
    )
    monkeypatch.setattr(
        camoufox_runtime, "FBREF_CAMOUFOX_GEOIP_DATABASE_UID", path.stat().st_uid
    )
    monkeypatch.setattr(
        camoufox_runtime, "FBREF_CAMOUFOX_GEOIP_DATABASE_GID", path.stat().st_gid
    )
    monkeypatch.setenv(
        camoufox_runtime.FBREF_CAMOUFOX_GEOIP_DATABASE_ENV, str(path)
    )
    locale = SimpleNamespace(
        MMDB_FILE=Path("/untrusted/package-default.mmdb"),
        download_mmdb=MagicMock(),
    )
    monkeypatch.setitem(sys.modules, "camoufox.locale", locale)
    return path, locale


def test_geoip_database_is_attested_before_camoufox_path_is_selected(
    monkeypatch, tmp_path
):
    path, locale = _install_pinned_geoip_database(monkeypatch, tmp_path)
    upstream_download = locale.download_mmdb

    require_camoufox_geoip_database()

    assert locale.MMDB_FILE == path
    with pytest.raises(RuntimeError, match="runtime GeoLite download is disabled"):
        locale.download_mmdb()
    upstream_download.assert_not_called()


def test_geoip_database_rejects_changed_path_entry_after_fd_read(
    monkeypatch, tmp_path
):
    path, locale = _install_pinned_geoip_database(monkeypatch, tmp_path)
    replacement = tmp_path / "replacement.mmdb"
    replacement.write_bytes(path.read_bytes())
    replacement.chmod(0o444)
    real_stat = os.stat

    def changed_entry(candidate, *args, **kwargs):
        if Path(candidate) == path and kwargs.get("follow_symlinks") is False:
            return real_stat(replacement, *args, **kwargs)
        return real_stat(candidate, *args, **kwargs)

    monkeypatch.setattr(camoufox_runtime.os, "stat", changed_entry)

    with pytest.raises(RuntimeError, match="production GeoLite database"):
        require_camoufox_geoip_database()

    assert locale.MMDB_FILE == Path("/untrusted/package-default.mmdb")


@pytest.mark.parametrize(
    "mutation", ["env", "digest", "size", "mode", "hardlink", "symlink"]
)
def test_geoip_database_rejects_unreviewed_runtime_input_before_assignment(
    monkeypatch, tmp_path, mutation
):
    path, locale = _install_pinned_geoip_database(monkeypatch, tmp_path)
    if mutation == "env":
        monkeypatch.setenv(
            camoufox_runtime.FBREF_CAMOUFOX_GEOIP_DATABASE_ENV,
            str(path.with_name("other.mmdb")),
        )
    elif mutation == "digest":
        path.chmod(0o644)
        path.write_bytes(b"x" * path.stat().st_size)
        path.chmod(0o444)
    elif mutation == "size":
        path.chmod(0o644)
        path.write_bytes(path.read_bytes() + b"x")
        path.chmod(0o444)
    elif mutation == "mode":
        path.chmod(0o644)
    elif mutation == "hardlink":
        path.with_suffix(".linked").hardlink_to(path)
    else:
        target = path.with_suffix(".real")
        path.rename(target)
        path.symlink_to(target)

    with pytest.raises(RuntimeError, match="production GeoLite database"):
        require_camoufox_geoip_database()

    assert locale.MMDB_FILE == Path("/untrusted/package-default.mmdb")


def test_geoip_database_production_identity_is_immutable() -> None:
    assert str(camoufox_runtime.FBREF_CAMOUFOX_GEOIP_DATABASE_PATH) == (
        "/opt/airflow/secure/fbref-geoip/GeoLite2-City.mmdb"
    )
    assert camoufox_runtime.FBREF_CAMOUFOX_GEOIP_DATABASE_SIZE == 66_164_133
    assert camoufox_runtime.FBREF_CAMOUFOX_GEOIP_DATABASE_SHA256 == (
        "0772278c513e6ab3c65e9ae53d6861f137ab696f91eec763a2e6fe76befd83b2"
    )
    assert camoufox_runtime.FBREF_CAMOUFOX_GEOIP_DATABASE_MODE == 0o444
    assert camoufox_runtime.FBREF_CAMOUFOX_GEOIP_DATABASE_UID == 0
    assert camoufox_runtime.FBREF_CAMOUFOX_GEOIP_DATABASE_GID == 0


def test_geoip_database_failure_prevents_paid_lease_acquisition() -> None:
    database_check = MagicMock(side_effect=RuntimeError("unreviewed database"))
    proxy_provider = MagicMock(return_value={"server": "http://paid-proxy:8900"})
    resolver = MagicMock(return_value="203.0.113.9")
    transport = CamoufoxFbrefTransport(
        proxy_provider=proxy_provider,
        geoip_database_check=database_check,
        geoip_resolver=resolver,
    )

    with pytest.raises(RuntimeError, match="unreviewed database"):
        transport._start()

    database_check.assert_called_once_with()
    proxy_provider.assert_not_called()
    resolver.assert_not_called()
    assert transport.traffic_stats()["real_requests_count"] == 0


@pytest.mark.parametrize(
    ("status", "headers", "payload", "message"),
    [
        (302, {"location": "https://ipinfo.io/ip"}, b"", "non-200"),
        (200, {"content-length": "65"}, b"1.1.1.1", "oversized"),
        (200, {}, b"x" * 65, "oversized"),
        (200, {}, b"not-an-ip", "invalid"),
    ],
)
def test_geoip_resolver_fails_closed_after_its_only_attempt(
    monkeypatch, status, headers, payload, message
):
    import requests

    response = MagicMock(status_code=status, headers=headers)
    response.raw.read.return_value = payload
    session = MagicMock()
    session.get.return_value = response
    monkeypatch.setattr(requests, "Session", lambda: session)

    with pytest.raises(RuntimeError, match=message):
        resolve_geoip_without_redirects({
            "server": "http://fbref_proxy_filter:8900",
            "username": "lease",
            "password": "lease-token",
        })

    session.get.assert_called_once()
    response.close.assert_called_once_with()
    session.close.assert_called_once_with()


def test_geoip_admission_refuses_before_resolver_or_camoufox():
    resolver = MagicMock(return_value="203.0.113.9")
    transport = CamoufoxFbrefTransport(
        proxy={"server": "http://p:1"},
        max_network_requests=GEOIP_REQUEST_RESERVATION,
        geoip_resolver=resolver,
        geoip_database_check=lambda: None,
    )
    transport._network_requests_started = GEOIP_REQUEST_RESERVATION

    with pytest.raises(RuntimeError, match="geo-IP request admission"):
        transport._start()

    resolver.assert_not_called()
    stats = transport.traffic_stats()
    assert stats["real_requests_count"] == GEOIP_REQUEST_RESERVATION
    assert stats["request_budget_exhausted"] is True
    assert stats["budget_blocked_count"] == 1


def test_failed_geoip_attempt_still_spends_its_admitted_slot():
    resolver = MagicMock(side_effect=RuntimeError("lookup failed"))
    transport = CamoufoxFbrefTransport(
        proxy={"server": "http://p:1"},
        max_network_requests=2,
        geoip_resolver=resolver,
        geoip_database_check=lambda: None,
    )

    with pytest.raises(RuntimeError, match="lookup failed"):
        transport._start()

    resolver.assert_called_once()
    assert transport.traffic_stats()["real_requests_count"] == 1
    assert transport.traffic_stats()["budget_unobserved_bytes"] == (
        GEOIP_BYTE_RESERVATION_BYTES
    )


def test_public_fetch_never_retries_a_failed_geoip_or_acquires_new_lease():
    resolver = MagicMock(side_effect=RuntimeError("lookup failed"))
    provider = MagicMock(return_value={"server": "http://p:1"})
    transport = CamoufoxFbrefTransport(
        proxy_provider=provider,
        max_network_requests=20,
        max_network_bytes=20 * GEOIP_BYTE_RESERVATION_BYTES,
        geoip_resolver=resolver,
        geoip_database_check=lambda: None,
    )

    assert transport.fetch("https://fbref.com/en/") is None
    assert transport.fetch("https://fbref.com/en/") is None

    resolver.assert_called_once_with({"server": "http://p:1"})
    provider.assert_called_once_with()
    stats = transport.traffic_stats()
    assert stats["browser_start_attempts"] == 1
    assert stats["real_requests_count"] == 1
    assert stats["geoip_lookup_failed"] is True


def test_geoip_byte_admission_refuses_before_socket():
    resolver = MagicMock(return_value="203.0.113.9")
    transport = CamoufoxFbrefTransport(
        proxy={"server": "http://p:1"},
        max_network_requests=20,
        max_network_bytes=GEOIP_BYTE_RESERVATION_BYTES - 1,
        geoip_resolver=resolver,
        geoip_database_check=lambda: None,
    )

    with pytest.raises(RuntimeError, match="byte admission"):
        transport._start()

    resolver.assert_not_called()
    stats = transport.traffic_stats()
    assert stats["real_requests_count"] == 0
    assert stats["budget_unobserved_bytes"] == 0
    assert stats["byte_budget_exhausted"] is True
    assert stats["byte_budget_failure"] == "geoip_admission_exceeds_byte_cap"


def test_bounded_geoip_has_no_direct_fallback():
    resolver = MagicMock(return_value="203.0.113.9")
    transport = CamoufoxFbrefTransport(
        max_network_requests=20,
        geoip_resolver=resolver,
        geoip_database_check=lambda: None,
    )

    with pytest.raises(RuntimeError, match="paid lease proxy"):
        transport._start()

    resolver.assert_not_called()
    assert transport.traffic_stats()["real_requests_count"] == 0


def test_each_start_preadmits_geoip_and_disables_automatic_redirects(
    monkeypatch,
):
    page = MagicMock()
    page.evaluate.return_value = True
    context = MagicMock()
    context.new_page.return_value = page
    browser = MagicMock()
    browser.new_context.return_value = context
    camoufox = MagicMock()
    camoufox.return_value.__enter__.return_value = browser
    _install_camoufox_mocks(monkeypatch, camoufox)
    resolver = MagicMock(return_value="203.0.113.9")
    transport = CamoufoxFbrefTransport(
        proxy={
            "server": "http://fbref_proxy_filter:8900",
            "username": "lease",
            "password": "lease-token",
        },
        max_network_requests=10,
        geoip_resolver=resolver,
        geoip_database_check=lambda: None,
        preemptive_proxy_auth=True,
    )

    transport._start()
    transport._stop()
    transport._start()

    assert resolver.call_count == 2
    assert transport.traffic_stats()["real_requests_count"] == (
        2 * GEOIP_REQUEST_RESERVATION
    )
    assert transport.traffic_stats()["budget_unobserved_bytes"] == (
        2 * GEOIP_BYTE_RESERVATION_BYTES
    )
    assert camoufox.call_count == 2
    for call in camoufox.call_args_list:
        assert call.kwargs["geoip"] == "203.0.113.9"
        assert str(call.kwargs["executable_path"]) == (
            "/opt/fbref-camoufox/camoufox-bin"
        )
        assert call.kwargs["ff_version"] == 152
        assert call.kwargs["i_know_what_im_doing"] is True
        # The production launch passes no profile switch of its own.
        assert "block_webrtc" not in call.kwargs
        assert [addon.name for addon in call.kwargs["exclude_addons"]] == [
            "UBO"
        ]
        assert call.kwargs["firefox_user_prefs"] == (
            FIREFOX_METERED_NETWORK_PREFS
        )
    expected_proxy_authorization = "Basic " + base64.b64encode(
        b"lease:lease-token"
    ).decode("ascii")
    assert all(
        call.kwargs == {
            "service_workers": "block",
            "extra_http_headers": {
                "Proxy-Authorization": expected_proxy_authorization,
            },
        }
        for call in browser.new_context.call_args_list
    )
    assert "lease-token" not in repr(browser.new_context.call_args_list)
    context.add_init_script.assert_not_called()
    assert context.new_page.call_count == 2
    assert context.route.call_count == 2
    assert context.route_web_socket.call_count == 2
    assert context.on.call_count == 6
    page.on.assert_not_called()
    page.route_web_socket.assert_not_called()
    websocket = MagicMock()
    context.route_web_socket.call_args.args[1](websocket)
    websocket.close.assert_called_once_with(
        code=1008, reason="FBref websocket traffic is disabled"
    )


def test_managed_shell_is_counted_before_turnstile_iframe(monkeypatch):
    transport = CamoufoxFbrefTransport(geoip=False)
    transport.CF_SOLVE_TIMEOUT_S = 1
    transport.POLL_INTERVAL_S = 0
    transport._page = MagicMock()
    transport._page.evaluate.side_effect = [True, False]
    transport._page.frames = []
    transport._click_turnstile = MagicMock(return_value=False)
    clock = MagicMock(side_effect=[0, 0, 2])
    monkeypatch.setattr("scrapers.fbref.camoufox_fetch.time.time", clock)
    monkeypatch.setattr(
        "scrapers.fbref.camoufox_fetch.time.sleep", MagicMock()
    )

    assert transport._solve_current_page() is None
    assert transport._last_solve_failure == "cloudflare"
    assert transport.cf_challenge_attempts == 1
    assert transport.cf_challenges_failed == 1


def test_popup_and_subresource_share_context_admission(monkeypatch):
    monkeypatch.setenv("FBREF_CAMOUFOX_BLOCK_SCRIPTS", "0")
    page = MagicMock()
    page.evaluate.return_value = True
    context = MagicMock()
    context.new_page.return_value = page
    browser = MagicMock()
    browser.new_context.return_value = context
    camoufox = MagicMock()
    camoufox.return_value.__enter__.return_value = browser
    _install_camoufox_mocks(monkeypatch, camoufox)
    admission = (
        BROWSER_REQUEST_FIXED_OVERHEAD_BYTES
        + BROWSER_UNDECLARED_BODY_RESERVATION_BYTES
    )
    transport = CamoufoxFbrefTransport(
        proxy={
            "server": "http://fbref_proxy_filter:8900",
            "username": "lease",
            "password": "lease-token",
        },
        max_network_requests=3,
        max_network_bytes=(
            GEOIP_BYTE_RESERVATION_BYTES + (2 * admission) + 1000
        ),
        geoip_resolver=lambda _proxy: "203.0.113.9",
        geoip_database_check=lambda: None,
    )
    transport._start()
    route_handler = context.route.call_args.args[1]
    handlers = {
        call.args[0]: call.args[1]
        for call in context.on.call_args_list
    }

    popup = _Route(url="https://fbref.com/popup")
    popup.request.sizes.return_value = {
        "responseBodySize": 10,
        "responseHeadersSize": 20,
        "requestBodySize": 0,
        "requestHeadersSize": 30,
    }
    route_handler(popup)
    handlers["response"](_Response(popup.request, {"content-length": "10"}))
    handlers["requestfinished"](popup.request)

    popup_script = _Route(
        resource_type="script",
        url="https://fbref.com/popup.js",
    )
    popup_script.request.sizes.return_value = {
        "responseBodySize": 10,
        "responseHeadersSize": 20,
        "requestBodySize": 0,
        "requestHeadersSize": 30,
    }
    route_handler(popup_script)
    handlers["response"](
        _Response(popup_script.request, {"content-length": "10"})
    )
    handlers["requestfinished"](popup_script.request)

    beyond_profile = _Route(url="https://fbref.com/second-popup")
    route_handler(beyond_profile)
    websocket = MagicMock()
    context.route_web_socket.call_args.args[1](websocket)

    assert popup.continued == 1
    assert popup_script.continued == 1
    assert beyond_profile.continued == 0
    assert beyond_profile.aborted == 1
    stats = transport.traffic_stats()
    assert stats["real_requests_count"] == 4
    assert stats["completed_requests_count"] == 2
    assert stats["inflight_reserved_bytes"] == 0
    assert stats["network_policy_failed"] is True
    assert stats["network_policy_failure"] == "unexpected_websocket_handshake"
    assert stats["budget_unobserved_bytes"] == (
        GEOIP_BYTE_RESERVATION_BYTES + admission
    )
    websocket.close.assert_called_once_with(
        code=1008, reason="FBref websocket traffic is disabled"
    )


def test_first_request_beyond_profile_is_aborted_before_network():
    transport = CamoufoxFbrefTransport(
        max_network_requests=1,
        geoip_resolver=lambda _proxy: "203.0.113.9",
        geoip_database_check=lambda: None,
    )
    # One startup/geo-IP request was admitted before its socket was opened.
    transport._network_requests_started = GEOIP_REQUEST_RESERVATION
    route = _Route()

    transport._maybe_block(route)

    assert route.continued == 0
    assert route.aborted == 1
    assert transport.traffic_stats()["real_requests_count"] == 1
    assert transport.traffic_stats()["request_budget_exhausted"] is True


def test_blocked_native_redirect_does_not_rotate_proxy():
    transport = CamoufoxFbrefTransport(geoip=False)
    transport._page = MagicMock()
    transport._page.goto.side_effect = RuntimeError("NS_ERROR_REDIRECT_LOOP")
    transport._solve_current_page = MagicMock()  # type: ignore[method-assign]
    transport._restart = MagicMock()  # type: ignore[method-assign]

    assert transport.fetch("https://fbref.com/en/") is None

    transport._page.goto.assert_called_once()
    transport._solve_current_page.assert_not_called()
    transport._restart.assert_not_called()
    assert transport._last_solve_failure == "redirect_blocked"
    assert transport.traffic_stats()["redirect_blocked"] is True


def test_redirect_callback_with_generic_goto_error_does_not_rotate_proxy():
    transport = CamoufoxFbrefTransport(geoip=False)
    transport._page = MagicMock()

    def failed_goto(*_args, **_kwargs):
        transport._redirect_blocked = True
        raise RuntimeError("Target closed")

    transport._page.goto.side_effect = failed_goto
    transport._solve_current_page = MagicMock()  # type: ignore[method-assign]
    transport._restart = MagicMock()  # type: ignore[method-assign]

    assert transport.fetch("https://fbref.com/en/") is None

    transport._page.goto.assert_called_once()
    transport._solve_current_page.assert_not_called()
    transport._restart.assert_not_called()
    assert transport._last_solve_failure == "redirect_blocked"


@pytest.mark.unit
def test_one_safe_server_redirect_is_reissued_through_route_admission():
    admission = (
        BROWSER_REQUEST_FIXED_OVERHEAD_BYTES
        + BROWSER_UNDECLARED_BODY_RESERVATION_BYTES
    )
    transport = CamoufoxFbrefTransport(
        geoip=False,
        max_network_requests=2,
        max_network_bytes=2 * admission,
    )
    transport._page = MagicMock()
    seen_routes = []

    def goto(current_url, **_kwargs):
        route = _Route(url=current_url)
        route.request.is_navigation_request.return_value = True
        route.request.sizes.return_value = {
            "responseBodySize": 0,
            "responseHeadersSize": 300,
            "requestBodySize": 0,
            "requestHeadersSize": 200,
        }
        seen_routes.append(route)
        transport._maybe_block(route)
        if route.aborted:
            raise RuntimeError("NS_BINDING_ABORTED")
        if current_url == "https://fbref.com/en/":
            transport._on_response(
                _Response(
                    route.request,
                    {"content-length": "0", "location": "/en/redirected"},
                    status=302,
                )
            )
            route.request.failure = "NS_ERROR_REDIRECT_LOOP"
            transport._on_request_failed(route.request)
            raise RuntimeError("Target closed after redirect callback")
        transport._on_response(
            _Response(route.request, {"content-length": "0"}, status=200)
        )
        transport._on_request_finished(route.request)

    transport._page.goto.side_effect = goto

    transport._navigate_with_one_manual_redirect("https://fbref.com/en/")

    assert [call.args[0] for call in transport._page.goto.call_args_list] == [
        "https://fbref.com/en/",
        "https://fbref.com/en/redirected",
    ]
    assert all(route.continued == 1 for route in seen_routes)
    stats = transport.traffic_stats()
    assert stats["real_requests_count"] == 2
    assert stats["completed_requests_count"] == 1
    assert stats["network_policy_failed"] is False
    assert stats["request_budget_exhausted"] is False
    assert stats["redirect_blocked"] is False
    assert stats["browser_navigation_attempts"] == 2


@pytest.mark.unit
@pytest.mark.parametrize(
    "location",
    [
        "http://fbref.com/en/other",
        "https://evil.example/en/other",
        "https://user:secret@fbref.com/en/other",
        "https://fbref.com:444/en/other",
    ],
)
def test_unsafe_server_redirect_is_never_reissued(location):
    transport = CamoufoxFbrefTransport(max_network_requests=2)
    route = _Route()
    route.request.is_navigation_request.return_value = True
    transport._navigation_source_url = "https://fbref.com/en/"
    transport._maybe_block(route)

    transport._on_response(
        _Response(
            route.request,
            {"content-length": "0", "location": location},
            status=302,
        )
    )

    assert transport._pending_manual_redirect_url is None


@pytest.mark.unit
def test_unknown_redirect_status_is_never_reissued():
    transport = CamoufoxFbrefTransport(max_network_requests=2)
    route = _Route()
    route.request.is_navigation_request.return_value = True
    transport._navigation_source_url = "https://fbref.com/en/"
    transport._maybe_block(route)

    transport._on_response(
        _StatusFailsResponse(
            route.request,
            {"content-length": "0", "location": "/next"},
        )
    )

    assert transport._pending_manual_redirect_url is None


@pytest.mark.unit
def test_late_redirect_response_after_failure_is_not_a_routing_bypass():
    transport = CamoufoxFbrefTransport(max_network_requests=2)
    route = _Route()
    route.request.is_navigation_request.return_value = True
    route.request.failure = "NS_ERROR_REDIRECT_LOOP"
    route.request.sizes.return_value = {
        "responseBodySize": 0,
        "responseHeadersSize": 300,
        "requestBodySize": 0,
        "requestHeadersSize": 200,
    }
    route.request._impl_obj._guid = "request@late-redirect"
    transport._navigation_source_url = "https://fbref.com/en/"
    transport._maybe_block(route)
    transport._on_request_failed(route.request)

    rewrapped = MagicMock(resource_type="document", url=route.request.url)
    rewrapped._impl_obj._guid = "request@late-redirect"
    rewrapped.is_navigation_request.return_value = True
    transport._on_response(
        _Response(
            rewrapped,
            {"content-length": "0", "location": "/next"},
            status=302,
        )
    )

    stats = transport.traffic_stats()
    assert stats["network_policy_failed"] is False
    assert stats["real_requests_count"] == 1
    assert transport._pending_manual_redirect_url == "https://fbref.com/next"
    assert transport._settled_failed_request_urls == {}
    assert transport._settled_failed_ids_by_url == {}
    assert transport._settled_failed_request_guids == {}


@pytest.mark.unit
def test_manual_redirect_second_request_still_obeys_request_cap():
    transport = CamoufoxFbrefTransport(
        geoip=False,
        max_network_requests=1,
    )
    transport._page = MagicMock()
    seen_routes = []

    def goto(current_url, **_kwargs):
        route = _Route(url=current_url)
        route.request.is_navigation_request.return_value = True
        route.request.sizes.return_value = {
            "responseBodySize": 0,
            "responseHeadersSize": 300,
            "requestBodySize": 0,
            "requestHeadersSize": 200,
        }
        seen_routes.append(route)
        transport._maybe_block(route)
        if route.aborted:
            raise RuntimeError("NS_BINDING_ABORTED")
        transport._on_response(
            _Response(
                route.request,
                {"content-length": "0", "location": "/next"},
                status=302,
            )
        )
        route.request.failure = "NS_ERROR_REDIRECT_LOOP"
        transport._on_request_failed(route.request)
        raise RuntimeError("NS_ERROR_REDIRECT_LOOP")

    transport._page.goto.side_effect = goto

    with pytest.raises(RuntimeError, match="NS_BINDING_ABORTED"):
        transport._navigate_with_one_manual_redirect("https://fbref.com/en/")

    assert len(seen_routes) == 2
    assert seen_routes[0].continued == 1
    assert seen_routes[1].continued == 0
    assert seen_routes[1].aborted == 1
    stats = transport.traffic_stats()
    assert stats["real_requests_count"] == 1
    assert stats["request_budget_exhausted"] is True


def test_redirect_seen_while_solve_raises_never_rotates_proxy():
    transport = CamoufoxFbrefTransport(geoip=False)
    transport._page = MagicMock()

    def failed_solve():
        transport._redirect_blocked = True
        raise RuntimeError("Target closed after NS_ERROR_REDIRECT_LOOP")

    transport._solve_current_page = MagicMock(  # type: ignore[method-assign]
        side_effect=failed_solve
    )
    transport._restart = MagicMock()  # type: ignore[method-assign]

    assert transport.fetch("https://fbref.com/en/") is None

    transport._page.goto.assert_called_once()
    transport._solve_current_page.assert_called_once_with()
    transport._restart.assert_not_called()
    assert transport._last_solve_failure == "redirect_blocked"


def test_request_cap_inside_goto_rejects_partial_page_and_stops_browser():
    transport = CamoufoxFbrefTransport(
        geoip=False,
        max_network_requests=1,
    )
    transport._page = MagicMock()
    transport._cm = object()
    transport._network_requests_started = 1
    blocked = _Route(url="https://fbref.com/popup")
    transport._page.goto.side_effect = lambda *_args, **_kwargs: (
        transport._maybe_block(blocked)
    )
    transport._solve_current_page = MagicMock(  # type: ignore[method-assign]
        return_value="<html><table></table></html>"
    )
    transport._restart = MagicMock()  # type: ignore[method-assign]
    transport._stop = MagicMock()  # type: ignore[method-assign]

    assert transport.fetch("https://fbref.com/en/") is None

    assert blocked.continued == 0
    assert blocked.aborted == 1
    transport._solve_current_page.assert_not_called()
    transport._restart.assert_not_called()
    transport._stop.assert_called_once_with()


def test_byte_cap_during_solve_rejects_valid_partial_html_and_stops_browser():
    transport = CamoufoxFbrefTransport(
        geoip=False,
        max_network_bytes=2 * (
            BROWSER_REQUEST_FIXED_OVERHEAD_BYTES
            + BROWSER_UNDECLARED_BODY_RESERVATION_BYTES
        ),
    )
    transport._page = MagicMock()
    transport._cm = object()

    def solve_then_abort():
        transport._abort_session_for_byte_budget("test_during_solve")
        return "<html><table></table></html>"

    transport._solve_current_page = MagicMock(  # type: ignore[method-assign]
        side_effect=solve_then_abort
    )
    transport._restart = MagicMock()  # type: ignore[method-assign]
    transport._stop = MagicMock()  # type: ignore[method-assign]

    assert transport.fetch("https://fbref.com/en/") is None

    transport._page.goto.assert_called_once()
    transport._solve_current_page.assert_called_once_with()
    transport._restart.assert_not_called()
    transport._stop.assert_called_once_with()


@pytest.mark.parametrize("valid_page", [False, True])
def test_subresource_redirect_failure_never_rotates_proxy(valid_page):
    transport = CamoufoxFbrefTransport(geoip=False)
    transport._page = MagicMock()
    failed = MagicMock()
    failed.failure = "NS_ERROR_REDIRECT_LOOP"
    failed.sizes.return_value = {
        "responseBodySize": 0,
        "responseHeadersSize": 0,
        "requestBodySize": 0,
        "requestHeadersSize": 0,
    }
    transport._page.goto.side_effect = lambda *_args, **_kwargs: (
        transport._on_request_failed(failed)
    )
    html = "<html><table></table></html>" if valid_page else None
    transport._solve_current_page = MagicMock(  # type: ignore[method-assign]
        return_value=html
    )
    transport._restart = MagicMock()  # type: ignore[method-assign]

    assert transport.fetch("https://fbref.com/en/") is None

    transport._page.goto.assert_called_once()
    transport._solve_current_page.assert_not_called()
    transport._restart.assert_not_called()
    assert transport._last_solve_failure == "redirect_blocked"


def test_byte_budget_abort_never_closes_the_browser_from_a_callback():
    """Playwright's sync API deadlocks when the browser is torn down inside an
    event callback: the callback waits for the close, the close waits for the
    callback. The cap must only raise its flag there — closing is the fetch
    loop's job, back on the main thread."""
    transport = CamoufoxFbrefTransport(max_network_bytes=100)
    stopped = []
    transport._stop = lambda: stopped.append(True)  # type: ignore[method-assign]
    transport._cm = object()

    transport._abort_session_for_byte_budget("declared_content_length_exceeds_cap:999")

    assert stopped == []
    assert transport._byte_budget_exhausted is True
    assert transport.traffic_stats()["byte_budget_failure"] == (
        "declared_content_length_exceeds_cap:999"
    )


def test_fetch_closes_the_session_after_the_budget_aborted_it():
    transport = CamoufoxFbrefTransport(max_network_bytes=100)
    stopped = []
    transport._stop = lambda: stopped.append(True)  # type: ignore[method-assign]
    transport._cm = object()
    transport._page = MagicMock()
    transport._page.goto.side_effect = lambda *a, **k: (
        transport._abort_session_for_byte_budget("undeclared_body_exceeds_cap:1")
    )

    assert transport.fetch("https://fbref.com/en/") is None
    assert stopped == [True]


def test_a_wedged_navigation_is_killed_by_the_attempt_deadline(monkeypatch):
    """Playwright's nav timeout lives in its driver: when a stalled exit IP
    wedges the driver connection, goto never returns and its own timeout never
    fires. The attempt deadline kills the browser, which raises out of goto and
    puts the fetch back on the rotation path instead of hanging the wave."""
    timers = []

    class _Timer:
        def __init__(self, interval, function, args=()):
            self.interval = interval
            self.function = function
            self.args = args
            self.daemon = False
            self.cancelled = False
            timers.append(self)

        def start(self):
            # A wedged call is what the timer exists for: fire immediately.
            self.function(*self.args)

        def cancel(self):
            self.cancelled = True

    monkeypatch.setattr(
        "scrapers.fbref.camoufox_fetch.threading.Timer", _Timer
    )
    transport = CamoufoxFbrefTransport(proxy={"server": "http://p:1"})
    killed = []
    monkeypatch.setattr(
        transport, "_kill_browser_processes",
        lambda phase="start", timeout_s=None: killed.append(phase),
    )
    transport._page = MagicMock()
    transport._page.goto.side_effect = RuntimeError("Target closed")
    transport._restart = MagicMock()  # type: ignore[method-assign]

    assert transport.fetch("https://fbref.com/en/") is None
    assert killed and killed[0] == "navigation"
    assert timers[0].interval == transport.BROWSER_ATTEMPT_TIMEOUT_S
    assert transport._restart.call_count == transport.MAX_PROXY_ROTATIONS


def test_a_wedged_solve_is_killed_by_the_attempt_deadline(monkeypatch):
    """The solve loop checks its own deadline between polls — but a wedged
    evaluate() blocks before the check. The killed browser must surface as a
    failed attempt, not as an exception out of fetch."""
    transport = CamoufoxFbrefTransport(proxy={"server": "http://p:1"})
    transport.BROWSER_ATTEMPT_TIMEOUT_S = 0.01
    watchdog_fired = threading.Event()
    killed_phases = []

    def kill_browser(phase="start", timeout_s=None):
        killed_phases.append((phase, timeout_s))
        watchdog_fired.set()

    def wedged_solve():
        assert watchdog_fired.wait(1), "real watchdog Timer did not fire"
        watchdog_fired.clear()
        raise RuntimeError("Target closed")

    monkeypatch.setattr(transport, "_kill_browser_processes", kill_browser)
    transport._page = MagicMock()
    transport._solve_current_page = MagicMock(  # type: ignore[method-assign]
        side_effect=wedged_solve
    )
    transport._restart = MagicMock()  # type: ignore[method-assign]

    assert transport.fetch("https://fbref.com/en/") is None
    assert killed_phases == [
        ("challenge solve", transport.BROWSER_ATTEMPT_TIMEOUT_S)
    ] * (transport.MAX_PROXY_ROTATIONS + 1)
    assert transport._restart.call_count == transport.MAX_PROXY_ROTATIONS


def test_traffic_is_billed_once_per_bootstrap_not_once_per_target():
    """The counters are cumulative for the session. Charging the running totals
    made every later target of a wave pay again for the same browser traffic:
    one wave billed 140 requests for ~20 real ones and exhausted the run's
    budget on traffic that never crossed the proxy."""
    transport = CamoufoxFbrefTransport(proxy={"server": "http://p:1"})
    transport._bytes_total = 1_000_000
    transport._requests_count = 19
    transport._bytes_by_type["document"] = 700_000

    first = transport.traffic_delta()
    assert first["real_bytes_downloaded"] == 1_000_000
    assert first["real_requests_count"] == 19
    assert first["real_bytes_by_resource_type"]["document"] == 700_000

    # Nothing new crossed the wire: the next target must be charged nothing.
    second = transport.traffic_delta()
    assert second["real_bytes_downloaded"] == 0
    assert second["real_requests_count"] == 0
    assert second["real_bytes_by_resource_type"]["document"] == 0

    # A second solve is charged exactly its own cost.
    transport._bytes_total += 1_100_000
    transport._requests_count += 21
    third = transport.traffic_delta()
    assert third["real_bytes_downloaded"] == 1_100_000
    assert third["real_requests_count"] == 21


def test_traffic_delta_never_bills_a_falling_reservation_gauge_negative():
    transport = CamoufoxFbrefTransport(proxy={"server": "http://p:1"})
    transport._inflight_reserved_bytes = 1_000

    first = transport.traffic_delta()
    assert first["inflight_reserved_bytes"] == 1_000

    transport._inflight_reserved_bytes = 0
    second = transport.traffic_delta()
    assert second["inflight_reserved_bytes"] == 0
    assert second["budget_unobserved_bytes"] == 0
    assert second["budget_bytes_consumed"] == 0

    # The baseline follows the gauge down, so a later reservation is charged
    # normally instead of being hidden behind the old high-water mark.
    transport._inflight_reserved_bytes = 250
    third = transport.traffic_delta()
    assert third["inflight_reserved_bytes"] == 250
    assert third["budget_unobserved_bytes"] == 250


@pytest.mark.parametrize("status, resource, navigation, expected", [
    (101, "websocket", False, "unrouted_websocket_upgrade"),
    (200, "websocket", False, "unrouted_http_response"),
    (101, "document", False, "unrouted_http_response"),
    (101, "websocket", True, "unrouted_http_response"),
])
def test_unrouted_upgrade_is_distinct_but_still_blocked_and_charged(
    status, resource, navigation, expected, caplog
):
    transport = CamoufoxFbrefTransport(geoip=False, max_network_bytes=4096)
    request = MagicMock(resource_type=resource, url="wss://fbref.com/socket", redirected_from=None)
    request.is_navigation_request.return_value = navigation
    transport._on_response(_Response(request, {}, status=status))
    stats = transport.traffic_stats()
    assert stats["network_policy_failed"] is True
    assert stats["network_policy_failure"] == expected
    assert stats["unobserved_reserved_bytes"] == UNEXPECTED_BROWSER_NETWORK_RESERVATION_BYTES
    assert stats["real_requests_count"] == 1
    assert "redirected_from_source=False" in caplog.text


@pytest.mark.parametrize("upgrade_first", [False, True])
def test_upgrade_does_not_mask_another_network_policy_failure(upgrade_first):
    transport = CamoufoxFbrefTransport(geoip=False)
    reasons = ["unrouted_websocket_upgrade", "unrouted_http_completion"]
    if not upgrade_first:
        reasons.reverse()
    for reason in reasons:
        transport._latch_unexpected_network(reason)
    assert transport.traffic_stats()["network_policy_failure"] == "unrouted_http_completion"


def test_detached_upgrade_request_keeps_fatal_policy_latch():
    transport = CamoufoxFbrefTransport(geoip=False)
    request = MagicMock(resource_type="websocket", url="wss://fbref.com/socket")
    request.is_navigation_request.side_effect = RuntimeError("request detached")
    transport._on_response(_Response(request, {}, status=101))
    stats = transport.traffic_stats()
    assert stats["network_policy_failed"] is True
    assert stats["network_policy_failure"] == "unrouted_http_response"
    assert stats["unobserved_reserved_bytes"] == UNEXPECTED_BROWSER_NETWORK_RESERVATION_BYTES


def _stuck_challenge_page() -> MagicMock:
    """A warm-up page that stays on the Cloudflare interstitial."""

    page = MagicMock()
    page.title.return_value = "Just a moment..."
    page.url = "https://fbref.com/en/?challenge_secret=do-not-log"
    page.frames = [
        SimpleNamespace(
            url="https://challenges.cloudflare.com/cdn-cgi/challenge-platform/x"
                "?ray=do-not-log"
        )
    ]
    page.evaluate.return_value = False  # never a <table>
    page.content.return_value = (
        "<html><head><title>Just a moment...</title></head>"
        "<script>window._cf_chl_opt = {};</script></body></html>"
    )
    return page


def _warmup_verdicts(caplog):
    return [
        json.loads(record.getMessage().split("CAMOUFOX_WARMUP_VERDICT:", 1)[1])
        for record in caplog.records
        if "CAMOUFOX_WARMUP_VERDICT:" in record.getMessage()
    ]


@pytest.mark.unit
def test_warmup_verdict_describes_a_stuck_challenge_without_address_or_query(
    caplog,
):
    """One structured line per attempt says what "did not satisfy" cannot:
    a shell was seen, the title and hostnames, the WebSocket hosts and the
    lease exit as a hash plus country — never a path, query or address."""

    transport = CamoufoxFbrefTransport(geoip=False)
    transport._page = _stuck_challenge_page()
    transport._attempt_index = 1
    transport._exit_hash = "0123456789abcdef"
    transport._exit_country = "US"
    transport._attempt_websocket_hosts = {"challenges.cloudflare.com"}
    transport.CF_SOLVE_TIMEOUT_S = 0.3
    transport.POLL_INTERVAL_S = 0.05

    with caplog.at_level("INFO"):
        assert transport._solve_current_page() is None

    (verdict,) = _warmup_verdicts(caplog)
    assert verdict["attempt"] == 2
    assert verdict["verdict"] == "cloudflare"
    assert verdict["exit_hash"] == "0123456789abcdef"
    assert verdict["exit_country"] == "US"
    assert verdict["challenge_seen"] is True
    assert verdict["has_table"] is False
    assert verdict["clicks"] == 0
    assert verdict["title"] == "Just a moment..."
    assert verdict["host"] == "fbref.com"
    assert verdict["frame_hosts"] == ["challenges.cloudflare.com"]
    assert verdict["websocket_hosts"] == ["challenges.cloudflare.com"]
    assert verdict["cf_markers"] == ["just a moment", "cf_chl_opt"]
    assert verdict["solve_seconds"] < 2
    assert "do-not-log" not in caplog.text
    assert "challenge_secret" not in caplog.text


@pytest.mark.unit
def test_warmup_verdict_is_also_written_for_a_passed_challenge(caplog):
    transport = CamoufoxFbrefTransport(geoip=False)
    page = MagicMock()
    page.title.return_value = "FBref"
    page.url = "https://fbref.com/en/"
    page.frames = [SimpleNamespace(url="https://challenges.cloudflare.com/x")]
    page.evaluate.return_value = True
    page.content.return_value = "<html><body><table><tr><td>x</td></tr></table></body></html>"
    transport._page = page
    transport.CF_SOLVE_TIMEOUT_S = 0.3
    transport.POLL_INTERVAL_S = 0.05

    with caplog.at_level("INFO"):
        html = transport._solve_current_page()

    assert "<table>" in html
    (verdict,) = _warmup_verdicts(caplog)
    assert verdict["verdict"] == "passed"
    assert verdict["challenge_seen"] is True
    assert verdict["has_table"] is True
    assert verdict["cf_markers"] is None  # the DOM is only re-read on failure
    assert transport.cf_challenges_passed == 1
    assert "challenge" not in verdict  # only a refused challenge is described
    assert verdict["document_facts"] == []
    assert verdict["challenge_http"] == {}


_CHALLENGE_SHELL = {
    "cType": "managed",
    "cvId": "2968910087765920",
    "stageTitle": "Verifying you are human.\n\n  203.0.113.7",
    "errorText": "600010 | Ray 0123456789abcdef0123",
    "containers": [{"size": "invisible", "width": 0, "height": 0}],
    "userAgent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:152.0) Firefox/152.0",
    "webdriver": False,
    "timezone": "Europe/Tashkent",
    "cookieNames": ["__cf_bm", "cf_clearance", ""],
}


def _challenge_frame(host, path, box, *, checkbox=True, text="Verify you are human"):
    """One Cloudflare frame; ``box`` None is a widget that is not rendered."""

    def evaluate(script):
        if script is not camoufox_runtime._CHALLENGE_WIDGET_FACTS_JS:
            return None
        return {
            "checkbox": checkbox,
            "text": f"{text} 203.0.113.7 token-abcdefghijklmnop",
            "width": 65,
            "height": 65,
        }

    return SimpleNamespace(
        url=f"https://{host}/cdn-cgi/challenge-platform/{path}?ray=do-not-log",
        evaluate=evaluate,
        locator=lambda selector: SimpleNamespace(
            bounding_box=lambda: dict(box, x=10, y=20) if box else None
        ),
    )


def _interactive_challenge_page(shell=_CHALLENGE_SHELL):
    """A warm-up page whose Cloudflare widget is rendered, waiting for a click."""

    page = MagicMock()
    page.title.return_value = "Just a moment..."
    page.url = "https://fbref.com/en/?challenge_secret=do-not-log"
    page.frames = [
        SimpleNamespace(url="https://fbref.com/en/"),
        _challenge_frame(
            "challenges.cloudflare.com", "turnstile/if/ov2/rcv/secret-widget-token",
            {"width": 65, "height": 65},
        ),
        _challenge_frame("turnstile.cloudflare.com", "hidden/secret-hidden-token", None),
    ]
    page.evaluate.side_effect = lambda script, *args, **kwargs: (
        dict(shell)
        if script is camoufox_runtime._CHALLENGE_SHELL_FACTS_JS
        else False
    )
    page.content.return_value = (
        "<html><head><title>Just a moment...</title></head>"
        "<script>window._cf_chl_opt = {};</script></body></html>"
    )
    return page


@pytest.mark.unit
def test_warmup_verdict_tells_a_widget_waiting_for_a_click_from_a_refused_challenge(
    caplog,
):
    """The verdict of a stuck warm-up carries the Cloudflare facts that "did
    not satisfy" cannot: challenge type, a rendered widget with its checkbox,
    the stage heading, the error code and what the challenge flow answered —
    and never a path, query, address or challenge token."""

    transport = CamoufoxFbrefTransport(geoip=False)
    transport._page = _interactive_challenge_page()
    transport.CF_SOLVE_TIMEOUT_S = 0.3
    transport.POLL_INTERVAL_S = 0.05
    document = MagicMock(
        resource_type="document",
        url="https://fbref.com/en/?secret=query-do-not-log",
        redirected_from=None,
    )
    transport._note_challenge_response(
        document,
        _Response(
            document,
            {"cf-mitigated": "challenge", "server": "cloudflare",
             "cf-ray": "0123456789abcdef-TBS"},
            status=403,
        ),
    )
    flow = MagicMock(
        resource_type="xhr",
        url="https://fbref.com/cdn-cgi/challenge-platform/h/g/flow/ov1/secret-flow-token",
        redirected_from=None,
    )
    transport._note_challenge_response(flow, _Response(flow, {}, status=403))
    transport._note_challenge_response(flow, _Response(flow, {}, status=403))

    with caplog.at_level("INFO"):
        assert transport._solve_current_page() is None

    (verdict,) = _warmup_verdicts(caplog)
    assert verdict["verdict"] == "cloudflare"
    assert verdict["clicks"] == 3  # the rendered widget was clicked, to no effect
    assert verdict["document_facts"] == [
        {"status": 403, "host": "fbref.com", "cf_mitigated": "challenge",
         "server": "cloudflare", "colo": "TBS"}
    ]
    assert verdict["challenge_http"] == {"fbref.com:403": 2}
    challenge = verdict["challenge"]
    assert challenge["c_type"] == "managed"
    assert challenge["cv_id"] == 2968910087765920
    assert challenge["stage_title"] == "Verifying you are human. <ip>"
    assert challenge["error_code"] == "600010"
    assert challenge["error_text"] == "600010 | Ray <id>"
    assert challenge["containers"] == [{"size": "invisible", "box": [0, 0]}]
    assert challenge["ua_firefox"] == "152"
    assert challenge["webdriver"] is False
    assert challenge["timezone"] == "Europe/Tashkent"
    assert challenge["cookie_names"] == ["__cf_bm", "cf_clearance"]
    assert challenge["widgets"] == [
        {"host": "challenges.cloudflare.com", "rendered": True, "box": [65, 65],
         "checkbox": True, "text": "Verify you are human <ip> <id>", "size": [65, 65]},
        {"host": "turnstile.cloudflare.com", "rendered": False, "box": None,
         "checkbox": True, "text": "Verify you are human <ip> <id>", "size": [65, 65]},
    ]
    for secret in (
        "do-not-log", "secret", "203.0.113.7", "0123456789abcdef",
        "/cdn-cgi/", "turnstile/if", "rcv", "ov2", "flow",
    ):
        assert secret not in caplog.text


@pytest.mark.unit
def test_challenge_facts_stay_empty_when_the_page_stops_answering(caplog):
    """Diagnostics never turn a stuck challenge into another verdict: a page
    or frame that cannot be read yields empty facts and nothing else changes."""

    def detached(script):
        raise RuntimeError("Execution context was destroyed")

    transport = CamoufoxFbrefTransport(geoip=False)
    page = _stuck_challenge_page()
    page.evaluate.side_effect = detached
    page.frames = [
        SimpleNamespace(url="https://challenges.cloudflare.com/x", evaluate=detached),
        SimpleNamespace(
            url="https://challenges.cloudflare.com/x",
            evaluate=lambda script: {"checkbox": False, "text": "Success!"},
            locator=lambda selector: SimpleNamespace(bounding_box=lambda: detached(selector)),
        ),
    ]
    transport._page = page
    transport.CF_SOLVE_TIMEOUT_S = 0.3
    transport.POLL_INTERVAL_S = 0.05

    with caplog.at_level("INFO"):
        assert transport._solve_current_page() is None

    (verdict,) = _warmup_verdicts(caplog)
    assert verdict["verdict"] == "cloudflare"
    assert verdict["challenge"]["c_type"] is None
    assert verdict["challenge"]["error_code"] is None
    assert verdict["challenge"]["widgets"] == [
        {"host": "challenges.cloudflare.com", "rendered": False, "box": None,
         "checkbox": False, "text": "Success!", "size": None},
    ]
    assert transport.cf_challenges_failed == 1
    assert transport.traffic_stats()["network_policy_failed"] is False


@pytest.mark.unit
def test_solve_loop_stops_once_the_attempt_is_already_fatal(caplog):
    """A latched network-policy failure ends the attempt whatever the DOM
    shows next. The loop used to wait out the whole solve deadline on a
    session that fetch() was going to discard anyway."""

    transport = CamoufoxFbrefTransport(geoip=False)
    transport._page = _stuck_challenge_page()
    transport._latch_unexpected_network("unrouted_websocket_upgrade")
    transport.CF_SOLVE_TIMEOUT_S = 5.0
    transport.POLL_INTERVAL_S = 0.05

    started = time.monotonic()
    with caplog.at_level("INFO"):
        assert transport._solve_current_page() is None

    assert time.monotonic() - started < 2.0
    (verdict,) = _warmup_verdicts(caplog)
    assert verdict["verdict"] == "network_policy"
    assert verdict["polls"] == 1
    assert verdict["challenge_seen"] is False
    assert verdict["network_policy_failure"] == "unrouted_websocket_upgrade"
    # A fatal session is not a Cloudflare verdict and is not counted as one;
    # here the latch predates this solve, so no failure name is invented.
    assert transport._last_solve_failure is None
    assert transport.cf_challenges_failed == 0


@pytest.mark.unit
def test_websocket_diagnostics_keep_the_hostname_only(caplog):
    transport = CamoufoxFbrefTransport(geoip=False)
    request = MagicMock(
        resource_type="websocket",
        url="wss://challenges.cloudflare.com/cdn-cgi/challenge-platform/h"
            "?ray=do-not-log",
        redirected_from=None,
    )
    request.is_navigation_request.return_value = False

    with caplog.at_level("INFO"):
        transport._on_response(_Response(request, {}, status=101))

    assert transport._attempt_websocket_hosts == {"challenges.cloudflare.com"}
    assert "host=challenges.cloudflare.com" in caplog.text
    assert "do-not-log" not in caplog.text

    caplog.clear()
    disallowed = CamoufoxFbrefTransport(geoip=False)
    bad_request = MagicMock(
        resource_type="websocket",
        url="wss://fbref.com/socket?ray=do-not-log",
        redirected_from=None,
    )
    bad_request.is_navigation_request.return_value = False
    with caplog.at_level("ERROR"):
        disallowed._on_response(_Response(bad_request, {}, status=101))
    assert disallowed._attempt_websocket_hosts == {"fbref.com"}
    assert "host=fbref.com" in caplog.text
    assert "do-not-log" not in caplog.text

    routed = CamoufoxFbrefTransport(geoip=False)
    websocket = SimpleNamespace(
        url="wss://fbref.com/socket?token=do-not-log", close=MagicMock()
    )
    with caplog.at_level("ERROR"):
        routed._on_unexpected_websocket(websocket)
    assert routed._attempt_websocket_hosts == {"fbref.com"}
    assert "aborted the session (host=fbref.com)" in caplog.text
    assert "do-not-log" not in caplog.text


@pytest.mark.unit
def test_exit_and_hostname_helpers_never_expose_the_address():
    assert camoufox_runtime._exit_identity_hash("203.0.113.7") == (
        hashlib.sha256(b"203.0.113.7").hexdigest()[:16]
    )
    assert camoufox_runtime._exit_identity_hash("2001:0DB8:0:0:0:0:0:1") == (
        camoufox_runtime._exit_identity_hash("2001:db8::1")
    )
    assert camoufox_runtime._exit_identity_hash("not-an-address") is None
    assert camoufox_runtime._exit_identity_hash(None) is None
    # The pinned GeoLite file is absent in a unit environment: a lookup is
    # "unknown", never an error.
    assert camoufox_runtime._exit_country("203.0.113.7") is None
    assert camoufox_runtime._exit_country("") is None

    hostname = camoufox_runtime._diagnostic_hostname
    assert hostname("wss://Challenges.Cloudflare.com/x?q=do-not-log") == (
        "challenges.cloudflare.com"
    )
    assert hostname("https://user:pw@fbref.com/en/?x=do-not-log") == "fbref.com"
    assert hostname(None) is None
    assert hostname("http://[bad") is None
    assert hostname(MagicMock()) is None


@pytest.mark.unit
def test_remember_exit_keeps_a_hash_and_country_and_survives_a_broken_lookup(
    monkeypatch,
):
    transport = CamoufoxFbrefTransport(geoip=False)
    monkeypatch.setattr(
        camoufox_runtime, "_exit_country", lambda address: "DE"
    )
    transport._remember_exit("203.0.113.7")
    assert transport._exit_hash == hashlib.sha256(b"203.0.113.7").hexdigest()[:16]
    assert transport._exit_country == "DE"

    def broken_lookup(address):
        raise RuntimeError("geo database unreadable")

    monkeypatch.setattr(camoufox_runtime, "_exit_country", broken_lookup)
    transport._remember_exit("203.0.113.7")
    assert transport._exit_hash is None
    assert transport._exit_country is None


def _install_fake_geoip(monkeypatch, open_database):
    """A stand-in maxminddb module plus a clean module-level reader cache."""

    monkeypatch.setitem(sys.modules, "maxminddb", MagicMock(open_database=open_database))
    monkeypatch.setattr(camoufox_runtime, "_EXIT_COUNTRY_READER", None)
    monkeypatch.setattr(camoufox_runtime, "_EXIT_COUNTRY_CACHE", {})


@pytest.mark.unit
def test_exit_country_opens_the_pinned_file_once_and_reads_the_iso_code(
    monkeypatch,
):
    """The plain maxminddb reader takes no ``locales`` option (that belongs to
    geoip2): passing one raised TypeError, which the diagnostic swallowed and
    would have logged as "unknown" for the whole process."""

    reader = MagicMock()
    reader.get.side_effect = lambda ip: (
        {"country": {"iso_code": "DE"}} if ip == "203.0.113.7" else {}
    )
    open_database = MagicMock(return_value=reader)
    _install_fake_geoip(monkeypatch, open_database)

    assert camoufox_runtime._exit_country("203.0.113.7") == "DE"
    assert camoufox_runtime._exit_country("203.0.113.7") == "DE"  # cached
    assert camoufox_runtime._exit_country("203.0.113.8") is None
    open_database.assert_called_once_with(
        str(camoufox_runtime.FBREF_CAMOUFOX_GEOIP_DATABASE_PATH)
    )
    assert reader.get.call_count == 2


@pytest.mark.unit
def test_exit_country_does_not_remember_a_failed_lookup(monkeypatch):
    """An unreadable file is retried on the next attempt, not cached as
    "unknown" for the rest of the process."""

    reader = MagicMock()
    reader.get.return_value = {"country": {"iso_code": "US"}}
    open_database = MagicMock(
        side_effect=[FileNotFoundError("no database yet"), reader]
    )
    _install_fake_geoip(monkeypatch, open_database)

    assert camoufox_runtime._exit_country("203.0.113.7") is None
    assert camoufox_runtime._exit_country("203.0.113.7") == "US"
    assert open_database.call_count == 2


@pytest.mark.unit
def test_fetch_keeps_each_attempt_verdict_to_its_own_facts(caplog):
    """A rotation starts a new attempt: nothing of the previous attempt's
    solve diagnostics or traffic may leak into the next verdict line."""

    transport = CamoufoxFbrefTransport(geoip=False)
    transport.MAX_PROXY_ROTATIONS = 1
    transport.CF_SOLVE_TIMEOUT_S = 0.3
    transport.POLL_INTERVAL_S = 0.05
    transport._page = _stuck_challenge_page()
    # Traffic of an earlier attempt: fetch() must start its own snapshot.
    transport._network_requests_started = 12
    transport._bytes_total = 9_000
    navigations = []

    def navigate(url):
        navigations.append(url)
        if len(navigations) == 1:
            transport._network_requests_started += 2
            transport._bytes_total += 4_000
            return
        raise RuntimeError("Target closed")

    transport._navigate_with_one_manual_redirect = navigate  # type: ignore[method-assign]
    transport._restart = lambda: setattr(  # type: ignore[method-assign]
        transport, "_page", _stuck_challenge_page()
    )

    with caplog.at_level("INFO"):
        assert transport.fetch("https://fbref.com/en/") is None

    first, second = _warmup_verdicts(caplog)
    assert (first["verdict"], first["attempt"]) == ("cloudflare", 1)
    assert first["challenge_seen"] is True
    assert first["cf_markers"] == ["just a moment", "cf_chl_opt"]
    assert (first["attempt_requests"], first["attempt_bytes"]) == (2, 4_000)
    assert first["title"] == "Just a moment..."
    assert (second["verdict"], second["attempt"]) == ("goto_failed", 2)
    assert second["challenge_seen"] is None
    assert second["cf_markers"] is None
    assert second["solve_seconds"] is None
    assert (second["attempt_requests"], second["attempt_bytes"]) == (0, 0)
    assert second["title"] is None  # a failed navigation: the page is not asked
    assert "do-not-log" not in caplog.text


@pytest.mark.unit
def test_fetch_starts_a_new_traffic_snapshot_on_a_warm_page():
    """A fetch() that reuses the live page never calls _start(): its attempt
    deltas must not carry the traffic of an earlier attempt."""

    transport = CamoufoxFbrefTransport(geoip=False)
    transport._page = MagicMock()
    transport._attempt_baseline = (0, 0, 0, 0)  # stale, from an earlier attempt
    transport._network_requests_started = 7
    transport._bytes_total = 1_000
    transport._navigate_with_one_manual_redirect = MagicMock()  # type: ignore[method-assign]
    transport._solve_current_page = MagicMock(  # type: ignore[method-assign]
        return_value="<html><table></table></html>"
    )

    assert transport.fetch("https://fbref.com/en/") is not None
    assert transport._attempt_baseline == (7, 1_000, 0, 0)


@pytest.mark.unit
def test_fetch_names_a_redirect_loop_as_redirect_blocked(caplog):
    transport = CamoufoxFbrefTransport(geoip=False)
    transport._page = MagicMock()
    transport._navigate_with_one_manual_redirect = MagicMock(  # type: ignore[method-assign]
        side_effect=RuntimeError("NS_ERROR_REDIRECT_LOOP")
    )

    with caplog.at_level("INFO"):
        assert transport.fetch("https://fbref.com/en/") is None

    (verdict,) = _warmup_verdicts(caplog)
    assert verdict["verdict"] == "redirect_blocked"
    assert transport._last_solve_failure == "redirect_blocked"


@pytest.mark.unit
def test_a_fatal_latch_on_a_clean_page_is_not_counted_as_a_challenge(caplog):
    """No challenge shell was ever seen, so a session that turns fatal while a
    real page is read is neither a challenge attempt nor worth another poll."""

    transport = CamoufoxFbrefTransport(geoip=False)
    page = MagicMock()
    page.frames = [SimpleNamespace(url="https://fbref.com/en/")]
    page.evaluate.side_effect = [False, True, True]  # no shell, then a table

    def content_turns_fatal():
        transport._abort_session_for_byte_budget("test_while_reading")
        return "<html><body><table><tr><td>x</td></tr></table></body></html>"

    page.content.side_effect = content_turns_fatal
    transport._page = page
    transport.CF_SOLVE_TIMEOUT_S = 5.0
    transport.POLL_INTERVAL_S = 0.05

    started = time.monotonic()
    with caplog.at_level("INFO"):
        assert transport._solve_current_page() is None

    assert time.monotonic() - started < 2.0
    (verdict,) = _warmup_verdicts(caplog)
    assert (verdict["verdict"], verdict["polls"]) == ("network_policy", 1)
    assert verdict["challenge_seen"] is False
    assert transport.cf_challenge_attempts == 0
    assert transport.cf_challenges_failed == 0


@pytest.mark.unit
def test_solve_loop_stops_when_the_budget_fails_between_polls(caplog):
    transport = CamoufoxFbrefTransport(geoip=False)
    page = _stuck_challenge_page()
    transport._page = page
    transport.CF_SOLVE_TIMEOUT_S = 5.0
    transport.POLL_INTERVAL_S = 0.05

    def budget_fails(*_args, **_kwargs):
        transport._byte_budget_exhausted = True
        return False

    page.evaluate.side_effect = budget_fails

    started = time.monotonic()
    with caplog.at_level("INFO"):
        assert transport._solve_current_page() is None

    assert time.monotonic() - started < 2.0
    (verdict,) = _warmup_verdicts(caplog)
    assert verdict["verdict"] == "network_policy"
    assert verdict["polls"] == 2
    assert verdict["challenge_seen"] is True
    assert verdict["cf_markers"] == ["just a moment", "cf_chl_opt"]
    assert transport.cf_challenges_failed == 0


@pytest.mark.unit
def test_a_session_that_turns_fatal_while_the_page_is_read_is_not_a_pass(
    caplog,
):
    """``has_table`` was true when polled, but the policy latch fired while the
    DOM was read: the attempt is fatal, so it must not be logged or counted as
    a passed challenge."""

    transport = CamoufoxFbrefTransport(geoip=False)
    page = _stuck_challenge_page()
    page.evaluate.return_value = True

    def content_turns_fatal():
        transport._latch_unexpected_network("unrouted_websocket_upgrade")
        return "<html><body><table><tr><td>x</td></tr></table></body></html>"

    page.content.side_effect = content_turns_fatal
    transport._page = page
    transport.CF_SOLVE_TIMEOUT_S = 5.0
    transport.POLL_INTERVAL_S = 0.05

    with caplog.at_level("INFO"):
        assert transport._solve_current_page() is None

    (verdict,) = _warmup_verdicts(caplog)
    assert verdict["verdict"] == "network_policy"
    assert verdict["has_table"] is True
    assert transport.cf_challenges_passed == 0
    assert transport.cf_challenges_failed == 0
    assert transport._last_solve_failure == "network_policy"


@pytest.mark.unit
def test_document_statuses_are_noted_before_any_accounting_decision():
    transport = CamoufoxFbrefTransport(geoip=False)
    unrouted = MagicMock(
        resource_type="document", url="https://fbref.com/en/", redirected_from=None
    )
    unrouted.is_navigation_request.return_value = True
    # An unrouted document latches the policy; its status is still a fact of
    # the attempt.
    transport._on_response(_Response(unrouted, {}, status=403))
    assert transport._attempt_document_statuses == [403]
    assert transport.traffic_stats()["network_policy_failed"] is True

    other = CamoufoxFbrefTransport(geoip=False)
    asset = MagicMock(
        resource_type="xhr",
        url="https://challenges.cloudflare.com/cdn-cgi/challenge-platform/x",
        redirected_from=None,
    )
    other._on_response(_Response(asset, {}, status=200))
    assert other._attempt_document_statuses == []


@pytest.mark.unit
def test_document_facts_and_challenge_platform_statuses_are_noted_with_the_status():
    """The status of a document response is kept with its host and three
    Cloudflare headers; responses of the challenge flow are counted per host
    and status. A path or query is never kept."""

    transport = CamoufoxFbrefTransport(geoip=False)
    unrouted = MagicMock(
        resource_type="document",
        url="https://fbref.com/en/?secret=query-do-not-log",
        redirected_from=None,
    )
    unrouted.is_navigation_request.return_value = True
    transport._on_response(
        _Response(
            unrouted,
            {"cf-mitigated": "challenge", "server": "cloudflare",
             "cf-ray": "0123456789abcdef-TBS"},
            status=403,
        )
    )
    assert transport._attempt_document_statuses == [403]
    assert transport._attempt_document_facts == [
        {"status": 403, "host": "fbref.com", "cf_mitigated": "challenge",
         "server": "cloudflare", "colo": "TBS"}
    ]
    assert transport._attempt_challenge_http == {}

    other = CamoufoxFbrefTransport(geoip=False)
    asset = MagicMock(
        resource_type="xhr",
        url="https://challenges.cloudflare.com/cdn-cgi/challenge-platform/x?secret=do-not-log",
        redirected_from=None,
    )
    other._on_response(_Response(asset, {}, status=200))
    other._on_response(_Response(asset, {}, status=200))
    assert other._attempt_document_facts == []
    assert other._attempt_challenge_http == {"challenges.cloudflare.com:200": 2}


@pytest.mark.unit
def test_warmup_launch_profile_is_off_unless_the_env_names_a_known_one(monkeypatch):
    """Unset or empty is the production launch. A name must be on the
    allowlist and is refused at construction, before any lease or browser."""

    monkeypatch.delenv("FBREF_CAMOUFOX_WARMUP_PROFILE", raising=False)
    assert CamoufoxFbrefTransport(geoip=False)._launch_profiles == []
    monkeypatch.setenv("FBREF_CAMOUFOX_WARMUP_PROFILE", "  ")
    assert CamoufoxFbrefTransport(geoip=False)._launch_profiles == []
    monkeypatch.setenv("FBREF_CAMOUFOX_WARMUP_PROFILE", " webrtc,webrtc ")
    assert CamoufoxFbrefTransport(geoip=False)._launch_profiles == [
        "webrtc", "webrtc",
    ]
    monkeypatch.setenv("FBREF_CAMOUFOX_WARMUP_PROFILE", "webrtc,stealth")
    with pytest.raises(
        ValueError,
        match=r"unknown FBref Camoufox warm-up launch profile: 'stealth'",
    ):
        CamoufoxFbrefTransport(geoip=False)


_WEBRTC_LAUNCH_PREFS = {
    **FIREFOX_METERED_NETWORK_PREFS,
    "media.peerconnection.enabled": True,
    "media.peerconnection.ice.proxy_only": True,
    "media.peerconnection.ice.no_host": True,
    "media.peerconnection.ice.default_address_only": True,
    "media.peerconnection.ice.tcp": False,
    "media.peerconnection.ice.link_local": False,
}


@pytest.mark.unit
def test_webrtc_profile_restores_the_peer_connection_and_nothing_else():
    """Without a profile the launch is the production one. ``webrtc`` flips
    only the preference that removes RTCPeerConnection, adds the ICE guards
    and hands Camoufox its own WebRTC switch."""

    prefs, options = warmup_launch_preferences(True, None)
    assert prefs == FIREFOX_METERED_NETWORK_PREFS
    assert prefs is not FIREFOX_METERED_NETWORK_PREFS
    assert options == {}
    assert warmup_launch_preferences(False, None) == ({}, {})

    prefs, options = warmup_launch_preferences(True, "webrtc")
    assert options == {"block_webrtc": False}
    assert prefs == _WEBRTC_LAUNCH_PREFS
    with pytest.raises(
        ValueError,
        match=r"unknown FBref Camoufox warm-up launch profile: 'stealth'",
    ):
        warmup_launch_preferences(True, "stealth")


@pytest.mark.unit
def test_each_browser_start_launches_the_named_profile(monkeypatch):
    page = MagicMock()
    page.evaluate.return_value = True
    context = MagicMock()
    context.new_page.return_value = page
    browser = MagicMock()
    browser.new_context.return_value = context
    camoufox = MagicMock()
    camoufox.return_value.__enter__.return_value = browser
    _install_camoufox_mocks(monkeypatch, camoufox)
    monkeypatch.setenv("FBREF_CAMOUFOX_WARMUP_PROFILE", "webrtc")
    transport = CamoufoxFbrefTransport(
        proxy={
            "server": "http://fbref_proxy_filter:8900",
            "username": "lease",
            "password": "lease-token",
        },
        max_network_requests=10,
        geoip_resolver=lambda _proxy: "203.0.113.9",
        geoip_database_check=lambda: None,
        preemptive_proxy_auth=True,
    )

    transport._start()
    transport._stop()
    transport._start()

    assert camoufox.call_count == 2
    for call in camoufox.call_args_list:
        assert call.kwargs["block_webrtc"] is False
        assert call.kwargs["geoip"] == "203.0.113.9"
        assert call.kwargs["firefox_user_prefs"] == _WEBRTC_LAUNCH_PREFS
    assert transport._launch_profile_name == "webrtc"


@pytest.mark.unit
def test_each_browser_start_takes_the_next_profile_of_the_list(monkeypatch):
    page = MagicMock()
    page.evaluate.return_value = True
    context = MagicMock()
    context.new_page.return_value = page
    browser = MagicMock()
    browser.new_context.return_value = context
    camoufox = MagicMock()
    camoufox.return_value.__enter__.return_value = browser
    _install_camoufox_mocks(monkeypatch, camoufox)
    monkeypatch.setitem(
        camoufox_runtime.WARMUP_LAUNCH_PROFILES,
        "second",
        {"launch": {"block_webrtc": True}, "prefs": {}},
    )
    monkeypatch.setenv("FBREF_CAMOUFOX_WARMUP_PROFILE", "webrtc,second")
    transport = CamoufoxFbrefTransport(
        proxy={
            "server": "http://fbref_proxy_filter:8900",
            "username": "lease",
            "password": "lease-token",
        },
        max_network_requests=10,
        geoip_resolver=lambda _proxy: "203.0.113.9",
        geoip_database_check=lambda: None,
        preemptive_proxy_auth=True,
    )

    names = []
    for _ in range(3):
        transport._start()
        names.append(transport._launch_profile_name)
        transport._stop()

    assert names == ["webrtc", "second", "webrtc"]
    assert [call.kwargs.get("block_webrtc") for call in camoufox.call_args_list] == [
        False, True, False,
    ]


@pytest.mark.unit
@pytest.mark.parametrize(
    "value, expected",
    [
        ("success", "success"),
        ("non-interactive", "non-interactive"),
        ("Reload", "<s>"),
        ("ip:203.0.113.7", "<s>"),
        ("fe80::1", "<s>"),
        ("a.203.0.113.7", "<s>"),
        ("tok_abcdefghijklmn", "<s>"),
        ("8f1a2b3c4d5e6f70", "<s>"),
        ("x" * 25, "<s>"),
        ("/en/comps/9", "<s>"),
        (1734000000000, "<n>"),
        (3258168039, "<n>"),  # an address packed as an integer
        (9_999_999, 9_999_999),
        (600010, 600010),
        (None, None),
        (True, True),
        (["x", "y"], ["x"]),
        ([], []),
        (
            {"ok": 1, "Bad Key!": "v", "x": {"y": {"z": {"w": 1}}}},
            {"ok": 1, "<k>": "v", "x": {"y": {"z": "<...>"}}},
        ),
        (object(), "<s>"),
    ],
)
def test_challenge_reply_shape_keeps_keys_and_lowercase_words_only(value, expected):
    assert camoufox_runtime._diagnostic_shape(value) == expected


class _ChangingChallengePage:
    """A refused challenge whose widget leaves after the second poll."""

    url = "https://fbref.com/en/?challenge_secret=do-not-log"
    mouse = MagicMock()

    def __init__(self):
        self.polls = 0
        self.frame = _challenge_frame(
            "challenges.cloudflare.com",
            "turnstile/if/ov2/rcv/secret-widget-token",
            {"width": 65, "height": 65},
        )

    @property
    def frames(self):
        return [self.frame] if self.polls <= 2 else []

    def title(self):
        return "Just a moment..."

    def stage(self):
        return _CHALLENGE_SHELL["stageTitle"] if self.polls <= 2 else "One moment..."

    def evaluate(self, script, *args, **kwargs):
        if script is camoufox_runtime._CHALLENGE_SHELL_FACTS_JS:
            # The interstitial has dropped its options object by now.
            return {
                **_CHALLENGE_SHELL,
                "cType": None,
                "stageTitle": self.stage(),
                "optKeys": ["cType", "cvId", "cRay", "cFPWv"],
            }
        if script is camoufox_runtime._CHALLENGE_STAGE_FACTS_JS:
            return {
                "stage": self.stage(),
                "cType": "interactive" if self.polls <= 2 else None,
            }
        if script == "!!document.querySelector('table')":
            self.polls += 1
        return False

    def content(self):
        return (
            "<html><head><title>Just a moment...</title></head>"
            "<script>window._cf_chl_opt = {};</script></body></html>"
        )


def _finished_challenge_request(url, body, headers=None, status=200):
    """A finished request whose response body is already complete."""

    response = SimpleNamespace(
        headers=dict(headers or {}), status=status, text=lambda: body
    )
    return SimpleNamespace(url=url, response=lambda: response)


@pytest.mark.unit
def test_production_verdict_names_no_launch_profile_and_still_notes_the_wait(
    caplog, monkeypatch
):
    monkeypatch.delenv("FBREF_CAMOUFOX_WARMUP_PROFILE", raising=False)
    transport = CamoufoxFbrefTransport(geoip=False)
    transport._page = _stuck_challenge_page()
    transport.CF_SOLVE_TIMEOUT_S = 0.3
    transport.POLL_INTERVAL_S = 0.05

    with caplog.at_level("INFO"):
        assert transport._solve_current_page() is None

    (verdict,) = _warmup_verdicts(caplog)
    assert verdict["launch_profile"] is None
    assert verdict["challenge_timeline"] == [
        {"poll": 1, "stage": None, "c_type": None, "frames": [
            {"host": "challenges.cloudflare.com", "rendered": False, "box": None},
        ]},
    ]
    assert verdict["challenge"]["opt_keys"] is None
    assert verdict["challenge"]["replies"] == []
    assert verdict["challenge"]["issued_replies"] == 0


@pytest.mark.unit
def test_refused_challenge_verdict_tells_how_the_wait_went_and_what_the_site_replied(
    caplog, monkeypatch
):
    """The verdict of a stuck warm-up names the launch profile, each change of
    the interstitial (heading and Cloudflare frames by host and size), the keys
    of the challenge options and the shape of the site's own challenge replies:
    keys and lowercase words, never a path, query, address or token."""

    monkeypatch.setenv("FBREF_CAMOUFOX_WARMUP_PROFILE", "webrtc")
    transport = CamoufoxFbrefTransport(geoip=False)
    transport._page = _ChangingChallengePage()
    transport.CF_SOLVE_TIMEOUT_S = 0.3
    transport.POLL_INTERVAL_S = 0
    # What the first browser start records before it launches.
    transport._browser_start_attempts = 1
    assert transport._next_launch_profile() == "webrtc"
    reply = json.dumps({
        "status": "success",
        "ray": "8f1a2b3c4d5e6f70",
        "token": "abcDEF123-_",
        "nested": {"reload": True, "n": 1734000000000,
                   "path": "/en/comps/9/secret-path"},
        "list": [{"a": "b"}, {"c": "d"}],
    })
    html = "<html>secret body</html>"
    # Not the site's own challenge flow: never read, whatever their headers.
    for ignored in (
        "https://challenges.cloudflare.com/cdn-cgi/challenge-platform/h/g/flow/ov1/x",
        "https://fbref.com/en/comps/9/secret-page",
    ):
        transport._note_challenge_flow(
            _finished_challenge_request(ignored, reply, headers={"cf-chl-gen": "x"})
        )
    transport._note_challenge_flow(_finished_challenge_request(
        "https://fbref.com/cdn-cgi/challenge-platform/h/g/flow/ov1/0123456789abcdef/"
        "secret-flow-token",
        reply,
        headers={
            "cf-chl-gen": "secret-generation-value",
            "content-type": "text/plain; charset=UTF-8",
            "content-length": str(len(reply)),
            "set-cookie": "cf_chl_rc_i=secret-cookie; Path=/; Secure, "
                          "__cf_bm=secret-cookie-2; Path=/",
        },
    ))
    transport._note_challenge_flow(_finished_challenge_request(
        "https://fbref.com/cdn-cgi/challenge-platform/h/g/flow/ov1/second", html,
        headers={"location": "/cdn-cgi/challenge-platform/h/g/secret-target",
                 "content-length": str(len(html))},
    ))
    # Too large, then without a declared length: replies whose body is not read.
    transport._note_challenge_flow(_finished_challenge_request(
        "https://fbref.com/cdn-cgi/challenge-platform/h/g/flow/ov1/too-large", reply,
        headers={"content-length": "300000"},
    ))
    transport._note_challenge_flow(_finished_challenge_request(
        "https://fbref.com/cdn-cgi/challenge-platform/h/g/flow/ov1/chunked", reply,
        headers={"transfer-encoding": "chunked"},
    ))
    transport._note_challenge_flow(_finished_challenge_request(
        "https://fbref.com/cdn-cgi/challenge-platform/h/g/flow/ov1/fifth", reply,
        headers={"content-length": str(len(reply))},
    ))

    with caplog.at_level("INFO"):
        assert transport._solve_current_page() is None

    (verdict,) = _warmup_verdicts(caplog)
    assert verdict["verdict"] == "cloudflare"
    assert verdict["launch_profile"] == "webrtc"
    assert verdict["challenge_timeline"] == [
        {"poll": 1, "stage": "Verifying you are human. <ip>", "c_type": "interactive",
         "frames": [
             {"host": "challenges.cloudflare.com", "rendered": True, "box": [65, 65]},
         ]},
        {"poll": 3, "stage": "One moment...", "c_type": None, "frames": []},
    ]
    challenge = verdict["challenge"]
    assert challenge["stage_title"] == "One moment..."
    # Dropped from the page before the attempt ended: read from the timeline.
    assert challenge["c_type"] == "interactive"
    assert challenge["opt_keys"] == ["cType", "cvId", "cRay", "cFPWv"]
    shape = {
        "status": "success", "ray": "<s>", "token": "<s>",
        "nested": {"reload": True, "n": "<n>", "path": "<s>"},
        "list": [{"a": "b"}],
    }
    plain = {"issued": False, "redirects": False, "content_type": None,
             "set_cookie_names": []}
    # The fifth reply is over the cap of four and is not listed.
    assert challenge["replies"] == [
        {"status": 200, "shape": shape, "issued": True, "redirects": False,
         "content_type": "text/plain; charset=UTF-8",
         "set_cookie_names": ["__cf_bm", "cf_chl_rc_i"]},
        {"status": 200, "shape": {"non_json_chars": len(html)}, "issued": False,
         "redirects": True, "content_type": None, "set_cookie_names": []},
        {"status": 200, "shape": None, **plain},
        {"status": 200, "shape": None, **plain},
    ]
    assert challenge["issued_replies"] == 1
    for secret in (
        "do-not-log", "secret", "203.0.113.7", "0123456789abcdef",
        "8f1a2b3c4d5e6f70", "abcDEF123", "/cdn-cgi/", "turnstile/if",
        "rcv", "ov2", "flow", "comps", "1734000000000",
        "generation-value", "secret-cookie", "secret-target", "Path=/",
    ):
        assert secret not in caplog.text


@pytest.mark.unit
def test_a_challenge_reply_that_cannot_be_read_leaves_the_accounting_intact():
    """The reply note runs first in the finished-request handler: whatever it
    hits, the request is still accounted and an unrouted one still latches."""

    transport = CamoufoxFbrefTransport(max_network_requests=10)
    request = MagicMock(
        resource_type="xhr",
        url="https://fbref.com/cdn-cgi/challenge-platform/h/g/flow/ov1/x",
        redirected_from=None,
    )
    request.response.side_effect = RuntimeError(
        "Response body is not available after navigation"
    )

    transport._on_request_finished(request)

    stats = transport.traffic_stats()
    assert stats["network_policy_failed"] is True
    assert stats["network_policy_failure"] == "unrouted_http_completion"
    assert transport._attempt_challenge_replies == []


@pytest.mark.unit
def test_fetch_logs_a_verdict_when_a_start_fails_without_a_policy_failure(
    caplog,
):
    transport = CamoufoxFbrefTransport(geoip=False)
    transport.MAX_PROXY_ROTATIONS = 1
    transport._page = None

    def start():
        raise RuntimeError("launch timed out")

    transport._start = start  # type: ignore[method-assign]

    with caplog.at_level("INFO"):
        assert transport.fetch("https://fbref.com/en/") is None

    verdicts = _warmup_verdicts(caplog)
    assert [v["verdict"] for v in verdicts] == ["start_failed", "start_failed"]
    assert [v["attempt"] for v in verdicts] == [1, 2]
    assert verdicts[0]["title"] is None


@pytest.mark.unit
@pytest.mark.parametrize(
    "url, expected_host",
    [
        (
            "wss://challenges.cloudflare.com/cdn-cgi/challenge-platform/ws?token=secret-value",
            "challenges.cloudflare.com",
        ),
        (
            "https://challenges.cloudflare.com:443/cdn-cgi/challenge-platform/ws",
            "challenges.cloudflare.com",
        ),
        (
            "wss://turnstile.cloudflare.com/turnstile/ws",
            "turnstile.cloudflare.com",
        ),
    ],
)
def test_cloudflare_challenge_websocket_upgrade_is_admitted_and_charged(
    url, expected_host, caplog
):
    transport = CamoufoxFbrefTransport(
        geoip=False,
        max_network_bytes=16 * 1024 * 1024,
        max_network_requests=20,
    )
    req = MagicMock(resource_type="websocket", url=url, redirected_from=None)
    req.is_navigation_request.return_value = False

    with caplog.at_level("INFO"):
        transport._on_response(_Response(req, {}, status=101))
        # Later close/finish callbacks for the same upgrade must be absorbed.
        transport._on_request_finished(req)

    stats = transport.traffic_stats()
    assert stats["network_policy_failed"] is False
    assert stats["network_policy_failure"] is None
    assert stats["byte_budget_exhausted"] is False
    assert stats["request_budget_exhausted"] is False
    assert stats["cloudflare_challenge_websockets"] == 1
    assert stats["real_requests_count"] == 1
    assert stats["unobserved_reserved_bytes"] == UNEXPECTED_BROWSER_NETWORK_RESERVATION_BYTES
    assert transport._attempt_websocket_hosts == {expected_host}
    assert "secret-value" not in caplog.text


@pytest.mark.unit
def test_cloudflare_challenge_websocket_failure_callback_is_absorbed():
    transport = CamoufoxFbrefTransport(
        geoip=False,
        max_network_bytes=16 * 1024 * 1024,
        max_network_requests=20,
    )
    req = MagicMock(
        resource_type="websocket",
        url="wss://challenges.cloudflare.com/ws",
        redirected_from=None,
    )
    req.is_navigation_request.return_value = False
    req.failure.return_value = "NS_BINDING_ABORTED"

    transport._on_response(_Response(req, {}, status=101))
    transport._on_request_failed(req)

    stats = transport.traffic_stats()
    assert stats["network_policy_failed"] is False
    assert stats["cloudflare_challenge_websockets"] == 1


@pytest.mark.unit
@pytest.mark.parametrize(
    "url",
    [
        "wss://fbref.com/socket",
        "wss://evil.challenges.cloudflare.com/ws",
        "wss://challenges.cloudflare.com.evil.com/ws",
        "ws://challenges.cloudflare.com/ws",
        "http://challenges.cloudflare.com/ws",
        "wss://challenges.cloudflare.com:8443/ws",
        "wss://user:pass@challenges.cloudflare.com/ws",
        "wss://challenge\u017f.cloudflare.com/ws",
        "wss://turn\u017ftile.cloudflare.com/ws",
        "",
        None,
    ],
)
def test_cloudflare_challenge_websocket_rejects_disallowed_urls(url):
    transport = CamoufoxFbrefTransport(
        geoip=False,
        max_network_bytes=16 * 1024 * 1024,
        max_network_requests=20,
    )
    req = MagicMock(resource_type="websocket", url=url, redirected_from=None)
    req.is_navigation_request.return_value = False

    transport._on_response(_Response(req, {}, status=101))

    stats = transport.traffic_stats()
    assert stats["network_policy_failed"] is True
    assert stats["network_policy_failure"] == "unrouted_websocket_upgrade"
    assert stats["cloudflare_challenge_websockets"] == 0


@pytest.mark.unit
def test_cloudflare_challenge_websocket_rejects_redirected_or_detached_upgrade():
    transport = CamoufoxFbrefTransport(
        geoip=False,
        max_network_bytes=16 * 1024 * 1024,
        max_network_requests=20,
    )
    redirected = MagicMock(
        resource_type="websocket",
        url="wss://challenges.cloudflare.com/ws",
        redirected_from=MagicMock(),
    )
    redirected.is_navigation_request.return_value = False
    transport._on_response(_Response(redirected, {}, status=101))
    assert transport.traffic_stats()["network_policy_failed"] is True
    assert transport.traffic_stats()["network_policy_failure"] == "unrouted_websocket_upgrade"
    assert transport.traffic_stats()["cloudflare_challenge_websockets"] == 0

    class DetachedRedirectRequest:
        resource_type = "websocket"
        url = "wss://challenges.cloudflare.com/ws"

        def is_navigation_request(self):
            return False

        @property
        def redirected_from(self):
            raise RuntimeError("detached")

    transport2 = CamoufoxFbrefTransport(
        geoip=False,
        max_network_bytes=16 * 1024 * 1024,
        max_network_requests=20,
    )
    transport2._on_response(_Response(DetachedRedirectRequest(), {}, status=101))
    assert transport2.traffic_stats()["network_policy_failed"] is True
    assert transport2.traffic_stats()["network_policy_failure"] == "unrouted_websocket_upgrade"


@pytest.mark.unit
def test_cloudflare_challenge_websocket_pins_identity_against_duplicates_and_url_collisions():
    transport = CamoufoxFbrefTransport(
        geoip=False,
        max_network_bytes=16 * 1024 * 1024,
        max_network_requests=20,
    )
    admitted = MagicMock(
        resource_type="websocket",
        url="wss://challenges.cloudflare.com/ws",
        redirected_from=None,
    )
    admitted.is_navigation_request.return_value = False
    admitted._impl_obj = SimpleNamespace(_guid="request@cf-ws-1")

    # Duplicate 101 + duplicate finish/fail on the same admitted WS are absorbed once.
    transport._on_response(_Response(admitted, {}, status=101))
    transport._on_response(_Response(admitted, {}, status=101))
    transport._on_request_finished(admitted)
    transport._on_request_failed(admitted)
    transport._on_request_failed(admitted)

    stats = transport.traffic_stats()
    assert stats["network_policy_failed"] is False
    assert stats["cloudflare_challenge_websockets"] == 1
    assert stats["real_requests_count"] == 1
    assert stats["unobserved_reserved_bytes"] == UNEXPECTED_BROWSER_NETWORK_RESERVATION_BYTES

    # A different unrouted request to the exact same URL must NOT match the pinned WS.
    impostor = MagicMock(
        resource_type="websocket",
        url="wss://challenges.cloudflare.com/ws",
        redirected_from=None,
    )
    impostor._impl_obj = SimpleNamespace(_guid="request@cf-ws-2")
    impostor.failure.return_value = "NS_ERROR_ABORT"
    transport._on_request_failed(impostor)
    assert transport.traffic_stats()["network_policy_failed"] is True
    assert transport.traffic_stats()["network_policy_failure"] == "unrouted_http_failure"


@pytest.mark.unit
def test_cloudflare_challenge_websocket_simultaneous_request_and_byte_cap_counts_once():
    transport = CamoufoxFbrefTransport(
        geoip=False,
        max_network_bytes=4096,
        max_network_requests=1,
    )
    transport._network_requests_started = 1
    req = MagicMock(
        resource_type="websocket",
        url="wss://challenges.cloudflare.com/ws",
        redirected_from=None,
    )
    req.is_navigation_request.return_value = False
    transport._on_response(_Response(req, {}, status=101))
    stats = transport.traffic_stats()
    assert stats["request_budget_exhausted"] is True
    assert stats["byte_budget_exhausted"] is True
    assert stats["budget_blocked_count"] == 1
    assert stats["unobserved_reserved_bytes"] == UNEXPECTED_BROWSER_NETWORK_RESERVATION_BYTES


@pytest.mark.unit
def test_cloudflare_challenge_websocket_enforces_attempt_and_session_caps():
    from scrapers.fbref.camoufox_fetch import (
        MAX_CLOUDFLARE_CHALLENGE_WEBSOCKETS_PER_ATTEMPT,
        MAX_CLOUDFLARE_CHALLENGE_WEBSOCKETS_PER_SESSION,
    )

    transport = CamoufoxFbrefTransport(
        geoip=False,
        max_network_bytes=16 * 1024 * 1024,
        max_network_requests=20,
    )

    def send_cf_ws():
        req = MagicMock(
            resource_type="websocket",
            url="wss://challenges.cloudflare.com/ws",
            redirected_from=None,
        )
        req.is_navigation_request.return_value = False
        transport._on_response(_Response(req, {}, status=101))

    for _ in range(MAX_CLOUDFLARE_CHALLENGE_WEBSOCKETS_PER_ATTEMPT):
        send_cf_ws()
    assert transport.traffic_stats()["network_policy_failed"] is False

    # Exceeding per-attempt cap fails closed.
    send_cf_ws()
    assert transport.traffic_stats()["network_policy_failed"] is True
    assert transport.traffic_stats()["network_policy_failure"] == "unrouted_websocket_upgrade"

    # Fresh transport testing session-wide cap across multiple attempts.
    transport2 = CamoufoxFbrefTransport(
        geoip=False,
        max_network_bytes=16 * 1024 * 1024,
        max_network_requests=20,
    )
    for i in range(MAX_CLOUDFLARE_CHALLENGE_WEBSOCKETS_PER_SESSION):
        transport2._attempt_cloudflare_websockets = 0
        req = MagicMock(
            resource_type="websocket",
            url=f"wss://challenges.cloudflare.com/ws/{i}",
            redirected_from=None,
        )
        req.is_navigation_request.return_value = False
        transport2._on_response(_Response(req, {}, status=101))
    assert transport2.traffic_stats()["network_policy_failed"] is False

    transport2._attempt_cloudflare_websockets = 0
    over = MagicMock(
        resource_type="websocket",
        url="wss://challenges.cloudflare.com/ws/over",
        redirected_from=None,
    )
    over.is_navigation_request.return_value = False
    transport2._on_response(_Response(over, {}, status=101))
    assert transport2.traffic_stats()["network_policy_failed"] is True
    assert transport2.traffic_stats()["network_policy_failure"] == "unrouted_websocket_upgrade"


@pytest.mark.unit
def test_cloudflare_challenge_websocket_enforces_byte_and_request_budgets():
    # Byte cap too small to fit the conservative reservation.
    t_bytes = CamoufoxFbrefTransport(
        geoip=False,
        max_network_bytes=4096,
        max_network_requests=20,
    )
    req = MagicMock(
        resource_type="websocket",
        url="wss://challenges.cloudflare.com/ws",
        redirected_from=None,
    )
    req.is_navigation_request.return_value = False
    t_bytes._on_response(_Response(req, {}, status=101))
    b_stats = t_bytes.traffic_stats()
    assert b_stats["byte_budget_exhausted"] is True
    assert "cloudflare_websocket_budget_exceeded" in str(b_stats["byte_budget_failure"])
    assert b_stats["network_policy_failed"] is False
    assert b_stats["unobserved_reserved_bytes"] == UNEXPECTED_BROWSER_NETWORK_RESERVATION_BYTES

    # Request cap exhausted.
    t_reqs = CamoufoxFbrefTransport(
        geoip=False,
        max_network_bytes=16 * 1024 * 1024,
        max_network_requests=1,
    )
    t_reqs._network_requests_started = 1
    req2 = MagicMock(
        resource_type="websocket",
        url="wss://challenges.cloudflare.com/ws",
        redirected_from=None,
    )
    req2.is_navigation_request.return_value = False
    t_reqs._on_response(_Response(req2, {}, status=101))
    r_stats = t_reqs.traffic_stats()
    assert r_stats["request_budget_exhausted"] is True
    assert r_stats["network_policy_failed"] is False
    assert r_stats["real_requests_count"] == 2


@pytest.mark.unit
def test_cloudflare_challenge_websocket_does_not_admit_after_request_budget_exhausted():
    transport = CamoufoxFbrefTransport(
        geoip=False,
        max_network_bytes=16 * 1024 * 1024,
        max_network_requests=20,
    )
    transport._request_budget_exhausted = True
    req = MagicMock(
        resource_type="websocket",
        url="wss://challenges.cloudflare.com/ws",
        redirected_from=None,
    )
    req.is_navigation_request.return_value = False
    transport._on_response(_Response(req, {}, status=101))
    stats = transport.traffic_stats()
    assert stats["network_policy_failed"] is True
    assert stats["network_policy_failure"] == "unrouted_websocket_upgrade"
    assert stats["cloudflare_challenge_websockets"] == 0


@pytest.mark.unit
def test_max_proxy_rotations_bounds_attempts_without_inflating_class_ceiling():
    single = CamoufoxFbrefTransport(geoip=False, max_proxy_rotations=0)
    assert single.MAX_PROXY_ROTATIONS == 0

    single._page = MagicMock()
    single._navigate_with_one_manual_redirect = MagicMock()
    single._solve_current_page = MagicMock(return_value=None)
    single._last_solve_failure = "cloudflare"
    single._restart = MagicMock()

    assert single.fetch("https://fbref.com/en/") is None
    assert single._navigate_with_one_manual_redirect.call_count == 1
    assert single._restart.call_count == 0

    clamped = CamoufoxFbrefTransport(geoip=False, max_proxy_rotations=99)
    assert clamped.MAX_PROXY_ROTATIONS == CamoufoxFbrefTransport.MAX_PROXY_ROTATIONS

    for bad in (-1, True, False):
        with pytest.raises(ValueError, match="max_proxy_rotations"):
            CamoufoxFbrefTransport(geoip=False, max_proxy_rotations=bad)


# --------------------------------------------------------------------------- #
#  Profile ``native``: the session's own screen and a system click (#2842)   #
# --------------------------------------------------------------------------- #

_WIDGET_BOX = {"x": 192, "y": 304, "width": 896, "height": 68}


class _FakeXvfb:
    """An Xvfb started by the transport: fixed argv, reports ``:77``."""

    reports = True
    started: list = []

    def __init__(self, argv, **kwargs):
        self.argv = argv
        self.returncode = None
        type(self).started.append(self)
        if type(self).reports:
            os.write(kwargs["pass_fds"][0], b"77\n")

    def poll(self):
        return self.returncode

    def terminate(self):
        self.returncode = 0

    def wait(self, timeout=None):
        return self.returncode


class _SilentXvfb(_FakeXvfb):
    reports = False


def _native_transport(monkeypatch, *, xvfb=_FakeXvfb, camoufox=None):
    """A transport whose profile is ``native``, with Xvfb and Camoufox faked."""

    if camoufox is None:
        page = MagicMock()
        page.evaluate.return_value = True
        context = MagicMock()
        context.new_page.return_value = page
        browser = MagicMock()
        browser.new_context.return_value = context
        camoufox = MagicMock()
        camoufox.return_value.__enter__.return_value = browser
        _install_camoufox_mocks(monkeypatch, camoufox)
    xvfb.started = []
    monkeypatch.setattr(camoufox_runtime.shutil, "which", lambda name: "/usr/bin/Xvfb")
    monkeypatch.setattr(camoufox_runtime.subprocess, "Popen", xvfb)
    monkeypatch.setenv("FBREF_CAMOUFOX_WARMUP_PROFILE", "native")
    return CamoufoxFbrefTransport(
        proxy={
            "server": "http://fbref_proxy_filter:8900",
            "username": "lease",
            "password": "lease-token",
        },
        max_network_requests=10,
        geoip_resolver=lambda _proxy: "203.0.113.9",
        geoip_database_check=lambda: None,
        preemptive_proxy_auth=True,
    ), camoufox


def _install_x_mocks(monkeypatch, *, display_error=None):
    """python-xlib as the transport uses it: one display, recorded input."""

    display = MagicMock()
    display.close = MagicMock()
    factory = (
        MagicMock(side_effect=display_error)
        if display_error is not None else MagicMock(return_value=display)
    )
    fake_input = MagicMock()
    xtest = SimpleNamespace(fake_input=fake_input)
    modules = sys.modules
    constants = SimpleNamespace(MotionNotify=6, ButtonPress=4, ButtonRelease=5)
    display_module = SimpleNamespace(__name__="Xlib.display", Display=factory)
    ext_module = SimpleNamespace(__name__="Xlib.ext", xtest=xtest)
    # A stand-in for a package needs its name: ``from Xlib import display``
    # reads ``__name__`` when the attribute is missing.
    monkeypatch.setitem(modules, "Xlib", SimpleNamespace(
        __name__="Xlib", X=constants, display=display_module, ext=ext_module,
    ))
    monkeypatch.setitem(modules, "Xlib.display", display_module)
    monkeypatch.setitem(modules, "Xlib.ext", ext_module)
    monkeypatch.setitem(modules, "Xlib.ext.xtest", xtest)
    return factory, fake_input


def _fast_native_solve(monkeypatch, *, timeout=1.2):
    monkeypatch.setattr(camoufox_runtime, "NATIVE_WIDGET_SETTLE_S", 0.2)
    monkeypatch.setattr(camoufox_runtime, "NATIVE_SOLVE_TIMEOUT_S", timeout)
    for name in (
        "SYSTEM_CLICK_STEP_SLEEP_S", "SYSTEM_CLICK_APPROACH_SLEEP_S",
        "SYSTEM_CLICK_PRESS_SLEEP_S", "SYSTEM_CLICK_PAUSE_S",
    ):
        monkeypatch.setattr(camoufox_runtime, name, 0.0)


_TABLE_HTML = (
    "<html><head><title>FBref</title></head><body>"
    "<table><tr><td>x</td></tr></table></body></html>"
)
_SHELL_HTML = (
    "<html><head><title>Just a moment...</title></head>"
    "<script>window._cf_chl_opt = {};</script></body></html>"
)


class _NativeChallengePage:
    """The interstitial as the native solve reads it, scripted from Python.

    ``x`` is the recorded screen input, with the time of each event. Once it
    holds a button press the widget is gone. ``on_answer`` is what the site did
    with the click; it runs after ``answer_delay`` further reads of the table
    flag, so the solve waits for it. ``table`` then decides what the page
    shows. ``looks`` counts widget-box reads: the first ``spinner_looks`` see
    no widget; ``seen_at`` is when the widget's box was first returned.
    """

    def __init__(self, *, x=None, box=_WIDGET_BOX, origin=None, spinner_looks=2):
        self.x = x
        self.box = box
        self.origin = origin or {"x": 0, "y": 51, "scale": 1}
        self.spinner_looks = spinner_looks
        self.looks = 0
        self.seen_at = None
        self.table = False
        self.on_answer = None
        self.answer_delay = 0
        self.page = MagicMock()
        self.page.frames = [SimpleNamespace(url="https://fbref.com/en/")]
        self.page.title.return_value = "Just a moment..."
        self.page.url = "https://fbref.com/en/"
        self.page.content.side_effect = lambda: _TABLE_HTML if self.table else _SHELL_HTML
        self.page.evaluate.side_effect = self.evaluate

    def pressed(self):
        x = self.x
        return x is not None and any(call.args[1] == 4 for call in x.call_args_list)

    def evaluate(self, script, *args, **kwargs):
        if script == camoufox_runtime._TURNSTILE_WIDGET_BOX_JS:
            self.looks += 1
            if self.looks <= self.spinner_looks or self.pressed():
                return None
            if self.seen_at is None:
                self.seen_at = time.monotonic()
            return self.box
        if script == camoufox_runtime._VIEWPORT_SCREEN_ORIGIN_JS:
            return self.origin
        if script == "!!document.querySelector('table')":
            if self.pressed() and self.on_answer is not None:
                if self.answer_delay > 0:
                    self.answer_delay -= 1
                else:
                    self.on_answer, on_answer = None, self.on_answer
                    on_answer()
            return self.table
        return True


def _timed(fake_input):
    """The time of every screen event, next to the event itself."""

    times = []

    def record(*args, **kwargs):
        times.append((time.monotonic(), args[1]))

    fake_input.side_effect = record
    return times


def _main_frame_challenge(transport, page):
    """One answer of the main frame: 403, a challenge page again."""

    request = SimpleNamespace(
        resource_type="document",
        url="https://fbref.com/en/",
        redirected_from=None,
        is_navigation_request=lambda: True,
        frame=page.main_frame,
    )
    transport._note_document_status(
        request, _Response(request, {"cf-mitigated": "challenge"}, status=403),
    )
    return request


@pytest.mark.unit
def test_native_profile_adds_no_launch_option_and_no_preference():
    """``native`` changes where the browser is shown and how the checkbox is
    clicked, not the Firefox preferences nor Camoufox's options."""

    prefs, options = warmup_launch_preferences(True, "native")
    assert prefs == FIREFOX_METERED_NETWORK_PREFS
    assert prefs is not FIREFOX_METERED_NETWORK_PREFS
    assert options == {}
    assert camoufox_runtime.WARMUP_LAUNCH_PROFILES["native"]["screen"] == (
        camoufox_runtime.NATIVE_INPUT_SCREEN
    )


@pytest.mark.unit
def test_native_profile_starts_a_private_screen_and_hands_it_to_camoufox(monkeypatch):
    transport, camoufox = _native_transport(monkeypatch)

    transport._start()
    assert transport._launch_profile_name == "native"
    assert transport._native_screen.display == ":77"
    assert _FakeXvfb.started[0].returncode is None
    transport._stop()
    assert transport._native_screen is None
    assert _FakeXvfb.started[0].returncode == 0

    (call,) = camoufox.call_args_list
    assert call.kwargs["headless"] is False
    assert call.kwargs["virtual_display"] == ":77"
    assert call.kwargs["firefox_user_prefs"] == FIREFOX_METERED_NETWORK_PREFS
    assert "block_webrtc" not in call.kwargs
    (argv,) = [proc.argv for proc in _FakeXvfb.started]
    assert argv[0:2] == ["/usr/bin/Xvfb", "-displayfd"]
    assert "1920x1080x24" in argv
    assert "-shmem" not in argv
    assert "-nolisten" in argv and "tcp" in argv


@pytest.mark.unit
def test_each_browser_start_of_the_native_profile_gets_a_new_screen(monkeypatch):
    transport, _ = _native_transport(monkeypatch)

    transport._start()
    transport._stop()
    transport._start()
    transport._stop()

    assert len(_FakeXvfb.started) == 2
    assert [proc.returncode for proc in _FakeXvfb.started] == [0, 0]


@pytest.mark.unit
def test_a_browser_that_fails_to_launch_stops_its_screen(monkeypatch):
    page = MagicMock()
    context = MagicMock()
    context.new_page.side_effect = RuntimeError("no page")
    browser = MagicMock()
    browser.new_context.return_value = context
    camoufox = MagicMock()
    camoufox.return_value.__enter__.return_value = browser
    _install_camoufox_mocks(monkeypatch, camoufox)
    transport, _ = _native_transport(monkeypatch, camoufox=camoufox)

    with pytest.raises(RuntimeError, match="no page"):
        transport._start()

    assert transport._native_screen is None
    assert _FakeXvfb.started[0].returncode == 0


@pytest.mark.unit
def test_native_profile_fails_before_any_lease_without_xvfb(monkeypatch):
    transport, camoufox = _native_transport(monkeypatch)
    monkeypatch.setattr(camoufox_runtime.shutil, "which", lambda name: None)
    leases = MagicMock(return_value=None)
    transport._proxy_provider = leases

    with pytest.raises(RuntimeError, match="Xvfb is not installed"):
        transport._start()

    leases.assert_not_called()
    camoufox.assert_not_called()
    assert transport._native_screen is None


@pytest.mark.unit
def test_a_start_that_fails_after_the_screen_is_up_stops_the_screen(monkeypatch):
    """Whatever fails after the screen started — a lease, the geo-IP lookup —
    the screen goes with it, whether the start was a plain call or the
    context manager's ``__enter__``."""
    transport, camoufox = _native_transport(monkeypatch)
    transport._proxy_provider = MagicMock(side_effect=RuntimeError("lease refused"))

    with pytest.raises(RuntimeError, match="lease refused"):
        transport._start()
    assert transport._native_screen is None
    assert [proc.returncode for proc in _FakeXvfb.started] == [0]

    transport._proxy_provider = MagicMock(return_value=None)
    with pytest.raises(RuntimeError, match="credential is invalid"):
        transport.__enter__()
    assert transport._native_screen is None
    assert [proc.returncode for proc in _FakeXvfb.started] == [0, 0]

    # An interrupt is not an Exception: the screen goes all the same.
    transport._proxy_provider = MagicMock(side_effect=KeyboardInterrupt)
    with pytest.raises(KeyboardInterrupt):
        transport._start()
    assert transport._native_screen is None
    assert [proc.returncode for proc in _FakeXvfb.started] == [0, 0, 0]
    camoufox.assert_not_called()


class _OsWhoseReadFails:
    """The os module, except that reading the pipe is interrupted."""

    def __getattr__(self, name):
        return getattr(os, name)

    @staticmethod
    def read(_fd, _size):
        raise OSError("interrupted")


@pytest.mark.unit
@pytest.mark.parametrize("failing", ["select", "read"])
def test_a_xvfb_whose_display_number_cannot_be_read_is_stopped(monkeypatch, failing):
    transport, camoufox = _native_transport(monkeypatch)
    if failing == "select":
        monkeypatch.setattr(
            camoufox_runtime, "select",
            SimpleNamespace(select=MagicMock(side_effect=OSError("interrupted"))),
        )
    else:
        monkeypatch.setattr(camoufox_runtime, "os", _OsWhoseReadFails())
    transport._proxy_provider = MagicMock(return_value=None)

    with pytest.raises(OSError, match="interrupted"):
        transport._start()

    transport._proxy_provider.assert_not_called()
    camoufox.assert_not_called()
    assert _FakeXvfb.started[0].returncode == 0
    assert transport._native_screen is None


@pytest.mark.unit
def test_a_silent_xvfb_is_stopped_and_fails_the_start(monkeypatch):
    transport, camoufox = _native_transport(monkeypatch, xvfb=_SilentXvfb)
    monkeypatch.setattr(camoufox_runtime, "XVFB_START_TIMEOUT_S", 0.2)
    transport._proxy_provider = MagicMock(return_value=None)

    with pytest.raises(RuntimeError, match="did not report a display"):
        transport._start()

    transport._proxy_provider.assert_not_called()
    camoufox.assert_not_called()
    assert _SilentXvfb.started[0].returncode == 0
    assert transport._native_screen is None


@pytest.mark.unit
def test_the_widget_box_is_read_by_layout_and_only_once_it_is_there():
    """A spinner, a missing root or a navigating page is no widget; a box is
    four integers; anything unreadable is no widget."""

    def page_with(value):
        page = MagicMock()
        if isinstance(value, Exception):
            page.evaluate.side_effect = value
        else:
            page.evaluate.return_value = value
        return page

    transport = CamoufoxFbrefTransport(geoip=False)
    for value in (None, "x", 7, {"x": None}, {"width": "wide"}, RuntimeError("navigating")):
        transport._page = page_with(value)
        assert transport._turnstile_widget_geometry() is None
    transport._page = page_with({"x": "192.4", "y": 304, "width": 896, "height": 68.0})
    assert transport._turnstile_widget_geometry() == (192, 304, 896, 68)
    transport._page.evaluate.assert_called_once_with(camoufox_runtime._TURNSTILE_WIDGET_BOX_JS)


@pytest.mark.unit
def test_native_solve_waits_for_the_widget_to_settle_then_clicks_from_the_system(
    monkeypatch, caplog,
):
    """No click while the spinner is up or the box just appeared; then one
    pointer approach, a press and a release at the checkbox, in screen
    coordinates; Playwright's own mouse is never used."""

    factory, fake_input = _install_x_mocks(monkeypatch)
    _fast_native_solve(monkeypatch)
    # The site takes three more looks to answer the click, then the page is
    # the content.
    scripted = _NativeChallengePage(x=fake_input)
    scripted.on_answer = lambda: setattr(scripted, "table", True)
    scripted.answer_delay = 3
    transport = CamoufoxFbrefTransport(geoip=False)
    transport.POLL_INTERVAL_S = 0.05
    transport._native_screen = SimpleNamespace(display=":77")
    transport._page = scripted.page
    times = _timed(fake_input)

    with caplog.at_level("INFO"):
        html = transport._solve_current_page()

    assert "<table>" in html
    # The click came a full settle after the box first showed, and only once
    # the spinner was gone.
    (press,) = [at for at, event in times if event == 4]
    assert press - scripted.seen_at >= camoufox_runtime.NATIVE_WIDGET_SETTLE_S
    assert scripted.looks > scripted.spinner_looks + 1
    events = fake_input.call_args_list
    # Eleven pointer moves, then the press and the release of button 1.
    assert [call.args[1] for call in events] == [6] * 11 + [4, 5]
    assert [call.args[2] for call in events[11:]] == [1, 1]
    # The approach starts up and to the right of the checkbox, the last move
    # lands on it: the viewport point plus the 51 px of browser chrome.
    assert (events[0].kwargs["x"], events[0].kwargs["y"]) == (284, 439)
    assert (events[10].kwargs["x"], events[10].kwargs["y"]) == (214, 389)
    factory.assert_called_once_with(":77")
    factory.return_value.close.assert_called_once_with()
    scripted.page.mouse.click.assert_not_called()
    (verdict,) = _warmup_verdicts(caplog)
    assert verdict["verdict"] == "passed"
    assert verdict["clicks"] == 1
    assert verdict["click_input"] == "system"
    assert verdict["challenge_looped"] is False
    assert transport.cf_challenges_passed == 1


@pytest.mark.unit
def test_system_click_scales_the_viewport_through_the_inner_screen_origin(monkeypatch):
    factory, fake_input = _install_x_mocks(monkeypatch)
    _fast_native_solve(monkeypatch)
    scripted = _NativeChallengePage(
        x=fake_input, origin={"x": 10, "y": 20.5, "scale": 2},
    )
    transport = CamoufoxFbrefTransport(geoip=False)
    transport._native_screen = SimpleNamespace(display=":77")
    transport._page = scripted.page

    transport._system_click(214, 338)

    factory.assert_called_once_with(":77")
    last_motion = fake_input.call_args_list[10].kwargs
    # (10 + 214) * 2 and (20.5 + 338) * 2, rounded.
    assert (last_motion["x"], last_motion["y"]) == (448, 717)
    scripted.page.mouse.click.assert_not_called()


@pytest.mark.unit
def test_a_system_click_that_cannot_reach_the_display_is_no_click(monkeypatch, caplog):
    factory, fake_input = _install_x_mocks(
        monkeypatch, display_error=OSError("cannot open display"),
    )
    _fast_native_solve(monkeypatch)
    scripted = _NativeChallengePage(x=fake_input)
    transport = CamoufoxFbrefTransport(geoip=False)
    transport.POLL_INTERVAL_S = 0.05
    transport._native_screen = SimpleNamespace(display=":77")
    transport._page = scripted.page

    with caplog.at_level("INFO"):
        assert transport._solve_current_page() is None

    (verdict,) = _warmup_verdicts(caplog)
    assert verdict["verdict"] == "cloudflare"
    assert verdict["clicks"] == 0
    assert verdict["click_input"] == "system"
    assert "Camoufox system click failed: OSError" in caplog.text


@pytest.mark.unit
@pytest.mark.parametrize("failing_sync", [12, 13])
def test_a_click_that_fails_after_the_press_releases_the_button_once(
    monkeypatch, failing_sync,
):
    """The twelfth sync follows the press and the thirteenth the release. Whichever
    fails, the button ends released exactly once, the display is closed, and
    no click is counted."""
    factory, fake_input = _install_x_mocks(monkeypatch)
    display = factory.return_value
    syncs = [
        OSError("connection lost") if number == failing_sync else None
        for number in range(1, 14)
    ]

    def sync():
        value = syncs.pop(0)
        if isinstance(value, Exception):
            raise value

    display.sync.side_effect = sync
    _fast_native_solve(monkeypatch)
    monkeypatch.setattr(camoufox_runtime, "NATIVE_WIDGET_SETTLE_S", 0.0)
    scripted = _NativeChallengePage(x=fake_input, spinner_looks=0)
    transport = CamoufoxFbrefTransport(geoip=False)
    transport._native_screen = SimpleNamespace(display=":77")
    transport._page = scripted.page

    assert transport._click_turnstile_on_screen() is False  # first sighting
    assert transport._click_turnstile_on_screen() is False  # the failed click
    assert syncs == []

    # Every button event of the click: its code and its button.
    events = [
        (call.args[1], call.args[2])
        for call in fake_input.call_args_list if call.args[1] in (4, 5)
    ]
    assert events == [(4, 1), (5, 1)]
    display.close.assert_called_once_with()
    assert transport._native_widget_seen_at is None


@pytest.mark.unit
def test_a_widget_seen_on_an_earlier_page_does_not_count_as_settled(monkeypatch):
    """A solve that ends while the box is only being waited at leaves nothing
    to the next one: the box has to settle again on the new page."""
    factory, fake_input = _install_x_mocks(monkeypatch)
    monkeypatch.setattr(camoufox_runtime, "NATIVE_WIDGET_SETTLE_S", 0.5)
    monkeypatch.setattr(camoufox_runtime, "NATIVE_SOLVE_TIMEOUT_S", 0.3)
    for name in (
        "SYSTEM_CLICK_STEP_SLEEP_S", "SYSTEM_CLICK_APPROACH_SLEEP_S",
        "SYSTEM_CLICK_PRESS_SLEEP_S", "SYSTEM_CLICK_PAUSE_S",
    ):
        monkeypatch.setattr(camoufox_runtime, name, 0.0)
    scripted = _NativeChallengePage(x=fake_input, spinner_looks=0)
    transport = CamoufoxFbrefTransport(geoip=False)
    transport.POLL_INTERVAL_S = 0.05
    transport._native_screen = SimpleNamespace(display=":77")
    transport._page = scripted.page

    assert transport._solve_current_page() is None
    assert scripted.seen_at is not None
    # Longer than the settle, so a remembered sighting would be clicked at once.
    time.sleep(0.55)
    monkeypatch.setattr(camoufox_runtime, "NATIVE_SOLVE_TIMEOUT_S", 0.2)
    assert transport._solve_current_page() is None

    fake_input.assert_not_called()
    factory.assert_not_called()

    # The wait restarts, it does not jam: with time enough the box is clicked.
    monkeypatch.setattr(camoufox_runtime, "NATIVE_SOLVE_TIMEOUT_S", 1.5)
    assert transport._solve_current_page() is None
    presses = [call for call in fake_input.call_args_list if call.args[1] == 4]
    assert len(presses) == 1
    assert len(fake_input.call_args_list) == 13


@pytest.mark.unit
def test_the_loop_count_starts_over_with_every_fetch_attempt():
    transport = CamoufoxFbrefTransport(geoip=False, max_proxy_rotations=1)
    transport._page = MagicMock()
    transport._navigate_with_one_manual_redirect = MagicMock()
    transport._restart = MagicMock()
    transport._attempt_main_challenges = 5
    counts_at_solve = []

    def solve():
        counts_at_solve.append(transport._attempt_main_challenges)
        transport._attempt_main_challenges += 1
        if len(counts_at_solve) == 1:
            transport._last_solve_failure = "cloudflare"
            return None
        return "<html><body><table><tr><td>x</td></tr></table></body></html>"

    transport._solve_current_page = solve

    assert transport.fetch("https://fbref.com/en/") is not None
    assert counts_at_solve == [0, 0]


@pytest.mark.unit
def test_native_solve_leaves_a_spinner_that_never_becomes_a_widget_alone(monkeypatch, caplog):
    factory, fake_input = _install_x_mocks(monkeypatch)
    _fast_native_solve(monkeypatch)
    scripted = _NativeChallengePage(x=fake_input, spinner_looks=10_000)
    transport = CamoufoxFbrefTransport(geoip=False)
    transport.POLL_INTERVAL_S = 0.05
    transport._native_screen = SimpleNamespace(display=":77")
    transport._page = scripted.page

    with caplog.at_level("INFO"):
        assert transport._solve_current_page() is None

    fake_input.assert_not_called()
    factory.assert_not_called()
    (verdict,) = _warmup_verdicts(caplog)
    assert verdict["verdict"] == "cloudflare"
    assert verdict["clicks"] == 0
    assert verdict["challenge_looped"] is False


@pytest.mark.unit
def test_native_solve_stops_when_the_site_answers_the_click_with_another_challenge(
    monkeypatch, caplog,
):
    """The widget took the click and the main frame was answered 403 with a
    challenge page again: the attempt ends at once as a refused one, with one
    click, long before the native solve deadline."""

    factory, fake_input = _install_x_mocks(monkeypatch)
    _fast_native_solve(monkeypatch, timeout=6.0)
    scripted = _NativeChallengePage(x=fake_input)
    transport = CamoufoxFbrefTransport(geoip=False)
    transport.POLL_INTERVAL_S = 0.05
    transport._native_screen = SimpleNamespace(display=":77")
    transport._page = scripted.page
    # The page the warm-up opened is the first challenge.
    _main_frame_challenge(transport, scripted.page)
    # The site takes the click; two looks later the main frame is answered
    # with a challenge page again. Until then nothing is a loop.
    scripted.on_answer = lambda: _main_frame_challenge(transport, scripted.page)
    scripted.answer_delay = 2

    began = time.monotonic()
    with caplog.at_level("INFO"):
        assert transport._solve_current_page() is None
    assert time.monotonic() - began < 4.0
    assert len(fake_input.call_args_list) == 13  # one click, no second one

    (verdict,) = _warmup_verdicts(caplog)
    assert verdict["verdict"] == "cloudflare"
    assert verdict["clicks"] == 1
    assert verdict["click_input"] == "system"
    assert verdict["challenge_looped"] is True
    assert verdict["document_statuses"] == [403, 403]
    assert transport._last_solve_failure == "cloudflare"
    assert transport.cf_challenges_failed == 1
    assert transport._attempt_main_challenges == 2


@pytest.mark.unit
def test_only_the_main_frames_challenge_answers_are_counted():
    transport = CamoufoxFbrefTransport(geoip=False)
    transport._page = MagicMock()
    child = SimpleNamespace(
        resource_type="document",
        url="https://challenges.cloudflare.com/cdn-cgi/challenge-platform/x",
        redirected_from=None,
        is_navigation_request=lambda: True,
        frame=SimpleNamespace(url=""),
    )
    transport._note_document_status(
        child, _Response(child, {"cf-mitigated": "challenge"}, status=403),
    )
    assert transport._attempt_main_challenges == 0
    assert transport._attempt_document_statuses == [403]

    def main_frame(status, mitigated, navigation=True):
        request = SimpleNamespace(
            resource_type="document", url="https://fbref.com/en/", redirected_from=None,
            is_navigation_request=lambda: navigation, frame=transport._page.main_frame,
        )
        headers = {} if mitigated is None else {"cf-mitigated": mitigated}
        transport._note_document_status(request, _Response(request, headers, status=status))

    main_frame(403, "challenge", navigation=False)  # not the page itself
    main_frame(403, None)
    main_frame(503, "challenge")
    main_frame(200, "challenge")
    request = SimpleNamespace(  # the flow's own POST, refused
        resource_type="xhr", url="https://fbref.com/cdn-cgi/challenge-platform/x",
        redirected_from=None, is_navigation_request=lambda: True,
        frame=transport._page.main_frame,
    )
    transport._note_document_status(
        request, _Response(request, {"cf-mitigated": "challenge"}, status=403),
    )
    request = SimpleNamespace(  # a frame Playwright cannot name
        resource_type="document", url="https://fbref.com/en/", redirected_from=None,
        is_navigation_request=lambda: True, frame=None,
    )
    transport._note_document_status(
        request, _Response(request, {"cf-mitigated": "challenge"}, status=403),
    )
    assert transport._attempt_main_challenges == 0
    main_frame(403, "challenge")
    main_frame(403, "Challenge")
    assert transport._attempt_main_challenges == 2


@pytest.mark.unit
def test_the_production_solve_keeps_its_playwright_click_and_waits_out_a_loop(caplog):
    """Without the native profile nothing changes: the click is Playwright's,
    and a second challenge page after it does not end the attempt early."""

    transport = CamoufoxFbrefTransport(geoip=False)
    page = _interactive_challenge_page()
    transport._page = page
    transport.CF_SOLVE_TIMEOUT_S = 0.6
    transport.POLL_INTERVAL_S = 0.05
    transport._attempt_main_challenges = 1

    def answer_again(*_args, **_kwargs):
        if transport._attempt_main_challenges == 1:
            _main_frame_challenge(transport, page)

    page.mouse.click.side_effect = answer_again

    began = time.monotonic()
    with caplog.at_level("INFO"):
        assert transport._solve_current_page() is None
    assert time.monotonic() - began >= 0.6

    (verdict,) = _warmup_verdicts(caplog)
    assert verdict["verdict"] == "cloudflare"
    assert verdict["click_input"] == "playwright"
    assert verdict["challenge_looped"] is False
    assert verdict["clicks"] >= 1
    assert transport._attempt_main_challenges == 2
    assert transport._page_draining is False  # only the native solve drains


@pytest.mark.unit
def test_a_stuck_production_challenge_names_the_playwright_click_input(caplog):
    transport = CamoufoxFbrefTransport(geoip=False)
    transport._page = _stuck_challenge_page()
    transport.CF_SOLVE_TIMEOUT_S = 0.2
    transport.POLL_INTERVAL_S = 0.05

    with caplog.at_level("INFO"):
        assert transport._solve_current_page() is None

    (verdict,) = _warmup_verdicts(caplog)
    assert verdict["click_input"] == "playwright"
    assert verdict["challenge_looped"] is False


@pytest.mark.unit
def test_a_detected_loop_refuses_new_requests_and_waits_for_the_admitted_ones(monkeypatch):
    """Between the loop and the close nothing new may start, and what was
    admitted is left to finish: a download cut short leaves the paid lease's
    byte accounting uncertain."""
    factory, fake_input = _install_x_mocks(monkeypatch)
    _fast_native_solve(monkeypatch, timeout=6.0)
    scripted = _NativeChallengePage(x=fake_input)
    transport = CamoufoxFbrefTransport(geoip=False)
    transport.POLL_INTERVAL_S = 0.05
    transport._native_screen = SimpleNamespace(display=":77")
    transport._page = scripted.page
    _main_frame_challenge(transport, scripted.page)
    scripted.on_answer = lambda: _main_frame_challenge(transport, scripted.page)

    # Two admitted requests; Playwright reports them finished while the solve
    # waits on its cheap page call.
    transport._inflight_byte_reservations = {1: 4096, 2: 8192}
    probes = []

    def finish_admitted(script, *args, **kwargs):
        if script == "() => true":
            probes.append(len(transport._inflight_byte_reservations))
            transport._inflight_byte_reservations.popitem()
            return True
        return scripted.evaluate(script, *args, **kwargs)

    scripted.page.evaluate.side_effect = finish_admitted
    began = time.monotonic()
    assert transport._solve_current_page() is None

    assert time.monotonic() - began < 4.0
    assert probes == [2, 1]
    assert transport._inflight_byte_reservations == {}
    assert transport._page_draining is True

    route = MagicMock()
    route.request.resource_type = "document"
    route.request.url = "https://fbref.com/en/"
    transport._maybe_block(route)
    route.abort.assert_called_once_with()
    route.continue_.assert_not_called()


@pytest.mark.unit
def test_a_drain_gives_up_after_its_deadline(monkeypatch):
    transport = CamoufoxFbrefTransport(geoip=False)
    monkeypatch.setattr(camoufox_runtime, "PAGE_DRAIN_TIMEOUT_S", 0.2)
    transport._page = MagicMock()
    transport._inflight_byte_reservations = {1: 1}

    began = time.monotonic()
    transport._drain_page()

    assert time.monotonic() - began < 2.0
    assert transport._page_draining is True
    assert transport._page.evaluate.called


@pytest.mark.unit
def test_the_page_may_load_again_on_the_next_browser(monkeypatch):
    transport, _ = _native_transport(monkeypatch)
    transport._page_draining = True

    transport._start()
    assert transport._page_draining is False
    transport._page_draining = True
    transport._stop()
    assert transport._page_draining is False


@pytest.mark.unit
def test_a_native_solve_without_a_loop_never_drains_the_page(monkeypatch):
    factory, fake_input = _install_x_mocks(monkeypatch)
    _fast_native_solve(monkeypatch)
    scripted = _NativeChallengePage(x=fake_input)
    transport = CamoufoxFbrefTransport(geoip=False)
    transport.POLL_INTERVAL_S = 0.05
    transport._native_screen = SimpleNamespace(display=":77")
    transport._page = scripted.page
    _main_frame_challenge(transport, scripted.page)
    scripted.on_answer = lambda: _main_frame_challenge(transport, scripted.page)
    # The widget never appears: no click, no loop, so nothing to drain.
    scripted.spinner_looks = 10_000

    assert transport._solve_current_page() is None
    assert transport._page_draining is False
