"""Unit tests for DriverFactory proxy option wiring and extension cleanup."""

from __future__ import annotations

import os
from unittest.mock import MagicMock, patch

import pytest

from scrapers.base.browser.driver_factory import BrowserConfig, DriverFactory


@pytest.mark.unit
class TestDriverFactoryProxy:
    def test_no_proxy_sets_no_proxy_server(self):
        factory = DriverFactory(BrowserConfig(proxy=None))
        with patch("selenium.webdriver.Chrome") as mock_chrome:
            factory._create_standard_driver()
            options = mock_chrome.call_args.kwargs["options"]
        assert "--no-proxy-server" in options.arguments
        assert factory.proxy_extension_path is None

    @pytest.mark.parametrize(
        ("proxy_url", "expected_arg"),
        [
            ("http://proxy.internal:8900", "--proxy-server=http://proxy.internal:8900"),
            ("socks5://proxy.internal:1080", "--proxy-server=socks5://proxy.internal:1080"),
        ],
    )
    def test_unauthenticated_proxy_sets_proxy_server_without_extension(
        self, proxy_url, expected_arg
    ):
        factory = DriverFactory(BrowserConfig(proxy=proxy_url))
        with patch("selenium.webdriver.Chrome") as mock_chrome:
            factory._create_standard_driver()
            options = mock_chrome.call_args.kwargs["options"]
        assert expected_arg in options.arguments
        assert factory.proxy_extension_path is None

    def test_standard_driver_cleans_proxy_extension_on_chrome_failure(self):
        factory = DriverFactory(
            BrowserConfig(proxy="http://user1:secretPass@proxy.internal:8900")
        )
        created_dirs = []

        def failing_chrome(options):
            assert factory.proxy_extension_path is not None
            created_dirs.append(os.path.dirname(factory.proxy_extension_path))
            assert os.path.exists(factory.proxy_extension_path)
            raise RuntimeError("selenium failed")

        with patch("selenium.webdriver.Chrome", side_effect=failing_chrome):
            with pytest.raises(RuntimeError, match="selenium failed"):
                factory._create_standard_driver()

        assert len(created_dirs) == 1
        assert not os.path.exists(created_dirs[0])
        assert factory.proxy_extension_path is None

    def test_cleanup_proxy_extension_is_idempotent(self):
        factory = DriverFactory(BrowserConfig())
        factory.cleanup_proxy_extension()
        mock_options = MagicMock()
        factory = DriverFactory(
            BrowserConfig(proxy="http://u:p@proxy.internal:8900")
        )
        factory._apply_proxy_options(mock_options)
        ext_path = factory.proxy_extension_path
        assert ext_path is not None and os.path.exists(ext_path)
        factory.cleanup_proxy_extension()
        assert not os.path.exists(os.path.dirname(ext_path))
        factory.cleanup_proxy_extension()
