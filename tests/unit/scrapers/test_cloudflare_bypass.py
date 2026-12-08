"""Unit tests for scrapers.base.browser.cloudflare_bypass temp extension cleanup."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import pytest


@pytest.mark.unit
def test_cloudflare_bypass_close_and_del_clean_proxy_extension(tmp_path):
    from scrapers.base.browser import cloudflare_bypass as cb_mod

    if not cb_mod.SELENIUM_AVAILABLE:
        pytest.skip("selenium not installed")

    ext_dir = tmp_path / "chrome_proxy_test"
    ext_dir.mkdir()
    ext_zip = ext_dir / "proxy_auth.zip"
    ext_zip.write_bytes(b"zip")

    bypass = cb_mod.CloudflareBypass(proxy="http://user:pass@proxy.invalid:8080")
    factory = MagicMock()
    factory.proxy_extension_path = str(ext_zip)

    def _cleanup():
        if ext_dir.exists():
            import shutil
            shutil.rmtree(ext_dir)
        factory.proxy_extension_path = None

    factory.cleanup_proxy_extension.side_effect = _cleanup
    bypass._driver_factory = factory

    bypass.close()
    assert factory.cleanup_proxy_extension.call_count == 1
    assert not ext_dir.exists()

    # Verify __del__ also calls cleanup_proxy_extension when close() was skipped.
    factory.cleanup_proxy_extension.reset_mock()
    with patch.object(bypass, "_driver_factory", factory):
        bypass.__del__()
        assert factory.cleanup_proxy_extension.call_count == 1
