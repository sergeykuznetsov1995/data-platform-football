"""Regression tests for CamoufoxFbrefTransport runtime home teardown."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import MagicMock

import pytest

from scrapers.fbref.camoufox_fetch import CamoufoxFbrefTransport


pytestmark = pytest.mark.unit


def test_stop_cleans_runtime_home_when_camoufox_exit_raises(tmp_path, monkeypatch):
    transport = CamoufoxFbrefTransport(headless="virtual", geoip=False)
    monkeypatch.setattr(transport, "_kill_browser_processes", MagicMock())
    transport._new_browser_environment()
    home_dir = Path(transport._browser_runtime_home.name)
    assert home_dir.is_dir()

    cm = MagicMock()
    cm.__exit__.side_effect = RuntimeError("browser teardown failed")
    transport._cm = cm
    transport._browser = object()
    transport._context = object()
    transport._page = object()

    with pytest.raises(RuntimeError, match="browser teardown failed"):
        transport._stop()

    assert transport._cm is cm
    assert transport._browser is None
    assert transport._context is None
    assert transport._page is None
    assert transport._browser_runtime_home is None
    assert not home_dir.exists()
