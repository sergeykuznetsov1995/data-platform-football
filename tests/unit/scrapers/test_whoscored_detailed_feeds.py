"""Regression pin confirming retirement of the unused Detailed feed catalog."""

from __future__ import annotations

from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]


@pytest.mark.unit
def test_retired_detailed_feeds_catalog_is_absent() -> None:
    assert not (ROOT / "scrapers" / "whoscored" / "detailed_feeds.py").exists()
    assert not (ROOT / "docs" / "research" / "data" / "proxy_filter_ws.json").exists()
    assert not (ROOT / "docs" / "research" / "data" / "proxy_observe_ws.json").exists()
