"""Unit tests for ``scrapers/whoscored/runtime_limits.py``."""

from __future__ import annotations

import pytest

from scrapers.whoscored.runtime_limits import (
    SOURCE_POOL_SLOTS_DEFAULT,
    SOURCE_POOL_SLOTS_ENV,
    source_page_request_hard_ceiling_per_day,
    source_pool_slots,
)


@pytest.mark.unit
def test_source_pool_slots_accepts_canonical_values_and_default() -> None:
    assert source_pool_slots({}) == SOURCE_POOL_SLOTS_DEFAULT
    for valid in ("2", "3", "4"):
        assert source_pool_slots({SOURCE_POOL_SLOTS_ENV: valid}) == int(valid)


@pytest.mark.unit
@pytest.mark.parametrize(
    "invalid",
    [True, False, "", "1", "5", "02", "+2", " 2 ", "2.0", "abc"],
)
def test_source_pool_slots_rejects_bool_and_noncanonical_tokens(invalid) -> None:
    with pytest.raises(ValueError, match="WHOSCORED_SOURCE_POOL_SLOTS"):
        source_pool_slots({SOURCE_POOL_SLOTS_ENV: invalid})  # type: ignore[dict-item]


@pytest.mark.unit
def test_source_page_request_hard_ceiling_per_day_rejects_bool() -> None:
    assert source_page_request_hard_ceiling_per_day(2) == 2 * 30 * 60 * 24
    with pytest.raises(ValueError):
        source_page_request_hard_ceiling_per_day(True)  # type: ignore[arg-type]
