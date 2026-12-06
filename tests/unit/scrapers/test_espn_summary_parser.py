"""Unit tests for ESPN summary_parser numeric finiteness hardening."""

from __future__ import annotations

import pytest

from scrapers.espn import summary_parser


@pytest.mark.unit
@pytest.mark.parametrize("bad", [True, False, float("nan"), float("inf"), float("-inf"), "3.5"])
def test_summary_parser_optional_number_rejects_bool_and_non_finite(bad) -> None:
    with pytest.raises(summary_parser._SourceMalformed):
        summary_parser._optional_number(bad, "clock.value")


@pytest.mark.unit
def test_summary_parser_optional_number_accepts_finite_values_and_none() -> None:
    assert summary_parser._optional_number(None, "clock.value") is None
    assert summary_parser._optional_number(45, "clock.value") == 45.0
    assert summary_parser._optional_number(12.5, "fieldPositionX") == 12.5
