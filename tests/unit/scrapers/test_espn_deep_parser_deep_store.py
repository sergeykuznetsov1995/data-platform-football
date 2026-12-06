"""Unit tests for ESPN deep_parser type validation and deep_store lock FD safety."""

from __future__ import annotations

import fcntl
import os

import pytest

from scrapers.espn import deep_parser, deep_store
from scrapers.espn.parser_common import EspnParseError


@pytest.mark.unit
@pytest.mark.parametrize(
    "mutator",
    [
        lambda p: p["period"].update(number=True),
        lambda p: p["period"].update(number=1.5),
        lambda p: p["period"].update(number="1"),
        lambda p: p["type"].update(text=123),
        lambda p: p.update(text=["not-a-string"]),
        lambda p: p["clock"].update(displayValue=90),
    ],
)
def test_play_values_rejects_malformed_types_with_espn_parse_error(mutator) -> None:
    play = {
        "id": "101",
        "type": {"id": "1", "text": "Pass"},
        "text": "Completed pass",
        "period": {"number": 1},
        "clock": {"value": 60.0, "displayValue": "1'"},
        "participants": [],
    }
    mutator(play)
    with pytest.raises(EspnParseError):
        deep_parser.play_values(play, has_xg=False)


@pytest.mark.unit
def test_edition_lock_closes_descriptor_if_unlock_fails(tmp_path, monkeypatch) -> None:
    closed_fds: list[int] = []
    real_close = os.close

    def tracking_close(fd: int) -> None:
        closed_fds.append(fd)
        real_close(fd)

    real_flock = fcntl.flock

    def flaky_flock(fd: int, op: int) -> None:
        if op == fcntl.LOCK_UN:
            raise OSError("unlock boom")
        real_flock(fd, op)

    monkeypatch.setattr(os, "close", tracking_close)
    monkeypatch.setattr(fcntl, "flock", flaky_flock)

    with pytest.raises(OSError, match="unlock boom"):
        with deep_store.edition_lock("eng.1", 2026, tmp_path):
            pass
    assert len(closed_fds) == 1
