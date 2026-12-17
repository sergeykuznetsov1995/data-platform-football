"""History slices sit between current reservations (#1958)."""

from datetime import datetime, timedelta, timezone

import pytest

from utils import fbref_current_windows as windows
from utils import fbref_pipeline_tasks as tasks


def test_history_schedule_has_three_half_past_slices():
    assert windows.CURRENT_SCHEDULE == "0 6,18 * * *"
    assert windows.HISTORY_SCHEDULE == "30 10,14,22 * * *"


@pytest.mark.parametrize(
    "hour,current_deadline,follows_reservation",
    [
        (10, "2026-10-09T17:45:00+00:00", True),
        (14, "2026-10-09T17:45:00+00:00", False),
        (22, "2026-10-10T05:45:00+00:00", True),
    ],
)
def test_history_slice_sits_outside_reservations_and_respects_margin(
    hour, current_deadline, follows_reservation
):
    start = datetime(2026, 10, 9, hour, 30, tzinfo=timezone.utc)
    assert windows.history_slice_window(start) == (start, start + timedelta(minutes=15))
    assert windows.history_slice_window(
        start, admission_minutes=windows.HISTORY_SLICE_WAVE_ADMISSION_MINUTES
    ) == (start, start + timedelta(minutes=45))
    reservations = list(windows.current_window_reservations(start))
    assert not any(begin <= start < end for begin, end in reservations)
    if follows_reservation:
        assert max(end for _, end in reservations if end <= start) == start
    verdict = tasks.guard_fbref_history_window(
        max_batches=1, shard_size=1, overhead_minutes=0, now=start
    )
    assert verdict["deadline"] == current_deadline


@pytest.mark.parametrize(
    "at", ["2026-10-09T04:30:00", "2026-10-09T10:29:59", "2026-10-09T10:45:00",
           "2026-10-09T14:29:59", "2026-10-09T14:45:00", "2026-10-09T18:00:00",
           "2026-10-09T22:29:59", "2026-10-09T22:45:00", "2026-10-09T22:30:00-02:00"]
)
def test_history_slice_window_is_closed_elsewhere(at):
    assert windows.history_slice_window(datetime.fromisoformat(at)) is None
