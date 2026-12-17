"""Shared UTC scheduling policy for current refresh and history admission.

Budgets stop new batches; they do not interrupt a running batch. Reservations
include observed completion/setup time, not a hard worst-case guarantee.
"""

from datetime import datetime, timedelta, timezone


CURRENT_WINDOW_HOURS_UTC = (6, 18)
CURRENT_SCHEDULE = "0 " + ",".join(map(str, CURRENT_WINDOW_HOURS_UTC)) + " * * *"
CURRENT_MAX_BATCHES = 20
CURRENT_WAVE_DEADLINE_SECONDS = 16200
SMALL_MAX_BATCHES = 9
SMALL_WAVE_DEADLINE_SECONDS = 10800
BOOTSTRAP_WAVE_DEADLINE_SECONDS = 19800
# Observed batch 64m14s + reconciliation 4m06s + DAG tail 12m41s + setup 3m33s.
# Round the observed 84m34s up to 90 minutes; overrides can exceed this.
CURRENT_RESERVATION_HEADROOM_SECONDS = 90 * 60


def current_window_profile(data_interval_end=None) -> dict[str, int]:
    """Select by interval END in UTC, independent of task start/logical date.

    Missing intervals (manual ingest) conservatively use the small profile.
    Naive datetimes are interpreted as UTC, never the worker's local timezone.
    """
    if data_interval_end is not None:
        end = data_interval_end
        if end.tzinfo is None:
            end = end.replace(tzinfo=timezone.utc)
        if end.astimezone(timezone.utc).hour == 12:
            return {
                "max_batches": CURRENT_MAX_BATCHES,
                "wave_deadline_seconds": CURRENT_WAVE_DEADLINE_SECONDS,
            }
    return {
        "max_batches": SMALL_MAX_BATCHES,
        "wave_deadline_seconds": SMALL_WAVE_DEADLINE_SECONDS,
    }


def current_window_reservations(now: datetime):
    """Yield previous/current/next day reservations, including midnight tails."""
    midnight = now.astimezone(timezone.utc).replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    for day in (-1, 0, 1):
        for hour in CURRENT_WINDOW_HOURS_UTC:
            start = midnight + timedelta(days=day, hours=hour)
            budget = current_window_profile(start)["wave_deadline_seconds"]
            yield start, start + timedelta(
                seconds=budget + CURRENT_RESERVATION_HEADROOM_SECONDS
            )


# History slices sit outside the 06:00 and 18:00 UTC current reservations
# (10:30-13:45, 14:30-17:45, 22:30-01:45 UTC; 195 min each), leaving a 15-min
# margin before 18:00 current and a 75-min margin before 03:00 UTC Iceberg
# maintenance. Run entry and lock acquisition are admitted for 15 minutes
# (:30-:45); already-running slices may re-admit live waves up to 45 minutes
# (:30-:15), leaving >= 20 min for the post-wave tail before each slice
# deadline. Batched slices run up to HISTORY_MAX_BATCHES live batches of up to
# HISTORY_MAX_SHARD_SIZE pages, bounded by measured batch duration (#1958).
HISTORY_SLICE_HOURS_UTC = (10, 14, 22)
HISTORY_SLICE_START_MINUTE = 30
HISTORY_SLICE_DURATION_MINUTES = 195
HISTORY_SLICE_ADMISSION_MINUTES = 15
HISTORY_SLICE_WAVE_ADMISSION_MINUTES = 45
HISTORY_SCHEDULE = (
    f"{HISTORY_SLICE_START_MINUTE} "
    + ",".join(map(str, HISTORY_SLICE_HOURS_UTC))
    + " * * *"
)
HISTORY_DEFAULT_SHARD_SIZE = 25
HISTORY_MAX_SHARD_SIZE = 25
HISTORY_MAX_BATCHES = 48
HISTORY_WAVE_DEADLINE_SECONDS = 160 * 60
HISTORY_PARSE_EVERY_N_BATCHES = 4
HISTORY_PARSE_GROUP_PAGES = 100
# History slices run one bounded recovery batch before live waves (if
# history_slice: break), draining up to one 4-page Trino write group within
# 10 min so recovery clears lane SLA debt without crowding the slice.
HISTORY_RECOVERY_SHARD_SIZE = 4
HISTORY_RECOVERY_DEADLINE_SECONDS = 10 * 60
# Raw recovery runs before every live wave; a parser-version bump turns the
# whole archive into its cohort (#2001: ~51k pages at ~100/h).  No new page is
# claimed past it (#2071), but an already started Trino batch write still
# finishes (6-14 min observed), so 25 min keeps the step within ~40 min.
RECOVERY_WAVE_DEADLINE_SECONDS = 25 * 60


def history_slice_window(
    now: datetime, *, admission_minutes: int = HISTORY_SLICE_ADMISSION_MINUTES
):
    """Return (start, admission_end) of the slice containing ``now``, else None.

    Naive datetimes are interpreted as UTC, never the worker's local timezone.
    """
    at = now if now.tzinfo is not None else now.replace(tzinfo=timezone.utc)
    at = at.astimezone(timezone.utc)
    for hour in HISTORY_SLICE_HOURS_UTC:
        start = at.replace(
            hour=hour, minute=HISTORY_SLICE_START_MINUTE, second=0, microsecond=0
        )
        end = start + timedelta(minutes=int(admission_minutes))
        if start <= at < end:
            return start, end
    return None
