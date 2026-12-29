import fcntl
import json
import stat
from datetime import datetime, timedelta, timezone

import pytest

from scrapers.fotmob.turnstile_pass import (
    DEFAULT_STATE_PATH,
    EXPIRY_MARGIN_SECONDS,
    FAILURE_BACKOFF_SECONDS,
    STATE_PATH_ENV,
    _PLAIN_CHROMIUM_ARGS,
    TurnstilePassProvider,
    TurnstileSolveError,
    is_turnstile_rejection,
    parse_meminfo_available,
    pass_from_cookie,
    solve_with_chromium,
)


# The CDN edge's whole answer to a request without a valid pass (2026-12-15).
REJECTION = b'{"code":"TURNSTILE_SILENT"}'
DAY = 24 * 3600
# 2026-12-15 15:19 UTC, when the site issued its first pass to the contour.
FIRST_ISSUED_UNIX = 1797347940
MEMINFO = """MemTotal:       65838608 kB
MemFree:         2993688 kB
MemAvailable:   34968804 kB
Buffers:         1669152 kB
"""


class Clock:
    def __init__(self, now=None):
        self.now = now or datetime.now(timezone.utc)

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += timedelta(seconds=seconds)


def issued_pass(serial="a", issued=None, widget="s"):
    """A pass in the shape the site issued on 2026-12-15, with made-up secrets."""
    issued = issued or datetime.now(timezone.utc) - timedelta(minutes=1)
    value = f"3.{int(issued.timestamp())}.{widget}.{serial * 16}.{'ab' * 31}{serial}"
    return pass_from_cookie(value)


class Solver:
    """Hands out passes in order, the last one repeating; counts its runs."""

    def __init__(self, *outcomes):
        self.outcomes = list(outcomes)
        self.calls = 0

    def __call__(self, *, cancel_check=None):
        self.calls += 1
        if cancel_check is not None and cancel_check():
            raise TurnstileSolveError("cancelled")
        outcome = self.outcomes.pop(0) if len(self.outcomes) > 1 else self.outcomes[0]
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


def test_cookie_carries_the_web_client_s_validity():
    # ``3.<issued unix time>.<g|s>.<id>.<signature>``, as the web client reads it.
    signature = "." + "0" * 64
    week = pass_from_cookie(f"3.{FIRST_ISSUED_UNIX}.s.abcdefghijklmnop{signature}")
    day = pass_from_cookie(f"3.{FIRST_ISSUED_UNIX}.g.abcdefghijklmnop{signature}")
    assert week.issued_at == datetime(2026, 12, 15, 15, 19, tzinfo=timezone.utc)
    assert (week.widget, week.expires_at - week.issued_at) == ("s", timedelta(days=7))
    assert (day.widget, day.expires_at - day.issued_at) == ("g", timedelta(days=1))
    assert week.cookie_header == (
        "turnstile_verified=3." + str(FIRST_ISSUED_UNIX) + ".s.abcdefghijklmnop" + signature
    )
    # The browser's own expiry of the cookie wins when it is earlier.
    shorter = pass_from_cookie(
        f"3.{FIRST_ISSUED_UNIX}.s.abcdefghijklmnop{signature}",
        expires=FIRST_ISSUED_UNIX + 3600,
    )
    assert shorter.expires_at - shorter.issued_at == timedelta(hours=1)


@pytest.mark.parametrize(
    "value",
    [
        "",
        "3.1797347940.x.a.b",
        "4.1797347940.s.a.b",
        "3.now.s.a.b",
        "3.1797347940.s..b",
        "a.b.c.d.e",
    ],
)
def test_anything_else_is_not_a_pass(value):
    assert pass_from_cookie(value) is None


def test_only_the_edge_s_answer_is_a_rejection():
    assert is_turnstile_rejection(REJECTION)
    for body in (b"", b'{"code":"OTHER"}', b"<html>Forbidden</html>", b'{"code": 403}'):
        assert not is_turnstile_rejection(body)


def test_meminfo_available_bytes():
    assert parse_meminfo_available(MEMINFO) == 34968804 * 1024
    assert parse_meminfo_available("MemFree: 1 kB\n") is None


def test_earned_pass_is_shared_and_dropped_before_the_source_drops_it(tmp_path):
    state = tmp_path / "state" / "pass.json"
    clock = Clock()
    solver = Solver(issued_pass(issued=clock.now))
    provider = TurnstilePassProvider(state, solve=solver, clock=clock)
    assert provider.current() is None

    outcome = provider.refresh(None)
    assert outcome.issued is not None and outcome.attempted
    assert solver.calls == 1

    # Another worker of the contour reads the same file and sends the same pass.
    other = TurnstilePassProvider(state, solve=Solver(issued_pass("b")))
    assert other.current() == outcome.issued
    # The value opens the source to whoever holds it.
    assert stat.S_IMODE(state.stat().st_mode) == 0o600
    assert json.loads(state.read_text())["value"] == outcome.issued.value

    clock.advance(7 * DAY - EXPIRY_MARGIN_SECONDS - 1)
    assert provider.current() == outcome.issued
    clock.advance(2)
    assert provider.current() is None


def test_pass_replaced_by_another_process_is_picked_up(tmp_path):
    state = tmp_path / "pass.json"
    clock = Clock()
    reader = TurnstilePassProvider(state, clock=clock, reload_seconds=60)
    assert reader.current() is None

    earned = TurnstilePassProvider(state, solve=Solver(issued_pass("b"))).refresh(None).issued
    assert reader.current() is None
    clock.advance(61)
    assert reader.current() == earned


def test_worker_refused_while_another_is_solving_reuses_its_pass(tmp_path):
    state = tmp_path / "pass.json"
    an_hour_ago = datetime.now(timezone.utc) - timedelta(hours=1)
    first, second = issued_pass("a", issued=an_hour_ago), issued_pass("b")
    early = TurnstilePassProvider(state, solve=Solver(first, second))
    late_solver = Solver(issued_pass("c"))
    late = TurnstilePassProvider(state, solve=late_solver)
    early.refresh(None)
    assert late.current() == first

    # The first worker's request is refused and it replaces the pass.
    assert early.refresh(first).issued == second
    # The other worker's request went out with the same refused pass.
    reused = late.refresh(first)
    assert reused.issued == second and not reused.attempted
    assert late_solver.calls == 0


def test_failed_solve_is_not_repeated_before_its_backoff(tmp_path):
    state = tmp_path / "pass.json"
    clock = Clock()
    solver = Solver(TurnstileSolveError("timeout"), issued_pass())
    provider = TurnstilePassProvider(state, solve=solver, clock=clock)

    failed = provider.refresh(None)
    assert failed.issued is None and failed.attempted and not failed.cancelled
    assert provider.diagnostics() == (1, "timeout")
    stored = json.loads(state.read_text())
    assert (stored["value"], stored["last_error"]) == (None, "timeout")

    clock.advance(FAILURE_BACKOFF_SECONDS - 1)
    held = provider.refresh(None)
    assert held.issued is None and not held.attempted
    assert solver.calls == 1
    assert provider.diagnostics() == (1, "timeout")

    clock.advance(2)
    recovered = provider.refresh(None)
    assert recovered.issued is not None and solver.calls == 2
    assert provider.diagnostics() == (1, None)
    assert json.loads(state.read_text())["last_failure_at"] is None


def test_failed_replacement_leaves_the_refused_pass_in_place(tmp_path):
    old = issued_pass("a")
    provider = TurnstilePassProvider(
        tmp_path / "pass.json", solve=Solver(old, TurnstileSolveError("browser_failed"))
    )
    provider.refresh(None)
    assert provider.refresh(old).issued is None
    assert provider.current() == old


def test_refused_fresh_pass_counts_as_a_failure_without_another_browser(tmp_path):
    fresh = issued_pass()
    solver = Solver(fresh)
    provider = TurnstilePassProvider(tmp_path / "pass.json", solve=solver)
    provider.refresh(None)

    refused = provider.refresh(fresh)
    assert refused.issued is None and not refused.attempted
    assert solver.calls == 1
    assert json.loads((tmp_path / "pass.json").read_text())["last_error"] == "fresh pass rejected"


def test_cancelled_solve_leaves_no_failure_behind(tmp_path):
    state = tmp_path / "pass.json"
    solver = Solver(issued_pass())
    provider = TurnstilePassProvider(state, solve=solver)

    stopped = provider.refresh(None, cancel_check=lambda: True)
    assert (stopped.issued, stopped.attempted, stopped.cancelled) == (None, True, True)
    # A wave that is being stopped is not a verdict of the source: nothing is stored.
    assert not state.exists()
    assert provider.diagnostics() == (0, None)

    assert provider.refresh(None).issued is not None


def test_lock_held_by_another_process_is_a_wait_not_a_failure(tmp_path):
    state = tmp_path / "pass.json"
    solver = Solver(issued_pass())
    provider = TurnstilePassProvider(state, solve=solver, lock_timeout_seconds=0.2)
    with open(str(state) + ".lock", "w") as held:
        fcntl.flock(held, fcntl.LOCK_EX)
        waiting = provider.refresh(None)
    assert waiting.issued is None and not waiting.attempted
    assert solver.calls == 0
    assert provider.diagnostics() == (0, None)

    assert provider.refresh(None).issued is not None


def test_unreadable_state_starts_empty(tmp_path):
    state = tmp_path / "pass.json"
    state.write_text("{not json")
    provider = TurnstilePassProvider(state, solve=Solver(issued_pass()))
    assert provider.current() is None
    assert provider.refresh(None).issued is not None


def test_state_path_comes_from_the_contour_environment(tmp_path):
    assert TurnstilePassProvider.from_env({}).state_path == DEFAULT_STATE_PATH
    chosen = tmp_path / "durable" / "pass.json"
    assert TurnstilePassProvider.from_env({STATE_PATH_ENV: str(chosen)}).state_path == chosen


def _clock():
    now = {"t": 0.0}

    def monotonic():
        return now["t"]

    def sleep(seconds):
        now["t"] += seconds

    return monotonic, sleep


class _Display:
    def __init__(self):
        self.stopped = False

    def start(self):
        return ":9"

    def stop(self):
        self.stopped = True


class _Screen:
    def __init__(self):
        self.clicks = []
        self.closed = False

    def grab(self):
        return "frame"

    def click(self, x, y):
        self.clicks.append((x, y))

    def close(self):
        self.closed = True


class _Browser:
    def __init__(self):
        self.returncode = None
        self.terminated = False

    def poll(self):
        return self.returncode

    def terminate(self):
        self.terminated = True
        self.returncode = 0

    def wait(self, timeout=None):
        self.returncode = 0
        return 0


def _chromium_fakes(tmp_path, *, finder, present, reader, chromium_file=True):
    executable = tmp_path / "chromium"
    if chromium_file:
        executable.write_text("")
    display = _Display()
    screen = _Screen()
    browser = _Browser()
    argv = {}
    monotonic, sleep = _clock()

    def popen(command, **kwargs):
        argv["command"] = command
        argv["env"] = kwargs["env"]
        return browser

    def solve(**extra):
        return solve_with_chromium(
            chromium=str(executable),
            display_factory=lambda: display,
            screen_factory=lambda _name: screen,
            popen=popen,
            cookie_present_fn=present,
            cookie_reader=reader,
            checkbox_finder=finder,
            sleep=sleep,
            monotonic=monotonic,
            timeout_seconds=8,
            cookie_wait_seconds=0,
            settle_seconds=3,
            poll_seconds=1,
            **extra,
        )

    return solve, argv, screen, display, browser


def _site_cookie():
    issued = int(datetime(2026, 12, 29, 12, 20, 38, tzinfo=timezone.utc).timestamp())
    return f"3.{issued}.s.{'a' * 16}.{'b' * 64}"


def test_contour_uses_plain_chromium_for_a_new_pass(tmp_path):
    provider = TurnstilePassProvider(tmp_path / "pass.json")
    assert provider._solve is solve_with_chromium


def test_plain_chromium_args_match_the_fbref_warmup():
    from scrapers.fbref.chromium_warmup import CHROMIUM_ARGS

    assert _PLAIN_CHROMIUM_ARGS == CHROMIUM_ARGS


def test_plain_chromium_click_stores_the_site_cookie(tmp_path):
    cookie = _site_cookie()
    seen = {"ready": False}

    def finder(_frame):
        return (504, 521)

    def present(_path, name):
        return seen["ready"] and name == "turnstile_verified"

    box = {}

    def reader(_path):
        # Chromium flushes the cookie file as it exits, so the read is after that.
        assert box["browser"].terminated
        return {"turnstile_verified": cookie}

    solve, argv, screen, display, browser = _chromium_fakes(
        tmp_path, finder=finder, present=present, reader=reader
    )
    box["browser"] = browser

    def click_then_ready(x, y):
        screen.clicks.append((x, y))
        seen["ready"] = True

    screen.click = click_then_ready
    issued = solve()
    assert issued.widget == "s"
    assert issued.expires_at - issued.issued_at == timedelta(days=7)
    assert screen.clicks == [(504, 521)]
    command = argv["command"]
    assert "https://www.fotmob.com/" in command
    assert "--window-size=1280,800" in command
    assert "--remote-debugging-port" not in " ".join(command)
    assert "playwright" not in " ".join(command).lower()
    assert argv["env"]["DISPLAY"] == ":9"
    assert browser.terminated
    assert screen.closed
    assert display.stopped


def test_plain_chromium_without_a_checkbox_times_out(tmp_path):
    solve, argv, *_rest = _chromium_fakes(
        tmp_path,
        finder=lambda _frame: None,
        present=lambda _path, _name: False,
        reader=lambda _path: {},
    )
    with pytest.raises(TurnstileSolveError) as caught:
        solve()
    assert caught.value.reason == "timeout"
    assert argv["command"][0].endswith("chromium")


def test_plain_chromium_click_without_a_cookie_is_a_failed_check(tmp_path):
    solve, *_rest = _chromium_fakes(
        tmp_path,
        finder=lambda _frame: (10, 10),
        present=lambda _path, _name: False,
        reader=lambda _path: {},
    )
    with pytest.raises(TurnstileSolveError) as caught:
        solve()
    assert caught.value.reason == "challenge_failed"


def test_plain_chromium_does_not_start_when_memory_is_low(tmp_path, monkeypatch):
    monkeypatch.setattr(
        "scrapers.fotmob.turnstile_pass.available_memory_bytes", lambda: 1024
    )
    solve, argv, *_rest = _chromium_fakes(
        tmp_path,
        finder=lambda _frame: (1, 1),
        present=lambda _path, _name: False,
        reader=lambda _path: {},
    )
    with pytest.raises(TurnstileSolveError) as caught:
        solve()
    assert caught.value.reason == "low_memory"
    assert "command" not in argv


def test_plain_chromium_stops_when_the_wave_cancels(tmp_path):
    solve, argv, *_rest = _chromium_fakes(
        tmp_path,
        finder=lambda _frame: None,
        present=lambda _path, _name: False,
        reader=lambda _path: {},
    )
    with pytest.raises(TurnstileSolveError) as caught:
        solve(cancel_check=lambda: True)
    assert caught.value.reason == "cancelled"
    assert "command" not in argv
