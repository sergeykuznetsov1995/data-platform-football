import fcntl
import json
import stat
import time
from datetime import datetime, timedelta, timezone

import pytest

from scrapers.fotmob.turnstile_pass import (
    DEFAULT_STATE_PATH,
    EVIDENCE_DIR_ENV,
    EVIDENCE_KEEP_ATTEMPTS,
    EXPIRY_MARGIN_SECONDS,
    FAILURE_BACKOFF_SCHEDULE,
    FAILURE_BACKOFF_SECONDS,
    MAX_ATTEMPTS_PER_DAY,
    STATE_PATH_ENV,
    _PLAIN_CHROMIUM_ARGS,
    TurnstilePassProvider,
    TurnstileSolveError,
    evidence_dir_from_env,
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
    # The wave learns why no browser ran and when one may.
    waiting = json.loads(state.read_text())
    assert (waiting["failure_streak"], len(waiting["attempts"])) == (1, 1)
    next_attempt = datetime.fromisoformat(waiting["last_failure_at"]) + timedelta(
        seconds=FAILURE_BACKOFF_SECONDS
    )
    assert provider.diagnostics() == (1, f"timeout; next attempt after {next_attempt.isoformat()}")

    clock.advance(2)
    recovered = provider.refresh(None)
    assert recovered.issued is not None and solver.calls == 2
    assert provider.diagnostics() == (1, None)
    stored = json.loads(state.read_text())
    assert (stored["last_failure_at"], stored["failure_streak"]) == (None, 0)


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
    stored = json.loads((tmp_path / "pass.json").read_text())
    assert stored["last_error"] == "fresh pass rejected"
    # It counts like any other refusal of the source (#3012).
    assert (stored["failure_streak"], len(stored["attempts"])) == (1, 1)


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


def _chromium_fakes(
    tmp_path, *, finder, present, reader, chromium_file=True, screen=None, timeout=8
):
    executable = tmp_path / "chromium"
    if chromium_file:
        executable.write_text("")
    display = _Display()
    screen = screen if screen is not None else _Screen()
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
            timeout_seconds=timeout,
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
    # The widget never showed up: that is a page problem, not a refused click.
    assert (caught.value.reason, caught.value.detail) == ("timeout", "clicks=0 box=unseen")
    assert argv["command"][0].endswith("chromium")


def test_plain_chromium_click_without_a_cookie_is_a_failed_check(tmp_path):
    solve, _argv, screen, _display, _browser = _chromium_fakes(
        tmp_path,
        finder=lambda _frame: (10, 10),
        present=lambda _path, _name: False,
        reader=lambda _path: {},
    )
    with pytest.raises(TurnstileSolveError) as caught:
        solve()
    assert (caught.value.reason, caught.value.detail) == ("challenge_failed", "clicks=2")
    assert screen.clicks == [(10, 10), (10, 10)]


def test_plain_chromium_box_that_stays_put_is_clicked_once_more(tmp_path):
    # FBref's loop: a box that gave no reaction to the click may be a missed
    # click, so it is tried again after the same settle time — and never a
    # third time, however long the box stays.
    solve, _argv, screen, _display, _browser = _chromium_fakes(
        tmp_path,
        finder=lambda _frame: (10, 10),
        present=lambda _path, _name: False,
        reader=lambda _path: {},
        timeout=20,
    )
    with pytest.raises(TurnstileSolveError) as caught:
        solve()
    assert (caught.value.reason, caught.value.detail) == ("challenge_failed", "clicks=2")
    assert screen.clicks == [(10, 10), (10, 10)]


def test_plain_chromium_box_that_comes_back_after_the_click_ends_the_solve(tmp_path):
    # 2027-01-02: the widget took the click, ran its check and asked again.  That
    # is the source refusing this browser; a second click is another refused
    # sample from the same address, so the solve stops at the first one.
    box = {"polls_after_click": None}

    def finder(_frame):
        if not screen.clicks:
            return (504, 521)
        if box["polls_after_click"] is None:
            box["polls_after_click"] = 0
        if box["polls_after_click"] < 2:
            box["polls_after_click"] += 1
            return None
        return (504, 521)

    solve, _argv, screen, _display, browser = _chromium_fakes(
        tmp_path,
        finder=finder,
        present=lambda _path, _name: False,
        reader=lambda _path: {},
    )
    with pytest.raises(TurnstileSolveError) as caught:
        solve()
    assert (caught.value.reason, caught.value.detail) == ("challenge_failed", "clicks=1 looped")
    assert screen.clicks == [(504, 521)]
    assert browser.terminated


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


# -- Harm limits (#3012) ----------------------------------------------------- #


def _refused_solver():
    """A solve that the source refuses after one click, every time."""
    return Solver(TurnstileSolveError("challenge_failed", "clicks=1 looped"))


def test_each_failure_in_a_row_waits_longer(tmp_path):
    state = tmp_path / "pass.json"
    clock = Clock()
    solver = _refused_solver()
    provider = TurnstilePassProvider(state, solve=solver, clock=clock)

    assert provider.refresh(None).attempted
    for step, wait in enumerate(FAILURE_BACKOFF_SCHEDULE, start=2):
        clock.advance(wait - 1)
        held = provider.refresh(None)
        assert held.issued is None and not held.attempted
        next_attempt = clock.now + timedelta(seconds=1)
        assert provider.last_error.endswith(f"next attempt after {next_attempt.isoformat()}")
        clock.advance(2)
        assert provider.refresh(None).attempted
        stored = json.loads(state.read_text())
        assert stored["failure_streak"] == step
        # Only the attempts inside the last 24 hours are kept.
        assert len(stored["attempts"]) == (step if step <= 4 else 1)
    assert solver.calls == len(FAILURE_BACKOFF_SCHEDULE) + 1


def test_a_success_resets_the_count_of_failures_in_a_row(tmp_path):
    state = tmp_path / "pass.json"
    clock = Clock()
    solver = Solver(
        TurnstileSolveError("timeout"),
        TurnstileSolveError("timeout"),
        issued_pass("a", issued=clock.now),
        TurnstileSolveError("timeout"),
    )
    provider = TurnstilePassProvider(state, solve=solver, clock=clock)
    assert provider.refresh(None).attempted
    clock.advance(FAILURE_BACKOFF_SECONDS + 1)
    assert provider.refresh(None).attempted
    assert json.loads(state.read_text())["failure_streak"] == 2

    clock.advance(FAILURE_BACKOFF_SCHEDULE[1] + 1)
    assert provider.refresh(None).issued is not None
    stored = json.loads(state.read_text())
    assert (stored["failure_streak"], stored["last_failure_at"]) == (0, None)

    # A week later the pass is due; the next failure is a first failure again,
    # with the shortest wait.
    clock.advance(7 * DAY)
    assert provider.refresh(None).attempted
    clock.advance(FAILURE_BACKOFF_SECONDS - 1)
    assert not provider.refresh(None).attempted
    clock.advance(2)
    assert provider.refresh(None).attempted
    assert json.loads(state.read_text())["failure_streak"] == 2
    assert solver.calls == 5


def test_daily_limit_holds_the_browser_even_when_the_wait_has_passed(tmp_path):
    state = tmp_path / "pass.json"
    clock = Clock()
    solver = _refused_solver()
    provider = TurnstilePassProvider(
        state, solve=solver, clock=clock, backoff_schedule=(60.0, 60.0), max_attempts_per_day=2
    )

    assert provider.refresh(None).attempted
    clock.advance(61)
    assert provider.refresh(None).attempted
    clock.advance(61)
    capped = provider.refresh(None)
    assert capped.issued is None and not capped.attempted
    assert provider.last_error == (
        "challenge_failed: clicks=1 looped; daily limit of 2 attempts reached, "
        f"next after {(clock.now + timedelta(seconds=24 * 3600 - 122)).isoformat()}"
    )
    assert solver.calls == 2

    # The oldest attempt leaves the window: one more may run, the count of
    # failures in a row is what it was.
    clock.advance(24 * 3600 - 122 + 1)
    assert provider.refresh(None).attempted
    assert json.loads(state.read_text())["failure_streak"] == 3
    assert solver.calls == 3


def test_default_limits_are_the_documented_ones():
    assert FAILURE_BACKOFF_SCHEDULE == (15 * 60, 60 * 60, 6 * 60 * 60, 24 * 60 * 60)
    assert FAILURE_BACKOFF_SECONDS == FAILURE_BACKOFF_SCHEDULE[0]
    assert MAX_ATTEMPTS_PER_DAY == 4


def test_state_from_before_the_count_reads_as_a_first_failure(tmp_path):
    state = tmp_path / "pass.json"
    clock = Clock()
    # What the code before #3012 wrote after one failure: no streak, no attempts.
    state.write_text(
        json.dumps(
            {
                "version": 1,
                "value": None,
                "issued_at": None,
                "expires_at": None,
                "last_failure_at": clock.now.isoformat(),
                "last_error": "challenge_failed: clicks=2",
            }
        )
    )
    solver = Solver(issued_pass("a"))
    provider = TurnstilePassProvider(state, solve=solver, clock=clock)

    held = provider.refresh(None)
    assert held.issued is None and not held.attempted
    assert provider.last_error.startswith("challenge_failed: clicks=2; next attempt after ")
    clock.advance(FAILURE_BACKOFF_SECONDS + 1)
    assert provider.refresh(None).issued is not None
    stored = json.loads(state.read_text())
    assert (stored["failure_streak"], stored["attempts"]) == (0, [])


# -- Evidence (#3012) -------------------------------------------------------- #


def _frame_screen():
    """A screen whose scan frames are real (tiny) BGRX frames."""

    from scrapers.fbref.chromium_warmup import Frame

    class Screen(_Screen):
        def grab(self):
            return Frame(4, 4, 0, 0, bytes(range(64)))

    return Screen()


def _looping_finder(screen):
    def finder(_frame):
        if not screen.clicks:
            return (504, 521)
        if getattr(screen, "gone", 0) < 2:
            screen.gone = getattr(screen, "gone", 0) + 1
            return None
        return (504, 521)

    return finder


def test_evidence_is_off_unless_the_contour_asks_for_it(tmp_path, monkeypatch):
    monkeypatch.delenv(EVIDENCE_DIR_ENV, raising=False)
    assert evidence_dir_from_env({}) is None
    assert evidence_dir_from_env({EVIDENCE_DIR_ENV: "  "}) is None
    solve, argv, screen, *_rest = _chromium_fakes(
        tmp_path,
        finder=lambda _frame: (10, 10),
        present=lambda _path, _name: False,
        reader=lambda _path: {},
    )
    with pytest.raises(TurnstileSolveError):
        solve()
    assert [p.name for p in tmp_path.iterdir()] == ["chromium"]
    assert not any(str(arg).startswith("--log-net-log") for arg in argv["command"])
    assert screen.closed


def test_evidence_folder_keeps_the_decisive_frames_and_the_manifest(tmp_path, monkeypatch):
    root = tmp_path / "evidence"
    monkeypatch.setenv(EVIDENCE_DIR_ENV, str(root))
    screen = _frame_screen()
    solve, argv, _screen, _display, browser = _chromium_fakes(
        tmp_path,
        finder=_looping_finder(screen),
        present=lambda _path, _name: False,
        reader=lambda _path: {},
        screen=screen,
    )
    with pytest.raises(TurnstileSolveError) as caught:
        solve()

    (folder,) = [p for p in root.iterdir() if p.is_dir()]
    assert folder.name.startswith("attempt-")
    assert stat.S_IMODE(folder.stat().st_mode) == 0o700
    files = sorted(p.name for p in folder.iterdir())
    assert "manifest.json" in files and "chromium.stderr.log" in files
    frames = [name for name in files if name.startswith("frame_")]
    assert [name.split("_", 2)[2] for name in frames] == [
        "box.png",
        "after_click_1.png",
        "box_again.png",
        "final.png",
    ]
    for name in frames:
        content = (folder / name).read_bytes()
        assert content.startswith(b"\x89PNG\r\n\x1a\n")
        assert stat.S_IMODE((folder / name).stat().st_mode) == 0o600
    events = json.loads((folder / "manifest.json").read_text())
    assert [e["event"] for e in events if e["event"] != "frame"] == [
        "launch",
        "started",
        "box",
        "click",
        "box_gone",
        "box_again",
        "loop",
        "outcome",
    ]
    assert events[2]["at"] == [504, 521]
    assert events[-1] == {
        "t": events[-1]["t"],
        "event": "outcome",
        "reason": "challenge_failed",
        "detail": "clicks=1 looped",
        "clicks": 1,
        "looped": True,
        "box_seen": True,
        "cookie": False,
        "browser_exit": 0,
    }
    assert (caught.value.reason, caught.value.detail) == ("challenge_failed", "clicks=1 looped")
    # Chromium's own log and its net-log go to the folder; the command is the same otherwise.
    netlog = [arg for arg in argv["command"] if str(arg).startswith("--log-net-log=")]
    assert netlog == ["--log-net-log=" + str(folder / "netlog.json")]
    assert browser.terminated


def test_evidence_of_a_pass_never_holds_its_value(tmp_path, monkeypatch):
    root = tmp_path / "evidence"
    monkeypatch.setenv(EVIDENCE_DIR_ENV, str(root))
    cookie = _site_cookie()
    seen = {"ready": False}

    def present(_path, name):
        return seen["ready"] and name == "turnstile_verified"

    def reader(_path):
        return {"turnstile_verified": cookie}

    screen = _frame_screen()
    solve, _argv, _screen, _display, browser = _chromium_fakes(
        tmp_path, finder=lambda _frame: (504, 521), present=present, reader=reader, screen=screen
    )

    def click(x, y):
        screen.clicks.append((x, y))
        seen["ready"] = True

    screen.click = click
    issued = solve()
    assert issued.widget == "s"
    (folder,) = [p for p in root.iterdir() if p.is_dir()]
    manifest = (folder / "manifest.json").read_text()
    assert json.loads(manifest)[-1]["reason"] == "issued"
    assert cookie not in manifest
    assert cookie.split(".", 3)[3] not in manifest


def test_only_the_newest_attempts_are_kept(tmp_path, monkeypatch):
    root = tmp_path / "evidence"
    monkeypatch.setenv(EVIDENCE_DIR_ENV, str(root))
    assert EVIDENCE_KEEP_ATTEMPTS == 3
    for index in range(4):
        solve, *_rest = _chromium_fakes(
            tmp_path,
            finder=lambda _frame: None,
            present=lambda _path, _name: False,
            reader=lambda _path: {},
        )
        with pytest.raises(TurnstileSolveError):
            solve()
        if index < 3:
            time.sleep(1.1)  # folder names carry the second of the attempt

    names = sorted(p.name for p in root.iterdir())
    assert len(names) == 3
    assert all((root / name / "manifest.json").exists() for name in names)
