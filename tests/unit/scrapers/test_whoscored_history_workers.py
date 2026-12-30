"""Parallel WhoScored history workers (#1481), offline."""
import json
import multiprocessing
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from dags.scripts import run_whoscored_scraper as runner
from scrapers.whoscored import history, history_state as state
from tests.unit.scrapers.test_whoscored_history import setup_chunk


KEYS = [f"L{i}=25{i:02d}" for i in range(40)]


def test_share_is_stable_and_splits_scopes_disjointly():
    # sha256, not hash(): every worker process computes the same owner.
    assert [state.share(key, 3) for key in KEYS[:6]] == [
        state.share(key, 3) for key in list(KEYS[:6])
    ]
    assert state.share("ENG-Premier League=2526", 3) == int(
        __import__("hashlib").sha256(b"ENG-Premier League=2526").hexdigest()[:16], 16) % 3
    shares = [{k for k in KEYS if state.share(k, 3) == i} for i in range(3)]
    assert set().union(*shares) == set(KEYS)
    assert sum(map(len, shares)) == len(KEYS)
    assert all(shares)


def _reserve_all(path, queue):
    checkpoint = state.HistoryState(path)
    taken = []
    while True:
        reservation = checkpoint.reserve([{"key": k} for k in KEYS], now=0)
        if reservation is None:
            break
        taken.append(reservation[0]["key"])
    queue.put(taken)


def test_parallel_processes_never_reserve_one_scope_twice(tmp_path):
    # Guard (no fix needed): BEGIN IMMEDIATE + busy timeout serialise claims.
    path = tmp_path / "history.sqlite"
    state.HistoryState(path)
    context = multiprocessing.get_context("fork")
    queue = context.Queue()
    workers = [context.Process(target=_reserve_all, args=(path, queue)) for _ in range(4)]
    for worker in workers:
        worker.start()
    taken = [key for _ in workers for key in queue.get(timeout=60)]
    for worker in workers:
        worker.join(timeout=60)
    assert sorted(taken) == sorted(KEYS)


def test_run_chunk_reserves_only_owned_scopes(tmp_path):
    kwargs, s, repo, service = setup_chunk(tmp_path)
    report = history.run_chunk(**kwargs, owns=lambda key: False)
    assert report["reason"] == "idle"
    service.sync_matches.assert_not_called()
    assert kwargs["checkpoint"].reserve([{"key": s.scope.spec}], now=0) is not None

    kwargs, s, repo, service = setup_chunk(tmp_path / "own")
    report = history.run_chunk(**kwargs, owns=lambda key: key == s.scope.spec)
    assert report["scope"] == s.scope.spec


def test_degraded_flag_expires_after_cooldown(tmp_path):
    checkpoint = state.HistoryState(tmp_path / "history.sqlite")
    assert checkpoint.degraded(now=0) is False
    checkpoint.trip_degraded(now=100)
    other = state.HistoryState(checkpoint.path)
    assert other.degraded(now=101) is True
    checkpoint.trip_degraded(now=50)  # an older trip never shortens the window
    assert other.degraded(now=100 + state.DEGRADED_SECONDS - 1) is True
    assert other.degraded(now=100 + state.DEGRADED_SECONDS) is False


def _worker_env(tmp_path, monkeypatch, traffic):
    kwargs, s, repo, service = setup_chunk(tmp_path)
    repo.load_catalog_generation_snapshot.return_value = ({"catalog_batch_id": "c"}, kwargs["catalog"])
    service.sync_matches.return_value = SimpleNamespace(
        entity="matches", scope=s.scope.spec, counts={}, tables=[], errors=[],
        retryable=[], metadata={}, attempted=25)
    service.traffic_stats.return_value = traffic
    monkeypatch.setattr(state, "current_running", lambda: False)
    monkeypatch.setattr(history, "final_feeds", lambda *a, **k: True)
    monkeypatch.setattr(history, "run_chunk", __import__("functools").partial(
        history.run_chunk, now=kwargs["now"]))
    for name in (
        "WHOSCORED_PROXY_MEMBER",
        "WHOSCORED_PROXY_START_OFFSET",
        "WHOSCORED_PROXY_WORKER",
        "WHOSCORED_POOL_CHALLENGE_ROTATION",
        "WHOSCORED_HISTORY_STATE_PATH",
        "WHOSCORED_BROWSER_TIMEOUT_MS",
    ):
        monkeypatch.setenv(name, "")  # restored after the test
        monkeypatch.delenv(name)
    monkeypatch.setenv("AIRFLOW_CTX_DAG_RUN_ID", "run-1")
    args = SimpleNamespace(split_lanes="true", output=str(tmp_path / "r.json"))
    return kwargs, s, repo, args


def test_non_cloudflare_failures_do_not_cut_workers(tmp_path, monkeypatch):
    kwargs, s, repo, args = _worker_env(tmp_path, monkeypatch, {"failures": {"timeout": 2}})
    owner = state.share(s.scope.spec, 3)
    runner._run_history_chunk(args, kwargs["service_cls"], runner._new_report("history", []),
                              repo, kwargs["checkpoint"], (owner, 3))
    assert kwargs["checkpoint"].degraded(now=__import__("time").time()) is False


def test_worker_owns_its_share_stays_multiworker_on_solved_direct_cf(tmp_path, monkeypatch):
    # Cold-start curl 403 solved by FlareSolverr must keep all parallel workers running (#1488).
    kwargs, s, repo, args = _worker_env(
        tmp_path,
        monkeypatch,
        {"failures": {"cloudflare": 1}, "browser_cloudflare_unsolved": 0},
    )
    seen_env: dict[str, str | None] = {}
    orig_service_cls = kwargs["service_cls"]

    def _capturing_service_cls(season, **skwargs):
        for key in (
            "WHOSCORED_PROXY_MEMBER",
            "WHOSCORED_PROXY_START_OFFSET",
            "WHOSCORED_PROXY_WORKER",
            "WHOSCORED_POOL_CHALLENGE_ROTATION",
            "WHOSCORED_HISTORY_STATE_PATH",
            "WHOSCORED_BROWSER_TIMEOUT_MS",
            "WHOSCORED_DIRECT_BROWSER_ATTEMPTS",
        ):
            seen_env[key] = runner.os.environ.get(key)
        return orig_service_cls(season, **skwargs)

    owner = state.share(s.scope.spec, 3)
    report = runner._new_report("history", [])
    monkeypatch.delenv("WHOSCORED_DIRECT_BROWSER_ATTEMPTS", raising=False)
    runner._run_history_chunk(args, _capturing_service_cls, report, repo,
                              kwargs["checkpoint"], (owner, 3))
    assert report["history"]["scope"] == s.scope.spec
    assert seen_env["WHOSCORED_PROXY_MEMBER"] is None
    assert seen_env["WHOSCORED_PROXY_START_OFFSET"] is not None
    assert seen_env["WHOSCORED_PROXY_START_OFFSET"].isdigit()
    assert seen_env["WHOSCORED_PROXY_WORKER"] == f"{owner}/3"
    assert seen_env["WHOSCORED_POOL_CHALLENGE_ROTATION"] == "1"
    assert seen_env["WHOSCORED_HISTORY_STATE_PATH"] == str(kwargs["checkpoint"].path)
    assert seen_env["WHOSCORED_BROWSER_TIMEOUT_MS"] == "45000"
    assert seen_env["WHOSCORED_DIRECT_BROWSER_ATTEMPTS"] == "1"
    assert kwargs["checkpoint"].degraded(now=__import__("time").time()) is False

    # Explicit override is respected on a fresh chunk.
    kwargs2, s2, repo2, args2 = _worker_env(
        tmp_path / "override",
        monkeypatch,
        {"failures": {"cloudflare": 1}, "browser_cloudflare_unsolved": 0},
    )
    seen_env2: dict[str, str | None] = {}

    def _capturing_service_cls2(season, **skwargs):
        seen_env2["WHOSCORED_DIRECT_BROWSER_ATTEMPTS"] = runner.os.environ.get(
            "WHOSCORED_DIRECT_BROWSER_ATTEMPTS"
        )
        return kwargs2["service_cls"](season, **skwargs)

    monkeypatch.setenv("WHOSCORED_DIRECT_BROWSER_ATTEMPTS", "2")
    runner._run_history_chunk(
        args2,
        _capturing_service_cls2,
        runner._new_report("history", []),
        repo2,
        kwargs2["checkpoint"],
        (state.share(s2.scope.spec, 3), 3),
    )
    assert seen_env2["WHOSCORED_DIRECT_BROWSER_ATTEMPTS"] == "2"


def test_unsolved_browser_cf_trips_degraded_for_15_minutes(tmp_path, monkeypatch):
    assert state.DEGRADED_SECONDS == 900
    kwargs, s, repo, args = _worker_env(
        tmp_path,
        monkeypatch,
        {"failures": {"cloudflare": 1}, "browser_cloudflare_unsolved": 1},
    )
    owner = state.share(s.scope.spec, 3)
    report = runner._new_report("history", [])
    runner._run_history_chunk(args, kwargs["service_cls"], report, repo,
                              kwargs["checkpoint"], (owner, 3))
    assert kwargs["checkpoint"].degraded(now=__import__("time").time()) is True

    # Degraded: worker 0 takes every scope, others leave before any query.
    other = runner._new_report("history", [])
    repo.load_catalog_generation_snapshot.reset_mock()
    runner._run_history_chunk(args, kwargs["service_cls"], other, repo,
                              kwargs["checkpoint"], (1, 3))
    assert other["history"] == {"reason": "degraded", "attempted": 0}
    repo.load_catalog_generation_snapshot.assert_not_called()


def test_degraded_worker_zero_takes_scopes_outside_its_share(tmp_path, monkeypatch):
    kwargs, s, repo, args = _worker_env(tmp_path, monkeypatch, {})
    if state.share(s.scope.spec, 3) == 0:
        pytest.skip("fixture scope already belongs to worker 0")
    kwargs["checkpoint"].trip_degraded(now=__import__("time").time())
    report = runner._new_report("history", [])
    runner._run_history_chunk(args, kwargs["service_cls"], report, repo,
                              kwargs["checkpoint"], (0, 3))
    assert report["history"]["scope"] == s.scope.spec


@pytest.mark.parametrize("raw, expected", [("3", 3), ("9", 4), ("0", 1), ("abc", 1), ("1", 1)])
def test_workers_variable_is_clamped(raw, expected):
    args = runner._build_parser().parse_args(["history", "--workers", raw])
    assert args.workers == expected


@pytest.mark.parametrize("argv", [["daily", "--workers", "3"],
                                  ["history", "--worker", "3/3"],
                                  ["history", "--worker", "0/5"]])
def test_worker_flags_are_history_only_and_bounded(argv):
    parser = runner._build_parser()
    with pytest.raises(SystemExit):
        runner._validate_args(parser, parser.parse_args(argv))


def _child(index, *, status="success", attempted=25, errors=()):
    report = runner._new_report("history", [])
    scope = f"L{index}=2526"
    report.update(status=status, errors=list(errors), rows=10, catalog_batch_id="c",
                  scopes=[{"scope": scope, "status": status, "entities": {}, "errors": []}],
                  traffic={"route_requests": {"direct_http": 5}},
                  traffic_by_scope={scope: {"route_requests": {"direct_http": 5}}},
                  error_details=[{"scope": scope, "entity": "matches", "type": "X",
                                  "message": e, "retryable": False} for e in errors])
    report["producer_commits"]["match"] = [f"b{index}"]
    report["history"] = {"scope": scope, "attempted": attempted, "did_work": attempted > 0}
    return report


def test_parent_runs_schema_once_and_merges_every_worker(tmp_path, monkeypatch):
    repo = MagicMock()
    monkeypatch.setattr(runner, "_new_repository", lambda: repo)
    monkeypatch.setattr(state, "HistoryState", lambda path: MagicMock())
    monkeypatch.setenv("WHOSCORED_SCHEMA_READY", "")  # restored after the test
    monkeypatch.delenv("WHOSCORED_SCHEMA_READY")
    monkeypatch.delenv("WHOSCORED_PROXY_FILE", raising=False)
    children = {0: (0, _child(0)), 1: (1, _child(1, status="failed", errors=["boom"])),
                2: (1, None)}
    spawned = []

    def spawn(args, index, count, output):
        spawned.append((index, count))
        code, child = children[index]
        if child is not None:
            Path(output).write_text(json.dumps(child), encoding="utf-8")
        return SimpleNamespace(wait=lambda: code)

    monkeypatch.setattr(runner, "_spawn_history_worker", spawn)
    output = tmp_path / "result.json"
    args = runner._build_parser().parse_args(
        ["history", "--split-lanes", "true", "--workers", "3",
         "--transport-policy", "direct_only", "--output", str(output)])
    rc = runner._run_history(args, MagicMock(), runner._new_report("history", []))
    report = json.loads(output.read_text(encoding="utf-8"))

    repo.ensure_schema.assert_called_once_with()
    repo.load_catalog_generation_snapshot.assert_not_called()
    assert spawned == [(0, 3), (1, 3), (2, 3)]
    assert rc == 1 and report["status"] == "failed"
    # The failed worker turns the pass red, but worker 0's work is kept.
    assert [w["attempted"] for w in report["history"]["workers"]] == [25, 25, 0]
    assert report["history"]["attempted"] == 50
    assert [s["scope"] for s in report["scopes"]] == ["L0=2526", "L1=2526"]
    assert report["producer_commits"]["match"] == ["b0", "b1"]
    assert report["traffic"]["route_requests"]["direct_http"] == 10
    assert any("boom" in e for e in report["errors"])
    assert any("worker 2 exited 1 without a report" in e for e in report["errors"])


def test_one_worker_keeps_the_in_process_path(tmp_path, monkeypatch):
    repo = MagicMock()
    repo.load_catalog_generation_snapshot.return_value = ({"catalog_batch_id": "c"}, object())
    monkeypatch.setattr(runner, "_new_repository", lambda: repo)
    monkeypatch.setattr(state, "HistoryState", lambda path: MagicMock())
    monkeypatch.setattr(runner, "_spawn_history_worker", MagicMock(side_effect=AssertionError))
    chunk = MagicMock(return_value={"reason": "idle", "attempted": 0})
    monkeypatch.setattr(history, "run_chunk", chunk)
    for name in ("WHOSCORED_PROXY_MEMBER", "WHOSCORED_PROXY_WORKER"):
        monkeypatch.setenv(name, "")  # restored after the test
        monkeypatch.delenv(name)
    output = tmp_path / "result.json"
    args = runner._build_parser().parse_args(
        ["history", "--split-lanes", "true", "--workers", "1",
         "--transport-policy", "direct_only", "--output", str(output)])
    assert runner._run_history(args, MagicMock(), runner._new_report("history", [])) == 0
    chunk.assert_called_once()
    # One worker keeps the old random sticky pool member.
    assert "WHOSCORED_PROXY_MEMBER" not in runner.os.environ
    assert "WHOSCORED_PROXY_WORKER" not in runner.os.environ


@pytest.mark.parametrize("lines, expected", [(2, 2), (5, 3), (1, 1)])
def test_workers_never_exceed_pool_lines(tmp_path, monkeypatch, lines, expected):
    pool = tmp_path / "pool.txt"
    pool.write_text("".join(f"p.example.io:{10000 + i}:u:p\n" for i in range(lines)))
    monkeypatch.setenv("WHOSCORED_PROXY_FILE", str(pool))
    assert runner._history_workers_for_pool(3) == expected


def test_worker_exception_keeps_its_commits_and_real_error(tmp_path, monkeypatch):
    # #1481 round 2: a worker whose run_chunk raised has no "history" part;
    # its error and the work it already committed must reach the pass report.
    repo = MagicMock()
    repo.load_catalog_generation_snapshot.return_value = ({"catalog_batch_id": "c"}, object())
    monkeypatch.setattr(runner, "_new_repository", lambda: repo)
    monkeypatch.setattr(state, "HistoryState", lambda path: MagicMock(degraded=lambda now: False))
    monkeypatch.delenv("WHOSCORED_PROXY_FILE", raising=False)
    for name in ("WHOSCORED_SCHEMA_READY", "WHOSCORED_PROXY_MEMBER", "WHOSCORED_PROXY_WORKER"):
        monkeypatch.setenv(name, "")  # restored after the test

    def chunk(**kwargs):
        kwargs["consume"](SimpleNamespace(
            entity="matches", scope="ENG-Premier League=2526", counts={"events": 3},
            tables=[], errors=[], retryable=[], metadata={}, attempted=1))
        raise RuntimeError("trino went away")

    monkeypatch.setattr(history, "run_chunk", chunk)
    parser = runner._build_parser()

    def spawn(args, index, count, output):
        # The real child path: _run_history with --worker, writing its report.
        child = parser.parse_args(["history", "--split-lanes", "true", "--worker",
                                   f"{index}/{count}", "--transport-policy", "direct_only",
                                   "--output", output])
        code = runner._run_history(child, MagicMock(), runner._new_report("history", []))
        return SimpleNamespace(wait=lambda: code)

    monkeypatch.setattr(runner, "_spawn_history_worker", spawn)
    output = tmp_path / "result.json"
    args = parser.parse_args(["history", "--split-lanes", "true", "--workers", "2",
                              "--transport-policy", "direct_only", "--output", str(output)])
    assert runner._run_history(args, MagicMock(), runner._new_report("history", [])) == 1
    report = json.loads(output.read_text(encoding="utf-8"))

    assert report["status"] == "failed"
    assert [w["reason"] for w in report["history"]["workers"]] == ["failed", "failed"]
    assert report["history"]["attempted"] == 0
    assert sum("trino went away" in e for e in report["errors"]) == 2
    assert not any("without a report" in e for e in report["errors"])
    assert [s["scope"] for s in report["scopes"]] == ["ENG-Premier League=2526"] * 2
    assert report["entities"]


def test_spawn_failure_still_merges_the_workers_already_running(tmp_path, monkeypatch):
    # #1481 round 3: worker 1 cannot start; worker 0 already runs and its
    # report (metrics, producer commits) must reach the failed pass report.
    repo = MagicMock()
    monkeypatch.setattr(runner, "_new_repository", lambda: repo)
    monkeypatch.setattr(state, "HistoryState", lambda path: MagicMock())
    monkeypatch.delenv("WHOSCORED_PROXY_FILE", raising=False)
    monkeypatch.setenv("WHOSCORED_SCHEMA_READY", "")  # restored after the test
    spawned = []

    def spawn(args, index, count, output):
        if index == 1:
            raise OSError("Resource temporarily unavailable")
        spawned.append(index)
        Path(output).write_text(json.dumps(_child(index)), encoding="utf-8")
        return SimpleNamespace(wait=lambda: 0)

    monkeypatch.setattr(runner, "_spawn_history_worker", spawn)
    output = tmp_path / "result.json"
    args = runner._build_parser().parse_args(
        ["history", "--split-lanes", "true", "--workers", "3",
         "--transport-policy", "direct_only", "--output", str(output)])
    assert runner._run_history(args, MagicMock(), runner._new_report("history", [])) == 1
    report = json.loads(output.read_text(encoding="utf-8"))

    assert spawned == [0]
    assert report["status"] == "failed"
    assert [(w["worker"], w.get("reason")) for w in report["history"]["workers"]] == [
        (0, None), (1, "spawn_failed")]
    assert report["history"]["attempted"] == 25
    assert report["producer_commits"]["match"] == ["b0"]
    assert [s["scope"] for s in report["scopes"]] == ["L0=2526"]
    assert report["rows"] == 10
    assert any("worker 1 could not start: OSError" in e for e in report["errors"])


def test_history_chunk_sigterm_unwinds_active_service_context(tmp_path, monkeypatch):
    import os
    import signal

    kwargs, s, repo, args = _worker_env(tmp_path, monkeypatch, {})
    ctx = multiprocessing.get_context("fork")
    closed_queue = ctx.Queue()

    def run_in_child():
        signal.signal(signal.SIGTERM, signal.SIG_DFL)

        class _ServiceCtx:
            def __enter__(self):
                return kwargs["service_cls"].__enter__()

            def __exit__(self, exc_type, exc, tb):
                closed_queue.put(exc_type.__name__ if exc_type is not None else "None")
                return False

        def send_sigterm_during_sync(*_a, **_kw):
            os.kill(os.getpid(), signal.SIGTERM)

        service = kwargs["service_cls"].__enter__()
        service.sync_matches.side_effect = send_sigterm_during_sync
        runner._run_history_chunk(
            args,
            lambda *_a, **_kw: _ServiceCtx(),
            runner._new_report("history", []),
            repo,
            kwargs["checkpoint"],
            (state.share(s.scope.spec, 3), 3),
        )

    proc = ctx.Process(target=run_in_child)
    proc.start()
    proc.join(timeout=10)
    assert not proc.is_alive()
    assert not closed_queue.empty(), (
        f"SIGTERM killed worker (exitcode={proc.exitcode}) without unwinding service __exit__"
    )
    assert closed_queue.get_nowait() == "SystemExit"
    assert proc.exitcode == 128 + int(signal.SIGTERM)


def test_timed_out_sigkilled_worker_browser_session_is_cleaned_up_by_parent(
    tmp_path, monkeypatch
):
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    import subprocess
    import sys
    import threading

    active_sessions: set[str] = set()
    cleaned_owners: list[str] = []
    destroyed_sessions: list[str] = []
    guard = threading.Lock()

    class _StubFlareSolverrHandler(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            return

        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0"))
            payload = json.loads(self.rfile.read(length).decode("utf-8"))
            if self.path == "/v1":
                cmd = payload.get("cmd")
                sid = payload.get("session")
                with guard:
                    if cmd == "sessions.create":
                        active_sessions.add(sid)
                        body = {"status": "ok", "session": sid}
                    elif cmd == "sessions.destroy":
                        destroyed_sessions.append(sid)
                        active_sessions.discard(sid)
                        body = {"status": "ok", "message": "The session has been removed."}
                    else:
                        body = {"status": "ok", "solution": {"status": 200, "response": "<html></html>"}}
                encoded = json.dumps(body).encode("utf-8")
                self.send_response(200)
            elif self.path == "/v1/whoscored/capacity-sessions/cleanup":
                owner = payload.get("owner", "")
                with guard:
                    cleaned_owners.append(owner)
                    prefix = f"ws-cap-{owner}-"
                    for sid in list(active_sessions):
                        if sid.startswith(prefix):
                            active_sessions.discard(sid)
                encoded = json.dumps({"status": "ok", "cleanup_scheduled": True}).encode("utf-8")
                self.send_response(200)
            else:
                encoded = b'{"status":"error"}'
                self.send_response(404)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

    server = ThreadingHTTPServer(("127.0.0.1", 0), _StubFlareSolverrHandler)
    server_thread = threading.Thread(target=server.serve_forever, daemon=True)
    server_thread.start()
    fs_url = f"http://127.0.0.1:{server.server_address[1]}"

    # Child script creates a real supervised WhoScoredTransport browser session,
    # ignores SIGTERM (simulating a wedged C/network call), and waits for SIGKILL.
    repo_root = str(Path(__file__).resolve().parents[3])
    child_script = tmp_path / "wedged_worker.py"
    ready_file = tmp_path / "session_ready.txt"
    child_script.write_text(
        f"import os, signal, sys, time\nsys.path.insert(0, {repo_root!r})\n"
        "from pathlib import Path\n"
        "from scrapers.whoscored.transport import FlareSolverrClient, TransportContext, WhoScoredTransport\n"
        "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
        "class _CF403:\n"
        "    def get(self, *a, **kw):\n"
        "        return type('R', (), {'status_code': 403, 'content': b'<title>Just a moment...</title>', 'headers': {'cf-ray': '1'}, 'url': a[0]})()\n"
        "    def close(self): pass\n"
        f"t = WhoScoredTransport(flaresolverr_url={fs_url!r}, direct_http_session=_CF403(), direct_fs_client=FlareSolverrClient(url={fs_url!r}), context=TransportContext(), direct_http_attempts=1, direct_browser_attempts=1, direct_http_retry_backoff_seconds=0.0, browser_retry_backoff_seconds=0.0, browser_retry_jitter_seconds=0.0, source_circuit_wait=False)\n"
        "t.fetch('https://www.whoscored.com/Matches/1/Live')\n"
        f"Path({str(ready_file)!r}).write_text('ready', encoding='utf-8')\n"
        "time.sleep(60)\n",
        encoding="utf-8",
    )

    monkeypatch.setenv("FLARESOLVERR_URL", fs_url)
    monkeypatch.setenv("WHOSCORED_HISTORY_WORKER_TIMEOUT_SECONDS", "5.0")
    monkeypatch.setattr(runner, "HISTORY_WORKER_TERM_GRACE_SECONDS", 0.1, raising=False)

    orig_wait = runner._wait_history_worker

    def wait_after_session_ready(process, *, timeout_seconds):
        import time as _time

        # Give the real subprocess up to 8s to finish imports and register its
        # supervised session even under heavy CI CPU load, then trigger timeout.
        wait_deadline = _time.monotonic() + 8.0
        while not ready_file.is_file() and _time.monotonic() < wait_deadline:
            if process.poll() is not None:
                break
            _time.sleep(0.02)
        return orig_wait(
            process,
            timeout_seconds=0.05 if ready_file.is_file() else timeout_seconds,
        )

    monkeypatch.setattr(runner, "_wait_history_worker", wait_after_session_ready)

    real_popen = subprocess.Popen

    def spawn_wedged(args, index, count, output):
        # Delegate through the real _spawn_history_worker env preparation by
        # intercepting Popen's command while keeping its exact env/session flags.
        def redirected_popen(_cmd, **popen_kwargs):
            if index == 0:
                return real_popen(
                    [sys.executable, str(child_script)],
                    **popen_kwargs,
                )
            Path(output).write_text(json.dumps(_child(index)), encoding="utf-8")
            return real_popen([sys.executable, "-c", "pass"], **popen_kwargs)

        monkeypatch.setattr(subprocess, "Popen", redirected_popen)
        try:
            return orig_spawn(args, index, count, output)
        finally:
            monkeypatch.setattr(subprocess, "Popen", real_popen)

    orig_spawn = runner._spawn_history_worker
    monkeypatch.setattr(runner, "_spawn_history_worker", spawn_wedged)

    try:
        report = runner._new_report("history", [])
        args = SimpleNamespace(
            output=str(tmp_path / "history_out.json"),
            split_lanes="true",
            transport_policy="direct_only",
        )
        runner._run_history_workers(args, report, 2)
    finally:
        server.shutdown()
        server.server_close()

    assert ready_file.is_file(), "child worker never created its supervised browser session"
    assert active_sessions == set(), f"orphaned browser sessions leaked: {active_sessions}"
    assert len(cleaned_owners) >= 1
    assert len(destroyed_sessions) >= 1
    assert list(tmp_path.glob("*.resources.jsonl")) == []


def test_worker_steals_unleased_scope_when_own_shard_is_empty(tmp_path, monkeypatch):
    kwargs, s, repo, args = _worker_env(tmp_path, monkeypatch, {})
    owner = state.share(s.scope.spec, 3)
    other = (owner + 1) % 3
    report = runner._new_report("history", [])
    runner._run_history_chunk(
        args,
        kwargs["service_cls"],
        report,
        repo,
        kwargs["checkpoint"],
        (other, 3),
    )
    assert report["history"]["scope"] == s.scope.spec
    assert report["history"]["attempted"] == 25


def test_run_chunk_prefers_own_shard_before_stealing(tmp_path):
    from tests.unit.scrapers.test_whoscored_history import catalog, coverage, season

    s1 = season(league="L-OTHER", label="2526", source=200)
    s2 = season(league="L-OWNED", label="2526", source=100)
    kwargs, _, repo, service = setup_chunk(tmp_path)
    kwargs["catalog"] = catalog(
        (s1.scope.competition_id, 2, [s1]),
        (s2.scope.competition_id, 3, [s2]),
    )
    repo.history_coverage.return_value = {
        (s1.scope.competition_id, s1.scope.season_id): coverage(),
        (s2.scope.competition_id, s2.scope.season_id): coverage(),
    }
    report = history.run_chunk(
        **kwargs,
        owns=lambda _key: True,
        prefer=lambda key: key == s2.scope.spec,
    )
    assert report["scope"] == s2.scope.spec


def test_history_parent_caches_schema_ready_and_prewarms_coverage(tmp_path, monkeypatch):
    state_db = tmp_path / "history.sqlite"
    repo = MagicMock(schema="bronze", uses_pyiceberg=True)
    repo.history_coverage.return_value = {}
    monkeypatch.setattr(runner, "_new_repository", lambda: repo)
    monkeypatch.setattr(runner, "HISTORY_STATE_PATH", state_db)
    monkeypatch.delenv("WHOSCORED_SCHEMA_READY", raising=False)
    monkeypatch.delenv("WHOSCORED_PROXY_FILE", raising=False)
    def _spawn(_args, index, _count, output):
        Path(output).write_text(json.dumps(_child(index)), encoding="utf-8")
        return SimpleNamespace(wait=lambda: 0)

    monkeypatch.setattr(runner, "_spawn_history_worker", _spawn)
    args = runner._build_parser().parse_args(
        ["history", "--split-lanes", "true", "--workers", "2",
         "--transport-policy", "direct_only", "--output", str(tmp_path / "r1.json")]
    )
    assert runner._run_history(args, MagicMock(), runner._new_report("history", [])) == 0
    assert repo.ensure_schema.call_count == 1
    assert repo.history_coverage.call_count == 1

    # Second run within TTL skips redundant ensure_schema across 32 tables.
    monkeypatch.delenv("WHOSCORED_SCHEMA_READY", raising=False)
    args2 = runner._build_parser().parse_args(
        ["history", "--split-lanes", "true", "--workers", "2",
         "--transport-policy", "direct_only", "--output", str(tmp_path / "r2.json")]
    )
    assert runner._run_history(args2, MagicMock(), runner._new_report("history", [])) == 0
    assert repo.ensure_schema.call_count == 1
    assert repo.history_coverage.call_count == 2
