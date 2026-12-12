"""Regression tests for PR A3: auto-delivery rollback, lock hygiene, and curl secret hiding.

Covers:
- `ADL-P3-01`: All 7 shell `tg()` helpers pass `TELEGRAM_BOT_TOKEN` via `curl --config -` stdin
  so `/proc/<pid>/cmdline` (`argv`) never exposes the bot token.
- `ADL-P0-02` / `ADL-P1-04` / `ADL-P2-02`: SofaScore `.off` switch exits before `deploy.lock`
  (`FD 8`), `rollback_to_old` falls back to metadb SQL `UPDATE dag SET is_paused=true` when the
  new scheduler container is dead, and child `docker compose` calls do not inherit `FD 8`/`FD 9`.
- `ADL-P0-02` / `ADL-P1-08` / `ADL-P2-07` / `ADL-P3-04`: Transfermarkt `env.sh` clears stale
  session `TM_*`/`TRANSFERMARKT_*` vars and atomically rewrites env keys; `deploy.sh` falls back
  to metadb SQL pause when scheduler is down and reverts `TRANSFERMARKT_RELEASE_ROOT` on early
  pre-container failure.
- `ADL-P0-03` / `ADL-P1-07` / `ADL-P3-02`: Shared-tree scripts (`understat`, `clubelo`) keep
  `--check` free of directory/lock/log creation, preserve first-of-day `$OUT/$DAY` backups on
  2nd+ same-day deliveries (`$OUT/${DAY}-2`), and auto-rollback interrupted `$INFLIGHT` deliveries.
- `ADL-P1-06`: WhoScored caps 0-row daily `INFLIGHT` deferrals (`empty_runs` >= 2 triggers
  `auto_rollback` instead of deadlocking forever).
- `ADL-P1-08` / `ADL-P3-04`: FotMob `barrier_idle` detects active `scrapers.fotmob.maintenance`
  Iceberg compaction and `fotmob_load_package` accepts 7..40 hex-char SHAs.
- `ADL-P2-02`: `espn_stall_watch.py` and `sofascore/pipeline_watchdog.py` return `0` on `flock`
  contention (`BlockingIOError`) while failing closed on real filesystem `OSError`s.
"""

from __future__ import annotations

import fcntl
import json
import os
import re
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]


def _write_file_atomic(path: Path, content: str, mode: int | None = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp.{os.getpid()}")
    with open(tmp, "w", encoding="utf-8") as fh:
        fh.write(content)
    if mode is not None:
        os.chmod(tmp, mode)
    os.replace(tmp, path)


def _extract_shell_fn(script_path: Path, fn_name: str) -> str:
    text = script_path.read_text(encoding="utf-8")
    pattern = re.compile(rf"^{re.escape(fn_name)}\s*\(\)\s*\{{.*?^\}}", re.M | re.S)
    match = pattern.search(text)
    assert match is not None, f"{fn_name}() not found in {script_path}"
    return match.group(0)


@pytest.mark.unit
@pytest.mark.parametrize(
    "rel_script",
    [
        "deploy/sofascore/auto_deliver.sh",
        "deploy/transfermarkt/auto_deliver.sh",
        "deploy/fotmob/auto_deliver.sh",
        "deploy/fotmob/window_alert.sh",
        "deploy/whoscored/auto_deliver.sh",
        "deploy/clubelo/auto_deliver.sh",
        "deploy/understat/auto_deliver.sh",
    ],
)
def test_all_seven_shell_tg_helpers_hide_token_from_curl_argv(
    tmp_path: Path, rel_script: str
) -> None:
    secret_token = "987654321:AAH_superSecretBotTokenValue_XYZ"
    tg_env = tmp_path / "tg.env"
    _write_file_atomic(
        tg_env,
        f"TELEGRAM_BOT_TOKEN='{secret_token}'\nTELEGRAM_CHAT_ID='-100123456'\n",
        mode=0o600,
    )
    capture = tmp_path / "curl_capture.json"
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    _write_file_atomic(
        fake_bin / "curl",
        f"#!{sys.executable}\n"
        "import json, os, sys\n"
        "payload = {'argv': sys.argv[1:], 'stdin': sys.stdin.read()}\n"
        f"with open({str(capture)!r}, 'w', encoding='utf-8') as fh:\n"
        "    json.dump(payload, fh)\n"
        "sys.stdout.write(os.environ.get('FAKE_TG_REPLY', '{\"ok\":true}'))\n",
        mode=0o755,
    )

    fn_body = _extract_shell_fn(ROOT / rel_script, "tg")
    harness = (
        "set -uo pipefail\n"
        "CHECK=0\n"
        "MODE=night\n"
        f"TG_ENV={str(tg_env)!r}\n"
        "log(){ :; }\n"
        f"{fn_body}\n"
        'tg "ping alert"\n'
    )
    env = {
        "PATH": f"{fake_bin}:{os.environ.get('PATH', '/usr/bin:/bin')}",
        "FAKE_TG_REPLY": '{"ok":true}',
    }
    ok_res = subprocess.run(["bash", "-c", harness], env=env, capture_output=True, text=True)
    assert ok_res.returncode == 0, ok_res.stderr
    recorded = json.loads(capture.read_text(encoding="utf-8"))
    argv_joined = " ".join(recorded["argv"])
    assert secret_token not in argv_joined, f"{rel_script} leaked token in curl argv: {argv_joined}"
    assert "api.telegram.org" not in argv_joined
    assert "--config" in recorded["argv"]
    assert f'url = "https://api.telegram.org/bot{secret_token}/sendMessage"' in recorded["stdin"]

    fail_res = subprocess.run(
        ["bash", "-c", harness],
        env={**env, "FAKE_TG_REPLY": '{"ok":false,"error_code":401}'},
        capture_output=True,
        text=True,
    )
    assert fail_res.returncode == 1


@pytest.mark.unit
def test_sofascore_off_switch_exits_without_acquiring_deploy_lock(tmp_path: Path) -> None:
    runtime = tmp_path / "runtime"
    auto_dir = runtime / "auto-deliver"
    releases = tmp_path / "releases"
    live = releases / "release-11112222"
    for d in (runtime, auto_dir, releases, live):
        d.mkdir(parents=True, exist_ok=True)
    os.chmod(runtime, 0o755)
    os.chmod(auto_dir, 0o700)

    platform_env = tmp_path / "platform.env"
    _write_file_atomic(platform_env, "X=1\n")
    deploy_lock = runtime / "deploy.lock"
    deploy_lock.touch()
    (auto_dir / "sofascore-auto-deliver.off").touch()

    env_file = tmp_path / "sofascore.env"
    _write_file_atomic(
        env_file,
        "\n".join(
            [
                f"SOFASCORE_RUNTIME_DIR={runtime}",
                f"SOFASCORE_AUTO_STATE_DIR={auto_dir}",
                f"SOFASCORE_AUTO_LOG={auto_dir}/auto_deliver.log",
                f"SOFASCORE_TG_ENV={tmp_path}/no-tg.env",
                "SOFASCORE_METADB_CONTAINER=stub-metadb",
                "SOFASCORE_SCHEDULER_CONTAINER=stub-sched",
                f"SOFASCORE_RELEASE_ROOT={live}",
                f"SOFASCORE_SOURCE_REPO={tmp_path}/no-repo",
                f"SOFASCORE_RELEASES_DIR={releases}",
                f"SOFASCORE_PLATFORM_ENV_FILE={platform_env}",
                f"SOFASCORE_ALL_MENS_RUNTIME_HOST_DIR={runtime}/all-men",
                f"SOFASCORE_GATEWAY_STATE_HOST_DIR={runtime}/gw1",
                f"SOFASCORE_HISTORY_GW_STATE_HOST_DIR={runtime}/gw2",
                f"SOFASCORE_PLAYERS_GW_STATE_HOST_DIR={runtime}/gw3",
                f"SOFASCORE_PROXY_BUDGET_ARTIFACT_HOST={runtime}/policy.json",
                "SOFASCORE_PROXY_BUDGET_ARTIFACT_ID=deadbeef",
                f"SOFASCORE_DEPLOY_LOCK={deploy_lock}",
                "",
            ]
        ),
    )

    with open(deploy_lock, "a", encoding="utf-8") as lock_fh:
        fcntl.flock(lock_fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
        res = subprocess.run(
            ["bash", str(ROOT / "deploy" / "sofascore" / "auto_deliver.sh")],
            env={
                "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                "SOFASCORE_ENV_FILE": str(env_file),
            },
            capture_output=True,
            text=True,
            timeout=30,
        )
    assert res.returncode == 0, res.stderr
    log_path = auto_dir / "auto_deliver.log"
    log_txt = log_path.read_text(encoding="utf-8") if log_path.exists() else ""
    assert "идёт другой выкат" not in log_txt


@pytest.mark.unit
def test_sofascore_rollback_falls_back_to_metadb_pause_and_closes_flock_fds(
    tmp_path: Path,
) -> None:
    fn_body = _extract_shell_fn(ROOT / "deploy" / "sofascore" / "auto_deliver.sh", "rollback_to_old")
    old_tree = tmp_path / "release-old"
    (old_tree / "deploy" / "sofascore").mkdir(parents=True)
    (old_tree / "deploy" / "sofascore" / "airflow.compose.yaml").touch()
    (old_tree / "deploy" / "sofascore" / "gateway.compose.yaml").touch()
    paused_dir = tmp_path / "paused"
    paused_dir.mkdir()
    _write_file_atomic(paused_dir / "dag_sofascore_manifest_maintenance", "f\n")
    _write_file_atomic(paused_dir / "dag_sofascore_schedule_maintenance", "f\n")
    fd_leak_file = tmp_path / "compose_open_fds.txt"

    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    _write_file_atomic(
        fake_bin / "docker",
        "#!/usr/bin/env bash\n"
        'if [ "$1" = compose ]; then\n'
        f'  ls /proc/self/fd >> {str(fd_leak_file)!r}\n'
        '  echo "---" >> ' + repr(str(fd_leak_file)) + "\n"
        "  exit 0\n"
        "fi\n"
        "exit 0\n",
        mode=0o755,
    )
    _write_file_atomic(fake_bin / "systemctl", "#!/usr/bin/env bash\nexit 0\n", mode=0o755)

    harness = f"""
set -uo pipefail
SCHED=sofascore-airflow-scheduler
GATEWAY_CONTAINERS="sofascore_gw_951"
MAINT=dag_sofascore_manifest_maintenance
COMPACT=dag_sofascore_schedule_maintenance
GATEWAYS="sofascore_proxy_filter"
WATCHDOG_UNITS="sofascore-gw-lease-watchdog.service"
PLATFORM_ENV={str(tmp_path / "p.env")!r}
ENV_FILE={str(tmp_path / "s.env")!r}
LOG={str(tmp_path / "auto.log")!r}
ACCEPT_WAIT=2
ACCEPT_POLL=1
ROLLBACK_IDLE_WAIT=0
log(){{ printf '%s\\n' "$*" >> "$LOG"; }}
repin_env_to_old(){{ return 0; }}
snap_get(){{ echo "stub"; }}
sched(){{ return 1; }}  # Simulated crashed $NEW scheduler container!
metadb(){{
  python3 - "$1" {str(paused_dir)!r} <<'PYMETA'
import pathlib, re, sys
sql, pdir = sys.argv[1], pathlib.Path(sys.argv[2])
if "UPDATE dag SET is_paused=true" in sql:
    dag = re.search(r"dag_id='([^']+)'", sql).group(1)
    (pdir / dag).write_text("t\\n", encoding="utf-8")
elif "SELECT is_paused" in sql:
    dag = re.search(r"dag_id='([^']+)'", sql).group(1)
    sys.stdout.write((pdir / dag).read_text(encoding="utf-8").strip())
elif "SELECT count(*) FROM dag_run" in sql:
    sys.stdout.write("0")
PYMETA
}}
contour_busy(){{ echo 0; }}
restore_state(){{ return 0; }}
restore_maint(){{ return 0; }}
acceptance_rollback(){{ echo 1; }}
{fn_body}
exec 8>"{tmp_path}/fd8.lock"
exec 9>"{tmp_path}/fd9.lock"
rollback_to_old {str(old_tree)!r} "2026-12-12T00:00:00Z"
"""
    res = subprocess.run(
        ["bash", "-c", harness],
        env={"PATH": f"{fake_bin}:{os.environ.get('PATH', '/usr/bin:/bin')}"},
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert res.returncode == 0, res.stderr
    assert (paused_dir / "dag_sofascore_schedule_maintenance").read_text().strip() == "t"
    assert (paused_dir / "dag_sofascore_manifest_maintenance").read_text().strip() == "t"
    chunks = [c.split() for c in fd_leak_file.read_text().split("---") if c.strip()]
    assert len(chunks) == 2
    for fds in chunks:
        assert "8" not in fds and "9" not in fds, f"flock FD leaked into docker compose: {fds}"


@pytest.mark.unit
def test_transfermarkt_env_loader_clears_session_vars_and_atomic_set_env_var(
    tmp_path: Path,
) -> None:
    env_file = tmp_path / "transfermarkt.env"
    _write_file_atomic(
        env_file,
        "TRANSFERMARKT_RELEASE_ROOT=/opt/tm/release-11111111\nTM_PROXY_CONTROL_TOKEN='tok_1'\n",
        mode=0o640,
    )
    env_sh = ROOT / "deploy" / "transfermarkt" / "env.sh"
    script = (
        f'. "{env_sh}"\n'
        'transfermarkt_load_env "$1" || exit $?\n'
        'printf "%s|%s|%s|%s" "${TRANSFERMARKT_RELEASE_ROOT:-}" "${TM_HISTORY_STREAMS:-UNSET}" '
        '"${TRANSFERMARKT_STALE:-UNSET}" "${TRANSFERMARKT_DEPLOY_LOCK_FD:-UNSET}"\n'
    )
    res = subprocess.run(
        ["bash", "-c", script, "x", str(env_file)],
        env={
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "TM_HISTORY_STREAMS": "99",
            "TRANSFERMARKT_STALE": "polluted",
            "TRANSFERMARKT_DEPLOY_LOCK_FD": "8",
        },
        capture_output=True,
        text=True,
    )
    assert res.returncode == 0, res.stderr
    assert res.stdout == "/opt/tm/release-11111111|UNSET|UNSET|8"

    # Rejects `$` substitution and unquoted ` #` inline comment
    for bad_line in ("TM_FOO=$HOME\n", "TM_FOO=bar #inline\n"):
        bad_env = tmp_path / "bad.env"
        _write_file_atomic(bad_env, bad_line)
        bad_res = subprocess.run(
            ["bash", "-c", f'. "{env_sh}"; transfermarkt_load_env "$1"', "x", str(bad_env)],
            capture_output=True,
            text=True,
        )
        assert bad_res.returncode == 2

    # Atomic literal rewrite preserves mode and handles `#` / `&` safely
    upd = subprocess.run(
        [
            "bash",
            "-c",
            f'. "{env_sh}"; transfermarkt_set_env_var "$1" TRANSFERMARKT_RELEASE_ROOT "/opt/tm/release-a&b#c"',
            "x",
            str(env_file),
        ],
        capture_output=True,
        text=True,
    )
    assert upd.returncode == 0, upd.stderr
    assert "TRANSFERMARKT_RELEASE_ROOT=/opt/tm/release-a&b#c\n" in env_file.read_text()
    assert (env_file.stat().st_mode & 0o777) == 0o640


@pytest.mark.unit
def test_transfermarkt_deploy_early_failure_reverts_env_and_pauses_via_metadb(
    tmp_path: Path,
) -> None:
    runtime = tmp_path / "runtime"
    (runtime / "logs").mkdir(parents=True)
    gw_dir = runtime / "gateway-state"
    gw_dir.mkdir()
    releases = tmp_path / "releases"
    old_rel = releases / "release-00001111"
    new_rel = releases / "release-22223333"
    reg_dag_body = (ROOT / "dags" / "dag_discover_transfermarkt_registry.py").read_text(
        encoding="utf-8"
    )
    for rel in (old_rel, new_rel):
        (rel / "deploy" / "transfermarkt").mkdir(parents=True)
        (rel / "dags").mkdir(parents=True)
        _write_file_atomic(rel / "dags" / "dag_discover_transfermarkt_registry.py", reg_dag_body)
        (rel / "deploy" / "transfermarkt" / "airflow.compose.yaml").touch()
        (rel / "deploy" / "transfermarkt" / "gateway.compose.yaml").touch()
        (rel / "deploy" / "transfermarkt" / ".airflowignore").touch()
    platform_env = tmp_path / "platform.env"
    _write_file_atomic(platform_env, "X=1\n")
    pool_file = tmp_path / "pool.json"
    _write_file_atomic(pool_file, '{"proxies":[]}\n')

    env_file = tmp_path / "transfermarkt.env"
    _write_file_atomic(
        env_file,
        "\n".join(
            [
                f"TRANSFERMARKT_RUNTIME_DIR={runtime}",
                f"TRANSFERMARKT_RELEASES_DIR={releases}",
                f"TRANSFERMARKT_RELEASE_ROOT={old_rel}",
                f"TRANSFERMARKT_PLATFORM_ENV_FILE={platform_env}",
                f"TRANSFERMARKT_PROXY_POOL_FILE={pool_file}",
                "TM_PROXY_CONTROL_TOKEN=0123456789abcdef0123456789abcdef",
                "",
            ]
        ),
    )

    paused_dir = tmp_path / "paused"
    paused_dir.mkdir()
    _write_file_atomic(paused_dir / "dag_ingest_transfermarkt", "f\n")

    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    _write_file_atomic(
        fake_bin / "docker",
        f"#!{sys.executable}\n"
        "import pathlib, re, sys\n"
        "args = sys.argv[1:]\n"
        f"pdir = pathlib.Path({str(paused_dir)!r})\n"
        "if args[0] == 'compose':\n"
        "    sys.exit(5)\n"
        "if args[0] == 'exec':\n"
        "    if args[1] == 'transfermarkt-airflow-scheduler':\n"
        "        sys.exit(1)\n"
        "    sql = args[-1]\n"
        "    if 'UPDATE dag SET is_paused=true' in sql:\n"
        "        dag = re.search(r\"dag_id='([^']+)'\", sql).group(1)\n"
        "        (pdir / dag).write_text('t\\n', encoding='utf-8')\n"
        "    elif 'coalesce' in sql and 'is_paused' in sql:\n"
        "        dag = re.search(r\"dag_id='([^']+)'\", sql).group(1)\n"
        "        f = pdir / dag\n"
        "        print(f.read_text(encoding='utf-8').strip() if f.exists() else '-')\n"
        "    else:\n"
        "        print('0')\n"
        "    sys.exit(0)\n"
        "sys.exit(0)\n",
        mode=0o755,
    )

    res = subprocess.run(
        ["bash", str(ROOT / "deploy" / "transfermarkt" / "deploy.sh"), str(new_rel), str(old_rel)],
        env={
            "PATH": f"{fake_bin}:{os.environ.get('PATH', '/usr/bin:/bin')}",
            "TRANSFERMARKT_ENV_FILE": str(env_file),
        },
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert res.returncode == 5
    # Dead scheduler did not block pausing via metadb fallback:
    assert (paused_dir / "dag_ingest_transfermarkt").read_text().strip() == "t"
    # Early failure at gateway-stop reverted TRANSFERMARKT_RELEASE_ROOT back to old_rel:
    assert f"TRANSFERMARKT_RELEASE_ROOT={old_rel}\n" in env_file.read_text()


@pytest.mark.unit
def test_understat_check_is_read_only_and_same_day_deliveries_and_inflight_rollback(
    tmp_path: Path,
) -> None:
    from tests.unit.deploy.test_understat_delivery_script import DAY, Stand

    stand = Stand(tmp_path)
    assert not stand.out.exists()
    sha1 = stand.master({"scrapers/understat/client.py": "VERSION = 2\n"})
    chk = stand.run("--check")
    assert chk.returncode == 0, chk.stdout + chk.stderr
    assert not stand.out.exists(), "--check must not mkdir OUT"
    assert not (stand.state / "understat-auto-deliver.lock").exists(), "--check must not create lock"
    assert not list(stand.state.glob("understat-auto-deliver-attempted-*"))

    # 1st delivery of DAY lands in $OUT/$DAY
    r1 = stand.run()
    assert r1.returncode == 0, r1.stdout + r1.stderr
    assert stand.accepted() == sha1
    assert (stand.out / DAY / "accepted-before").read_text().strip() == stand.base

    # 2nd delivery on the SAME DAY lands in $OUT/${DAY}-2 without clobbering $OUT/$DAY!
    sha2 = stand.master({"scrapers/understat/client.py": "VERSION = 3\n"})
    r2 = stand.run()
    assert r2.returncode == 0, r2.stdout + r2.stderr
    assert stand.accepted() == sha2
    assert (stand.out / DAY / "accepted-before").read_text().strip() == stand.base
    assert (stand.out / f"{DAY}-2" / "accepted-before").read_text().strip() == sha1

    # Simulate crashed 3rd delivery leaving $INFLIGHT = "<sha3> <DAY>-3" and mutated tree:
    bk3 = stand.out / f"{DAY}-3"
    (bk3 / "scrapers" / "understat").mkdir(parents=True)
    _write_file_atomic(bk3 / "accepted-before", f"{sha2}\n")
    _write_file_atomic(bk3 / "files", "M scrapers/understat/client.py\n")
    _write_file_atomic(bk3 / "scrapers" / "understat" / f"client.py.prev-{DAY}-3", "VERSION = 3\n")
    _write_file_atomic(stand.tree / "scrapers" / "understat" / "client.py", "VERSION = 999\n")
    _write_file_atomic(stand.state / "understat-inflight", f"{'f' * 40} {DAY}-3\n")

    r3 = stand.run()
    assert r3.returncode == 1, r3.stdout + r3.stderr
    assert not (stand.state / "understat-inflight").exists()
    assert stand.tree_text("scrapers/understat/client.py") == "VERSION = 3\n"
    assert stand.accepted() == sha2
    assert "автоматически откачена" in stand.tg()


@pytest.mark.unit
def test_whoscored_empty_runs_defer_once_then_auto_rollback_on_second_zero_row_run(
    tmp_path: Path,
) -> None:
    from tests.unit.deploy.test_whoscored_auto_deliver_busy import Stand, git

    stand = Stand(tmp_path)
    # Deliver target first (`phase=delivered` in whoscored-inflight)
    stand.assert_delivered(stand.run())
    inflight = stand.state / "whoscored-inflight"
    assert "phase=delivered" in inflight.read_text()

    # Replace docker stub with one that serves phase=delivered acceptance queries with 0 Bronze rows
    run_counter = tmp_path / "run_id.txt"
    _write_file_atomic(run_counter, "run-1")
    _write_file_atomic(
        stand.bin / "docker",
        f"#!{sys.executable}\n"
        "import pathlib, sys\n"
        "args = sys.argv[1:]\n"
        "if args[0] == 'inspect':\n"
        "    print('image-id' if '{{.Image}}' in args else 'true')\n"
        "    sys.exit(0)\n"
        "if args[0] == 'exec' and 'python' in args and '-i' not in args:\n"
        "    sys.exit(0)\n"
        "if args[0] == 'exec' and '-i' in args:\n"
        "    # measure() inside scheduler container: run embedded python against fake Trino manager!\n"
        "    sys.stdout.write('0,0,4\\n')\n"
        "    sys.exit(0)\n"
        "sql = args[-1].lower()\n"
        f"rid = pathlib.Path({str(run_counter)!r}).read_text().strip()\n"
        "if 'run_id ||' in sql:\n"
        "    print(f'{rid}|success')\n"
        "elif 'string_agg' in sql:\n"
        "    print('discover_catalog=success ingest_matches=success')\n"
        "elif 'select start_date from dag_run' in sql:\n"
        "    print('2026-10-30 06:00:00+00' if rid == 'run-1' else '2026-10-31 06:00:00+00')\n"
        "elif 'from dag_run dr where' in sql:\n"
        "    print('0|0')\n"
        "elif 'next_dagrun_create_after' in sql:\n"
        "    print('0')\n"
        "elif 'select now()' in sql:\n"
        "    print('2026-10-31 07:00:00+00')\n"
        "elif 'has_import_errors = false and last_parsed_time' in sql:\n"
        "    print('2')\n"
        "elif 'from import_error' in sql or 'has_import_errors' in sql:\n"
        "    print('0')\n"
        "else:\n"
        "    print('0')\n",
        mode=0o755,
    )

    # 1st 0-row daily run: deferred (`empty_runs=1`), NOT rolled back yet
    t1 = stand.run()
    assert t1.returncode == 0, t1.stdout + t1.stderr
    assert inflight.exists()
    assert "empty_runs=1" in inflight.read_text()
    assert git(stand.tree, "rev-parse", "HEAD") == stand.target

    # 2nd consecutive 0-row daily run: triggers auto_rollback back to stand.base!
    _write_file_atomic(run_counter, "run-2")
    t2 = stand.run()
    assert t2.returncode == 1, t2.stdout + t2.stderr
    assert not inflight.exists()
    assert git(stand.tree, "rev-parse", "HEAD") == stand.base
    assert (stand.state / "whoscored-rejected").read_text().strip() == stand.target


@pytest.mark.unit
def test_fotmob_barrier_idle_blocks_on_compaction_and_b6_prefix_matches_short_sha(
    tmp_path: Path,
) -> None:
    # 1. FotMob b6_deliver.sh matches 7-8 char TARGET against full 40-char origin/master SHA
    b6_txt = (ROOT / "deploy" / "fotmob" / "b6_deliver.sh").read_text(encoding="utf-8")
    assert 'case "$om_full" in "$TARGET"*)' in b6_txt

    # 2. FotMob delivery_barrier.sh:barrier_idle returns 1 (busy) when compaction is running
    barrier_sh = ROOT / "deploy" / "fotmob" / "delivery_barrier.sh"
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    _write_file_atomic(
        fake_bin / "pgrep",
        "#!/usr/bin/env bash\n"
        'case "$*" in *maintenanc*) exit 0 ;; *) exit 1 ;; esac\n',
        mode=0o755,
    )
    _write_file_atomic(
        fake_bin / "docker",
        "#!/usr/bin/env bash\n"
        'if [ "$2" = stub-metadb ]; then echo 0; exit 0; fi\n'
        "exit 1\n",
        mode=0o755,
    )
    idle_res = subprocess.run(
        [
            "bash",
            "-c",
            f'. "{barrier_sh}"\n'
            "FOTMOB_METADB_CONTAINER=stub-metadb\n"
            "FOTMOB_SCHEDULER_CONTAINER=stub-sched\n"
            "FOTMOB_CAMPAIGN_DIR=/tmp/camp\n"
            "barrier_idle\n",
        ],
        env={"PATH": f"{fake_bin}:{os.environ.get('PATH', '/usr/bin:/bin')}"},
        capture_output=True,
        text=True,
    )
    assert idle_res.returncode == 1


@pytest.mark.unit
def test_watchdogs_flock_contention_returns_zero_without_masking_oserror(
    tmp_path: Path,
) -> None:
    from deploy.espn import espn_stall_watch
    from deploy.sofascore import pipeline_watchdog

    # 1. Contended flock -> both watchdogs return 0 cleanly
    espn_state = tmp_path / "espn_watch.json"
    espn_lock = tmp_path / "espn_watch.json.lock"
    with open(espn_lock, "a", encoding="utf-8") as lfh:
        fcntl.flock(lfh, fcntl.LOCK_EX | fcntl.LOCK_NB)
        assert espn_stall_watch.main(["--dry-run", "--state", str(espn_state)]) == 0

    sofa_state = tmp_path / "sofa_watch.json"
    sofa_snap = tmp_path / "snap.json"
    _write_file_atomic(sofa_snap, "{}\n")
    sofa_lock = tmp_path / "sofa_watch.json.lock"
    with open(sofa_lock, "a", encoding="utf-8") as lfh:
        fcntl.flock(lfh, fcntl.LOCK_EX | fcntl.LOCK_NB)
        assert (
            pipeline_watchdog.main(
                ["--snapshot", str(sofa_snap), "--state", str(sofa_state), "--dry-run"]
            )
            == 0
        )

    # 2. Real filesystem OSError (lock path is a directory) -> NOT swallowed as contention!
    broken_state = tmp_path / "broken.json"
    (tmp_path / "broken.json.lock").mkdir()
    with pytest.raises(OSError):
        espn_stall_watch.main(["--dry-run", "--state", str(broken_state)])


@pytest.mark.unit
def test_round2_transfermarkt_quarantine_rotate_vars_clubelo_check_and_write_accepted(
    tmp_path: Path,
) -> None:
    from tests.unit.deploy.test_transfermarkt_delivery_scripts import DAGS, Stand as TmStand
    from tests.unit.deploy.test_clubelo_delivery_script import Stand as CeStand

    # 1. Transfermarkt: failed rollback when mounts remain on $NEW never unpauses DAGs on $NEW,
    #    clears RESTORE_PENDING (preventing EXIT trap unpause), and actively force-pauses DAGs.
    tm_root = tmp_path / "tm"
    tm_root.mkdir()
    tm_stand = TmStand(tm_root)
    # Simulate deploy.sh on $OLD repinning env to $OLD (rc=6 at scheduler-up), leaving mounts on $NEW!
    bad_old_deploy = tm_stand.old / "deploy" / "transfermarkt" / "deploy.sh"
    _write_file_atomic(
        bad_old_deploy,
        "#!/usr/bin/env bash\n"
        'sed -i "s#^TRANSFERMARKT_RELEASE_ROOT=.*#TRANSFERMARKT_RELEASE_ROOT=$1#" "$TRANSFERMARKT_ENV_FILE"\n'
        "exit 6\n",
        mode=0o755,
    )
    for d in DAGS:
        tm_stand.put(f"paused_{d}", "f")
    res = tm_stand.probe(
        f'RESTORE_PENDING=1\n'
        f'if ! rollback_to_old "{tm_stand.old}" "2026-09-24T01:00:00Z"; then\n'
        f'  quarantine_unrolled_new "{tm_stand.old}"\n'
        f'  exit 1\n'
        f'fi\n'
    )
    assert res.returncode == 1
    for d in DAGS:
        assert (tm_stand.state / f"paused_{d}").read_text().strip() == "t", (
            f"{d} remained unpaused on unrolled $NEW!"
        )

    # 2. Transfermarkt env.sh preserves TRANSFERMARKT_ROTATE_* for rotate_state.sh
    env_file = tmp_path / "rot.env"
    _write_file_atomic(env_file, "TRANSFERMARKT_RELEASE_ROOT=/opt/tm/release-1\n")
    rot_res = subprocess.run(
        [
            "bash",
            "-c",
            f'. "{ROOT / "deploy" / "transfermarkt" / "env.sh"}"; '
            'transfermarkt_load_env "$1" && printf "%s" "${TRANSFERMARKT_ROTATE_KEEP_TREES:-}"',
            "x",
            str(env_file),
        ],
        env={
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "TRANSFERMARKT_ROTATE_KEEP_TREES": "9",
        },
        capture_output=True,
        text=True,
    )
    assert rot_res.returncode == 0 and rot_res.stdout == "9"

    # 3. ClubElo --check does NOT delete $STATE/clubelo-compat-blocked-*
    ce_root = tmp_path / "ce"
    ce_root.mkdir()
    ce_stand = CeStand(ce_root)
    marker = ce_stand.state / "clubelo-compat-blocked-deadbeef1234-cafebabe1234"
    marker.touch()
    ce_stand.master({"scrapers/clubelo/daily.py": "VERSION = 2\n"})
    ce_chk = ce_stand.run("--check")
    assert ce_chk.returncode == 0, ce_chk.stdout + ce_chk.stderr
    assert marker.exists(), "ClubElo --check must not delete compat-blocked markers in $STATE"

    # 4. write_accepted rejects symlink $ACCEPTED.tmp without following it
    for rel_script in ("deploy/sofascore/auto_deliver.sh", "deploy/transfermarkt/auto_deliver.sh"):
        fn_body = _extract_shell_fn(ROOT / rel_script, "write_accepted")
        victim = tmp_path / f"victim_{Path(rel_script).parent.name}"
        _write_file_atomic(victim, "DO_NOT_OVERWRITE\n")
        acc = tmp_path / f"acc_{Path(rel_script).parent.name}"
        acc_tmp = Path(f"{acc}.tmp")
        if acc_tmp.exists() or acc_tmp.is_symlink():
            acc_tmp.unlink()
        acc_tmp.symlink_to(victim)
        w_res = subprocess.run(
            [
                "bash",
                "-c",
                "is_plain(){ [ -f \"$1\" ] && [ ! -L \"$1\" ]; }\n"
                "odd_path(){ { [ -e \"$1\" ] || [ -L \"$1\" ]; } && ! is_plain \"$1\"; }\n"
                "mk_marker(){ odd_path \"$1\" && return 1; { : > \"$1\"; } 2>/dev/null && is_plain \"$1\"; }\n"
                "log(){ :; }\n"
                f"ACCEPTED={str(acc)!r}\n"
                f"{fn_body}\n"
                "write_accepted deadbeef\n",
            ],
            capture_output=True,
            text=True,
        )
        assert w_res.returncode == 1
        assert victim.read_text(encoding="utf-8") == "DO_NOT_OVERWRITE\n"
        assert not acc.exists()
