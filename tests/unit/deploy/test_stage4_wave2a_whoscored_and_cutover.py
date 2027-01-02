"""Unit tests for Stage 4 Wave 2a WhoScored #2882 migration and cutover script."""

from __future__ import annotations

import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[3]
WS_COMPOSE = ROOT / "deploy" / "whoscored" / "airflow.compose.yaml"
WS_AUTO = ROOT / "deploy" / "whoscored" / "auto_deliver.sh"
CUTOVER_SH = ROOT / "deploy" / "watchdog" / "stage4_wave2a_cutover.sh"


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-c", "user.email=t@t", "-c", "user.name=t", *args],
        cwd=str(repo),
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def test_whoscored_airflow_compose_uses_3layer_paths_and_pids_limits(tmp_path: Path) -> None:
    text = WS_COMPOSE.read_text(encoding="utf-8")
    assert "${WHOSCORED_CODE_DIR:-/opt/whoscored}/src:/opt/whoscored-src:ro" in text
    assert "${WHOSCORED_CODE_DIR:-/opt/whoscored}/dags:/opt/airflow/dags:ro" in text
    assert "${WHOSCORED_STATE_DIR:-/var/lib/dpf/whoscored}/logs:/opt/airflow/logs" in text
    assert "${WHOSCORED_STATE_DIR:-/var/lib/dpf/whoscored}/spool:/opt/airflow/spool" in text
    assert "${WHOSCORED_STATE_DIR:-/var/lib/dpf/whoscored}/circuit:/opt/airflow/state/circuit" in text

    doc = yaml.safe_load(text)
    for name, svc in doc["services"].items():
        assert "pids_limit" not in svc, name
        assert svc["deploy"]["resources"]["limits"]["pids"] == 4096, name

    if shutil.which("docker") is not None:
        env = {
            **os.environ,
            "AIRFLOW__CORE__FERNET_KEY": "x",
            "AIRFLOW_DB_PASSWORD": "x",
            "AIRFLOW__WEBSERVER__SECRET_KEY": "x",
            "TRINO_PORT": "8080",
            "TRINO_SRC_WHOSCORED_PASSWORD": "x",
            "S3_ACCESS_KEY": "x",
            "S3_SECRET_KEY": "x",
            "ICEBERG_WAREHOUSE": "w",
            "_AIRFLOW_WWW_USER_USERNAME": "u",
            "_AIRFLOW_WWW_USER_PASSWORD": "p",
        }
        res = subprocess.run(
            [
                "docker",
                "compose",
                "-p",
                "whoscored-airflow",
                "--project-directory",
                str(tmp_path),
                "-f",
                str(WS_COMPOSE),
                "config",
            ],
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert res.returncode == 0, res.stderr
        assert "/opt/whoscored/src" in res.stdout
        assert "/var/lib/dpf/whoscored/logs" in res.stdout


def test_whoscored_auto_deliver_defaults_and_backward_compat() -> None:
    text = WS_AUTO.read_text(encoding="utf-8")
    assert 'RUNTIME="${WHOSCORED_STATE_DIR:-${WHOSCORED_RUNTIME_DIR:-/var/lib/dpf/whoscored}}"' in text
    assert 'CODE_DIR="${WHOSCORED_CODE_DIR:-${WHOSCORED_RUNTIME_DIR:-/opt/whoscored}}"' in text
    assert 'OUT="${OUT:-/var/lib/dpf/whoscored/deliveries}"' in text
    assert 'APPROVED_TARGET_FILE="$STATE/whoscored-approved-target"' in text
    assert 'WHOSCORED_CODE_DIR="$CODE_DIR" WHOSCORED_STATE_DIR="$RUNTIME"' in text


def test_whoscored_approved_target_releases_needs_owner_commit(tmp_path: Path) -> None:
    from tests.unit.deploy.test_whoscored_safe_auto_deliver_guard import _DeliveryStand

    stand = _DeliveryStand(tmp_path)
    target = stand.commit_change("deploy/whoscored/airflow.compose.yaml", "image: data-platform-airflow:v2\n")

    # Without approval, NEEDS_OWNER holds without setting off or latch.
    res_hold = stand.run()
    assert res_hold.returncode == 0, res_hold.stdout + res_hold.stderr
    assert _git(stand.tree, "rev-parse", "HEAD") == stand.base
    assert (stand.state / "whoscored-needs-owner.json").is_file()
    assert not (stand.state / "whoscored-auto-deliver.off").exists()

    # With matching whoscored-approved-target, guard is passed and CI check executes (deploy_to blocks compose recreate).
    approved = stand.state / "whoscored-approved-target"
    approved.write_text(target + "\n", encoding="utf-8")
    res_chk = stand.run("--check")
    assert res_chk.returncode == 0, res_chk.stdout + res_chk.stderr
    assert "NEEDS_OWNER подтверждён владельцем" in res_chk.stdout

    # Routine approved target in scrapers/whoscored/ delivers cleanly and clears approval marker.
    tmp2 = tmp_path / "approved_ok"
    tmp2.mkdir()
    stand2 = _DeliveryStand(tmp2)
    target2 = stand2.commit_change("scrapers/whoscored/parsers.py", 'PARSER_VERSION = "v99"\n')
    res_hold2 = stand2.run()
    assert res_hold2.returncode == 0
    assert (stand2.state / "whoscored-needs-owner.json").is_file()
    (stand2.state / "whoscored-approved-target").write_text(target2 + "\n", encoding="utf-8")
    res_ok = stand2.run()
    assert res_ok.returncode == 0, res_ok.stdout + res_ok.stderr
    assert _git(stand2.tree, "rev-parse", "HEAD") == target2
    assert not (stand2.state / "whoscored-needs-owner.json").exists()
    assert not (stand2.state / "whoscored-approved-target").exists()


def _make_stub(path: Path, body: str) -> None:
    path.write_text("#!/bin/bash\n" + body, encoding="utf-8")
    path.chmod(0o755)


def test_cutover_script_has_no_dotenv_and_archive_plus_fail_closed_gates(tmp_path: Path) -> None:
    text = CUTOVER_SH.read_text(encoding="utf-8")
    assert ("." + "env") not in text
    subprocess.run(["bash", "-n", str(CUTOVER_SH)], check=True)

    # Create dummy git repo with required watchdog files.
    repo = tmp_path / "repo"
    (repo / "deploy" / "watchdog").mkdir(parents=True)
    for f in ("status_page.py", "empty_runs_watch.py", "hourly_state.py", "platform_backup.sh"):
        (repo / "deploy" / "watchdog" / f).write_text("#!/bin/sh\necho ok\n", encoding="utf-8")
    _git(repo, "init", "-q", "-b", "master")
    _git(repo, "add", "-A")
    _git(repo, "commit", "-q", "-m", "init")
    sha = _git(repo, "rev-parse", "HEAD")

    stubs = tmp_path / "bin"
    stubs.mkdir()
    _make_stub(stubs / "docker", 'echo 0\nexit 0\n')
    _make_stub(stubs / "crontab", 'exit 0\n')
    _make_stub(stubs / "pgrep", 'exit 1\n')

    legacy_a0 = tmp_path / "legacy-a0"
    legacy_a0.mkdir()
    (legacy_a0 / "run.log").write_text("a0\n", encoding="utf-8")

    legacy_fbref = tmp_path / "legacy-fbref"
    legacy_fbref.mkdir()
    (legacy_fbref / "status.md").write_text("drain_left=0\n", encoding="utf-8")

    legacy_ws_bf = tmp_path / "legacy-ws-bf"
    legacy_ws_bf.mkdir()
    (legacy_ws_bf / "queue.txt").write_text("q\n", encoding="utf-8")

    legacy_sd = tmp_path / "legacy-sd"
    legacy_sd.mkdir()
    (legacy_sd / "info.log").write_text("sd\n", encoding="utf-8")

    watchdog_dir = tmp_path / "watchdog"
    state_dir = watchdog_dir / "state"
    state_dir.mkdir(parents=True)
    varlib = tmp_path / "varlib"
    backups = varlib / "watchdog" / "backups"
    ws_code = tmp_path / "opt-whoscored"
    ws_state = varlib / "whoscored"
    legacy_ws_rt = tmp_path / "legacy-ws-runtime"
    legacy_ws_rt.mkdir()
    legacy_ws_del = tmp_path / "legacy-ws-deliveries"
    legacy_ws_del.mkdir()

    env = {
        **os.environ,
        "PATH": f"{stubs}:{os.environ['PATH']}",
        "REPO": str(repo),
        "WATCHDOG_DIR": str(watchdog_dir),
        "STATE_DIR": str(state_dir),
        "LIBEXEC_DIR": str(tmp_path / "libexec"),
        "VARLIB_DPF": str(varlib),
        "WHOSCORED_CODE_DIR": str(ws_code),
        "WHOSCORED_STATE_DIR": str(ws_state),
        "BACKUP_ROOT": str(backups),
        "LOGROTATE_FILE": str(tmp_path / "dpf-watchdog-varlib"),
        "LEGACY_A0": str(legacy_a0),
        "LEGACY_FBREF_BACKFILL": str(legacy_fbref),
        "LEGACY_WS_BACKFILL": str(legacy_ws_bf),
        "LEGACY_SOCCERDATA": str(legacy_sd),
        "LEGACY_WS_RUNTIME": str(legacy_ws_rt),
        "LEGACY_WS_DELIVERIES": str(legacy_ws_del),
        "LEGACY_WS_SCRIPT": str(tmp_path / "whoscored-auto-deliver.sh"),
    }

    # --check exits 0 cleanly.
    chk = subprocess.run(["bash", str(CUTOVER_SH), "--check"], env=env, capture_output=True, text=True)
    assert chk.returncode == 0, chk.stdout + chk.stderr
    assert "CHECK_RESULT=OK" in chk.stdout

    # --apply-archive migrates 4 inactive dirs and installs watchdogs + logrotate.
    arc = subprocess.run(["bash", str(CUTOVER_SH), "--apply-archive"], env=env, capture_output=True, text=True)
    assert arc.returncode == 0, arc.stdout + arc.stderr
    assert "APPLY_ARCHIVE_RESULT=OK" in arc.stdout
    assert not legacy_a0.exists() and not legacy_fbref.exists()
    assert not legacy_ws_bf.exists() and not legacy_sd.exists()
    assert (varlib / "fbref" / "history-backfill" / "status.md").read_text(encoding="utf-8") == "drain_left=0\n"
    assert (varlib / "whoscored" / "history-backfill-legacy" / "queue.txt").read_text(encoding="utf-8") == "q\n"
    assert (watchdog_dir / "platform_backup.sh").is_file()
    assert "/var/lib/dpf/whoscored/deliveries/*.log" in (tmp_path / "dpf-watchdog-varlib").read_text(encoding="utf-8")
    bk_match = re.search(r"BACKUP_DIR=(\S+)", arc.stdout)
    assert bk_match is not None
    bk = Path(bk_match.group(1))
    assert (bk / "a0-window-2026-08-03" / "run.log").is_file()
    assert (bk / "soccerdata" / "info.log").is_file()

    # --apply-whoscored fails closed when whoscored-inflight exists.
    (state_dir / "whoscored-accepted").write_text(sha + "\n", encoding="utf-8")
    (state_dir / "whoscored-inflight").write_text("phase=delivered\n", encoding="utf-8")
    ws_inf = subprocess.run(["bash", str(CUTOVER_SH), "--apply-whoscored"], env=env, capture_output=True, text=True)
    assert ws_inf.returncode == 1
    assert "whoscored-inflight" in ws_inf.stderr

    # Remove inflight; --apply-whoscored fails closed when dag_run count != 0.
    (state_dir / "whoscored-inflight").unlink()
    _make_stub(stubs / "docker", 'if [ "$1" = exec ]; then echo 1; exit 0; fi\nexit 0\n')
    ws_busy = subprocess.run(["bash", str(CUTOVER_SH), "--apply-whoscored"], env=env, capture_output=True, text=True)
    assert ws_busy.returncode == 1
    assert "active dag_run" in ws_busy.stderr

    # --apply-whoscored fails closed when psql fails.
    _make_stub(stubs / "docker", 'if [ "$1" = exec ]; then exit 2; fi\nexit 0\n')
    ws_err = subprocess.run(["bash", str(CUTOVER_SH), "--apply-whoscored"], env=env, capture_output=True, text=True)
    assert ws_err.returncode == 1
    assert "metadb query failed" in ws_err.stderr

    # --cleanup-whoscored-legacy fails closed on inflight, legacy mount, legacy crontab, and docker inspect failure.
    (state_dir / "whoscored-inflight").write_text("phase=delivered\n", encoding="utf-8")
    cl_inf = subprocess.run(["bash", str(CUTOVER_SH), "--cleanup-whoscored-legacy"], env=env, capture_output=True, text=True)
    assert cl_inf.returncode == 1

    (state_dir / "whoscored-inflight").unlink()
    _make_stub(stubs / "docker", f'if [ "$1" = inspect ]; then echo {legacy_ws_rt}/src; exit 0; fi\nexit 0\n')
    cl_mnt = subprocess.run(["bash", str(CUTOVER_SH), "--cleanup-whoscored-legacy"], env=env, capture_output=True, text=True)
    assert cl_mnt.returncode == 1
    assert "mounts unexpected" in cl_mnt.stderr

    _make_stub(
        stubs / "docker",
        f'''if [ "$1" = inspect ] && [[ "$*" == *"/opt/whoscored-src"* ]]; then echo {ws_code}/src; exit 0; fi
if [ "$1" = inspect ] && [[ "$*" == *"/opt/airflow/logs"* ]]; then echo {ws_state}/logs; exit 0; fi
if [ "$1" = ps ]; then echo c1; exit 0; fi
if [ "$1" = inspect ]; then exit 1; fi
exit 0
''',
    )
    _make_stub(stubs / "crontab", 'echo "15 * * * * /root/whoscored-auto-deliver.sh"\n')
    cl_cron = subprocess.run(["bash", str(CUTOVER_SH), "--cleanup-whoscored-legacy"], env=env, capture_output=True, text=True)
    assert cl_cron.returncode == 1
    assert "crontab still references" in cl_cron.stderr

    _make_stub(stubs / "crontab", 'exit 0\n')
    cl_insp = subprocess.run(["bash", str(CUTOVER_SH), "--cleanup-whoscored-legacy"], env=env, capture_output=True, text=True)
    assert cl_insp.returncode == 1
    assert "docker inspect failed" in cl_insp.stderr
    assert legacy_ws_rt.is_dir()


def test_hourly_state_fbref_queue_preserves_trend_and_fails(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import sys

    watchdog_dir = str(ROOT / "deploy" / "watchdog")
    if watchdog_dir not in sys.path:
        sys.path.insert(0, watchdog_dir)
    import hourly_state

    status = tmp_path / "status.md"
    status.write_text(
        "run drain_left=10 consec_fails=0\nrun drain_left=7 consec_fails=1\nrun drain_left=3 consec_fails=2\n",
        encoding="utf-8",
    )
    orig_exists = hourly_state.os.path.exists
    orig_open = open

    monkeypatch.setattr(
        hourly_state.os.path,
        "exists",
        lambda p: True if p == "/var/lib/dpf/fbref/history-backfill/status.md" else orig_exists(p),
    )
    monkeypatch.setattr(
        "builtins.open",
        lambda p, *a, **kw: orig_open(status if p == "/var/lib/dpf/fbref/history-backfill/status.md" else p, *a, **kw),
    )
    out = hourly_state.fbref_queue()
    assert "10 -> 7 -> 3" in out
    assert "consec_fails=2" in out
    assert "всего отметок 3" in out


def test_wave2a_apply_whoscored_auto_drains_restores_and_aliases(tmp_path: Path) -> None:
    text = CUTOVER_SH.read_text(encoding="utf-8")
    assert ("." + "env") not in text
    subprocess.run(["bash", "-n", str(CUTOVER_SH)], check=True)

    repo = tmp_path / "repo"
    (repo / "dags").mkdir(parents=True)
    (repo / "deploy" / "whoscored").mkdir(parents=True)
    (repo / "deploy" / "watchdog").mkdir(parents=True)
    for df in ("dag_ingest_whoscored.py", "dag_backfill_whoscored.py"):
        (repo / "dags" / df).write_text("# dag\n", encoding="utf-8")
    (repo / "deploy" / "whoscored" / ".airflowignore").write_text("", encoding="utf-8")
    (repo / "deploy" / "whoscored" / "auto_deliver.sh").write_text("#!/bin/bash\nexit 0\n", encoding="utf-8")
    (repo / "deploy" / "whoscored" / "safe_auto_deliver_guard.py").write_text("# guard\n", encoding="utf-8")
    (repo / "deploy" / "whoscored" / "airflow.compose.yaml").write_text("services: {}\n", encoding="utf-8")
    _git(repo, "init", "-q", "-b", "master")
    _git(repo, "add", "-A")
    _git(repo, "commit", "-q", "-m", "init")
    sha = _git(repo, "rev-parse", "HEAD")

    watchdog_dir = tmp_path / "watchdog"
    state_dir = watchdog_dir / "state"
    state_dir.mkdir(parents=True)
    (state_dir / "whoscored-accepted").write_text(sha + "\n", encoding="utf-8")
    varlib = tmp_path / "varlib"
    ws_code = tmp_path / "opt-whoscored"
    ws_state = varlib / "whoscored"
    legacy_ws_rt = tmp_path / "legacy-ws-runtime"
    for sub in ("logs", "spool", "circuit"):
        (legacy_ws_rt / sub).mkdir(parents=True)
    legacy_ws_del = tmp_path / "legacy-ws-deliveries"
    legacy_ws_del.mkdir()

    sql_log = tmp_path / "sql.log"
    sql_log.write_text("", encoding="utf-8")
    drain_cnt = tmp_path / "drain.cnt"
    drain_cnt.write_text("0\n", encoding="utf-8")
    stubs = tmp_path / "bin"
    stubs.mkdir()
    _make_stub(stubs / "crontab", "exit 0\n")
    _make_stub(stubs / "pgrep", "exit 1\n")
    _make_stub(
        stubs / "docker",
        f'''if [ "$1" = "inspect" ]; then
  if [[ "$*" == *"PidsLimit"* ]]; then echo "4096"; exit 0; fi
  if [[ "$*" == *"Health.Status"* ]]; then echo "healthy"; exit 0; fi
  if [[ "$*" == *"/opt/whoscored-src"* ]]; then echo "{ws_code}/src"; exit 0; fi
  if [[ "$*" == *"/opt/airflow/logs"* ]]; then echo "{ws_state}/logs"; exit 0; fi
  exit 0
fi
if [ "$1" = "ps" ]; then echo ""; exit 0; fi
if [ "$1" = "exec" ]; then
  if [[ "$*" == *"psql"* ]]; then
    sql="$*"
    echo "$sql" >> "{sql_log}"
    if [[ "$sql" == *"SELECT count(*) FROM import_error"* ]]; then
      echo "${{MOCK_WS_IMPORT_ERROR:-0}}"
      exit 0
    fi
    if [[ "$sql" == *"SELECT is_paused FROM dag"* ]]; then
      echo "f"
      exit 0
    fi
    if [[ "$sql" == *"wait_before_next_continuous_run"* ]]; then
      c=$(cat "{drain_cnt}")
      echo $((c + 1)) > "{drain_cnt}"
      if [ "$c" -eq 0 ]; then
        echo "0|1"
      else
        echo "0|0"
      fi
      exit 0
    fi
    if [[ "$sql" == *"UPDATE dag SET is_paused"* ]]; then
      exit 0
    fi
    echo "0"
    exit 0
  fi
  exit 0
fi
exit 0
''',
    )

    env = {
        **os.environ,
        "PATH": f"{stubs}:{os.environ['PATH']}",
        "REPO": str(repo),
        "WATCHDOG_DIR": str(watchdog_dir),
        "STATE_DIR": str(state_dir),
        "LIBEXEC_DIR": str(tmp_path / "libexec"),
        "VARLIB_DPF": str(varlib),
        "WHOSCORED_CODE_DIR": str(ws_code),
        "WHOSCORED_STATE_DIR": str(ws_state),
        "BACKUP_ROOT": str(varlib / "watchdog" / "backups"),
        "LOGROTATE_FILE": str(tmp_path / "dpf-watchdog-varlib"),
        "LEGACY_WS_RUNTIME": str(legacy_ws_rt),
        "LEGACY_WS_DELIVERIES": str(legacy_ws_del),
        "LEGACY_WS_SCRIPT": str(tmp_path / "whoscored-auto-deliver.sh"),
        "WS_DRAIN_SLEEP": "0",
        "WS_HEALTH_SLEEP": "0",
        "WS_DRAIN_WAIT": "10",
    }

    # 1. Happy path: pauses dag_backfill_whoscored, waits for drain, recreates, restores is_paused=false
    res = subprocess.run(["bash", str(CUTOVER_SH), "--apply-whoscored-auto"], env=env, capture_output=True, text=True)
    assert res.returncode == 0, res.stdout + res.stderr
    assert "APPLY_WHOSCORED_RESULT=OK" in res.stdout
    sql_lines = sql_log.read_text(encoding="utf-8")
    assert "wait_before_next_continuous_run" in sql_lines
    assert "UPDATE dag SET is_paused=true WHERE dag_id='dag_backfill_whoscored';" in sql_lines
    assert "UPDATE dag SET is_paused=false WHERE dag_id='dag_backfill_whoscored';" in sql_lines

    # 2. Failure after pause restores is_paused=false via EXIT trap
    sql_log.write_text("", encoding="utf-8")
    drain_cnt.write_text("1\n", encoding="utf-8")
    res_fail = subprocess.run(
        ["bash", str(CUTOVER_SH), "--apply-whoscored-auto"],
        env={**env, "MOCK_WS_IMPORT_ERROR": "1"},
        capture_output=True,
        text=True,
    )
    assert res_fail.returncode != 0
    assert "import_error count after WhoScored cutover = 1" in res_fail.stderr
    sql_fail_lines = sql_log.read_text(encoding="utf-8")
    assert "UPDATE dag SET is_paused=true WHERE dag_id='dag_backfill_whoscored';" in sql_fail_lines
    assert "UPDATE dag SET is_paused=false WHERE dag_id='dag_backfill_whoscored';" in sql_fail_lines

    # 3. Short alias --cleanup-ws-legacy works cleanly
    res_cl = subprocess.run(["bash", str(CUTOVER_SH), "--cleanup-ws-legacy"], env=env, capture_output=True, text=True)
    assert res_cl.returncode == 0, res_cl.stdout + res_cl.stderr
    assert "CLEANUP_WHOSCORED_LEGACY_RESULT=OK" in res_cl.stdout
    assert not legacy_ws_rt.exists()
