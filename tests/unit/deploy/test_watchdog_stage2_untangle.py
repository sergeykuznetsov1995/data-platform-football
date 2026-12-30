"""Behavioral tests for Stage 2 .local untangling, cutover idempotency, and flexible CPU weights."""

from __future__ import annotations

import importlib.util
import subprocess
from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[3]
WATCHDOG_DIR = ROOT / "deploy" / "watchdog"


def _load_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_status_page_understat_receipt_uses_env_not_local_tasks(tmp_path: Path, monkeypatch) -> None:
    sp = _load_module("stage2_status_page", WATCHDOG_DIR / "status_page.py")
    missing = tmp_path / "missing-receipt.json"
    monkeypatch.setenv("UNDERSTAT_MAINTENANCE_RECEIPT", str(missing))
    assert "техобслуживании" not in sp._understat_pause_reason()

    # Empty env value must fall back to default path rather than evaluating Path("") == cwd.
    monkeypatch.setenv("UNDERSTAT_MAINTENANCE_RECEIPT", "")
    # Default path doesn't exist in CI; just verify it doesn't falsely treat cwd as the receipt.
    default_exists = Path("/var/lib/dpf/watchdog/understat-2278-api-receipt.json").exists()
    assert ("техобслуживании" in sp._understat_pause_reason()) == default_exists

    present = tmp_path / "understat-2278-api-receipt.json"
    present.write_text("{}", encoding="utf-8")
    monkeypatch.setenv("UNDERSTAT_MAINTENANCE_RECEIPT", str(present))
    assert "техобслуживании" in sp._understat_pause_reason()


def test_pin_cpus_modes_with_fake_docker(tmp_path: Path) -> None:
    pin = WATCHDOG_DIR / "pin_cpus.sh"
    bad = subprocess.run(["bash", str(pin), "--bogus"], capture_output=True, text=True, check=False)
    assert bad.returncode == 2

    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    calls_log = tmp_path / "docker_calls.log"
    fake_docker = bin_dir / "docker"
    fake_docker.write_text(
        f"""#!/usr/bin/env bash
if [ "$1" = "ps" ]; then
  echo "id1"; echo "id2"; echo "id3"; echo "id4"
elif [ "$1" = "inspect" ]; then
  fmt="$3"; id="$4"
  case "$id:$fmt" in
    id1:*Name*) echo "/seaweedfs" ;;
    id2:*Name*) echo "/trino" ;;
    id3:*Name*) echo "/identity-airflow-scheduler" ;;
    id4:*Name*) echo "/redis" ;;
    id1:*CpusetCpus*) echo "6-15" ;;
    id2:*CpusetCpus*) echo "0-5" ;;
    id3:*CpusetCpus*) echo "6-15" ;;
    id4:*CpusetCpus*) echo "6-15" ;;
    *CpuShares*) echo "0" ;;
  esac
elif [ "$1" = "update" ]; then
  echo "$*" >> "{calls_log}"
fi
""",
        encoding="utf-8",
    )
    fake_docker.chmod(0o755)
    log_path = tmp_path / "pin.log"
    env = {"PATH": f"{bin_dir}:/usr/bin:/bin", "PIN_LOG": str(log_path)}

    res_check = subprocess.run(["bash", str(pin), "--check"], env=env, capture_output=True, text=True, check=False)
    assert res_check.returncode == 0
    assert "DIFF seaweedfs" in res_check.stdout and "shares='0'->'2048'" in res_check.stdout
    assert "DIFF trino" in res_check.stdout and "shares='0'->'1024'" in res_check.stdout
    assert "DIFF identity-airflow-scheduler" in res_check.stdout and "shares='0'->'256'" in res_check.stdout
    assert "DIFF redis" in res_check.stdout and "shares='0'->'256'" in res_check.stdout
    assert not log_path.exists()
    assert not calls_log.exists()

    res_weights = subprocess.run(["bash", str(pin), "--weights"], env=env, capture_output=True, text=True, check=False)
    assert res_weights.returncode == 0
    calls = calls_log.read_text(encoding="utf-8")
    assert "--cpu-shares 2048 id1" in calls
    assert "--cpu-shares 1024 id2" in calls
    assert "--cpu-shares 256 id3" in calls
    assert "--cpu-shares 256 id4" in calls

    calls_log.unlink()
    res_legacy = subprocess.run(["bash", str(pin), "--legacy-pin"], env=env, capture_output=True, text=True, check=False)
    assert res_legacy.returncode == 0
    legacy_calls = calls_log.read_text(encoding="utf-8")
    assert "--cpuset-cpus 0-5 --cpu-shares 1024 id2" in legacy_calls
    assert "--cpuset-cpus 6-15 --cpu-shares 1024 id1" in legacy_calls
    assert "trino=0-5, others=6-15" in res_legacy.stdout


def test_stage2_cutover_apply_is_idempotent_and_updates_crontab_and_logrotate(tmp_path: Path) -> None:
    cutover = WATCHDOG_DIR / "stage2_cutover.sh"
    bad = subprocess.run(["bash", str(cutover), "--bogus"], capture_output=True, text=True, check=False)
    assert bad.returncode == 2

    local_repo = tmp_path / "local_repo"
    (local_repo / ".local/tasks/1892/state").mkdir(parents=True)
    (local_repo / ".local/tasks/1892/state/apply-state.json").write_text("stale-1892", encoding="utf-8")
    (local_repo / ".local/tasks/2278-understat-recovery").mkdir(parents=True)
    (local_repo / ".local/tasks/2278-understat-recovery/api-receipt.json").write_text("receipt", encoding="utf-8")
    (local_repo / ".local/runtime/sofascore-pipeline-watchdog").mkdir(parents=True)
    (local_repo / ".local/runtime/sofascore-pipeline-watchdog/pauses.json").write_text("stale-p", encoding="utf-8")
    (local_repo / ".local/runtime/sofascore-pipeline-watchdog/state.json").write_text("stale-s", encoding="utf-8")

    wd_dst = tmp_path / "wd_dst"
    wd_dst.mkdir()
    state_wd = tmp_path / "state_wd"
    state_ss = tmp_path / "state_ss"
    logrotate_dir = tmp_path / "logrotate"
    cron_file = tmp_path / "crontab.txt"
    cron_file.write_text(
        f"6 * * * * run --pauses {local_repo}/.local/runtime/sofascore-pipeline-watchdog/pauses.json "
        f"--state {local_repo}/.local/runtime/sofascore-pipeline-watchdog/state.json "
        f">> {local_repo}/.local/runtime/sofascore-pipeline-watchdog/watchdog.log 2>&1\n"
        f"15 * * * * exec {local_repo}/.local/tasks/1892/night_runner.sh\n",
        encoding="utf-8",
    )

    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    fake_crontab = bin_dir / "crontab"
    fake_crontab.write_text(
        f"""#!/usr/bin/env bash
if [ "${{1:-}}" = "-l" ]; then cat "{cron_file}"; else cp "$1" "{cron_file}"; fi
""",
        encoding="utf-8",
    )
    fake_crontab.chmod(0o755)
    fake_docker = bin_dir / "docker"
    fake_docker.write_text("#!/usr/bin/env bash\nexit 0\n", encoding="utf-8")
    fake_docker.chmod(0o755)

    env = {
        "PATH": f"{bin_dir}:/usr/bin:/bin",
        "DPF_REPO": str(ROOT),
        "DPF_LOCAL_REPO": str(local_repo),
        "WATCHDOG_DST": str(wd_dst),
        "STATE_WD": str(state_wd),
        "STATE_SS": str(state_ss),
        "LOGROTATE_DIR": str(logrotate_dir),
        "PIN_LOG": str(state_wd / "pin_cpus.log"),
    }

    r1 = subprocess.run(["bash", str(cutover), "--apply"], env=env, capture_output=True, text=True, check=False)
    assert r1.returncode == 0, r1.stderr
    assert (state_wd / "night-runner/apply-state.json").read_text(encoding="utf-8") == "stale-1892"
    assert (state_ss / "state.json").read_text(encoding="utf-8") == "stale-s"
    new_cron = cron_file.read_text(encoding="utf-8")
    assert ".local/" not in new_cron
    assert f"{wd_dst}/night_runner.sh" in new_cron
    assert f"{state_ss}/watchdog.log" in new_cron
    lr = (logrotate_dir / "dpf-watchdog-varlib").read_text(encoding="utf-8")
    assert f"{state_wd}/*.log" in lr and f"{state_ss}/watchdog.log" in lr

    # Second --apply must NOT overwrite post-cutover live state!
    (state_wd / "night-runner/apply-state.json").write_text("fresh-live", encoding="utf-8")
    (state_ss / "state.json").write_text("fresh-ss", encoding="utf-8")
    r2 = subprocess.run(["bash", str(cutover), "--apply"], env=env, capture_output=True, text=True, check=False)
    assert r2.returncode == 0, r2.stderr
    assert (state_wd / "night-runner/apply-state.json").read_text(encoding="utf-8") == "fresh-live"
    assert (state_ss / "state.json").read_text(encoding="utf-8") == "fresh-ss"


def test_stage2_scripts_have_no_active_local_runtime_defaults() -> None:
    for fname in ("pin_cpus.sh", "night_runner.sh"):
        code_lines = [
            ln for ln in (WATCHDOG_DIR / fname).read_text(encoding="utf-8").splitlines()
            if not ln.lstrip().startswith("#")
        ]
        assert not any(".local/" in ln for ln in code_lines), f"unexpected .local/ in {fname}"
