"""Behavioral tests for Stage 2 .local untangling and flexible CPU weights."""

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
    reason_missing = sp._understat_pause_reason()
    assert "техобслуживании" not in reason_missing

    present = tmp_path / "understat-2278-api-receipt.json"
    present.write_text("{}", encoding="utf-8")
    monkeypatch.setenv("UNDERSTAT_MAINTENANCE_RECEIPT", str(present))
    reason_present = sp._understat_pause_reason()
    assert "техобслуживании" in reason_present


def test_pin_cpus_rejects_unknown_mode_and_checks_with_fake_docker(tmp_path: Path) -> None:
    pin = WATCHDOG_DIR / "pin_cpus.sh"
    bad = subprocess.run(["bash", str(pin), "--bogus"], capture_output=True, text=True, check=False)
    assert bad.returncode == 2

    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    fake_docker = bin_dir / "docker"
    fake_docker.write_text(
        """#!/usr/bin/env bash
if [ "$1" = "ps" ]; then
  echo "id1"
  echo "id2"
  echo "id3"
elif [ "$1" = "inspect" ]; then
  fmt="$3"; id="$4"
  case "$id:$fmt" in
    id1:*Name*) echo "/seaweedfs" ;;
    id2:*Name*) echo "/trino" ;;
    id3:*Name*) echo "/identity-airflow-scheduler" ;;
    id1:*CpusetCpus*) echo "6-15" ;;
    id2:*CpusetCpus*) echo "0-5" ;;
    id3:*CpusetCpus*) echo "6-15" ;;
    *CpuShares*) echo "0" ;;
  esac
fi
""",
        encoding="utf-8",
    )
    fake_docker.chmod(0o755)
    log_path = tmp_path / "pin.log"
    res = subprocess.run(
        ["bash", str(pin), "--check"],
        env={"PATH": f"{bin_dir}:/usr/bin:/bin", "PIN_LOG": str(log_path)},
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0
    assert "DIFF seaweedfs" in res.stdout and "shares='0'->'2048'" in res.stdout
    assert "DIFF trino" in res.stdout and "shares='0'->'1024'" in res.stdout
    assert "DIFF identity-airflow-scheduler" in res.stdout and "shares='0'->'256'" in res.stdout
    assert not log_path.exists()


def test_stage2_scripts_have_no_active_local_runtime_defaults() -> None:
    for fname in ("pin_cpus.sh", "night_runner.sh"):
        code_lines = [
            ln for ln in (WATCHDOG_DIR / fname).read_text(encoding="utf-8").splitlines()
            if not ln.lstrip().startswith("#")
        ]
        assert not any(".local/" in ln for ln in code_lines), f"unexpected .local/ in {fname}"


def test_stage2_cutover_rejects_bad_mode() -> None:
    cutover = WATCHDOG_DIR / "stage2_cutover.sh"
    bad = subprocess.run(["bash", str(cutover), "--bogus"], capture_output=True, text=True, check=False)
    assert bad.returncode == 2
