"""Atomic write behavior and syntax checks for all scripts in deploy/watchdog/."""

from __future__ import annotations

import py_compile
import subprocess
import sys
from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[3]
WATCHDOG_DIR = ROOT / "deploy" / "watchdog"
if str(WATCHDOG_DIR) not in sys.path:
    sys.path.insert(0, str(WATCHDOG_DIR))

import empty_runs_watch  # noqa: E402
import hourly_state  # noqa: E402


def test_hourly_state_atomic_write_text(tmp_path: Path) -> None:
    target = tmp_path / "sub" / "state-latest.md"
    hourly_state._atomic_write_text(str(target), "first\n")
    assert target.read_text(encoding="utf-8") == "first\n"
    hourly_state._atomic_write_text(str(target), "second\n")
    assert target.read_text(encoding="utf-8") == "second\n"
    assert not list(target.parent.glob(".tmp-*"))


def test_empty_runs_watch_atomic_write_text(tmp_path: Path) -> None:
    target = tmp_path / "state" / "empty_runs_state.json"
    empty_runs_watch._atomic_write_text(target, '{"a": 1}')
    assert target.read_text(encoding="utf-8") == '{"a": 1}'
    empty_runs_watch._atomic_write_text(target, '{"a": 2}')
    assert target.read_text(encoding="utf-8") == '{"a": 2}'
    assert not list(target.parent.glob(".tmp-*"))


def test_all_watchdog_python_files_compile(tmp_path: Path) -> None:
    py_files = sorted(WATCHDOG_DIR.glob("*.py"))
    assert len(py_files) == 12
    for path in py_files:
        py_compile.compile(str(path), cfile=str(tmp_path / f"{path.stem}.pyc"), doraise=True)


def test_all_watchdog_shell_scripts_pass_bash_n() -> None:
    sh_files = sorted(WATCHDOG_DIR.glob("*.sh"))
    assert len(sh_files) == 13
    for path in sh_files:
        subprocess.run(["bash", "-n", str(path)], check=True)
