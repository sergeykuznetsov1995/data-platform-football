"""Unit tests for Stage 4 Wave 2c SofaScore & FotMob #2882 migration."""

from __future__ import annotations

import importlib
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[3]
SS_AIRFLOW_COMPOSE = ROOT / "deploy" / "sofascore" / "airflow.compose.yaml"
SS_GW_COMPOSE = ROOT / "deploy" / "sofascore" / "gateway.compose.yaml"
FM_COMPOSE = ROOT / "deploy" / "fotmob" / "isolated.compose.yaml"
WAVE2A_SH = ROOT / "deploy" / "watchdog" / "stage4_wave2a_cutover.sh"
WAVE2B_SH = ROOT / "deploy" / "watchdog" / "stage4_wave2b_cutover.sh"
WAVE2C_SH = ROOT / "deploy" / "watchdog" / "stage4_wave2c_cutover.sh"
FM_BACKUP_SH = ROOT / "deploy" / "watchdog" / "fotmob_backup.sh"


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-c", "user.email=t@t", "-c", "user.name=t", *args],
        cwd=str(repo),
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def _make_stub(path: Path, body: str) -> None:
    path.write_text("#!/bin/bash\n" + body, encoding="utf-8")
    path.chmod(0o755)


def test_sofascore_and_fotmob_compose_use_deploy_pids_4096(tmp_path: Path) -> None:
    for compose in (SS_AIRFLOW_COMPOSE, SS_GW_COMPOSE, FM_COMPOSE):
        doc = yaml.safe_load(compose.read_text(encoding="utf-8"))
        for name, svc in doc["services"].items():
            assert "pids_limit" not in svc, (compose.name, name)
            assert svc["deploy"]["resources"]["limits"]["pids"] == 4096, (compose.name, name)

    if shutil.which("docker") is not None:
        ss_gw_cfg = tmp_path / "ss_gw.cfg"
        ss_gw_cfg.write_text(
            "SOFASCORE_GATEWAY_IMAGE=img:pinned\n"
            "SOFASCORE_RELEASE_ROOT=/opt/sofascore/releases/release-7a6a2157\n"
            "SOFASCORE_PROXY_BUDGET_ARTIFACT_ID=" + "a" * 64 + "\n"
            "SOFASCORE_PROXY_POOL_JSON=[]\n"
            "SOFASCORE_GATEWAY_FALLBACK_PROXY_FILE=/etc/data-platform/ss-fallback.list\n"
            "SOFASCORE_PROXY_BUDGET_ARTIFACT_HOST=/var/lib/dpf/sofascore/artifacts/7a6a2157/workload_policy.json\n"
            "SOFASCORE_GATEWAY_STATE_HOST_DIR=/var/lib/dpf/sofascore/gateway-state\n"
            "SOFASCORE_HISTORY_GW_STATE_HOST_DIR=/var/lib/dpf/sofascore/gateway-state-history\n"
            "SOFASCORE_PLAYERS_GW_STATE_HOST_DIR=/var/lib/dpf/sofascore/gateway-state-players\n",
            encoding="utf-8",
        )
        res = subprocess.run(
            [
                "docker", "compose", "-p", "sofascore-gw",
                "--project-directory", str(tmp_path),
                "-f", str(SS_GW_COMPOSE),
                "--env-file", str(ss_gw_cfg),
                "config",
            ],
            capture_output=True, text=True, timeout=30,
        )
        assert res.returncode == 0, res.stderr
        rendered = yaml.safe_load(res.stdout)
        for name, svc in rendered["services"].items():
            assert svc["deploy"]["resources"]["limits"]["pids"] == 4096, name

        fm_cfg = tmp_path / "fm.cfg"
        fm_cfg.write_text(
            "FOTMOB_AIRFLOW_IMAGE=img:pinned\n"
            "FOTMOB_POSTGRES_IMAGE=postgres:16-alpine\n"
            "FOTMOB_RELEASE_ROOT=/opt/fotmob/b6-runtime\n"
            "FOTMOB_DAGBAG_IGNORE_FILE=/var/lib/dpf/fotmob/airflowignore-fotmob.v2\n"
            "FOTMOB_AIRFLOW_DB_PASSWORD=pw\n"
            "AIRFLOW__CORE__FERNET_KEY=fk\n"
            "AIRFLOW__WEBSERVER__SECRET_KEY=sk\n"
            "TRINO_PORT=8080\n"
            "TRINO_SRC_FOTMOB_PASSWORD=tp\n"
            "S3_ACCESS_KEY=ak\n"
            "S3_SECRET_KEY=sk2\n"
            "ICEBERG_WAREHOUSE=football\n"
            "_AIRFLOW_WWW_USER_USERNAME=admin\n"
            "_AIRFLOW_WWW_USER_PASSWORD=pw2\n",
            encoding="utf-8",
        )
        res_fm = subprocess.run(
            [
                "docker", "compose", "-p", "fotmob-airflow",
                "--project-directory", str(tmp_path),
                "-f", str(FM_COMPOSE),
                "--env-file", str(fm_cfg),
                "config",
            ],
            capture_output=True, text=True, timeout=30,
        )
        assert res_fm.returncode == 0, res_fm.stderr
        rendered_fm = yaml.safe_load(res_fm.stdout)
        for name, svc in rendered_fm["services"].items():
            assert svc["deploy"]["resources"]["limits"]["pids"] == 4096, name


def test_wave2_logrotate_includes_sofascore_and_fotmob_logs() -> None:
    for script in (WAVE2A_SH, WAVE2B_SH, WAVE2C_SH):
        text = script.read_text(encoding="utf-8")
        assert "/var/lib/dpf/sofascore/all-men/deploy.log" in text
        assert "/var/lib/dpf/sofascore/auto-deliver/*.log" in text
        assert "/var/lib/dpf/fotmob/history-backfill/logs/*.log" in text
        assert "rsync" not in text


def test_wave2c_resolvers_handle_permission_error_safely(monkeypatch: pytest.MonkeyPatch) -> None:
    watchdog_dir = str(ROOT / "deploy" / "watchdog")
    if watchdog_dir not in sys.path:
        sys.path.insert(0, watchdog_dir)
    status_page = importlib.import_module("status_page")
    fotmob_watch = importlib.import_module("fotmob_red_wave_watch")
    import ast
    janitor_ast = ast.parse((ROOT / "deploy" / "watchdog" / "worktree_janitor.py").read_text(encoding="utf-8"))
    protected_vals = set()
    for node in janitor_ast.body:
        if isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id == "PROTECTED" for t in node.targets):
            protected_vals = ast.literal_eval(node.value)
    from deploy.shared_writer import release as sw_release
    from deploy.sofascore import gateway_lease_watchdog as glw
    from deploy.sofascore import pipeline_watchdog as pw
    from scrapers.sofascore import history_groups_report as hgr
    from scripts import coverage_report as cov
    from scripts import decodo_traffic_report as decodo

    assert "b6-runtime" in protected_vals

    def _deny(self: Path) -> bool:
        raise PermissionError(13, "Permission denied", str(self))

    monkeypatch.setattr(Path, "is_dir", _deny)
    monkeypatch.setattr(Path, "is_file", _deny)
    monkeypatch.setattr(Path, "exists", _deny)

    assert sw_release._dir_exists_safe(Path("/root/sofascore-runtime/auto-deliver")) is False
    assert status_page._resolve_sofascore_gw_state("gateway-state") == Path("/root/sofascore-runtime/gateway-state")
    assert status_page._resolve_fotmob_logs(Path("/legacy/logs")) == Path("/legacy/logs")
    assert decodo._resolve_gateway_bytes("/var/lib/dpf/sofascore/gateway-state/bytes.json", "/root/sofascore-runtime/gateway-state/bytes.json") == Path("/var/lib/dpf/sofascore/gateway-state/bytes.json")
    assert cov._resolve_sofascore_snapshot() == Path("/root/sofascore-runtime/all-men/snapshot.json")
    assert hgr._default_checkpoint_path() == "/root/sofascore-runtime/all-men/history-controller.json"
    assert pw._default_runtime_dir() == Path("/root/sofascore-runtime/all-men")
    assert glw._default_state_dir() == Path("/root/sofascore-runtime/gateway-state")
    assert glw._default_expected_mount() == "/root/dpf-release-aa2ce3ab"
    assert fotmob_watch._dir_exists_safe("/opt/fotmob/b6-runtime") is False


def test_fotmob_backup_dry_run_supports_legacy_campaign_path() -> None:
    res = subprocess.run(["bash", str(FM_BACKUP_SH), "--dry-run"], capture_output=True, text=True, check=True)
    assert "state/driver.log" in res.stdout


def test_stage4_wave2c_check_and_fail_closed_gates(tmp_path: Path) -> None:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    _make_stub(
        bin_dir / "docker",
        """
if [ "$1" = "inspect" ]; then
  if [[ "$*" == *"PidsLimit"* ]]; then echo "4096"; exit 0; fi
  if [[ "$*" == *"Health.Status"* ]]; then echo "healthy"; exit 0; fi
  echo ""
  exit 0
fi
if [ "$1" = "ps" ]; then echo ""; exit 0; fi
if [ "$1" = "exec" ]; then
  if [[ "$*" == *"psql"* ]]; then echo "0"; exit 0; fi
  exit 0
fi
exit 0
""",
    )
    _make_stub(bin_dir / "systemctl", "echo active\n")
    _make_stub(bin_dir / "crontab", "exit 1\n")

    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, "init", "-q")
    for rel in (
        "deploy/sofascore/airflow.compose.yaml",
        "deploy/sofascore/gateway.compose.yaml",
        "deploy/sofascore/auto_deliver.sh",
        "deploy/sofascore/env.sh",
        "deploy/sofascore/run_from_release.sh",
        "deploy/watchdog/status_page.py",
        "deploy/fotmob/isolated.compose.yaml",
    ):
        p = repo / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text("ok\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-qm", "init")
    sha = _git(repo, "rev-parse", "HEAD")

    legacy_ss = tmp_path / "legacy-ss"
    new_ss = tmp_path / "new-ss"
    (legacy_ss / "auto-deliver").mkdir(parents=True)
    ss_releases = tmp_path / "opt-ss"
    old_ss_rel = ss_releases / f"release-{sha[:8]}"
    old_ss_rel.mkdir(parents=True)
    (legacy_ss / "artifacts" / sha[:8]).mkdir(parents=True)
    artifact = legacy_ss / "artifacts" / sha[:8] / "workload_policy.json"
    artifact.write_text("{}\n", encoding="utf-8")
    ss_cfg = tmp_path / "ss.cfg"
    ss_cfg.write_text(
        f"SOFASCORE_RELEASE_ROOT={old_ss_rel}\n"
        f"SOFASCORE_PROXY_BUDGET_ARTIFACT_HOST={artifact}\n"
        f"SOFASCORE_RUNTIME_DIR={legacy_ss}\n",
        encoding="utf-8",
    )

    base_env = {
        **os.environ,
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "REPO": str(repo),
        "WATCHDOG_DIR": str(tmp_path / "wd"),
        "STATE_DIR": str(tmp_path / "state"),
        "LIBEXEC_DIR": str(tmp_path / "libexec"),
        "VARLIB_DPF": str(tmp_path / "varlib"),
        "ETC_DPF": str(tmp_path / "etc"),
        "BACKUP_ROOT": str(tmp_path / "bk"),
        "LOGROTATE_FILE": str(tmp_path / "logrotate.cfg"),
        "LEGACY_SS_RUNTIME": str(legacy_ss),
        "NEW_SS_RUNTIME": str(new_ss),
        "SS_RELEASES_DIR": str(ss_releases),
        "SS_ENV_FILE": str(ss_cfg),
        "NOW_UTC_HHMM": "1200",
    }

    # 1. --check read-only succeeds.
    chk = subprocess.run(["bash", str(WAVE2C_SH), "--check"], env=base_env, capture_output=True, text=True)
    assert chk.returncode == 0, chk.stderr
    assert "CHECK_RESULT=OK" in chk.stdout

    # 2. --apply-sofascore refuses inside daily window 13:55-15:35 UTC.
    win = subprocess.run(
        ["bash", str(WAVE2C_SH), "--apply-sofascore"],
        env={**base_env, "NOW_UTC_HHMM": "1430"},
        capture_output=True, text=True,
    )
    assert win.returncode != 0
    assert "daily window" in win.stderr

    # 2b. --apply-sofascore allows inside 13:55-15:35 UTC when dag_ingest_sofascore is paused ('t').
    _make_stub(
        bin_dir / "docker",
        """
if [ "$1" = "inspect" ]; then
  if [[ "$*" == *"PidsLimit"* ]]; then echo "4096"; exit 0; fi
  if [[ "$*" == *"Health.Status"* ]]; then echo "healthy"; exit 0; fi
  echo ""
  exit 0
fi
if [ "$1" = "ps" ]; then echo ""; exit 0; fi
if [ "$1" = "exec" ]; then
  if [[ "$*" == *"is_paused"* ]]; then echo "t"; exit 0; fi
  if [[ "$*" == *"psql"* ]]; then echo "0"; exit 0; fi
  exit 0
fi
exit 0
""",
    )
    inflight = legacy_ss / "auto-deliver" / "sofascore-inflight"
    inflight.write_text("1\n", encoding="utf-8")
    win_paused = subprocess.run(
        ["bash", str(WAVE2C_SH), "--apply-sofascore"],
        env={**base_env, "NOW_UTC_HHMM": "1430"},
        capture_output=True, text=True,
    )
    assert win_paused.returncode != 0
    assert "daily window" not in win_paused.stderr
    assert "sofascore-inflight" in win_paused.stderr
    inflight.unlink()

    # 3. --apply-sofascore refuses when sofascore-inflight exists.
    inflight = legacy_ss / "auto-deliver" / "sofascore-inflight"
    inflight.write_text("1\n", encoding="utf-8")
    inf = subprocess.run(["bash", str(WAVE2C_SH), "--apply-sofascore"], env=base_env, capture_output=True, text=True)
    assert inf.returncode != 0
    assert "sofascore-inflight" in inf.stderr
    inflight.unlink()


def test_stage4_wave2c_sofascore_and_fotmob_happy_paths_and_cleanup(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, "init", "-q")
    for rel in (
        "deploy/sofascore/airflow.compose.yaml",
        "deploy/sofascore/gateway.compose.yaml",
        "deploy/sofascore/auto_deliver.sh",
        "deploy/sofascore/env.sh",
        "deploy/sofascore/run_from_release.sh",
        "deploy/watchdog/status_page.py",
        "deploy/watchdog/fotmob_backup.sh",
        "deploy/watchdog/fotmob_red_wave_watch.py",
        "deploy/watchdog/worktree_janitor.py",
        "deploy/fotmob/isolated.compose.yaml",
    ):
        p = repo / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text("#!/bin/bash\nexit 0\n" if rel.endswith(".sh") else "ok\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-qm", "init")
    sha = _git(repo, "rev-parse", "HEAD")
    sha8 = sha[:8]

    # Legacy SofaScore setup
    legacy_ss = tmp_path / "legacy-ss"
    new_ss = tmp_path / "new-ss"
    ss_releases = tmp_path / "opt-ss"
    ss_rel = ss_releases / f"release-{sha8}"
    (ss_rel / "deploy" / "sofascore").mkdir(parents=True)
    (legacy_ss / "artifacts" / sha8).mkdir(parents=True)
    art = legacy_ss / "artifacts" / sha8 / "workload_policy.json"
    art.write_text("{}\n", encoding="utf-8")
    for sub in ("auto-deliver", "legacy-scraper-venv", "gateway-state", "gateway-state-history", "gateway-state-players", "all-men"):
        (legacy_ss / sub).mkdir(parents=True)
    (legacy_ss / "auto-deliver" / "sofascore-auto-deliver.off").write_text("1\n", encoding="utf-8")
    (legacy_ss / "all-men" / "snapshot.json").write_text("{}\n", encoding="utf-8")
    (legacy_ss / "all-men" / "state.json.tmp-99").write_text("transient\n", encoding="utf-8")
    (legacy_ss / "all-men" / "template.tmpl").write_text("keep-me\n", encoding="utf-8")
    (legacy_ss / "artifacts" / sha8 / "workload_policy.json").write_text("{}\n", encoding="utf-8")
    (new_ss / "artifacts" / sha8).mkdir(parents=True, exist_ok=True)
    (new_ss / "artifacts" / sha8 / "workload_policy.json").write_text('{"keep":"existing"}\n', encoding="utf-8")
    (legacy_ss / "gateway-state" / "bytes.json").write_text("{}\n", encoding="utf-8")
    (legacy_ss / "gateway-state-players" / "sofascore_allocations.json.tmp-7-abc").write_text("transient\n", encoding="utf-8")
    (legacy_ss / "gateway-state-players" / "bytes.json").write_text('{"ok":1}\n', encoding="utf-8")
    # Pre-seed stale file in new gateway-state to verify update_and_prune removes it.
    (new_ss / "gateway-state").mkdir(parents=True, exist_ok=True)
    (new_ss / "gateway-state" / "obsolete_compacted.wal").write_text("stale\n", encoding="utf-8")
    (new_ss / "gateway-state" / "bytes.json.tmp-old").write_text("stale\n", encoding="utf-8")
    pool_src = legacy_ss / "pool.list"
    fb_src = legacy_ss / "fallback.list"
    tg_src = legacy_ss / "tg.cfg"
    pool_src.write_text("p1\n", encoding="utf-8")
    fb_src.write_text("f1\n", encoding="utf-8")
    tg_src.write_text("t=1\n", encoding="utf-8")

    # Replace ss_rel dir with exact repo commit clone
    shutil.rmtree(ss_rel)
    _git(tmp_path, "clone", "-q", str(repo), str(ss_rel))
    (ss_rel / "deploy" / "sofascore" / "deploy.sh").write_text("#!/bin/bash\nexit 0\n", encoding="utf-8")
    (ss_rel / "deploy" / "sofascore" / "deploy.sh").chmod(0o755)
    assert _git(ss_rel, "rev-parse", "HEAD") == sha

    ss_cfg = tmp_path / "ss.cfg"
    ss_cfg.write_text(
        f"SOFASCORE_RELEASE_ROOT={ss_rel}\n"
        f"SOFASCORE_PROXY_BUDGET_ARTIFACT_HOST={art}\n"
        f"SOFASCORE_RUNTIME_DIR={legacy_ss}\n"
        f"SOFASCORE_ALL_MENS_RUNTIME_HOST_DIR={legacy_ss}/all-men\n"
        f"SOFASCORE_GATEWAY_STATE_HOST_DIR={legacy_ss}/gateway-state\n"
        f"SOFASCORE_HISTORY_GW_STATE_HOST_DIR={legacy_ss}/gateway-state-history\n"
        f"SOFASCORE_PLAYERS_GW_STATE_HOST_DIR={legacy_ss}/gateway-state-players\n"
        f"SOFASCORE_LEGACY_SCRAPER_VENV_HOST_DIR={legacy_ss}/legacy-scraper-venv\n"
        f"SOFASCORE_PROXY_POOL_FILE={pool_src}\n"
        f"SOFASCORE_GATEWAY_FALLBACK_PROXY_FILE={fb_src}\n"
        f"SOFASCORE_TG_ENV={tg_src}\n"
        f"SOFASCORE_AUTO_STATE_DIR={legacy_ss}/auto-deliver\n"
        f"SOFASCORE_AUTO_LOG={legacy_ss}/auto-deliver/auto_deliver.log\n"
        f"# SOFASCORE_DEPLOY_LOCK={legacy_ss}/deploy.lock\n",
        encoding="utf-8",
    )

    # Legacy FotMob setup
    legacy_fm_wt = tmp_path / "legacy-fm-wt"
    new_fm_wt = tmp_path / "opt-fm" / "b6-runtime"
    _git(repo, "worktree", "add", "-q", "-B", "deploy/fotmob-b6-master", str(legacy_fm_wt), sha)
    (legacy_fm_wt / "logs").mkdir(parents=True, exist_ok=True)
    (legacy_fm_wt / "logs" / "a.log").write_text("hi\n", encoding="utf-8")
    legacy_fm_rt = tmp_path / "legacy-fm-rt"
    new_fm_rt = tmp_path / "new-fm-rt"
    legacy_fm_rt.mkdir()
    (legacy_fm_rt / "airflowignore-fotmob.v2").write_text("^dag_other\n", encoding="utf-8")
    legacy_fm_camp = tmp_path / "legacy-fm-camp"
    legacy_fm_camp.mkdir()
    (legacy_fm_camp / "driver.sh").write_text(
        f"#!/bin/bash\nDIR={legacy_fm_camp}\nTREE=${{TREE:-{legacy_fm_wt}}}\n",
        encoding="utf-8",
    )
    fm_plat_cfg = tmp_path / "fm_plat.cfg"
    fm_plat_cfg.write_text("X=1\n", encoding="utf-8")
    fm_cfg = tmp_path / "fm.cfg"
    fm_cfg.write_text(
        f"FOTMOB_RELEASE_ROOT={legacy_fm_wt}\n"
        f"FOTMOB_DAGBAG_IGNORE_FILE={legacy_fm_rt}/airflowignore-fotmob.v2\n"
        f"FOTMOB_CAMPAIGN_DIR={legacy_fm_camp}\n"
        f"FOTMOB_PLATFORM_ENV_FILE={fm_plat_cfg}\n"
        f"# old comment {legacy_fm_rt}/old\n",
        encoding="utf-8",
    )

    mount_mode = tmp_path / "mount_mode.txt"
    mount_mode.write_text("new", encoding="utf-8")
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    _make_stub(
        bin_dir / "docker",
        f"""
MODE=$(cat "{mount_mode}")
if [ "$1" = "compose" ]; then exit 0; fi
if [ "$1" = "ps" ]; then
  if [ "$MODE" = "shared-mounts-legacy-ss" ]; then echo "c1"; else echo ""; fi
  exit 0
fi
if [ "$1" = "inspect" ]; then
  if [[ "$*" == *"PidsLimit"* ]]; then echo "4096"; exit 0; fi
  if [[ "$*" == *"Health.Status"* ]]; then echo "healthy"; exit 0; fi
  if [[ "$*" == *"c1"* ]]; then echo "/airflow-scheduler {legacy_ss}/artifacts/bf2ea6c8/proxy_budget_canary.json"; exit 0; fi
  if [[ "$*" == *"/opt/airflow/runtime/sofascore/all-men"* ]]; then echo "{new_ss}/all-men"; exit 0; fi
  if [[ "$*" == *"sofascore_gw_951"* ]]; then echo "{new_ss}/gateway-state"; exit 0; fi
  if [[ "$*" == *"sofascore_gw_history"* ]]; then echo "{new_ss}/gateway-state-history"; exit 0; fi
  if [[ "$*" == *"sofascore_gw_players"* ]]; then echo "{new_ss}/gateway-state-players"; exit 0; fi
  if [[ "$*" == *"fotmob-airflow-scheduler"* ]] && [[ "$*" == *"/opt/airflow/dags/.airflowignore"* ]]; then echo "{new_fm_rt}/airflowignore-fotmob.v2"; exit 0; fi
  if [[ "$*" == *"fotmob-airflow-scheduler"* ]] && [[ "$*" == *"/opt/airflow/dags"* ]]; then echo "{new_fm_wt}/dags"; exit 0; fi
  if [[ "$*" == *"fotmob-airflow-scheduler"* ]] && [[ "$*" == *"/opt/airflow/logs"* ]]; then echo "{new_fm_wt}/logs"; exit 0; fi
  exit 0
fi
if [ "$1" = "exec" ]; then
  if [[ "$*" == *"is_paused"* ]]; then echo "f"; exit 0; fi
  if [[ "$*" == *"psql"* ]]; then echo "0"; exit 0; fi
  exit 0
fi
exit 0
""",
    )
    _make_stub(bin_dir / "pgrep", "exit 1\n")
    _make_stub(bin_dir / "systemctl", "echo active\n")
    cron_file = tmp_path / "cron.txt"
    cron_file.write_text(f"35 * * * * find {legacy_fm_wt}/logs -type f -mtime +14 -delete\n", encoding="utf-8")
    _make_stub(
        bin_dir / "crontab",
        f"""
if [ "$1" = "-l" ]; then cat "{cron_file}"; exit 0; fi
cp "$1" "{cron_file}"
exit 0
""",
    )

    etc_dir = tmp_path / "etc"
    etc_dir.mkdir()
    env = {
        **os.environ,
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "REPO": str(repo),
        "WATCHDOG_DIR": str(tmp_path / "wd"),
        "STATE_DIR": str(tmp_path / "state"),
        "LIBEXEC_DIR": str(tmp_path / "libexec"),
        "VARLIB_DPF": str(tmp_path / "varlib"),
        "ETC_DPF": str(etc_dir),
        "BACKUP_ROOT": str(tmp_path / "bk"),
        "LOGROTATE_FILE": str(tmp_path / "logrotate.cfg"),
        "LEGACY_SS_RUNTIME": str(legacy_ss),
        "NEW_SS_RUNTIME": str(new_ss),
        "SS_RELEASES_DIR": str(ss_releases),
        "SS_ENV_FILE": str(ss_cfg),
        "NEW_SS_PROXY_POOL_FILE": str(etc_dir / "ss-pool.list"),
        "NEW_SS_FALLBACK_PROXY_FILE": str(etc_dir / "ss-fallback.list"),
        "NEW_SS_TG_ENV": str(etc_dir / "ss-tg.cfg"),
        "LEGACY_FM_WORKTREE": str(legacy_fm_wt),
        "NEW_FM_WORKTREE": str(new_fm_wt),
        "LEGACY_FM_RUNTIME": str(legacy_fm_rt),
        "NEW_FM_RUNTIME": str(new_fm_rt),
        "NEW_FM_IGNORE_FILE": str(new_fm_rt / "airflowignore-fotmob.v2"),
        "LEGACY_FM_CAMPAIGN": str(legacy_fm_camp),
        "NEW_FM_CAMPAIGN": str(new_fm_rt / "history-backfill"),
        "FM_ENV_FILE": str(fm_cfg),
        "NOW_UTC_HHMM": "1200",
        "SOFASCORE_DRAIN_SLEEP": "0",
    }

    # SofaScore apply
    res_ss = subprocess.run(["bash", str(WAVE2C_SH), "--apply-sofascore"], env=env, capture_output=True, text=True)
    assert res_ss.returncode == 0, res_ss.stderr + "\n" + res_ss.stdout
    assert "APPLY_SOFASCORE_RESULT=OK" in res_ss.stdout
    assert (new_ss / "auto-deliver" / "sofascore-auto-deliver.off").exists()
    assert not (new_ss / "gateway-state-players" / "sofascore_allocations.json.tmp-7-abc").exists()
    assert not (new_ss / "all-men" / "state.json.tmp-99").exists()
    assert (new_ss / "all-men" / "template.tmpl").read_text(encoding="utf-8") == "keep-me\n"
    assert (new_ss / "artifacts" / sha8 / "workload_policy.json").read_text(encoding="utf-8") == '{"keep":"existing"}\n'
    assert not (new_ss / "gateway-state" / "obsolete_compacted.wal").exists()
    assert not (new_ss / "gateway-state" / "bytes.json.tmp-old").exists()
    assert (new_ss / "gateway-state-players" / "bytes.json").read_text(encoding="utf-8") == '{"ok":1}\n'
    assert f"SOFASCORE_RUNTIME_DIR={new_ss}" in ss_cfg.read_text(encoding="utf-8")
    assert f"# SOFASCORE_DEPLOY_LOCK={new_ss}/deploy.lock" in ss_cfg.read_text(encoding="utf-8")
    assert (ss_releases / "current").readlink() == Path(f"release-{sha8}")
    assert (tmp_path / "libexec" / "sofascore" / "auto_deliver.sh").is_file()

    # SofaScore cleanup refuses while another container still mounts legacy artifact
    mount_mode.write_text("shared-mounts-legacy-ss", encoding="utf-8")
    blk = subprocess.run(["bash", str(WAVE2C_SH), "--cleanup-sofascore-legacy"], env=env, capture_output=True, text=True)
    assert blk.returncode != 0
    assert "still mount legacy paths" in blk.stderr, blk.stderr[-2000:]

    # SofaScore cleanup succeeds once unmounted (ignoring # comments)
    mount_mode.write_text("new", encoding="utf-8")
    ss_cfg.write_text(ss_cfg.read_text(encoding="utf-8") + f"# old {legacy_ss}\n", encoding="utf-8")
    cln_ss = subprocess.run(["bash", str(WAVE2C_SH), "--cleanup-sofascore-legacy"], env=env, capture_output=True, text=True)
    assert cln_ss.returncode == 0, cln_ss.stderr
    assert "CLEANUP_SOFASCORE_LEGACY_RESULT=OK" in cln_ss.stdout
    assert not legacy_ss.exists()

    # FotMob apply
    res_fm = subprocess.run(["bash", str(WAVE2C_SH), "--apply-fotmob"], env=env, capture_output=True, text=True)
    assert res_fm.returncode == 0, res_fm.stderr + "\n" + res_fm.stdout
    assert "APPLY_FOTMOB_RESULT=OK" in res_fm.stdout
    assert f"FOTMOB_RELEASE_ROOT={new_fm_wt}" in fm_cfg.read_text(encoding="utf-8")
    driver_txt = (new_fm_rt / "history-backfill" / "driver.sh").read_text(encoding="utf-8")
    assert f"DIR={new_fm_rt / 'history-backfill'}" in driver_txt
    assert f"TREE=${{TREE:-{new_fm_wt}}}" in driver_txt
    assert f"{new_fm_wt}/logs" in cron_file.read_text(encoding="utf-8")

    # FotMob cleanup
    cln_fm = subprocess.run(["bash", str(WAVE2C_SH), "--cleanup-fotmob-legacy"], env=env, capture_output=True, text=True)
    assert cln_fm.returncode == 0, cln_fm.stderr
    assert "CLEANUP_FOTMOB_LEGACY_RESULT=OK" in cln_fm.stdout
    assert not legacy_fm_wt.exists()
    assert not legacy_fm_rt.exists()
    assert not legacy_fm_camp.exists()
