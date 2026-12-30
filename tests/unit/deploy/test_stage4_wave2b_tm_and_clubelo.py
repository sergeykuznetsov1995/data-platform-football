"""Unit tests for Stage 4 Wave 2b Transfermarkt & ClubElo #2882 migration."""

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
TM_AIRFLOW_COMPOSE = ROOT / "deploy" / "transfermarkt" / "airflow.compose.yaml"
TM_GW_COMPOSE = ROOT / "deploy" / "transfermarkt" / "gateway.compose.yaml"
CLUBELO_GW_COMPOSE = ROOT / "deploy" / "clubelo" / "gateway.compose.yaml"
WAVE2A_SH = ROOT / "deploy" / "watchdog" / "stage4_wave2a_cutover.sh"
WAVE2B_SH = ROOT / "deploy" / "watchdog" / "stage4_wave2b_cutover.sh"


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


def test_transfermarkt_and_clubelo_compose_use_deploy_pids_4096(tmp_path: Path) -> None:
    for compose in (TM_AIRFLOW_COMPOSE, TM_GW_COMPOSE, CLUBELO_GW_COMPOSE):
        doc = yaml.safe_load(compose.read_text(encoding="utf-8"))
        for name, svc in doc["services"].items():
            assert "pids_limit" not in svc, (compose.name, name)
            assert svc["deploy"]["resources"]["limits"]["pids"] == 4096, (compose.name, name)

    clubelo_doc = yaml.safe_load(CLUBELO_GW_COMPOSE.read_text(encoding="utf-8"))
    assert "container_name" not in clubelo_doc["services"]["clubelo_proxy_filter"]

    if shutil.which("docker") is not None:
        env_file = tmp_path / "ce.cfg"
        env_file.write_text(
            "CLUBELO_GATEWAY_IMAGE=img:pinned\n"
            "CLUBELO_RELEASE_ROOT=/opt/clubelo/releases/release-55a8df71\n"
            "CLUBELO_GATEWAY_STATE_HOST_DIR=/var/lib/dpf/clubelo/gateway-state\n"
            "PROXY_POOL_JSON={}\n"
            "PROXY_FILTER_CONTROL_TOKEN=" + "a" * 32 + "\n"
            "CLUBELO_PROXY_CONTROL_TOKEN=" + "b" * 32 + "\n",
            encoding="utf-8",
        )
        res = subprocess.run(
            [
                "docker",
                "compose",
                "-p",
                "clubelo-gw",
                "--project-directory",
                str(tmp_path),
                "-f",
                str(CLUBELO_GW_COMPOSE),
                "--env-file",
                str(env_file),
                "config",
            ],
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert res.returncode == 0, res.stderr
        assert "pids: 4096" in res.stdout
        assert "/opt/clubelo/releases/release-55a8df71" in res.stdout


def test_wave2a_and_wave2b_logrotate_include_transfermarkt_logs() -> None:
    for script in (WAVE2A_SH, WAVE2B_SH):
        text = script.read_text(encoding="utf-8")
        assert "/var/lib/dpf/transfermarkt/deploy.log" in text
        assert "/var/lib/dpf/transfermarkt/rotate_state.log" in text
        assert "/var/lib/dpf/transfermarkt/auto-deliver/*.log" in text
        assert "rsync" not in text


def test_status_page_and_decodo_and_shared_writer_resolvers(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    watchdog_dir = str(ROOT / "deploy" / "watchdog")
    if watchdog_dir not in sys.path:
        sys.path.insert(0, watchdog_dir)
    status_page = importlib.import_module("status_page")
    from scripts import decodo_traffic_report as decodo
    from deploy.shared_writer import release as sw_release

    assert callable(status_page._resolve_transfermarkt_logs)
    assert callable(status_page._resolve_transfermarkt_gw_state)
    assert callable(decodo._resolve_gateway_bytes)
    assert sw_release.TRANSFERMARKT_STATE in {
        Path("/var/lib/dpf/transfermarkt/auto-deliver"),
        Path("/root/transfermarkt-runtime/auto-deliver"),
    }

    pref = tmp_path / "pref" / "bytes.json"
    leg = tmp_path / "leg" / "bytes.json"
    leg.parent.mkdir(parents=True)
    leg.write_text("{}", encoding="utf-8")
    assert decodo._resolve_gateway_bytes(str(pref), str(leg)) == leg
    pref.parent.mkdir(parents=True)
    pref.write_text("{}", encoding="utf-8")
    assert decodo._resolve_gateway_bytes(str(pref), str(leg)) == pref

    # Simulate non-root CI runner where /root is mode 0700 (PermissionError on stat).
    def _deny(self: Path) -> bool:
        raise PermissionError(13, "Permission denied", str(self))

    monkeypatch.setattr(Path, "exists", _deny)
    assert decodo._resolve_gateway_bytes(str(pref), str(leg)) == pref
    monkeypatch.undo()

    orig_is_dir = Path.is_dir
    monkeypatch.setattr(Path, "is_dir", lambda self: False if str(self).startswith("/var/lib/dpf/transfermarkt") else orig_is_dir(self))
    assert status_page._resolve_transfermarkt_logs() == Path("/root/transfermarkt-runtime/logs")
    assert status_page._resolve_transfermarkt_gw_state() == Path("/root/transfermarkt-runtime/gateway-state")
    monkeypatch.setattr(Path, "is_dir", lambda self: True if str(self).startswith("/var/lib/dpf/transfermarkt") else orig_is_dir(self))
    assert status_page._resolve_transfermarkt_logs() == Path("/var/lib/dpf/transfermarkt/logs")
    assert status_page._resolve_transfermarkt_gw_state() == Path("/var/lib/dpf/transfermarkt/gateway-state")


def test_wave2b_cutover_clubelo_and_tm_fail_closed_and_happy_paths(tmp_path: Path) -> None:
    subprocess.run(["bash", "-n", str(WAVE2B_SH)], check=True)

    # Set up fake repo with required deploy files.
    repo = tmp_path / "repo"
    for sub in ("deploy/watchdog", "deploy/clubelo", "deploy/transfermarkt"):
        (repo / sub).mkdir(parents=True)
    (repo / "deploy/watchdog/status_page.py").write_text("# status\n", encoding="utf-8")
    (repo / "deploy/clubelo/gateway.compose.yaml").write_text("name: clubelo-gw\n", encoding="utf-8")
    (repo / "deploy/transfermarkt/airflow.compose.yaml").write_text("name: transfermarkt-airflow\n", encoding="utf-8")
    (repo / "deploy/transfermarkt/gateway.compose.yaml").write_text("name: transfermarkt-gw\n", encoding="utf-8")
    for f in ("auto_deliver.sh", "rotate_state.sh", "safe_auto_deliver_guard.py"):
        p = repo / "deploy/transfermarkt" / f
        p.write_text("#!/bin/bash\nexit 0\n", encoding="utf-8")
        p.chmod(0o755)
    (repo / "deploy/transfermarkt/env.sh").write_text(
        '''transfermarkt_load_env() {
  local line key value
  while IFS= read -r line || [ -n "$line" ]; do
    case "$line" in ''|'#'*) continue ;; esac
    key=${line%%=*}; value=${line#*=}
    printf -v "$key" '%s' "$value"
  done < "$1"
}
''',
        encoding="utf-8",
    )
    (repo / "deploy/transfermarkt/freeze_release.sh").write_text(
        '''#!/bin/bash
set -euo pipefail
sha="$1"
sha8="${sha:0:8}"
dst="$TM_RELEASES_DIR/release-$sha8"
mkdir -p "$dst/deploy/transfermarkt"
cp -a "$REPO/deploy/transfermarkt/deploy.sh" "$dst/deploy/transfermarkt/deploy.sh"
git -c user.email=t@t -c user.name=t -C "$dst" init -q -b master
git -c user.email=t@t -c user.name=t -C "$dst" add -A
echo "$sha" > "$dst/.sha"
''',
        encoding="utf-8",
    )
    (repo / "deploy/transfermarkt/deploy.sh").write_text("#!/bin/bash\nexit 0\n", encoding="utf-8")
    (repo / "deploy/transfermarkt/deploy.sh").chmod(0o755)
    _git(repo, "init", "-q", "-b", "master")
    _git(repo, "add", "-A")
    _git(repo, "commit", "-q", "-m", "init")
    sha = _git(repo, "rev-parse", "HEAD")
    sha8 = sha[:8]

    # Set up legacy dirs & releases.
    tm_releases = tmp_path / "opt-tm-releases"
    old_tm_rel = tm_releases / "release-00000000"
    (old_tm_rel / "deploy/transfermarkt").mkdir(parents=True)
    _make_stub(old_tm_rel / "deploy/transfermarkt/deploy.sh", "exit 0\n")
    new_tm_rel = tm_releases / f"release-{sha8}"
    new_tm_rel.mkdir(parents=True)
    _git(new_tm_rel, "init", "-q", "-b", "master")
    _git(new_tm_rel, "remote", "add", "origin", str(repo))
    _git(new_tm_rel, "fetch", "-q", "origin", "master")
    _git(new_tm_rel, "checkout", "-q", "--detach", sha)

    legacy_tm = tmp_path / "legacy-tm-rt"
    for sub in ("logs", "gateway-state", "auto-deliver"):
        (legacy_tm / sub).mkdir(parents=True)
    (legacy_tm / "logs/sample.log").write_text("tm-log\n", encoding="utf-8")
    (legacy_tm / "gateway-state/bytes.json").write_text('{"total_mb":1}\n', encoding="utf-8")
    (legacy_tm / "auto-deliver/transfermarkt-auto-deliver.off").write_text("", encoding="utf-8")
    (legacy_tm / "deploy.log").write_text("deployed\n", encoding="utf-8")
    (legacy_tm / "proxy-pool.decodo.json").write_text('{"proxies":[]}\n', encoding="utf-8")
    (legacy_tm / "proxy-pool.decodo.json").chmod(0o600)

    new_tm = tmp_path / "varlib/transfermarkt"
    etc_dpf = tmp_path / "etc-dpf"
    etc_dpf.mkdir()
    tm_env_file = etc_dpf / "transfermarkt.cfg"
    tm_env_file.write_text(
        f"TRANSFERMARKT_RELEASE_ROOT={old_tm_rel}\n"
        f"TRANSFERMARKT_RUNTIME_DIR={legacy_tm}\n"
        f"TRANSFERMARKT_PROXY_POOL_FILE={legacy_tm}/proxy-pool.decodo.json\n"
        f"TRANSFERMARKT_AUTO_STATE_DIR={legacy_tm}/auto-deliver\n"
        f"TRANSFERMARKT_AUTO_LOG={legacy_tm}/auto-deliver/auto_deliver.log\n",
        encoding="utf-8",
    )
    tm_env_file.chmod(0o600)

    legacy_ce = tmp_path / "legacy-ce-rt"
    ce_rel = legacy_ce / "gateway/releases" / ("a" * 40)
    ce_rel.mkdir(parents=True)
    (ce_rel / "marker.txt").write_text("ce\n", encoding="utf-8")
    (legacy_ce / "gateway/state").mkdir(parents=True)
    (legacy_ce / "gateway/state/bytes.json").write_text("{}\n", encoding="utf-8")
    (legacy_ce / "backup-old").mkdir(parents=True)
    (legacy_ce / "backup-old/notes.txt").write_text("keep\n", encoding="utf-8")
    (legacy_ce / "backup-old/leak.env").write_text("SECRET=1\n", encoding="utf-8")
    (legacy_ce / "backup-old/proxy-pool.json").write_text("{}\n", encoding="utf-8")
    (legacy_ce / "gateway/gateway.cfg").write_text("PROXY_POOL_JSON={}\n", encoding="utf-8")
    (legacy_ce / "gateway/gateway.cfg").chmod(0o600)
    ce_env_file = etc_dpf / "clubelo-gateway.cfg"
    ce_env_file.write_text("PROXY_POOL_JSON={}\n", encoding="utf-8")
    ce_env_file.chmod(0o600)

    new_ce_releases = tmp_path / "opt-ce-releases"
    new_ce_state = tmp_path / "varlib/clubelo/gateway-state"
    watchdog_dir = tmp_path / "watchdog"
    watchdog_dir.mkdir()
    logrotate_file = tmp_path / "dpf-watchdog-varlib"
    stubs = tmp_path / "bin"
    stubs.mkdir()

    env = {
        **os.environ,
        "PATH": f"{stubs}:{os.environ['PATH']}",
        "REPO": str(repo),
        "WATCHDOG_DIR": str(watchdog_dir),
        "STATE_DIR": str(watchdog_dir / "state"),
        "LIBEXEC_DIR": str(tmp_path / "libexec"),
        "VARLIB_DPF": str(tmp_path / "varlib"),
        "ETC_DPF": str(etc_dpf),
        "BACKUP_ROOT": str(tmp_path / "varlib/watchdog/backups"),
        "LOGROTATE_FILE": str(logrotate_file),
        "LEGACY_TM_RUNTIME": str(legacy_tm),
        "NEW_TM_RUNTIME": str(new_tm),
        "TM_ENV_FILE": str(tm_env_file),
        "TM_RELEASES_DIR": str(tm_releases),
        "NEW_TM_POOL_FILE": str(etc_dpf / "transfermarkt-proxy-pool.decodo.json"),
        "NEW_TM_HISTORY_POOL_FILE": str(etc_dpf / "transfermarkt-proxy-pool.decodo.history.json"),
        "LEGACY_CLUBELO_RUNTIME": str(legacy_ce),
        "NEW_CLUBELO_RELEASES": str(new_ce_releases),
        "NEW_CLUBELO_GW_STATE": str(new_ce_state),
        "CLUBELO_GW_ENV": str(ce_env_file),
    }

    # --- Fail-closed ClubElo tests ---
    _make_stub(stubs / "docker", 'if [ "$1" = exec ]; then echo 1; exit 0; fi\nexit 0\n')
    r = subprocess.run(["bash", str(WAVE2B_SH), "--apply-clubelo-gw"], env=env, capture_output=True, text=True)
    assert r.returncode == 1 and "active ClubElo" in r.stderr

    _make_stub(stubs / "docker", 'if [ "$1" = exec ]; then exit 2; fi\nexit 0\n')
    r = subprocess.run(["bash", str(WAVE2B_SH), "--apply-clubelo-gw"], env=env, capture_output=True, text=True)
    assert r.returncode == 1 and "metadb query failed" in r.stderr

    now_s = int(subprocess.check_output(["date", "-u", "+%s"]).decode().strip())
    _make_stub(
        stubs / "docker",
        f'if [ "$1" = exec ] && [[ "$*" == *"count(*)"* ]]; then echo 0; exit 0; fi\n'
        f'if [ "$1" = exec ] && [[ "$*" == *"next_dagrun"* ]]; then echo {now_s + 120}; exit 0; fi\nexit 0\n',
    )
    r = subprocess.run(["bash", str(WAVE2B_SH), "--apply-clubelo-gw"], env=env, capture_output=True, text=True)
    assert r.returncode == 1 and "next scheduled run" in r.stderr

    # Fail-closed when /var/lib/clubelo-gw mount is missing.
    _make_stub(
        stubs / "docker",
        f'if [ "$1" = exec ] && [[ "$*" == *"count(*)"* ]]; then echo 0; exit 0; fi\n'
        f'if [ "$1" = exec ] && [[ "$*" == *"next_dagrun"* ]]; then echo {now_s + 3600}; exit 0; fi\n'
        f'if [ "$1" = inspect ] && [[ "$*" == *"/opt/clubelo-repo"* ]]; then echo "{ce_rel}"; exit 0; fi\n'
        f'if [ "$1" = inspect ] && [[ "$*" == *"/var/lib/clubelo-gw"* ]]; then echo ""; exit 0; fi\nexit 0\n',
    )
    r = subprocess.run(["bash", str(WAVE2B_SH), "--apply-clubelo-gw"], env=env, capture_output=True, text=True)
    assert r.returncode == 1 and "/var/lib/clubelo-gw mount missing" in r.stderr

    # --- Happy-path ClubElo cutover ---
    ce_dest = new_ce_releases / ("release-" + "a" * 40)
    _make_stub(
        stubs / "docker",
        f'''if [ "$1" = exec ] && [[ "$*" == *"count(*)"* ]]; then echo 0; exit 0; fi
if [ "$1" = exec ] && [[ "$*" == *"next_dagrun"* ]]; then echo {now_s + 3600}; exit 0; fi
if [ "$1" = exec ]; then exit 0; fi
if [ "$1" = inspect ] && [[ "$*" == *"/opt/clubelo-repo"* ]]; then
  if [ -f "{tmp_path}/ce_swapped" ]; then echo "{ce_dest}"; else echo "{ce_rel}"; fi; exit 0
fi
if [ "$1" = inspect ] && [[ "$*" == *"/var/lib/clubelo-gw"* ]]; then
  if [ -f "{tmp_path}/ce_swapped" ]; then echo "{new_ce_state}"; else echo "{legacy_ce}/gateway/state"; fi; exit 0
fi
if [ "$1" = inspect ] && [[ "$*" == *"Health.Status"* ]]; then echo healthy; exit 0; fi
if [ "$1" = inspect ] && [[ "$*" == *"HostConfig.Memory"* ]]; then echo 1073741824; exit 0; fi
if [ "$1" = inspect ] && [[ "$*" == *"HostConfig.PidsLimit"* ]]; then echo 4096; exit 0; fi
if [ "$1" = inspect ] && [[ "$*" == *"State.Running"* ]]; then echo true; exit 0; fi
if [ "$1" = compose ]; then touch "{tmp_path}/ce_swapped"; exit 0; fi
exit 0
''',
    )
    r = subprocess.run(["bash", str(WAVE2B_SH), "--apply-clubelo-gw"], env=env, capture_output=True, text=True)
    assert r.returncode == 0, r.stdout + r.stderr
    assert "APPLY_CLUBELO_GW_RESULT=OK" in r.stdout
    assert (ce_dest / "marker.txt").read_text(encoding="utf-8") == "ce\n"
    assert (new_ce_releases / "current").is_symlink()
    assert (new_ce_state / "bytes.json").is_file()
    assert (ce_env_file.stat().st_mode & 0o777) == 0o600
    assert str(ce_dest) in ce_env_file.read_text(encoding="utf-8")

    # --- Fail-closed Transfermarkt tests ---
    (legacy_tm / "auto-deliver/transfermarkt-inflight").write_text("x\n", encoding="utf-8")
    r = subprocess.run(["bash", str(WAVE2B_SH), "--apply-transfermarkt"], env=env, capture_output=True, text=True)
    assert r.returncode == 1 and "active marker" in r.stderr
    (legacy_tm / "auto-deliver/transfermarkt-inflight").unlink()

    (legacy_tm / "auto-deliver/transfermarkt-drain.env").write_text("x\n", encoding="utf-8")
    r = subprocess.run(["bash", str(WAVE2B_SH), "--apply-transfermarkt"], env=env, capture_output=True, text=True)
    assert r.returncode == 1 and "active marker" in r.stderr
    (legacy_tm / "auto-deliver/transfermarkt-drain.env").unlink()

    _make_stub(stubs / "docker", 'if [ "$1" = exec ]; then echo 2; exit 0; fi\nexit 0\n')
    r = subprocess.run(["bash", str(WAVE2B_SH), "--apply-transfermarkt"], env=env, capture_output=True, text=True)
    assert r.returncode == 1 and "active dag_run/task_instance" in r.stderr

    _make_stub(stubs / "docker", 'if [ "$1" = exec ]; then exit 2; fi\nexit 0\n')
    r = subprocess.run(["bash", str(WAVE2B_SH), "--apply-transfermarkt"], env=env, capture_output=True, text=True)
    assert r.returncode == 1 and "metadb query failed" in r.stderr

    # --- Happy-path Transfermarkt cutover ---
    _make_stub(
        stubs / "docker",
        f'''if [ "$1" = exec ]; then echo 0; exit 0; fi
if [ "$1" = inspect ] && [[ "$*" == *"/opt/airflow/logs/proxy_filter"* ]]; then echo "{new_tm}/gateway-state"; exit 0; fi
if [ "$1" = inspect ] && [[ "$*" == *"/opt/airflow/logs"* ]]; then echo "{new_tm}/logs"; exit 0; fi
if [ "$1" = inspect ] && [[ "$*" == *"/opt/airflow/gateway-state"* ]]; then echo "{new_tm}/gateway-state"; exit 0; fi
if [ "$1" = inspect ] && [[ "$*" == *"HostConfig.PidsLimit"* ]]; then echo 4096; exit 0; fi
if [ "$1" = inspect ] && [[ "$*" == *"/opt/clubelo-repo"* ]]; then echo "{ce_dest}"; exit 0; fi
if [ "$1" = inspect ] && [[ "$*" == *"/var/lib/clubelo-gw"* ]]; then echo "{new_ce_state}"; exit 0; fi
if [ "$1" = ps ]; then echo c1; exit 0; fi
if [ "$1" = inspect ]; then echo "/c1 {new_tm}/logs {ce_dest}"; exit 0; fi
exit 0
''',
    )
    r = subprocess.run(["bash", str(WAVE2B_SH), "--apply-transfermarkt"], env=env, capture_output=True, text=True)
    assert r.returncode == 0, r.stdout + r.stderr
    assert "APPLY_TRANSFERMARKT_RESULT=OK" in r.stdout
    assert (new_tm / "auto-deliver/transfermarkt-auto-deliver.off").is_file()
    assert (new_tm / "logs/sample.log").read_text(encoding="utf-8") == "tm-log\n"
    assert (etc_dpf / "transfermarkt-proxy-pool.decodo.json").is_file()
    assert ((etc_dpf / "transfermarkt-proxy-pool.decodo.json").stat().st_mode & 0o777) == 0o600
    assert (tm_env_file.stat().st_mode & 0o777) == 0o600
    assert str(new_tm) in tm_env_file.read_text(encoding="utf-8")
    assert str(legacy_tm) not in tm_env_file.read_text(encoding="utf-8")
    assert (tmp_path / "libexec/transfermarkt/safe_auto_deliver_guard.py").is_file()
    assert (tm_releases / "current").is_symlink()

    # --- Fail-closed --cleanup-legacy tests ---
    (new_tm / "auto-deliver/transfermarkt-inflight").write_text("x\n", encoding="utf-8")
    r = subprocess.run(["bash", str(WAVE2B_SH), "--cleanup-legacy"], env=env, capture_output=True, text=True)
    assert r.returncode == 1 and "inflight" in r.stderr
    (new_tm / "auto-deliver/transfermarkt-inflight").unlink()

    _make_stub(
        stubs / "docker",
        f'''if [ "$1" = inspect ] && [[ "$*" == *"/opt/airflow/logs/proxy_filter"* ]]; then echo "{new_tm}/gateway-state"; exit 0; fi
if [ "$1" = inspect ] && [[ "$*" == *"/opt/airflow/logs"* ]]; then echo "{new_tm}/logs"; exit 0; fi
if [ "$1" = inspect ] && [[ "$*" == *"/opt/airflow/gateway-state"* ]]; then echo "{new_tm}/gateway-state"; exit 0; fi
if [ "$1" = inspect ] && [[ "$*" == *"/opt/clubelo-repo"* ]]; then echo "{ce_dest}"; exit 0; fi
if [ "$1" = inspect ] && [[ "$*" == *"/var/lib/clubelo-gw"* ]]; then echo "{new_ce_state}"; exit 0; fi
if [ "$1" = ps ]; then echo c1; exit 0; fi
if [ "$1" = inspect ]; then exit 1; fi
exit 0
''',
    )
    r = subprocess.run(["bash", str(WAVE2B_SH), "--cleanup-legacy"], env=env, capture_output=True, text=True)
    assert r.returncode == 1 and "docker inspect failed" in r.stderr

    # Fail-closed when any container still mounts a legacy path (catches grep -E -F regression).
    _make_stub(
        stubs / "docker",
        f'''if [ "$1" = inspect ] && [[ "$*" == *"/opt/airflow/logs/proxy_filter"* ]]; then echo "{new_tm}/gateway-state"; exit 0; fi
if [ "$1" = inspect ] && [[ "$*" == *"/opt/airflow/logs"* ]]; then echo "{new_tm}/logs"; exit 0; fi
if [ "$1" = inspect ] && [[ "$*" == *"/opt/airflow/gateway-state"* ]]; then echo "{new_tm}/gateway-state"; exit 0; fi
if [ "$1" = inspect ] && [[ "$*" == *"/opt/clubelo-repo"* ]]; then echo "{ce_dest}"; exit 0; fi
if [ "$1" = inspect ] && [[ "$*" == *"/var/lib/clubelo-gw"* ]]; then echo "{new_ce_state}"; exit 0; fi
if [ "$1" = ps ]; then echo c1; exit 0; fi
if [ "$1" = inspect ]; then echo "/other-ctr {legacy_tm}/logs"; exit 0; fi
exit 0
''',
    )
    r = subprocess.run(["bash", str(WAVE2B_SH), "--cleanup-legacy"], env=env, capture_output=True, text=True)
    assert r.returncode == 1 and "still mount legacy paths" in r.stderr

    # Fail-closed when env file is missing/unreadable.
    bad_env = {**env, "TM_ENV_FILE": str(tmp_path / "missing.cfg")}
    r = subprocess.run(["bash", str(WAVE2B_SH), "--cleanup-legacy"], env=bad_env, capture_output=True, text=True)
    assert r.returncode == 1 and "unreadable" in r.stderr

    # Fail-closed --rollback when recorded env backup file is missing.
    fake_bk = tmp_path / "fake-bk"
    fake_bk.mkdir()
    (fake_bk / "tm_env_backup_path.txt").write_text(str(tmp_path / "gone.prev") + "\n", encoding="utf-8")
    r = subprocess.run(["bash", str(WAVE2B_SH), "--rollback", str(fake_bk)], env=env, capture_output=True, text=True)
    assert r.returncode == 1 and "missing recorded Transfermarkt env backup" in r.stderr

    # Happy-path cleanup.
    _make_stub(
        stubs / "docker",
        f'''if [ "$1" = inspect ] && [[ "$*" == *"/opt/airflow/logs/proxy_filter"* ]]; then echo "{new_tm}/gateway-state"; exit 0; fi
if [ "$1" = inspect ] && [[ "$*" == *"/opt/airflow/logs"* ]]; then echo "{new_tm}/logs"; exit 0; fi
if [ "$1" = inspect ] && [[ "$*" == *"/opt/airflow/gateway-state"* ]]; then echo "{new_tm}/gateway-state"; exit 0; fi
if [ "$1" = inspect ] && [[ "$*" == *"/opt/clubelo-repo"* ]]; then echo "{ce_dest}"; exit 0; fi
if [ "$1" = inspect ] && [[ "$*" == *"/var/lib/clubelo-gw"* ]]; then echo "{new_ce_state}"; exit 0; fi
if [ "$1" = ps ]; then echo c1; exit 0; fi
if [ "$1" = inspect ]; then echo "/c1 {new_tm}/logs {ce_dest}"; exit 0; fi
exit 0
''',
    )
    r = subprocess.run(["bash", str(WAVE2B_SH), "--cleanup-legacy"], env=env, capture_output=True, text=True)
    assert r.returncode == 0, r.stdout + r.stderr
    assert "CLEANUP_LEGACY_RESULT=OK" in r.stdout
    assert not legacy_tm.exists() and not legacy_ce.exists()
    # Secrets must NOT be copied into legacy backup dir under /var/lib/dpf.
    legacy_bks = list((tmp_path / "varlib/watchdog/backups").glob("stage4-wave2b-legacy-*"))
    assert len(legacy_bks) == 1
    assert (legacy_bks[0] / "backup-old/notes.txt").read_text(encoding="utf-8") == "keep\n"
    assert not list(legacy_bks[0].rglob("*proxy-pool*"))
    assert not list(legacy_bks[0].rglob("*.cfg"))
    assert not list(legacy_bks[0].rglob("*.env*"))
