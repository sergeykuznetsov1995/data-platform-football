"""Unit & behavioral harness tests for Stage 4 Wave 3 (#2882) base stack migration."""

from __future__ import annotations

import ast
import importlib.util
import os
import stat
import subprocess
import sys
from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[3]
WAVE3_SCRIPT = ROOT / "deploy" / "watchdog" / "stage4_wave3_cutover.sh"
WAVE2A_SCRIPT = ROOT / "deploy" / "watchdog" / "stage4_wave2a_cutover.sh"
PLATFORM_ENV_EXAMPLE = ROOT / "deploy" / "data_platform" / "platform.env.example"


def _load_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_platform_env_example_uses_canonical_paths_and_no_legacy_literals() -> None:
    text = PLATFORM_ENV_EXAMPLE.read_text(encoding="utf-8")
    assert "/root/dpf-" not in text
    assert "-runtime" not in text
    assert "/tmp/" not in text
    assert "DPF_GATEWAY_LOGS_HOST_DIR=/var/lib/dpf/data-platform/logs" in text
    assert "PLATFORM_PROXY_FILE_HOST_PATH=/etc/data-platform/fbref-949-proxys.txt" in text
    assert "FBREF_PROXY_POOL_FILE=/etc/data-platform/platform-proxys.txt" in text
    assert "DPF_WEBSERVER_PROXY_FILE=/etc/data-platform/platform-proxys.txt" in text
    assert "WHOSCORED_PROXY_HOST_FILE=/etc/data-platform/platform-proxys.txt" in text
    assert "WHOSCORED_REGISTRY_DATA_DIR=/var/lib/dpf/data-platform/registry-data" in text
    assert "SOFASCORE_PROXY_BUDGET_ARTIFACT_HOST=/var/lib/dpf/sofascore/artifacts/" in text


def test_active_marker_resolvers_and_oserror_safety(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    sw_release = _load_module("wave3_sw_release", ROOT / "deploy" / "shared_writer" / "release.py")
    sw_host = _load_module("wave3_sw_host", ROOT / "deploy" / "shared_writer" / "host.py")
    fbref_adapter = _load_module("wave3_fbref_adapter", ROOT / "deploy" / "fbref" / "morning_report_adapter.py")
    status_page = _load_module("wave3_status_page", ROOT / "deploy" / "watchdog" / "status_page.py")
    decodo_report = _load_module("wave3_decodo_report", ROOT / "scripts" / "decodo_traffic_report.py")
    janitor_tree = ast.parse((ROOT / "deploy" / "watchdog" / "worktree_janitor.py").read_text(encoding="utf-8"))
    protected = next(
        ast.literal_eval(node.value)
        for node in janitor_tree.body
        if isinstance(node, ast.Assign)
        and any(isinstance(t, ast.Name) and t.id == "PROTECTED" for t in node.targets)
    )

    assert "base-tree" in protected

    # OSError safety on restricted runners
    def _raise_perm(self: Path) -> bool:
        raise PermissionError("denied")

    monkeypatch.setattr(Path, "is_dir", _raise_perm)
    monkeypatch.setattr(Path, "is_file", _raise_perm)
    monkeypatch.setattr(Path, "exists", _raise_perm)

    assert sw_release._resolve_shared_root() == Path("/root/dpf-whoscored-merge")
    assert sw_host._default_shared_root() == Path("/root/dpf-whoscored-merge")
    assert fbref_adapter._default_fbref_report_root() == "/root/dpf-whoscored-merge"
    assert status_page._resolve_fbref_gw_state() == Path("/root/dpf-whoscored-merge/logs/fbref/proxy_filter")
    assert decodo_report._resolve_shared_dp_gateway_bytes(
        "/var/lib/dpf/data-platform/logs/fbref/proxy_filter/bytes.json",
        "/root/dpf-whoscored-merge/logs/fbref/proxy_filter/bytes.json",
    ) == Path("/var/lib/dpf/data-platform/logs/fbref/proxy_filter/bytes.json")

    monkeypatch.undo()

    # Active marker gating: staging directory alone must NOT flip resolvers
    monkeypatch.setattr(Path, "is_dir", lambda self: str(self) == "/opt/data-platform/base-tree")
    assert sw_release._resolve_shared_root() == Path("/root/dpf-whoscored-merge")
    assert sw_host._default_shared_root() == Path("/root/dpf-whoscored-merge")
    assert fbref_adapter._default_fbref_report_root() == "/root/dpf-whoscored-merge"

    # Once both current & base-tree exist, resolvers flip to non-symlink base-tree
    monkeypatch.setattr(
        Path,
        "is_dir",
        lambda self: str(self) in {"/opt/data-platform/current", "/opt/data-platform/base-tree"},
    )
    assert sw_release._resolve_shared_root() == Path("/opt/data-platform/base-tree")
    assert sw_host._default_shared_root() == Path("/opt/data-platform/base-tree")
    assert fbref_adapter._default_fbref_report_root() == "/opt/data-platform/base-tree"

    # Log/bytes resolvers require /var/lib/dpf/data-platform/active
    monkeypatch.setattr(
        Path,
        "is_file",
        lambda self: False,
    )
    monkeypatch.setattr(
        Path,
        "is_dir",
        lambda self: str(self) == "/var/lib/dpf/data-platform/logs/fbref/proxy_filter",
    )
    assert status_page._resolve_fbref_gw_state() == Path("/root/dpf-whoscored-merge/logs/fbref/proxy_filter")

    monkeypatch.setattr(
        Path,
        "is_file",
        lambda self: str(self) == "/var/lib/dpf/data-platform/active",
    )
    assert status_page._resolve_fbref_gw_state() == Path("/var/lib/dpf/data-platform/logs/fbref/proxy_filter")

    monkeypatch.setattr(
        Path,
        "exists",
        lambda self: str(self) == "/var/lib/dpf/data-platform/logs/proxy_filter/bytes.json",
    )
    assert decodo_report._resolve_shared_dp_gateway_bytes(
        "/var/lib/dpf/data-platform/logs/proxy_filter/bytes.json",
        "/root/dpf-whoscored-merge/logs/proxy_filter/bytes.json",
    ) == Path("/var/lib/dpf/data-platform/logs/proxy_filter/bytes.json")


def _write_exe(path: Path, body: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body, encoding="utf-8")
    path.chmod(0o755)


def _make_wave3_sandbox(tmp_path: Path) -> tuple[dict[str, str], dict[str, Path]]:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    repo = tmp_path / "repo"
    (repo / "deploy" / "watchdog").mkdir(parents=True)
    (repo / "deploy" / "data_platform").mkdir(parents=True)
    (repo / "configs" / "seaweedfs").mkdir(parents=True)
    (repo / "logs").mkdir(parents=True)
    (repo / "configs" / "seaweedfs" / "s3.cfg").write_text("{}\n", encoding="utf-8")
    (repo / "deploy" / "data_platform" / "prod.override.yaml").write_text("services: {}\n", encoding="utf-8")
    (repo / "deploy" / "data_platform" / "whoscored-release-registry.compose.yaml").write_text(
        "services: {}\n", encoding="utf-8"
    )
    for wf in ("status_page.py", "platform_backup.sh", "worktree_janitor.py"):
        (repo / "deploy" / "watchdog" / wf).write_text("#!/bin/sh\n# new\n", encoding="utf-8")

    # Initialize mock git repo clean
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.email", "test@example.com"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "Test"], check=True)
    subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
    subprocess.run(["git", "-C", str(repo), "commit", "-q", "-m", "init"], check=True)

    legacy_base = tmp_path / "legacy-base"
    for sub in ("dags", "scrapers", "scripts", "configs/trino", "configs/seaweedfs", "docker/images/postgres", "transform", "logs/proxy_filter", "logs/fbref/proxy_filter", ".git"):
        (legacy_base / sub).mkdir(parents=True)
    (legacy_base / "compose.yaml").write_text(
        "services:\n  app:\n    environment:\n      LEGACY_REF: ${LEGACY_REF:-}\n      ENGINE_REF: ${ENGINE_REF:-}\n",
        encoding="utf-8",
    )
    (legacy_base / "dags" / "custom_live.py").write_text("# in-place modified\n", encoding="utf-8")
    (legacy_base / "configs" / "trino" / "jvm.config").write_text("-Xmx4G\n", encoding="utf-8")
    (legacy_base / "scripts" / "seaweedfs_legacy_entrypoint.sh").write_text("#!/bin/sh\n", encoding="utf-8")
    (legacy_base / "docker" / "images" / "postgres" / "init-databases.sh").write_text("#!/bin/sh\n", encoding="utf-8")
    (legacy_base / "logs" / "proxy_filter" / "bytes.json").write_text('{"b":1}\n', encoding="utf-8")
    (legacy_base / "logs" / "proxy_filter" / "bytes.json.tmp-1234").write_text("transient\n", encoding="utf-8")
    (legacy_base / "logs" / "fbref" / "proxy_filter" / "bytes.json").write_text('{"b":2}\n', encoding="utf-8")
    (legacy_base / "base.cfg").write_text(
        f"PUBLIC_IP=127.0.0.1\nSHARED_KEY=from_layer1\nLEGACY_REF={legacy_base}/foo\nUNUSED_OLD_DIR={tmp_path / 'legacy-fbref'}/stale\n",
        encoding="utf-8",
    )
    (legacy_base / "layer2.cfg").write_text("SHARED_KEY=from_layer2\nLAYER2_ONLY=yes\n", encoding="utf-8")
    (legacy_base / "shared_pool.list").write_text("p1\n", encoding="utf-8")

    legacy_ws954 = tmp_path / "legacy-ws954"
    for sub in ("registry-data/v2", "deploy-949", "fotmob-admission", "proxy-approvals", "proxy-filter-state", "scheduled-pointers"):
        (legacy_ws954 / sub).mkdir(parents=True)
    (legacy_ws954 / "registry-data" / "v2" / "blob").write_text("reg\n", encoding="utf-8")
    (legacy_ws954 / "deploy-949" / "GeoLite2-City.mmdb").write_text("geo\n", encoding="utf-8")
    (legacy_ws954 / "deploy-949" / "old.yaml").write_text("old\n", encoding="utf-8")
    (legacy_ws954 / "notes.md").write_text("note\n", encoding="utf-8")

    legacy_fbref = tmp_path / "legacy-fbref"
    legacy_fbref.mkdir()
    (legacy_fbref / "fbref_pool.list").write_text("f1\n", encoding="utf-8")
    (legacy_fbref / "diag.json").write_text("{}\n", encoding="utf-8")

    legacy_fbref_secrets = tmp_path / "legacy-fbref-secrets"
    legacy_fbref_secrets.mkdir()
    (legacy_fbref_secrets / "README.md").write_text("sec\n", encoding="utf-8")

    legacy_engine29 = tmp_path / "legacy-engine29"
    legacy_engine29.mkdir()

    legacy_stack_rec = tmp_path / "legacy-stack-recovery"
    legacy_stack_rec.mkdir()
    (legacy_stack_rec / "old.yaml").write_text("rec\n", encoding="utf-8")

    legacy_ss = tmp_path / "legacy-ss"
    legacy_ss.mkdir()

    varlib = tmp_path / "varlib"
    canary = varlib / "sofascore" / "artifacts" / "bf2ea6c81e17ace5e13e95427f25c27a1e67c38217dfbf3ed02c92dc14e8f3fe" / "proxy_budget_canary.json"
    canary.parent.mkdir(parents=True)
    canary.write_text('{"ok":true}\n', encoding="utf-8")

    watchdog_dir = tmp_path / "watchdog"
    (watchdog_dir / "state").mkdir(parents=True)
    for wf in ("status_page.py", "platform_backup.sh", "worktree_janitor.py"):
        (watchdog_dir / wf).write_text("#!/bin/sh\n# old\n", encoding="utf-8")
    _write_exe(watchdog_dir / "pin_cpus.sh", "#!/bin/sh\necho PIN_OK\n")

    crontab_file = tmp_path / "crontab.txt"
    crontab_file.write_text(
        "10 * * * * /usr/local/libexec/understat/auto_deliver.sh >> /tmp/u.log 2>&1\n"
        "42 * * * * /usr/local/libexec/clubelo/auto_deliver.sh >> /tmp/c.log 2>&1\n",
        encoding="utf-8",
    )
    docker_log = tmp_path / "docker.log"
    docker_log.write_text("", encoding="utf-8")
    backup_lock = tmp_path / "backups" / ".backup.lock"
    backup_lock.parent.mkdir(parents=True)

    _write_exe(
        bin_dir / "crontab",
        f"""#!/usr/bin/env bash
if [ "${{1:-}}" = "-l" ]; then
  cat "{crontab_file}"
else
  cat "$1" > "{crontab_file}"
fi
""",
    )
    _write_exe(
        bin_dir / "pgrep",
        """#!/usr/bin/env bash
exit 1
""",
    )
    _write_exe(
        bin_dir / "systemctl",
        """#!/usr/bin/env bash
echo "${MOCK_SYSTEMD_STATE:-inactive}"
""",
    )
    _write_exe(
        bin_dir / "docker",
        f"""#!/usr/bin/env bash
echo "docker $*" >> "{docker_log}"
if [ "${{1:-}}" = "ps" ]; then
  echo "${{MOCK_DOCKER_IDS:-c1}}"
  exit 0
fi
if [ "${{1:-}}" = "image" ] && [ "${{2:-}}" = "inspect" ]; then
  if [ "${{MOCK_MISSING_REGISTRY_IMAGE:-0}}" = "1" ]; then
    exit 1
  fi
  exit 0
fi
if [ "${{1:-}}" = "inspect" ]; then
  if [ -n "${{MOCK_INSPECT_REFS:-}}" ] && [[ "$*" == *"wd="* ]]; then
    echo "$MOCK_INSPECT_REFS"
    exit 0
  fi
  if [[ "$*" == *"com.docker.compose.project"* ]] && [[ "$*" == *"Mounts"* ]]; then
    echo "${{MOCK_DRIVER_INSPECT:-fotmob-airflow|/opt/fotmob/b6-runtime/dags }}"
    exit 0
  fi
  if [[ "$*" == *"com.docker.compose.project"* ]] && [[ "$*" != *"wd="* ]] && [[ "$*" != *"working_dir"* ]]; then
    if [ "${{MOCK_REGISTRY_ABSENT:-0}}" = "1" ]; then
      exit 1
    fi
    echo "${{MOCK_REGISTRY_PROJECT:-}}"
    exit 0
  fi
  if [[ "$*" == *"PidsLimit"* ]]; then
    if [[ "$*" == *"trino"* ]] || [[ "$*" == *"flaresolverr"* ]]; then
      echo "8192"
    else
      echo "4096"
    fi
    exit 0
  fi
  if [[ "$*" == *"Health.Status"* ]]; then
    echo "healthy"
    exit 0
  fi
  echo "${{MOCK_INSPECT_WD:-/opt/data-platform/base-tree}}"
  exit 0
fi
if [ "${{1:-}}" = "exec" ]; then
  db="$2"
  sql="${{*}}"
  if [[ "$sql" == *"import_error"* ]]; then
    if [ -n "${{MOCK_IMPORT_ERRORS_FILE:-}}" ] && [ -f "$MOCK_IMPORT_ERRORS_FILE" ]; then
      cnt=$(wc -l < "$MOCK_IMPORT_ERRORS_FILE")
      echo $((cnt + 1)) > "$MOCK_IMPORT_ERRORS_FILE.tmp"
      printf 'x\n' >> "$MOCK_IMPORT_ERRORS_FILE"
      if [ "$cnt" -eq 0 ]; then
        printf '%s\n' "${{MOCK_IMPORT_ERRORS_BEFORE:-}}"
      else
        printf '%s\n' "${{MOCK_IMPORT_ERRORS_AFTER:-${{MOCK_IMPORT_ERRORS_BEFORE:-}}}}"
      fi
      exit 0
    fi
    printf '%s\n' "${{MOCK_IMPORT_ERRORS_BEFORE:-}}"
    exit 0
  fi
  if [[ "$sql" == *"next_dagrun_create_after"* ]]; then
    echo "${{MOCK_NEXT_TS:-0}}"
    exit 0
  fi
  if [ -n "${{MOCK_BUSY_DB:-}}" ] && [ "$db" = "$MOCK_BUSY_DB" ]; then
    echo "1"
    exit 0
  fi
  if [ -n "${{MOCK_FAIL_DB:-}}" ] && [ "$db" = "$MOCK_FAIL_DB" ]; then
    exit 1
  fi
  echo "0"
  exit 0
fi
exit 0
""",
    )

    etc_dir = tmp_path / "etc-dp"
    opt_dir = tmp_path / "opt-dp"
    logrotate_file = tmp_path / "logrotate.conf"
    env = {
        **os.environ,
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "REPO": str(repo),
        "WATCHDOG_DIR": str(watchdog_dir),
        "STATE_DIR": str(watchdog_dir / "state"),
        "VARLIB_DPF": str(varlib),
        "ETC_DPF": str(etc_dir),
        "BACKUP_ROOT": str(varlib / "watchdog" / "backups"),
        "LOGROTATE_FILE": str(logrotate_file),
        "PLATFORM_BACKUP_LOCK": str(backup_lock),
        "LEGACY_BASE_TREE": str(legacy_base),
        "LEGACY_BASE_ENV_FILES": f"{legacy_base / 'base.cfg'}:{legacy_base / 'layer2.cfg'}",
        "LEGACY_PLATFORM_PROXY_FILE": str(legacy_base / "shared_pool.list"),
        "LEGACY_WS954_RUNTIME": str(legacy_ws954),
        "LEGACY_FBREF_RUNTIME": str(legacy_fbref),
        "LEGACY_FBREF_PROXY_FILE": str(legacy_fbref / "fbref_pool.list"),
        "LEGACY_FBREF_SECRETS": str(legacy_fbref_secrets),
        "LEGACY_ENGINE29": str(legacy_engine29),
        "LEGACY_STACK_RECOVERY": str(legacy_stack_rec),
        "LEGACY_SS_RUNTIME": str(legacy_ss),
        "OPT_DP_DIR": str(opt_dir),
        "NEW_BASE_TREE": str(opt_dir / "base-tree"),
        "DP_CURRENT_LINK": str(opt_dir / "current"),
        "NEW_DP_STATE": str(varlib / "data-platform"),
        "DP_ACTIVE_MARKER": str(varlib / "data-platform" / "active"),
        "NEW_PLATFORM_ENV": str(etc_dir / "platform.cfg"),
        "NEW_PLATFORM_PROXY_FILE": str(etc_dir / "platform-pool.list"),
        "NEW_FBREF_PROXY_FILE": str(etc_dir / "fbref-pool.list"),
        "NEW_FBREF_SECRETS_DIR": str(etc_dir / "fbref-949-secrets"),
        "NEW_SS_CANARY_JSON": str(canary),
        "SEAWEEDFS_S3_CONFIG_VAL": str(repo / "configs" / "seaweedfs" / "s3.cfg"),
        "VERIFY_PARITY_SKIP": "1",
        "HEALTH_WAIT_SECONDS": "10",
    }
    paths = {
        "repo": repo,
        "legacy_base": legacy_base,
        "legacy_ws954": legacy_ws954,
        "legacy_fbref": legacy_fbref,
        "legacy_fbref_secrets": legacy_fbref_secrets,
        "legacy_engine29": legacy_engine29,
        "legacy_stack_rec": legacy_stack_rec,
        "legacy_ss": legacy_ss,
        "opt_dir": opt_dir,
        "varlib": varlib,
        "etc_dir": etc_dir,
        "watchdog_dir": watchdog_dir,
        "crontab": crontab_file,
        "docker_log": docker_log,
    }
    return env, paths


def test_wave3_cutover_end_to_end_and_fail_closed_gates(tmp_path: Path) -> None:
    env, p = _make_wave3_sandbox(tmp_path)

    # 1. --check is read-only
    res = subprocess.run([str(WAVE3_SCRIPT), "--check"], env=env, capture_output=True, text=True, check=False)
    assert res.returncode == 0, res.stderr
    assert "CHECK_RESULT=OK" in res.stdout
    assert not (p["opt_dir"] / "base-tree").exists()

    # 2a. --stage fails closed when active legacy reference remains in base.cfg (including engine29/fbref-secrets)
    res = subprocess.run([str(WAVE3_SCRIPT), "--stage"], env=env, capture_output=True, text=True, check=False)
    assert res.returncode != 0
    assert "still has active reference" in res.stderr

    (p["legacy_base"] / "base.cfg").write_text(f"PUBLIC_IP=127.0.0.1\nENGINE_REF={p['legacy_engine29']}\n", encoding="utf-8")
    res = subprocess.run([str(WAVE3_SCRIPT), "--stage"], env=env, capture_output=True, text=True, check=False)
    assert res.returncode != 0
    assert "still has active reference" in res.stderr

    # 2b. --stage merges layered env files (later wins), drops unreferenced legacy-path keys, skips .tmp, creates NO active markers
    (p["legacy_base"] / "base.cfg").write_text(
        f"PUBLIC_IP=127.0.0.1\nSHARED_KEY=from_layer1\nUNUSED_OLD_DIR={p['legacy_fbref']}/stale\n",
        encoding="utf-8",
    )
    res = subprocess.run([str(WAVE3_SCRIPT), "--stage"], env=env, capture_output=True, text=True, check=False)
    assert res.returncode == 0, res.stderr
    assert "dropped unused legacy-path key(s): UNUSED_OLD_DIR" in res.stdout
    assert "BASE_TREE_PARITY_OK" in res.stdout
    assert "STAGE_RESULT=OK" in res.stdout
    assert (p["opt_dir"] / "base-tree" / "dags" / "custom_live.py").read_text(encoding="utf-8") == "# in-place modified\n"
    assert not (p["opt_dir"] / "base-tree" / ".git").exists()
    assert not (p["opt_dir"] / "base-tree" / "logs").exists()
    assert not (p["varlib"] / "data-platform" / "logs" / "proxy_filter" / "bytes.json.tmp-1234").exists()
    assert (p["varlib"] / "data-platform" / "logs" / "proxy_filter" / "bytes.json").is_file()
    assert not (p["opt_dir"] / "current").exists()
    assert not (p["varlib"] / "data-platform" / "active").exists()
    staged_cfg = (p["etc_dir"] / "platform.cfg").read_text(encoding="utf-8")
    assert "UNUSED_OLD_DIR=" not in staged_cfg
    assert "SHARED_KEY=from_layer2" in staged_cfg
    assert "SHARED_KEY=from_layer1" not in staged_cfg
    assert "LAYER2_ONLY=yes" in staged_cfg
    assert f"PLATFORM_PROXY_FILE_HOST_PATH={p['etc_dir']}/fbref-pool.list" in staged_cfg
    assert f"FBREF_PROXY_POOL_FILE={p['etc_dir']}/platform-pool.list" in staged_cfg
    # Verify distinct modes
    assert stat.S_IMODE((p["etc_dir"] / "platform.cfg").stat().st_mode) == 0o600
    assert stat.S_IMODE((p["etc_dir"] / "platform-pool.list").stat().st_mode) == 0o640
    assert stat.S_IMODE((p["etc_dir"] / "fbref-pool.list").stat().st_mode) == 0o640

    # 3. --apply-app-layer fails closed when postgres is busy or inflight exists
    res = subprocess.run(
        [str(WAVE3_SCRIPT), "--apply-app-layer"],
        env={**env, "MOCK_BUSY_DB": "postgres"},
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode != 0
    assert "postgres active=1" in res.stderr

    inflight = p["watchdog_dir"] / "state" / "clubelo-inflight"
    inflight.write_text("busy", encoding="utf-8")
    res = subprocess.run([str(WAVE3_SCRIPT), "--apply-app-layer"], env=env, capture_output=True, text=True, check=False)
    assert res.returncode != 0
    assert "clubelo-inflight" in res.stderr
    inflight.unlink()

    # 4. --apply-app-layer succeeds with unchanged pre-existing legacy import_errors
    legacy_ie = "/opt/airflow/dags/dag_backup_whoscored_storage.py\n/opt/airflow/dags/dag_canary_whoscored_proxy.py"
    ie_counter = tmp_path / "ie_calls.log"
    ie_counter.write_text("", encoding="utf-8")
    res = subprocess.run(
        [str(WAVE3_SCRIPT), "--apply-app-layer"],
        env={
            **env,
            "MOCK_IMPORT_ERRORS_FILE": str(ie_counter),
            "MOCK_IMPORT_ERRORS_BEFORE": legacy_ie,
            "MOCK_IMPORT_ERRORS_AFTER": legacy_ie,
        },
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, res.stderr
    assert "OK import_error baseline preserved (before=2 after=2)" in res.stdout
    assert "APPLY_APP_LAYER_RESULT=OK" in res.stdout
    assert (p["opt_dir"] / "current").is_symlink()
    assert os.readlink(p["opt_dir"] / "current") == "base-tree"
    assert (p["varlib"] / "data-platform" / "active").is_file()
    cron_text = p["crontab"].read_text(encoding="utf-8")
    assert f"TREE={p['opt_dir']}/base-tree /usr/local/libexec/understat/auto_deliver.sh" in cron_text
    assert f"TREE={p['opt_dir']}/base-tree /usr/local/libexec/clubelo/auto_deliver.sh" in cron_text
    docker_ops = p["docker_log"].read_text(encoding="utf-8")
    assert "docker stop -t 15 whoscored-release-registry" in docker_ops
    assert "docker rm -f whoscored-release-registry" in docker_ops
    assert "docker stop -t 15 proxy_filter" in docker_ops
    assert "docker stop -t 15 fbref_proxy_filter" in docker_ops
    assert "up -d --no-deps --force-recreate --no-build airflow-scheduler" in docker_ops

    bk_dir = next(line.split("=", 1)[1] for line in res.stdout.splitlines() if line.startswith("BACKUP_DIR="))

    # 4a. --apply-app-layer fails closed when a NEW import_error appears after recreate
    ie_counter2 = tmp_path / "ie_calls2.log"
    ie_counter2.write_text("", encoding="utf-8")
    res = subprocess.run(
        [str(WAVE3_SCRIPT), "--apply-app-layer"],
        env={
            **env,
            "MOCK_IMPORT_ERRORS_FILE": str(ie_counter2),
            "MOCK_IMPORT_ERRORS_BEFORE": legacy_ie,
            "MOCK_IMPORT_ERRORS_AFTER": legacy_ie + "\n/opt/airflow/dags/dag_broken_new.py",
        },
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode != 0
    assert "new import_error(s) after Wave 3 app-layer cutover" in res.stderr
    assert "dag_broken_new.py" in res.stderr

    # 4b-pre. --rollback fails closed BEFORE touching crontab if a legacy env layer is missing
    cron_before_rb = p["crontab"].read_text(encoding="utf-8")
    res = subprocess.run(
        [str(WAVE3_SCRIPT), "--rollback", bk_dir],
        env={**env, "LEGACY_BASE_ENV_FILES": f"{p['legacy_base'] / 'base.cfg'}:{tmp_path / 'missing.cfg'}"},
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode != 0
    assert "legacy env layer missing" in res.stderr
    assert p["crontab"].read_text(encoding="utf-8") == cron_before_rb

    # 4b. --rollback refuses if core services already moved to NEW_BASE_TREE
    res = subprocess.run(
        [str(WAVE3_SCRIPT), "--rollback", bk_dir],
        env={**env, "MOCK_INSPECT_WD": str(p["opt_dir"] / "base-tree")},
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode != 0
    assert "core service" in res.stderr

    # 4c. --rollback cleanly restores crontab, watchdogs, reverse-syncs gateway logs & removes markers
    (p["varlib"] / "data-platform" / "logs" / "proxy_filter" / "bytes.json").write_text('{"b":99}\n', encoding="utf-8")
    res = subprocess.run(
        [str(WAVE3_SCRIPT), "--rollback", bk_dir],
        env={**env, "MOCK_INSPECT_WD": str(p["legacy_base"])},
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, res.stderr
    assert "ROLLBACK_RESULT=OK" in res.stdout
    assert not (p["opt_dir"] / "current").exists()
    assert not (p["varlib"] / "data-platform" / "active").exists()
    assert "TREE=" not in p["crontab"].read_text(encoding="utf-8")
    assert (p["legacy_base"] / "logs" / "proxy_filter" / "bytes.json").read_text(encoding="utf-8") == '{"b":99}\n'

    # 4c. Re-apply app layer cleanly (idempotent)
    res = subprocess.run([str(WAVE3_SCRIPT), "--apply-app-layer"], env=env, capture_output=True, text=True, check=False)
    assert res.returncode == 0, res.stderr
    assert "APPLY_APP_LAYER_RESULT=OK" in res.stdout
    cron_text = p["crontab"].read_text(encoding="utf-8")
    assert cron_text.count(f"TREE={p['opt_dir']}/base-tree ") == 2

    # 5. --cleanup-app-legacy fails closed when any container references legacy path (including envf label)
    res = subprocess.run(
        [str(WAVE3_SCRIPT), "--cleanup-app-legacy"],
        env={**env, "MOCK_INSPECT_REFS": f"/foo wd={p['legacy_engine29']} cf=x envf= mounts="},
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode != 0
    assert "still reference legacy paths" in res.stderr
    assert p["legacy_engine29"].exists()

    res = subprocess.run(
        [str(WAVE3_SCRIPT), "--cleanup-app-legacy"],
        env={**env, "MOCK_INSPECT_REFS": f"/foo wd= cf=x envf={p['legacy_fbref_secrets']}/a.cfg mounts="},
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode != 0
    assert "still reference legacy paths" in res.stderr
    assert p["legacy_fbref_secrets"].exists()

    # Succeeds when zero refs remain
    res = subprocess.run([str(WAVE3_SCRIPT), "--cleanup-app-legacy"], env=env, capture_output=True, text=True, check=False)
    assert res.returncode == 0, res.stderr
    assert "CLEANUP_APP_LEGACY_RESULT=OK" in res.stdout
    for key in ("legacy_ss", "legacy_ws954", "legacy_fbref", "legacy_fbref_secrets", "legacy_engine29", "legacy_stack_rec"):
        assert not p[key].exists(), key

    # 6. --apply-core-storage fails closed if ANY of 6 metadbs is busy/down or oneshot active
    res = subprocess.run(
        [str(WAVE3_SCRIPT), "--apply-core-storage"],
        env={**env, "MOCK_BUSY_DB": "whoscored-airflow-metadb"},
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode != 0
    assert "whoscored-airflow-metadb active=1" in res.stderr

    res = subprocess.run(
        [str(WAVE3_SCRIPT), "--apply-core-storage"],
        env={**env, "MOCK_FAIL_DB": "fotmob-airflow-metadb"},
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode != 0
    assert "fotmob-airflow-metadb active=err" in res.stderr

    res = subprocess.run(
        [str(WAVE3_SCRIPT), "--apply-core-storage"],
        env={**env, "MOCK_SYSTEMD_STATE": "active"},
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode != 0
    assert "oneshot unit" in res.stderr

    # Succeeds when all 6 metadbs idle
    res = subprocess.run([str(WAVE3_SCRIPT), "--apply-core-storage"], env=env, capture_output=True, text=True, check=False)
    assert res.returncode == 0, res.stderr
    assert "APPLY_CORE_STORAGE_RESULT=OK" in res.stdout

    # 7. --cleanup-base-tree-legacy fails closed if container still mounts legacy_base
    res = subprocess.run(
        [str(WAVE3_SCRIPT), "--cleanup-base-tree-legacy"],
        env={**env, "MOCK_INSPECT_REFS": f"/whoscored-airflow-scheduler wd= cf= mounts={p['legacy_base']}/shared_pool.list"},
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode != 0
    assert "still reference legacy paths" in res.stderr
    assert p["legacy_base"].exists()

    # Succeeds when zero refs remain
    res = subprocess.run([str(WAVE3_SCRIPT), "--cleanup-base-tree-legacy"], env=env, capture_output=True, text=True, check=False)
    assert res.returncode == 0, res.stderr
    assert "CLEANUP_BASE_TREE_LEGACY_RESULT=OK" in res.stdout
    assert not p["legacy_base"].exists()


def test_wave2a_check_reports_proxy_mount_and_pool_file(tmp_path: Path) -> None:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    _write_exe(bin_dir / "docker", "#!/usr/bin/env bash\necho /mock/mount\n")
    _write_exe(bin_dir / "crontab", "#!/usr/bin/env bash\nexit 0\n")
    pool_file = tmp_path / "platform-pool.list"
    pool_file.write_text("p1\n", encoding="utf-8")
    env = {
        **os.environ,
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "REPO": str(ROOT),
        "WS_PROXY_HOST_FILE": str(pool_file),
    }
    res = subprocess.run([str(WAVE2A_SCRIPT), "--check"], env=env, capture_output=True, text=True, check=False)
    assert res.returncode == 0, res.stderr
    assert "WHOSCORED_PROXY_MOUNT=/mock/mount" in res.stdout
    assert "WS_PROXY_HOST_FILE=present" in res.stdout


def test_wave3_driver_check_exempts_isolated_and_blocks_shared_or_host(tmp_path: Path) -> None:
    env, p = _make_wave3_sandbox(tmp_path)
    (p["legacy_base"] / "base.cfg").write_text("PUBLIC_IP=127.0.0.1\n", encoding="utf-8")
    bin_dir = tmp_path / "bin"
    _write_exe(bin_dir / "pgrep", "#!/usr/bin/env bash\necho 4242\n")
    proc_root = tmp_path / "mock-proc"
    (proc_root / "4242").mkdir(parents=True)
    cid = "a" * 64
    env_common = {**env, "PROC_ROOT_OVERRIDE": str(proc_root)}

    # 1. Host process (no docker scope in cgroup) -> blocked fail-closed
    (proc_root / "4242" / "cgroup").write_text("0::/user.slice/session-1.scope\n", encoding="utf-8")
    res = subprocess.run([str(WAVE3_SCRIPT), "--apply-app-layer"], env=env_common, capture_output=True, text=True, check=False)
    assert res.returncode != 0
    assert "active shared scraper driver process found (pid=4242)" in res.stderr

    # 2. Container in data-platform project -> blocked fail-closed
    (proc_root / "4242" / "cgroup").write_text(f"0::/system.slice/docker-{cid}.scope\n", encoding="utf-8")
    res = subprocess.run(
        [str(WAVE3_SCRIPT), "--apply-app-layer"],
        env={**env_common, "MOCK_DRIVER_INSPECT": "data-platform|/opt/other"},
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode != 0
    assert "active shared scraper driver process found (pid=4242, project=data-platform)" in res.stderr

    # 3. Isolated container mounting shared code tree -> blocked fail-closed
    res = subprocess.run(
        [str(WAVE3_SCRIPT), "--apply-app-layer"],
        env={**env_common, "MOCK_DRIVER_INSPECT": f"custom-airflow|{p['legacy_base']}/dags"},
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode != 0
    assert "active shared scraper driver process found" in res.stderr

    # 4. Isolated fotmob-airflow container with non-overlapping mounts -> exempted and succeeds
    res = subprocess.run(
        [str(WAVE3_SCRIPT), "--apply-app-layer"],
        env={**env_common, "MOCK_DRIVER_INSPECT": "fotmob-airflow|/opt/fotmob/b6-runtime/dags"},
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, res.stderr
    assert "OK exempted 1 isolated container scraper PID(s)" in res.stdout
    assert "APPLY_APP_LAYER_RESULT=OK" in res.stdout


def test_wave3_registry_adoption_and_bg_reset_failed(tmp_path: Path) -> None:
    env, p = _make_wave3_sandbox(tmp_path)
    (p["legacy_base"] / "base.cfg").write_text("PUBLIC_IP=127.0.0.1\n", encoding="utf-8")
    bin_dir = tmp_path / "bin"

    # 1. Missing local registry image fails closed BEFORE stopping or removing container
    res = subprocess.run(
        [str(WAVE3_SCRIPT), "--apply-app-layer"],
        env={**env, "MOCK_MISSING_REGISTRY_IMAGE": "1"},
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode != 0
    assert "local image registry:2.8.3 is missing" in res.stderr
    docker_ops = p["docker_log"].read_text(encoding="utf-8")
    assert "docker stop -t 15 whoscored-release-registry" not in docker_ops
    assert "docker rm -f whoscored-release-registry" not in docker_ops

    # 2. Already Compose-managed registry skips docker stop/rm
    p["docker_log"].write_text("", encoding="utf-8")
    res = subprocess.run(
        [str(WAVE3_SCRIPT), "--apply-app-layer"],
        env={**env, "MOCK_REGISTRY_PROJECT": "whoscored-registry"},
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, res.stderr
    assert "APPLY_APP_LAYER_RESULT=OK" in res.stdout
    docker_ops = p["docker_log"].read_text(encoding="utf-8")
    assert "docker stop -t 15 whoscored-release-registry" not in docker_ops
    assert "docker rm -f whoscored-release-registry" not in docker_ops

    # 3. --apply-app-layer-bg resets a failed transient unit before systemd-run
    sys_log = tmp_path / "systemd.log"
    sys_log.write_text("", encoding="utf-8")
    _write_exe(
        bin_dir / "systemctl",
        f"""#!/usr/bin/env bash
echo "systemctl $*" >> "{sys_log}"
if [ "${{1:-}}" = "is-active" ]; then
  echo "${{MOCK_SYSTEMD_STATE:-inactive}}"
fi
exit 0
""",
    )
    _write_exe(
        bin_dir / "systemd-run",
        f"""#!/usr/bin/env bash
echo "systemd-run $*" >> "{sys_log}"
exit 0
""",
    )
    res = subprocess.run(
        [str(WAVE3_SCRIPT), "--apply-app-layer-bg"],
        env={**env, "MOCK_SYSTEMD_STATE": "failed"},
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, res.stderr
    assert "BG_UNIT=dpf-wave3-app" in res.stdout
    ops = sys_log.read_text(encoding="utf-8").splitlines()
    reset_idx = next(i for i, line in enumerate(ops) if line == "systemctl reset-failed dpf-wave3-app.service")
    run_idx = next(i for i, line in enumerate(ops) if line.startswith("systemd-run "))
    assert reset_idx < run_idx


def test_wave3_cleanup_skips_removed_dirs_and_core_auto_restores(tmp_path: Path) -> None:
    env, p = _make_wave3_sandbox(tmp_path)
    (p["legacy_base"] / "base.cfg").write_text("PUBLIC_IP=127.0.0.1\n", encoding="utf-8")
    res = subprocess.run([str(WAVE3_SCRIPT), "--apply-app-layer"], env=env, capture_output=True, text=True, check=False)
    assert res.returncode == 0, res.stderr

    # Simulate /root/sofascore-runtime already deleted while sofascore-airflow-metadb retains historical wd label
    p["legacy_ss"].rmdir()
    res_blk = subprocess.run(
        [str(WAVE3_SCRIPT), "--cleanup-app-legacy"],
        env={
            **env,
            "MOCK_INSPECT_REFS": f"/sofascore-airflow-metadb wd={p['legacy_ss']} cf= envf= mounts=\n/trino wd= cf= envf={p['legacy_engine29']} mounts=",
        },
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_blk.returncode != 0
    assert "still reference legacy paths" in res_blk.stderr
    assert p["legacy_engine29"].exists()

    # With ONLY the already-removed dir appearing in historical container labels, cleanup succeeds
    res_cl = subprocess.run(
        [str(WAVE3_SCRIPT), "--cleanup-app-legacy"],
        env={**env, "MOCK_INSPECT_REFS": f"/sofascore-airflow-metadb wd={p['legacy_ss']} cf= envf= mounts="},
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_cl.returncode == 0, res_cl.stderr
    assert "CLEANUP_APP_LEGACY_RESULT=OK" in res_cl.stdout
    assert not p["legacy_engine29"].exists()

    # Test --apply-core-auto draining continuous SofaScore/WhoScored tasks & restoring on both success and failure
    sql_log = tmp_path / "core_sql.log"
    sql_log.write_text("", encoding="utf-8")
    drain_cnt = tmp_path / "core_drain.cnt"
    drain_cnt.write_text("0\n", encoding="utf-8")
    bin_dir = tmp_path / "bin"
    _write_exe(
        bin_dir / "docker",
        f"""#!/usr/bin/env bash
echo "docker $*" >> "{p['docker_log']}"
if [ "${{1:-}}" = "ps" ]; then echo ""; exit 0; fi
if [ "${{1:-}}" = "inspect" ]; then
  if [[ "$*" == *"PidsLimit"* ]]; then
    if [[ "$*" == *"trino"* ]] || [[ "$*" == *"flaresolverr"* ]]; then echo "8192"; else echo "4096"; fi
    exit 0
  fi
  if [[ "$*" == *"Health.Status"* ]]; then
    if [ "${{MOCK_TRINO_BAD:-0}}" = "1" ] && [[ "$*" == *"trino"* ]]; then echo "unhealthy"; else echo "healthy"; fi
    exit 0
  fi
  echo "{p['opt_dir'] / 'base-tree'}"
  exit 0
fi
if [ "${{1:-}}" = "exec" ]; then
  db="$2"
  sql="${{*}}"
  echo "$db | $sql" >> "{sql_log}"
  if [[ "$sql" == *"FROM slot_pool"* ]]; then
    printf 'sofascore_history_pool\\t3\\nsofascore_players_pool\\t4\\n'
    exit 0
  fi
  if [[ "$sql" == *"SELECT dag_id FROM dag WHERE NOT is_paused"* ]]; then
    printf 'dag_backfill_sofascore_all_mens\\ndag_players_sofascore_all_mens\\n'
    exit 0
  fi
  if [[ "$sql" == *"SELECT is_paused FROM dag WHERE dag_id = 'dag_backfill_whoscored'"* ]]; then
    echo "f"
    exit 0
  fi
  if [[ "$sql" == *"SELECT count(*) FROM task_instance WHERE state IN ('running','queued','restarting')"* ]] && [[ "$sql" != *"dag_run"* ]]; then
    c=$(cat "{drain_cnt}")
    echo $((c + 1)) > "{drain_cnt}"
    if [ "$c" -lt 2 ]; then echo "1"; else echo "0"; fi
    exit 0
  fi
  if [[ "$sql" == *"next_dagrun_create_after"* ]] || [[ "$sql" == *"FROM dag_run"* ]] || [[ "$sql" == *"UPDATE "* ]]; then
    echo "0"
    exit 0
  fi
  echo "0"
  exit 0
fi
exit 0
""",
    )

    core_env = {**env, "CORE_DRAIN_SLEEP": "0", "CORE_DRAIN_WAIT": "10"}
    res_core = subprocess.run([str(WAVE3_SCRIPT), "--apply-core-auto"], env=core_env, capture_output=True, text=True, check=False)
    assert res_core.returncode == 0, res_core.stderr
    assert "APPLY_CORE_STORAGE_RESULT=OK" in res_core.stdout
    logs = sql_log.read_text(encoding="utf-8")
    assert "UPDATE slot_pool SET slots=0" in logs
    assert "UPDATE slot_pool SET slots=3 WHERE pool='sofascore_history_pool';" in logs
    assert "UPDATE slot_pool SET slots=4 WHERE pool='sofascore_players_pool';" in logs
    assert "UPDATE dag SET is_paused=false WHERE dag_id='dag_backfill_sofascore_all_mens';" in logs
    assert "UPDATE dag SET is_paused=false WHERE dag_id='dag_backfill_whoscored';" in logs

    # Failure during recreate restores pools & pause flags via EXIT trap
    sql_log.write_text("", encoding="utf-8")
    drain_cnt.write_text("2\n", encoding="utf-8")
    res_fail = subprocess.run(
        [str(WAVE3_SCRIPT), "--apply-core-auto"],
        env={**core_env, "MOCK_TRINO_BAD": "1"},
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_fail.returncode != 0
    assert "trino entered bad state: unhealthy" in res_fail.stderr
    logs_fail = sql_log.read_text(encoding="utf-8")
    assert "UPDATE slot_pool SET slots=3 WHERE pool='sofascore_history_pool';" in logs_fail
    assert "UPDATE dag SET is_paused=false WHERE dag_id='dag_backfill_whoscored';" in logs_fail

    # Short alias --cleanup-base-tree works
    res_cb = subprocess.run([str(WAVE3_SCRIPT), "--cleanup-base-tree"], env=core_env, capture_output=True, text=True, check=False)
    assert res_cb.returncode == 0, res_cb.stderr
    assert "CLEANUP_BASE_TREE_LEGACY_RESULT=OK" in res_cb.stdout
    assert not p["legacy_base"].exists()
