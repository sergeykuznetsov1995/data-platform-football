"""Offline behavioral tests for deploy/sofifa/ scripts and auto-deliver guard."""

from __future__ import annotations

import importlib.util
import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
DEPLOY = ROOT / "deploy" / "sofifa"


def _load_guard():
    spec = importlib.util.spec_from_file_location(
        "sofifa_safe_auto_deliver_guard",
        DEPLOY / "safe_auto_deliver_guard.py",
    )
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    import sys

    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def _make_fake_release(releases_dir: Path, name: str = "release-12345678") -> Path:
    rel = releases_dir / name
    (rel / "deploy" / "sofifa").mkdir(parents=True, exist_ok=True)
    for fname in ("env.sh", "airflow.compose.yaml", ".airflowignore", "deploy.sh", "postdeploy_checks.sh"):
        shutil.copy2(DEPLOY / fname, rel / "deploy" / "sofifa" / fname)
    for sub in ("dags", "scrapers", "scripts", "configs"):
        (rel / sub).mkdir(parents=True, exist_ok=True)
    rel.chmod(0o755)
    return rel


def _write_env_and_runtime(tmp_path: Path, release: Path | None = None) -> tuple[Path, Path, Path, Path]:
    releases = tmp_path / "releases"
    runtime = tmp_path / "runtime"
    releases.mkdir(parents=True, exist_ok=True)
    for sub in ("logs", "raw", "checkpoints"):
        (runtime / sub).mkdir(parents=True, exist_ok=True)
    runtime.chmod(0o750)
    platform_env = tmp_path / "platform.env"
    platform_env.write_text("ICEBERG_WAREHOUSE=football\n", encoding="utf-8")
    rel_path = release or _make_fake_release(releases)
    env_file = tmp_path / "sofifa.env"
    env_file.write_text(
        f"SOFIFA_SOURCE_REPO={tmp_path / 'repo'}\n"
        f"SOFIFA_RELEASES_DIR={releases}\n"
        f"SOFIFA_RELEASE_ROOT={rel_path}\n"
        f"SOFIFA_RUNTIME_DIR={runtime}\n"
        f"SOFIFA_PLATFORM_ENV_FILE={platform_env}\n"
        "SOFIFA_AIRFLOW_IMAGE=img:pinned\n"
        "SOFIFA_POSTGRES_IMAGE=postgres:16-alpine\n"
        "SOFIFA_AIRFLOW_DB_PASSWORD=secret\n"
        "SOFIFA_INGEST_POOL_SLOTS=1\n",
        encoding="utf-8",
    )
    return env_file, releases, runtime, rel_path


def _install_fake_docker(
    bin_dir: Path,
    log_file: Path,
    *,
    running: str = "0",
    paused: str = "t",
    import_errors: str = "0",
    active_dags: str = "1",
    parsed_dags: str = "1",
    health: str = "healthy",
    pool_slots: str = "1",
    container_env: str = "AIRFLOW__CORE__EXECUTOR=LocalExecutor\nS3_ENDPOINT=seaweedfs:8333\n",
    networks: str = "sofifa-airflow_default\ndp-storage\n",
    mount_release: str = "",
    runtime_dir: str = "",
    uid_override: str | None = None,
) -> dict[str, str]:
    bin_dir.mkdir(parents=True, exist_ok=True)
    docker_path = bin_dir / "docker"
    docker_path.write_text(
        f"""#!/usr/bin/env bash
set -u
echo "docker $*" >> "{log_file}"
case "$1" in
  compose)
    exit 0
    ;;
  inspect)
    fmt="$3"
    case "$fmt" in
      '{{{{.State.StartedAt}}}}')
        echo "2026-12-26T18:00:00Z"
        ;;
      '{{{{.State.Health.Status}}}}')
        echo "{health}"
        ;;
      *'{{{{if eq .Type "bind"}}}}'*)
        cat <<'MOUNTS'
{mount_release}/dags
{mount_release}/deploy/sofifa/.airflowignore
{mount_release}/scrapers
{mount_release}/scripts
{mount_release}/configs
{runtime_dir}/logs
{runtime_dir}/raw
{runtime_dir}/checkpoints
MOUNTS
        ;;
      *'{{{{range .Mounts}}}}'*)
        cat <<'MOUNTS'
bind:/opt/airflow/dags={mount_release}/dags
bind:/opt/airflow/dags/.airflowignore={mount_release}/deploy/sofifa/.airflowignore
bind:/opt/airflow/scrapers={mount_release}/scrapers
bind:/opt/airflow/scripts={mount_release}/scripts
bind:/opt/airflow/configs={mount_release}/configs
bind:/opt/airflow/logs={runtime_dir}/logs
bind:/opt/airflow/raw={runtime_dir}/raw
bind:/opt/airflow/checkpoints={runtime_dir}/checkpoints
MOUNTS
        ;;
      *'{{{{range .Config.Env}}}}'*)
        cat <<'ENVDATA'
{container_env}
ENVDATA
        ;;
      *'{{{{range $k,$v := .NetworkSettings.Networks}}}}'*)
        cat <<'NETS'
{networks}
NETS
        ;;
    esac
    exit 0
    ;;
  exec)
    shift
    target="$1"
    shift
    cmd="$*"
    if [[ "$cmd" == *"SELECT count(*) FROM dag_run"* ]]; then
      echo "{running}"
    elif [[ "$cmd" == *"SELECT count(*) FROM import_error"* ]]; then
      echo "{import_errors}"
    elif [[ "$cmd" == *"SELECT count(*) FROM dag WHERE is_active;"* ]]; then
      echo "{active_dags}"
    elif [[ "$cmd" == *"last_parsed_time"* ]]; then
      echo "{parsed_dags}"
    elif [[ "$cmd" == *"CASE WHEN is_paused THEN 't' ELSE 'f' END"* ]]; then
      echo "{paused}"
    elif [[ "$cmd" == *"has_import_errors FROM dag"* ]]; then
      echo "f"
    elif [[ "$cmd" == *"SELECT dag_id, is_active, is_paused, has_import_errors"* ]]; then
      echo "dag_ingest_sofifa_v2|t|{paused}|f"
    elif [[ "$cmd" == *"SELECT slots FROM slot_pool"* ]]; then
      echo "{pool_slots}"
    elif [[ "$cmd" == *"SELECT (SELECT count(*) FROM dag_run"* ]]; then
      echo "0"
    else
      exit 0
    fi
    exit 0
    ;;
esac
exit 0
""",
        encoding="utf-8",
    )
    docker_path.chmod(0o755)
    if uid_override is not None:
        stat_path = bin_dir / "stat"
        stat_path.write_text(
            f"""#!/usr/bin/env bash
if [ "$1" = "-c" ] && [ "$2" = "%u" ]; then
  echo "{uid_override}"
  exit 0
fi
exec /usr/bin/stat "$@"
""",
            encoding="utf-8",
        )
        stat_path.chmod(0o755)
    return {
        "PATH": f"{bin_dir}:/usr/local/bin:/usr/bin:/bin",
        "HOME": os.environ.get("HOME", "/root"),
    }


@pytest.mark.unit
def test_env_sh_strict_loader_and_clean_env_check(tmp_path: Path) -> None:
    good = tmp_path / "good.env"
    good.write_text("SOFIFA_RELEASE_ROOT=/opt/sofifa/releases/r1\nSOFIFA_NOTE='a b'\n", encoding="utf-8")
    bad = tmp_path / "bad.env"
    bad.write_text("HTTP_PROXY=http://bad:8080\n", encoding="utf-8")

    ok = subprocess.run(
        [
            "bash",
            "-c",
            f'. "{DEPLOY / "env.sh"}"; export SOFIFA_NOTE=stale; sofifa_load_env "$1" || exit $?; '
            'printf "%s|%s|%s" "$SOFIFA_RELEASE_ROOT" "$SOFIFA_NOTE" "$(env | grep -c ^SOFIFA_NOTE= || true)"',
            "x",
            str(good),
        ],
        capture_output=True,
        text=True,
    )
    assert ok.returncode == 0, ok.stderr
    assert ok.stdout == "/opt/sofifa/releases/r1|a b|0"

    rejected = subprocess.run(
        ["bash", "-c", f'. "{DEPLOY / "env.sh"}"; sofifa_load_env "$1"', "x", str(bad)],
        capture_output=True,
        text=True,
    )
    assert rejected.returncode == 2

    # sofifa_clean_env_ok catches broader proxy and Trino env vars (incl. lowercase/socks/TRINO_URL).
    log_file = tmp_path / "docker.log"
    fake_env = _install_fake_docker(
        tmp_path / "bin_bad",
        log_file,
        container_env=(
            "AIRFLOW__CORE__EXECUTOR=LocalExecutor\n"
            "TRINO_URL=http://t:8080\n"
            "flaresolverr_url=http://fs:8191\n"
            "SOCKS_PROXY=socks5://p:1080\n"
            "SOFIFA_PROXY_URL=http://p:8080\n"
            "HTTPS_PROXY=http://p:8080\n"
        ),
    )
    res_bad = subprocess.run(
        ["bash", "-c", f'. "{DEPLOY / "env.sh"}"; sofifa_clean_env_ok sofifa-airflow-scheduler'],
        env=fake_env,
        capture_output=True,
        text=True,
    )
    assert res_bad.returncode == 0
    assert res_bad.stdout.strip() == "0"
    for leaked in ("TRINO_URL", "flaresolverr_url", "SOCKS_PROXY", "SOFIFA_PROXY_URL", "HTTPS_PROXY"):
        assert leaked in res_bad.stderr, res_bad.stderr

    # sofifa_set_env_var handles '#', '&', and '\\' safely and preserves 0600 mode.
    special_env = tmp_path / "special.env"
    special_env.write_text("SOFIFA_RELEASE_ROOT=/old\nSOFIFA_NOTE=keep\n", encoding="utf-8")
    special_env.chmod(0o600)
    special_val = r"/opt/sofifa/rel#1&a\b"
    set_res = subprocess.run(
        ["bash", "-c", f'. "{DEPLOY / "env.sh"}"; sofifa_set_env_var "$1" SOFIFA_RELEASE_ROOT "$2"', "x", str(special_env), special_val],
        capture_output=True,
        text=True,
    )
    assert set_res.returncode == 0, set_res.stderr
    assert f"SOFIFA_RELEASE_ROOT={special_val}" in special_env.read_text(encoding="utf-8")
    assert oct(special_env.stat().st_mode & 0o777) == "0o600"

    # Missing key fails with rc=2 and leaves no orphan temp file.
    missing_key_env = tmp_path / "nokey.env"
    missing_key_env.write_text("SOFIFA_NOTE=keep\n", encoding="utf-8")
    mk_res = subprocess.run(
        ["bash", "-c", f'. "{DEPLOY / "env.sh"}"; sofifa_set_env_var "$1" SOFIFA_RELEASE_ROOT /new', "x", str(missing_key_env)],
        capture_output=True,
        text=True,
    )
    assert mk_res.returncode == 2
    assert missing_key_env.read_text(encoding="utf-8") == "SOFIFA_NOTE=keep\n"
    assert not list(tmp_path.glob("nokey.env.tmp.*"))

    # Missing parent path fails with rc=2 and leaves no temp file.
    unwritable_dir = tmp_path / "missing_dir"
    miss_res = subprocess.run(
        ["bash", "-c", f'. "{DEPLOY / "env.sh"}"; sofifa_set_env_var "$1" SOFIFA_RELEASE_ROOT /new', "x", str(unwritable_dir / "sofifa.env")],
        capture_output=True,
        text=True,
    )
    assert miss_res.returncode == 2
    assert not list(tmp_path.glob("*.tmp.*"))

    # Non-writable target (when not root) fails with rc=2 and leaves no orphan temp file.
    if os.geteuid() != 0:
        ro_env = tmp_path / "ro.env"
        ro_env.write_text("SOFIFA_RELEASE_ROOT=/old\n", encoding="utf-8")
        ro_env.chmod(0o444)
        ro_res = subprocess.run(
            ["bash", "-c", f'. "{DEPLOY / "env.sh"}"; sofifa_set_env_var "$1" SOFIFA_RELEASE_ROOT /new', "x", str(ro_env)],
            capture_output=True,
            text=True,
        )
        assert ro_res.returncode == 2
        assert ro_env.read_text(encoding="utf-8") == "SOFIFA_RELEASE_ROOT=/old\n"
        assert not list(tmp_path.glob("ro.env.tmp.*"))

    fake_clean = _install_fake_docker(tmp_path / "bin_ok", log_file)
    res_ok = subprocess.run(
        ["bash", "-c", f'. "{DEPLOY / "env.sh"}"; sofifa_clean_env_ok sofifa-airflow-scheduler'],
        env=fake_clean,
        capture_output=True,
        text=True,
    )
    assert res_ok.returncode == 0
    assert res_ok.stdout.strip() == "1"


@pytest.mark.unit
def test_freeze_release_creates_mode_755_tree_and_fails_on_missing_file(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    releases = tmp_path / "releases"
    releases.mkdir()
    repo.mkdir()
    subprocess.run(["git", "-C", str(repo), "init", "-q"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.email", "test@example.com"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "Test"], check=True)

    required = (
        "dags/dag_ingest_sofifa_v2.py",
        "dags/scripts/run_sofifa_v2_scraper.py",
        "scrapers/sofifa_v2/__init__.py",
        "scrapers/sofifa_v2/contracts.py",
        "scrapers/sofifa_v2/planner.py",
        "scrapers/sofifa_v2/raw_store.py",
        "scrapers/sofifa_v2/checkpoint.py",
        "scrapers/sofifa_v2/transport.py",
        "scrapers/sofifa_v2/parsers.py",
        "scrapers/sofifa_v2/writer.py",
        "deploy/sofifa/.airflowignore",
        "deploy/sofifa/airflow.compose.yaml",
        "deploy/sofifa/sofifa.env.example",
        "deploy/sofifa/env.sh",
        "deploy/sofifa/freeze_release.sh",
        "deploy/sofifa/deploy.sh",
        "deploy/sofifa/postdeploy_checks.sh",
        "deploy/sofifa/safe_auto_deliver_guard.py",
    )
    for rel in required:
        dest = repo / rel
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_text("# stub\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
    subprocess.run(["git", "-C", str(repo), "commit", "-qm", "complete"], check=True)
    good_sha = subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "HEAD"], check=True, capture_output=True, text=True
    ).stdout.strip()

    env_file = tmp_path / "sofifa.env"
    env_file.write_text(
        f"SOFIFA_SOURCE_REPO={repo}\nSOFIFA_RELEASES_DIR={releases}\n", encoding="utf-8"
    )
    ok = subprocess.run(
        ["bash", str(DEPLOY / "freeze_release.sh"), good_sha],
        env={**os.environ, "SOFIFA_ENV_FILE": str(env_file)},
        capture_output=True,
        text=True,
    )
    assert ok.returncode == 0, ok.stderr
    tree = releases / f"release-{good_sha[:8]}"
    assert tree.is_dir()
    assert oct(tree.stat().st_mode & 0o777) == "0o755"

    # Remove a required file -> must fail cleanly.
    (repo / "deploy/sofifa/deploy.sh").unlink()
    subprocess.run(["git", "-C", str(repo), "add", "-A"], check=True)
    subprocess.run(["git", "-C", str(repo), "commit", "-qm", "incomplete"], check=True)
    bad_sha = subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "HEAD"], check=True, capture_output=True, text=True
    ).stdout.strip()
    bad = subprocess.run(
        ["bash", str(DEPLOY / "freeze_release.sh"), bad_sha],
        env={**os.environ, "SOFIFA_ENV_FILE": str(env_file)},
        capture_output=True,
        text=True,
    )
    assert bad.returncode == 1
    assert not (releases / f"release-{bad_sha[:8]}").exists()


@pytest.mark.unit
def test_deploy_sh_happy_path_busy_and_env_leak_rejection(tmp_path: Path) -> None:
    env_file, releases, runtime, old_rel = _write_env_and_runtime(tmp_path)
    new_rel = _make_fake_release(releases, "release-abcdef12")
    log_file = tmp_path / "docker.log"

    # Busy DAG -> exit 4, env file NOT repinned.
    fake_busy = _install_fake_docker(
        tmp_path / "bin_busy", log_file, running="1", mount_release=str(new_rel), runtime_dir=str(runtime)
    )
    rc_busy = subprocess.run(
        ["bash", str(new_rel / "deploy/sofifa/deploy.sh"), str(new_rel)],
        env={**fake_busy, "SOFIFA_ENV_FILE": str(env_file)},
        capture_output=True,
        text=True,
    )
    assert rc_busy.returncode == 4, rc_busy.stdout + rc_busy.stderr
    assert f"SOFIFA_RELEASE_ROOT={old_rel}" in env_file.read_text(encoding="utf-8")

    # Happy path -> exit 0, env repinned, --no-deps --force-recreate used.
    log_file.write_text("", encoding="utf-8")
    fake_ok = _install_fake_docker(
        tmp_path / "bin_ok", log_file, running="0", paused="t", mount_release=str(new_rel), runtime_dir=str(runtime)
    )
    rc_ok = subprocess.run(
        ["bash", str(new_rel / "deploy/sofifa/deploy.sh"), str(new_rel)],
        env={**fake_ok, "SOFIFA_ENV_FILE": str(env_file)},
        capture_output=True,
        text=True,
    )
    assert rc_ok.returncode == 0, rc_ok.stdout + rc_ok.stderr
    assert f"SOFIFA_RELEASE_ROOT={new_rel}" in env_file.read_text(encoding="utf-8")
    docker_calls = log_file.read_text(encoding="utf-8")
    assert "up -d --no-deps --force-recreate airflow-scheduler" in docker_calls
    assert "airflow pools set ingest_scraper_pool 1" in docker_calls

    # Leaked proxy env -> exit 6 AND SOFIFA_RELEASE_ROOT reverted to prior value.
    fake_leak = _install_fake_docker(
        tmp_path / "bin_leak",
        log_file,
        running="0",
        paused="t",
        mount_release=str(new_rel),
        runtime_dir=str(runtime),
        container_env="ALL_PROXY=socks5://bad:1080\n",
    )
    # Seed env_file back to old_rel to verify revert on rc=6.
    env_file.write_text(
        env_file.read_text(encoding="utf-8").replace(f"SOFIFA_RELEASE_ROOT={new_rel}", f"SOFIFA_RELEASE_ROOT={old_rel}"),
        encoding="utf-8",
    )
    rc_leak = subprocess.run(
        ["bash", str(new_rel / "deploy/sofifa/deploy.sh"), str(new_rel)],
        env={**fake_leak, "SOFIFA_ENV_FILE": str(env_file)},
        capture_output=True,
        text=True,
    )
    assert rc_leak.returncode == 6, rc_leak.stdout + rc_leak.stderr
    assert f"SOFIFA_RELEASE_ROOT={old_rel}" in env_file.read_text(encoding="utf-8")


@pytest.mark.unit
def test_postdeploy_checks_detects_clean_and_drift(tmp_path: Path) -> None:
    env_file, _releases, runtime, rel = _write_env_and_runtime(tmp_path)
    subprocess.run(["git", "-C", str(rel), "init", "-q"], check=True)
    subprocess.run(["git", "-C", str(rel), "config", "user.email", "t@e.com"], check=True)
    subprocess.run(["git", "-C", str(rel), "config", "user.name", "T"], check=True)
    subprocess.run(["git", "-C", str(rel), "add", "."], check=True)
    subprocess.run(["git", "-C", str(rel), "commit", "-qm", "init"], check=True)
    log_file = tmp_path / "docker.log"

    fake_ok = _install_fake_docker(
        tmp_path / "bin_ok",
        log_file,
        mount_release=str(rel),
        runtime_dir=str(runtime),
        uid_override="50000",
    )
    res_ok = subprocess.run(
        ["bash", str(DEPLOY / "postdeploy_checks.sh"), str(rel)],
        env={**fake_ok, "SOFIFA_ENV_FILE": str(env_file)},
        capture_output=True,
        text=True,
    )
    assert res_ok.returncode == 0, res_ok.stdout + res_ok.stderr
    assert "docker exec -u 50000 sofifa-airflow-scheduler" in log_file.read_text(encoding="utf-8")

    # dp-backend network attached -> exit 1.
    fake_bad_net = _install_fake_docker(
        tmp_path / "bin_net",
        log_file,
        mount_release=str(rel),
        runtime_dir=str(runtime),
        networks="dp-storage\ndp-backend\n",
        uid_override="50000",
    )
    res_bad = subprocess.run(
        ["bash", str(DEPLOY / "postdeploy_checks.sh"), str(rel)],
        env={**fake_bad_net, "SOFIFA_ENV_FILE": str(env_file)},
        capture_output=True,
        text=True,
    )
    assert res_bad.returncode == 1
    assert "dp-backend" in res_bad.stdout

    # Broken .git (git status fails) -> exit 1, must NOT print clean tree.
    shutil.rmtree(rel / ".git")
    res_git_fail = subprocess.run(
        ["bash", str(DEPLOY / "postdeploy_checks.sh"), str(rel)],
        env={**fake_ok, "SOFIFA_ENV_FILE": str(env_file)},
        capture_output=True,
        text=True,
    )
    assert res_git_fail.returncode == 1
    assert "git status не выполнился" in res_git_fail.stdout


@pytest.mark.unit
def test_safe_auto_deliver_guard_classifications() -> None:
    guard = _load_guard()
    assert guard.classify_diff(["docs/operations/README.md"]).verdict == "NO_SOURCE_CHANGES"
    assert (
        guard.classify_diff(
            ["scrapers/sofifa_v2/parsers.py"],
            "diff --git a/scrapers/sofifa_v2/parsers.py b/scrapers/sofifa_v2/parsers.py\n+x = 1\n",
        ).verdict
        == "AUTO_SAFE"
    )
    for path, diff_text in (
        ("deploy/sofifa/airflow.compose.yaml", ""),
        ("deploy/sofifa/env.sh", ""),
        ("deploy/sofifa/postdeploy_checks.sh", ""),
        ("deploy/sofifa/safe_auto_deliver_guard.py", ""),
        (
            "scrapers/sofifa_v2/contracts.py",
            'diff --git a/scrapers/sofifa_v2/contracts.py b/scrapers/sofifa_v2/contracts.py\n+    pa.field("new_col", pa.string()),\n',
        ),
        (
            "scrapers/sofifa_v2/contracts.py",
            'diff --git a/scrapers/sofifa_v2/contracts.py b/scrapers/sofifa_v2/contracts.py\n+PARSER_VERSION = "sofifa-v2.3.0"\n',
        ),
        (
            "scrapers/sofifa_v2/transport.py",
            "diff --git a/scrapers/sofifa_v2/transport.py b/scrapers/sofifa_v2/transport.py\n+trino_url = 'http://trino'\n",
        ),
        (
            "scrapers/sofifa_v2/transport.py",
            "diff --git a/scrapers/sofifa_v2/transport.py b/scrapers/sofifa_v2/transport.py\n+SOCKS_PROXY = 'socks5://p:1080'\n",
        ),
        (
            "scrapers/sofifa_v2/transport.py",
            "diff --git a/scrapers/sofifa_v2/transport.py b/scrapers/sofifa_v2/transport.py\n+SCRAPER_PROXY_URL = 'http://p:8080'\n",
        ),
        ("scrapers/base/pyiceberg_writer.py", ""),
    ):
        decision = guard.classify_diff([path], diff_text)
        assert decision.verdict == "NEEDS_OWNER", (path, decision)
        assert decision.owner_reasons
