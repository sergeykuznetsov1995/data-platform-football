"""Resource, PID-limit, swap-ceiling, and log-rotation contracts across contour Compose recipes.

Regression guard for ADL-P1-03: recreating a contour container from ``deploy/*/*.compose.yaml``
must never drop ``pids_limit`` back to ``<nil>``, allow unbounded swap thrashing, leave a
long-running service without a memory limit or healthcheck, or write unrotated ``json-file``
container logs to the root disk.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
import re
import shutil
import subprocess

import pytest
import yaml

from tests.unit.deploy.test_sofascore_deploy_script import (
    GATEWAY_CONTAINERS as SOFASCORE_GATEWAYS,
    _expected_mounts as _sofascore_expected_mounts,
    _run_postdeploy as _run_sofascore_postdeploy,
)


ROOT = Path(__file__).resolve().parents[3]
DEPLOY = ROOT / "deploy"

CONTOUR_COMPOSE_FILES: tuple[Path, ...] = (
    DEPLOY / "sofascore" / "airflow.compose.yaml",
    DEPLOY / "sofascore" / "gateway.compose.yaml",
    DEPLOY / "fotmob" / "isolated.compose.yaml",
    DEPLOY / "transfermarkt" / "airflow.compose.yaml",
    DEPLOY / "transfermarkt" / "gateway.compose.yaml",
    DEPLOY / "espn" / "airflow.compose.yaml",
    DEPLOY / "whoscored" / "airflow.compose.yaml",
    DEPLOY / "whoscored" / "gw.compose.yaml",
    DEPLOY / "whoscored" / "gateway.compose.yaml",
    DEPLOY / "clubelo" / "gateway.compose.yaml",
)

SIZE_RE = re.compile(r"^\s*(\d+)\s*([bkmgBKMG])\s*$")
SIZE_FACTORS = {
    "b": 1,
    "k": 1024,
    "m": 1024 ** 2,
    "g": 1024 ** 3,
}


def _parse_bytes(raw: object) -> int:
    if isinstance(raw, int):
        return raw
    text = str(raw).strip()
    if text.isdigit():
        return int(text)
    match = SIZE_RE.match(text)
    if not match:
        raise AssertionError(f"unsupported byte size literal: {raw!r}")
    return int(match.group(1)) * SIZE_FACTORS[match.group(2).lower()]


def _atomic_write(path: Path, content: str, mode: int | None = None) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp")
    tmp.write_text(content, encoding="utf-8")
    if mode is not None:
        tmp.chmod(mode)
    tmp.replace(path)
    return path


def _compose_dummy_env() -> dict[str, str]:
    return {
        "PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
        "HOME": os.environ.get("HOME", "/tmp"),
        # Shared platform keys
        "AIRFLOW__CORE__FERNET_KEY": "fernet-dummy",
        "AIRFLOW__WEBSERVER__SECRET_KEY": "secret-dummy",
        "AIRFLOW_DB_PASSWORD": "db-password-dummy",
        "_AIRFLOW_WWW_USER_USERNAME": "admin",
        "_AIRFLOW_WWW_USER_PASSWORD": "admin-password",
        "TRINO_PORT": "8080",
        "TRINO_PASSWORD": "trino-dummy-password",
        "TRINO_SRC_SOFASCORE_PASSWORD": "ss-trino-password",
        "TRINO_SRC_FOTMOB_PASSWORD": "fm-trino-password",
        "TRINO_SRC_TRANSFERMARKT_PASSWORD": "tm-trino-password",
        "TRINO_SRC_ESPN_PASSWORD": "espn-trino-password",
        "TRINO_SRC_WHOSCORED_PASSWORD": "ws-trino-password",
        "S3_ACCESS_KEY": "s3-access-dummy",
        "S3_SECRET_KEY": "s3-secret-dummy",
        "ICEBERG_WAREHOUSE": "football",
        "PROXY_FILTER_CONTROL_TOKEN": "c" * 32,
        "PROXY_POOL_JSON": "[]",
        # SofaScore
        "SOFASCORE_AIRFLOW_IMAGE": "data-platform-airflow-scheduler:test",
        "SOFASCORE_GATEWAY_IMAGE": "data-platform-airflow-scheduler:test",
        "SOFASCORE_POSTGRES_IMAGE": "postgres:16-alpine",
        "SOFASCORE_AIRFLOW_DB_PASSWORD": "ss-db-password",
        "SOFASCORE_PROXY_BUDGET_ARTIFACT_ID": "0" * 64,
        "SOFASCORE_PROXY_BUDGET_ARTIFACT_HOST": "/srv/ss/artifact.json",
        "SOFASCORE_RELEASE_ROOT": "/srv/ss/release-00000000",
        "SOFASCORE_ALL_MENS_RUNTIME_HOST_DIR": "/srv/ss/all-men",
        "SOFASCORE_PROXY_POOL_FILE": "/srv/ss/proxys.txt",
        "SOFASCORE_PROXY_POOL_JSON": "[]",
        "SOFASCORE_GATEWAY_FALLBACK_PROXY_FILE": "/srv/ss/fallback.txt",
        "SOFASCORE_GATEWAY_STATE_HOST_DIR": "/srv/ss/gw-main",
        "SOFASCORE_HISTORY_GW_STATE_HOST_DIR": "/srv/ss/gw-history",
        "SOFASCORE_PLAYERS_GW_STATE_HOST_DIR": "/srv/ss/gw-players",
        "SOFASCORE_LEGACY_SCRAPER_VENV_HOST_DIR": "/srv/ss/legacy-venv",
        # FotMob
        "FOTMOB_AIRFLOW_IMAGE": "data-platform-airflow-scheduler:test",
        "FOTMOB_POSTGRES_IMAGE": "postgres:16-alpine",
        "FOTMOB_AIRFLOW_DB_PASSWORD": "fm-db-password",
        "FOTMOB_RELEASE_ROOT": "/srv/fm/release",
        "FOTMOB_DAGBAG_IGNORE_FILE": "/srv/fm/isolated.airflowignore",
        # Transfermarkt
        "TRANSFERMARKT_AIRFLOW_IMAGE": "data-platform-airflow-scheduler:test",
        "TRANSFERMARKT_POSTGRES_IMAGE": "postgres:16-alpine",
        "TRANSFERMARKT_AIRFLOW_DB_PASSWORD": "tm-db-password",
        "TRANSFERMARKT_RELEASE_ROOT": "/srv/tm/release-00000000",
        "TRANSFERMARKT_RUNTIME_DIR": "/srv/tm/runtime",
        "TRANSFERMARKT_PROXY_POOL_JSON": "[]",
        "TM_PROXY_CONTROL_TOKEN": "t" * 32,
        # ESPN
        "ESPN_RELEASE_ROOT": "/srv/espn/release-00000000",
        "ESPN_LIVE_DB_PASSWORD": "abcdef0123456789abcdef0123456789",
        # WhoScored paid gateway
        "WHOSCORED_PAID_GATEWAY_STATE_HOST_DIR": "/srv/ws/paid-gw",
        "WHOSCORED_PAID_ALERT_AUTHORITY_HOST_DIR": "/srv/ws/alert-auth",
        "WHOSCORED_PROXY_FILTER_STATE_HOST_DIR": "/srv/ws/filter",
        "WHOSCORED_PROVIDER_ORDER_ID": "38950",
        "WHOSCORED_PROVIDER_POLICY_SHA256": "a" * 64,
        "WHOSCORED_PROVIDER_ORDER_CAP_BYTES": "1073741824",
        "WHOSCORED_PROXY_FILTER_DAILY_BUDGET_BYTES": "268435456",
        # ClubElo
        "CLUBELO_GATEWAY_IMAGE": "data-platform-airflow-scheduler@sha256:" + "b" * 64,
        "CLUBELO_PROXY_CONTROL_TOKEN": "e" * 32,
        "CLUBELO_RELEASE_ROOT": "/srv/clubelo/release",
        "CLUBELO_GATEWAY_STATE_HOST_DIR": "/srv/clubelo/gw",
    }


@pytest.mark.unit
@pytest.mark.parametrize(
    "compose_path",
    CONTOUR_COMPOSE_FILES,
    ids=[str(p.relative_to(DEPLOY)) for p in CONTOUR_COMPOSE_FILES],
)
def test_every_contour_service_pins_pids_memory_memswap_logging_and_healthcheck(
    compose_path: Path,
) -> None:
    doc = yaml.safe_load(compose_path.read_text(encoding="utf-8"))
    services = doc.get("services") or {}
    assert services, f"{compose_path}: no services defined"

    for svc_name, svc in services.items():
        label = f"{compose_path.relative_to(ROOT)}:{svc_name}"

        resources = ((svc.get("deploy") or {}).get("resources") or {})
        limits = resources.get("limits") or {}
        pids_limit = limits.get("pids")
        assert isinstance(pids_limit, int) and 512 <= pids_limit <= 16384, (
            f"{label}: deploy.resources.limits.pids must be an int in [512, 16384], got {pids_limit!r}"
        )
        assert "pids_limit" not in svc, (
            f"{label}: use deploy.resources.limits.pids instead of top-level pids_limit when deploy.resources.limits is set"
        )
        if "flaresolverr" in svc_name:
            assert pids_limit >= 4096, f"{label}: Chromium service needs pids >= 4096"
        if compose_path == DEPLOY / "sofascore" / "airflow.compose.yaml" and svc_name == "airflow-scheduler":
            assert pids_limit == 8192, f"{label}: SofaScore scheduler pins pids=8192"

        mem_raw = limits.get("memory")
        assert mem_raw is not None, f"{label}: missing deploy.resources.limits.memory"
        mem_bytes = _parse_bytes(mem_raw)
        assert mem_bytes >= 256 * 1024 ** 2, f"{label}: memory limit too small ({mem_raw!r})"

        swap_raw = svc.get("memswap_limit")
        assert swap_raw is not None, f"{label}: missing memswap_limit"
        swap_bytes = _parse_bytes(swap_raw)
        assert swap_bytes == mem_bytes, (
            f"{label}: memswap_limit ({swap_raw!r}) must equal memory limit ({mem_raw!r}) "
            "to prevent swap thrashing while staying >= memory"
        )

        logging_cfg = svc.get("logging") or {}
        assert logging_cfg.get("driver") == "json-file", (
            f"{label}: expected json-file log driver, got {logging_cfg!r}"
        )
        assert logging_cfg.get("options") == {"max-size": "50m", "max-file": "5"}, (
            f"{label}: unexpected log rotation options {logging_cfg.get('options')!r}"
        )

        if svc.get("restart") != "no":
            healthcheck = svc.get("healthcheck") or {}
            assert healthcheck.get("test"), f"{label}: long-running service missing healthcheck"


@pytest.mark.unit
@pytest.mark.skipif(shutil.which("docker") is None, reason="docker CLI is not available")
@pytest.mark.parametrize(
    "compose_path",
    CONTOUR_COMPOSE_FILES,
    ids=[str(p.relative_to(DEPLOY)) for p in CONTOUR_COMPOSE_FILES],
)
def test_contour_compose_renders_with_docker_compose_config(compose_path: Path) -> None:
    env = _compose_dummy_env()
    proc = subprocess.run(
        [
            "docker",
            "compose",
            "-p",
            "contour-hardening-config-test",
            "--project-directory",
            str(ROOT),
            "-f",
            str(compose_path),
            "--profile",
            "*",
            "config",
            "--format",
            "json",
        ],
        cwd=str(ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    if proc.returncode != 0 and "is not a docker command" in proc.stderr:
        pytest.skip("docker compose plugin is not available")
    assert proc.returncode == 0, f"{compose_path}:\n{proc.stderr}"

    rendered = json.loads(proc.stdout)
    for svc_name, svc in rendered["services"].items():
        label = f"{compose_path.relative_to(ROOT)}:{svc_name}"
        limits = svc["deploy"]["resources"]["limits"]
        assert int(limits["pids"]) >= 512, f"{label}: rendered deploy.resources.limits.pids missing"
        mem_bytes = _parse_bytes(limits["memory"])
        swap_bytes = _parse_bytes(svc["memswap_limit"])
        assert swap_bytes == mem_bytes, f"{label}: rendered memswap_limit != memory"
        assert svc["logging"]["driver"] == "json-file", label
        assert svc["logging"]["options"] == {"max-file": "5", "max-size": "50m"}, label


@pytest.mark.unit
@pytest.mark.parametrize("bad_pids", ["<nil>", "null", "0", "-1", ""])
def test_sofascore_postdeploy_checks_reject_unset_pids_limit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, bad_pids: str
) -> None:
    scheduler, gateways = _sofascore_expected_mounts(tmp_path)
    monkeypatch.setenv("STUB_PIDS_LIMIT", bad_pids)
    proc = _run_sofascore_postdeploy(tmp_path, scheduler, gateways)
    assert proc.returncode == 1
    for gw in SOFASCORE_GATEWAYS:
        assert f"✗ {gw} PidsLimit не задан" in proc.stdout, proc.stdout
    assert "✗ scheduler PidsLimit не задан" in proc.stdout, proc.stdout


@pytest.mark.unit
def test_sofascore_postdeploy_checks_accept_positive_pids_limit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    scheduler, gateways = _sofascore_expected_mounts(tmp_path)
    monkeypatch.setenv("STUB_PIDS_LIMIT", "4096")
    proc = _run_sofascore_postdeploy(tmp_path, scheduler, gateways)
    assert proc.returncode == 0, proc.stdout + proc.stderr
    for gw in SOFASCORE_GATEWAYS:
        assert f"✓ {gw} PidsLimit=4096" in proc.stdout, proc.stdout
    assert "✓ scheduler PidsLimit=4096" in proc.stdout, proc.stdout


def _run_transfermarkt_postdeploy(tmp_path: Path, *, gw_pids: str, sched_pids: str) -> subprocess.CompletedProcess[str]:
    release = tmp_path / "releases" / "release-12345678"
    runtime = tmp_path / "runtime"
    (release / "dags").mkdir(parents=True)
    _atomic_write(
        release / "dags" / "dag_discover_transfermarkt_registry.py",
        'DAG_ID = "dag_discover_transfermarkt_registry"\n',
    )
    subprocess.run(["git", "init", "-q", str(release)], check=True)
    subprocess.run(["git", "-C", str(release), "config", "user.email", "t@t"], check=True)
    subprocess.run(["git", "-C", str(release), "config", "user.name", "t"], check=True)
    subprocess.run(["git", "-C", str(release), "add", "-A"], check=True)
    subprocess.run(["git", "-C", str(release), "commit", "-q", "-m", "init"], check=True)
    release.chmod(0o755)

    for sub in ("transfermarkt-approvals", "transfermarkt-registry", "transfermarkt-native-v2"):
        (runtime / "logs" / sub).mkdir(parents=True, exist_ok=True)
    (runtime / "gateway-state").mkdir(parents=True, exist_ok=True)

    env_file = _atomic_write(
        tmp_path / "transfermarkt.env",
        f"TRANSFERMARKT_RELEASE_ROOT={release}\nTRANSFERMARKT_RUNTIME_DIR={runtime}\n",
    )

    bin_dir = tmp_path / "bin"
    _atomic_write(
        bin_dir / "stat",
        f"""#!/usr/bin/env bash
if [ "$*" = "-c %u {runtime}/logs" ] || [ "$*" = "-c %u {runtime}/gateway-state" ]; then
  echo 50000
  exit 0
fi
exec /usr/bin/stat "$@"
""",
        0o755,
    )
    _atomic_write(
        bin_dir / "crontab",
        """#!/usr/bin/env bash
echo "0 * * * * /usr/local/libexec/transfermarkt/auto_deliver.sh"
echo "15 4 * * * /usr/local/libexec/transfermarkt/rotate_state.sh"
""",
        0o755,
    )
    _atomic_write(
        bin_dir / "docker",
        f"""#!/usr/bin/env bash
cmd="$1"; shift
if [ "$cmd" = inspect ]; then
  fmt=""; [ "$1" = -f ] && {{ fmt="$2"; shift 2; }}
  c="$1"
  case "$fmt" in
    *".Mounts"*)
      if [ "$c" = transfermarkt_gw ]; then
        printf 'bind:/opt/transfermarkt-repo={release}\\nbind:/opt/airflow/logs/proxy_filter={runtime}/gateway-state\\n'
      else
        printf 'bind:/opt/airflow/dags={release}/dags\\nbind:/opt/airflow/dags/.airflowignore={release}/deploy/transfermarkt/.airflowignore\\nbind:/opt/airflow/scrapers={release}/scrapers\\nbind:/opt/airflow/scripts={release}/scripts\\nbind:/opt/airflow/configs={release}/configs\\nbind:/opt/airflow/logs={runtime}/logs\\nbind:/opt/airflow/gateway-state={runtime}/gateway-state\\n'
      fi ;;
    '{{{{.State.Health.Status}}}}') echo healthy ;;
    '{{{{.HostConfig.Memory}}}}') echo 1073741824 ;;
    '{{{{.HostConfig.PidsLimit}}}}')
      if [ "$c" = transfermarkt_gw ]; then echo "{gw_pids}"; else echo "{sched_pids}"; fi ;;
    *'Config.Cmd'*) printf 'python\\n--source-mode\\ntransfermarkt-only\\n' ;;
    *'Config.Env'*) printf 'TM_PROXY_CONTROL_URL=http://transfermarkt_gw:8899\\nTRANSFERMARKT_REQUIRE_RAW_STORE=true\\n' ;;
    *) echo "Memory=1073741824 Started=now Health=healthy Project=transfermarkt-gw" ;;
  esac
  exit 0
fi
if [ "$cmd" = logs ]; then exit 0; fi
if [ "$cmd" = exec ]; then
  c="$1"; shift
  if [ "$c" = transfermarkt-airflow-metadb ]; then
    sql="${{@: -1}}"
    case "$sql" in
      *import_error*) echo 0 ;;
      *"WHERE is_active"*) echo 4 ;;
      *"SELECT is_paused"*)
        case "$sql" in
          *dag_ingest_transfermarkt*|*dag_discover_transfermarkt_registry*) echo f ;;
          *) echo t ;;
        esac ;;
      *"state='running'"*) echo 0 ;;
      *slot_pool*)
        case "$sql" in *backfill*) echo 0 ;; *) echo 1 ;; esac ;;
      *) echo "dag|t|f|f|now" ;;
    esac
    exit 0
  fi
  case "$*" in
    *airflow_pools*)
      case "${{@: -1}}" in *backfill*) echo 0 ;; *) echo 1 ;; esac ;;
    *postdeploy-write-probe*) exit 0 ;;
    *) echo "ok source_mode=transfermarkt-only paid_enabled=True" ;;
  esac
  exit 0
fi
exit 0
""",
        0o755,
    )

    script_src = (DEPLOY / "transfermarkt" / "postdeploy_checks.sh").read_text(encoding="utf-8")
    # Allow running without requiring root-owned /usr/local/libexec installation in non-host CI
    libexec_probe = bin_dir / "auto_deliver_stub.sh"
    _atomic_write(libexec_probe, "#!/usr/bin/env bash\n", 0o755)
    patched = script_src.replace(
        "[ -x /usr/local/libexec/transfermarkt/auto_deliver.sh ]",
        f"[ -x {libexec_probe} ]",
    )
    script_copy = tmp_path / "deploy_copy" / "postdeploy_checks.sh"
    _atomic_write(script_copy, patched, 0o755)
    _atomic_write(
        script_copy.parent / "env.sh",
        (DEPLOY / "transfermarkt" / "env.sh").read_text(encoding="utf-8"),
    )

    return subprocess.run(
        ["bash", str(script_copy)],
        env={
            **os.environ,
            "PATH": f"{bin_dir}:{os.environ['PATH']}",
            "TRANSFERMARKT_ENV_FILE": str(env_file),
        },
        capture_output=True,
        text=True,
        timeout=60,
    )


@pytest.mark.unit
def test_transfermarkt_postdeploy_checks_enforce_pids_limit(tmp_path: Path) -> None:
    ok_proc = _run_transfermarkt_postdeploy(tmp_path / "ok", gw_pids="4096", sched_pids="4096")
    assert ok_proc.returncode == 0, ok_proc.stdout + ok_proc.stderr
    assert "✓ transfermarkt_gw PidsLimit=4096" in ok_proc.stdout
    assert "✓ scheduler PidsLimit=4096" in ok_proc.stdout

    bad_gw = _run_transfermarkt_postdeploy(tmp_path / "bad_gw", gw_pids="<nil>", sched_pids="4096")
    assert bad_gw.returncode == 1
    assert "✗ transfermarkt_gw PidsLimit не задан" in bad_gw.stdout

    bad_sched = _run_transfermarkt_postdeploy(tmp_path / "bad_sched", gw_pids="4096", sched_pids="0")
    assert bad_sched.returncode == 1
    assert "✗ scheduler PidsLimit не задан" in bad_sched.stdout
