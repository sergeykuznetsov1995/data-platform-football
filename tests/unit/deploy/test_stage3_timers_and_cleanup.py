"""Contract and behavioral unit tests for Stage 3 one-shot timers & read-only cleanup audit."""

from __future__ import annotations

import fcntl
import importlib.util
import json
import os
import re
import shutil
import subprocess
import time
from pathlib import Path

import pytest
import yaml

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[3]
ID_DIR = ROOT / "deploy" / "identity"
SF_DIR = ROOT / "deploy" / "sofifa"
WD_DIR = ROOT / "deploy" / "watchdog"
HOST_PATH_LITERAL = re.compile(r"(?<![\w$])/(root/|tmp/|home/(?!airflow/))")
FORBIDDEN_SF_ENV_RE = re.compile(
    r"^(?:http_proxy|https_proxy|all_proxy|flaresolverr|proxy_filter|proxy_pool_json|trino_)|_proxy_control_",
    re.IGNORECASE,
)


def _code_lines(path: Path) -> str:
    return "\n".join(
        ln for ln in path.read_text(encoding="utf-8").splitlines() if not ln.lstrip().startswith("#")
    )


def _load_auditor():
    spec = importlib.util.spec_from_file_location("audit_local_cleanup", WD_DIR / "audit_local_cleanup.py")
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    import sys

    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_identity_oneshot_compose_and_systemd_contracts() -> None:
    raw = (ID_DIR / "oneshot.compose.yaml").read_text(encoding="utf-8")
    code = _code_lines(ID_DIR / "oneshot.compose.yaml")
    assert "/root/" not in raw
    assert "8080" not in raw
    assert "SQL_ALCHEMY_CONN" not in code
    cfg = yaml.safe_load(raw)
    assert cfg["name"] == "identity-oneshot"
    assert set(cfg["services"]) == {"identity-runner"}
    assert "dp-backend" not in cfg["networks"]
    assert cfg["networks"]["dp-storage"]["external"] is True
    svc = cfg["services"]["identity-runner"]
    assert svc["restart"] == "no"
    assert svc["cpu_shares"] == 256
    assert svc["deploy"]["resources"]["limits"]["memory"] == "6G"
    assert svc["memswap_limit"] == "6656M"
    assert svc["networks"] == ["dp-storage"]
    for vol in svc["volumes"]:
        assert vol["type"] == "bind"
        assert vol["bind"]["create_host_path"] is False
    assert "no-new-privileges:true" in svc["security_opt"]
    assert "ALL" in svc["cap_drop"]

    service_unit = (ID_DIR / "dpf-identity-daily.service").read_text(encoding="utf-8")
    timer_unit = (ID_DIR / "dpf-identity-daily.timer").read_text(encoding="utf-8")
    assert "Type=oneshot" in service_unit
    assert "NoNewPrivileges=yes" in service_unit
    assert "OnCalendar=*-*-* 07:30:00 UTC" in timer_unit
    assert "Persistent=false" in timer_unit


def test_sofifa_oneshot_compose_and_systemd_contracts() -> None:
    code = _code_lines(SF_DIR / "oneshot.compose.yaml")
    assert not HOST_PATH_LITERAL.search(code)
    assert "SQL_ALCHEMY_CONN" not in code
    cfg = yaml.safe_load(code)
    assert cfg["name"] == "sofifa-oneshot"
    assert set(cfg["services"]) == {"sofifa-runner"}
    assert "dp-backend" not in cfg["networks"]
    assert cfg["networks"]["dp-storage"]["external"] is True
    svc = cfg["services"]["sofifa-runner"]
    assert svc["restart"] == "no"
    assert svc["cpu_shares"] == 256
    assert svc["deploy"]["resources"]["limits"]["memory"] == "4G"
    assert svc["memswap_limit"] == "4608M"
    assert svc["networks"] == ["dp-storage"]
    bad_env = [k for k in svc["environment"] if FORBIDDEN_SF_ENV_RE.search(k)]
    assert not bad_env, bad_env
    for vol in svc["volumes"]:
        assert vol["type"] == "bind"
        assert vol["bind"]["create_host_path"] is False

    assert not HOST_PATH_LITERAL.search(_code_lines(SF_DIR / "run_oneshot.sh"))
    assert "set -a" not in _code_lines(SF_DIR / "run_oneshot.sh")

    service_unit = (SF_DIR / "dpf-sofifa-collect.service").read_text(encoding="utf-8")
    timer_unit = (SF_DIR / "dpf-sofifa-collect.timer").read_text(encoding="utf-8")
    assert "Type=oneshot" in service_unit
    assert "OnCalendar=Sun *-*-* 05:20:00 UTC" in timer_unit
    assert "Persistent=false" in timer_unit


@pytest.mark.skipif(shutil.which("docker") is None, reason="docker CLI not available")
def test_oneshot_compose_files_render_cleanly(tmp_path: Path) -> None:
    id_env = tmp_path / "identity.env"
    id_env.write_text(
        "IDENTITY_AIRFLOW_IMAGE=127.0.0.1:5000/dpf/identity-airflow:test\n"
        "IDENTITY_RELEASE_ROOT=/opt/dpf/identity-releases/current\n"
        "IDENTITY_RUNTIME_DIR=/var/lib/dpf/identity\n"
        "S3_ACCESS_KEY=a\nS3_SECRET_KEY=b\nICEBERG_WAREHOUSE=football\n"
        "IDENTITY_TRINO_PASSWORD=pw\n",
        encoding="utf-8",
    )
    res_id = subprocess.run(
        ["docker", "compose", "-f", str(ID_DIR / "oneshot.compose.yaml"), "--env-file", str(id_env), "config", "--format", "json"],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        env={"PATH": "/usr/local/bin:/usr/bin:/bin"},
    )
    if res_id.returncode != 0 and "is not a docker command" in res_id.stderr:
        pytest.skip("docker compose plugin not available")
    assert res_id.returncode == 0, res_id.stderr

    plat_env = tmp_path / "platform.env"
    plat_env.write_text(
        "S3_ACCESS_KEY=a\nS3_SECRET_KEY=b\nICEBERG_WAREHOUSE=football\n"
        "HTTP_PROXY=http://ambient-proxy:8080\nTRINO_PASSWORD=ambient-trino\n",
        encoding="utf-8",
    )
    sf_env = tmp_path / "sofifa.env"
    sf_env.write_text(
        "SOFIFA_AIRFLOW_IMAGE=img:pinned\n"
        "SOFIFA_RELEASE_ROOT=/opt/sofifa/releases/release-00000000\n"
        "SOFIFA_RUNTIME_DIR=/var/lib/dpf/sofifa\n",
        encoding="utf-8",
    )
    res_sf = subprocess.run(
        [
            "docker", "compose", "-f", str(SF_DIR / "oneshot.compose.yaml"),
            "--env-file", str(plat_env), "--env-file", str(sf_env), "config", "--format", "json",
        ],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        env={"PATH": "/usr/local/bin:/usr/bin:/bin"},
    )
    assert res_sf.returncode == 0, res_sf.stderr
    assert "ambient-proxy" not in res_sf.stdout
    assert "ambient-trino" not in res_sf.stdout


def test_identity_run_oneshot_behavioral_paths(tmp_path: Path) -> None:
    rel = tmp_path / "rel"
    (rel / "deploy" / "identity").mkdir(parents=True)
    shutil.copy2(ID_DIR / "oneshot.compose.yaml", rel / "deploy" / "identity" / "oneshot.compose.yaml")
    rt = tmp_path / "rt"
    for sub in ("logs", "state", "spill", "human_backup", "monitoring", "slices"):
        (rt / sub).mkdir(parents=True)
    env_file = tmp_path / "identity.env"
    env_file.write_text(
        f"IDENTITY_RELEASE_ROOT={rel}\nIDENTITY_RUNTIME_DIR={rt}\nSECRET_KEY=must_not_leak\n",
        encoding="utf-8",
    )
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    fake_docker = bin_dir / "docker"
    fake_docker.write_text(
        """#!/usr/bin/env bash
echo "FAKE_DOCKER: $*"
exit "${FAKE_DOCKER_RC:-0}"
""",
        encoding="utf-8",
    )
    fake_docker.chmod(0o755)
    base_env = {
        **os.environ,
        "PATH": f"{bin_dir}:/usr/local/bin:/usr/bin:/bin",
        "IDENTITY_ENV_FILE": str(env_file),
    }

    # 1. Happy path -> timer_last.json status=success
    res_ok = subprocess.run(
        ["bash", str(ID_DIR / "run_oneshot.sh"), "--run-id", "test_ok"],
        env=base_env,
        capture_output=True,
        text=True,
    )
    assert res_ok.returncode == 0, res_ok.stderr
    last = json.loads((rt / "monitoring" / "timer_last.json").read_text(encoding="utf-8"))
    assert last["status"] == "success" and last["rc"] == 0 and last["run_id"] == "test_ok"
    assert "must_not_leak" not in res_ok.stdout + res_ok.stderr

    # 2. --dry-run writes timer_last_dryrun.json and preserves timer_last.json
    res_dry = subprocess.run(
        ["bash", str(ID_DIR / "run_oneshot.sh"), "--run-id", "test_dry", "--dry-run"],
        env=base_env,
        capture_output=True,
        text=True,
    )
    assert res_dry.returncode == 0
    assert json.loads((rt / "monitoring" / "timer_last_dryrun.json").read_text(encoding="utf-8"))["run_id"] == "test_dry"
    assert json.loads((rt / "monitoring" / "timer_last.json").read_text(encoding="utf-8"))["run_id"] == "test_ok"

    # 3. Lock contention -> exit 4, timer_last.json untouched
    with (rt / "state" / "oneshot.lock").open("a+") as lf:
        fcntl.flock(lf.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        res_busy = subprocess.run(
            ["bash", str(ID_DIR / "run_oneshot.sh"), "--run-id", "test_busy"],
            env=base_env,
            capture_output=True,
            text=True,
        )
        assert res_busy.returncode == 4
    assert json.loads((rt / "monitoring" / "timer_last.json").read_text(encoding="utf-8"))["run_id"] == "test_ok"

    # 4. Command failure -> rc propagated, timer_last.json status=failed
    res_fail = subprocess.run(
        ["bash", str(ID_DIR / "run_oneshot.sh"), "--run-id", "test_fail"],
        env={**base_env, "FAKE_DOCKER_RC": "7"},
        capture_output=True,
        text=True,
    )
    assert res_fail.returncode == 7
    last_fail = json.loads((rt / "monitoring" / "timer_last.json").read_text(encoding="utf-8"))
    assert last_fail["status"] == "failed" and last_fail["rc"] == 7


def test_sofifa_run_oneshot_behavioral_paths(tmp_path: Path) -> None:
    rel = tmp_path / "rel"
    (rel / "deploy" / "sofifa").mkdir(parents=True)
    shutil.copy2(SF_DIR / "oneshot.compose.yaml", rel / "deploy" / "sofifa" / "oneshot.compose.yaml")
    shutil.copy2(SF_DIR / "env.sh", rel / "deploy" / "sofifa" / "env.sh")
    rt = tmp_path / "rt"
    for sub in ("logs", "raw", "checkpoints"):
        (rt / sub).mkdir(parents=True)
    rt.chmod(0o750)
    plat_env = tmp_path / "platform.env"
    plat_env.write_text("ICEBERG_WAREHOUSE=football\n", encoding="utf-8")
    env_file = tmp_path / "sofifa.env"
    env_file.write_text(
        f"SOFIFA_RELEASE_ROOT={rel}\nSOFIFA_RUNTIME_DIR={rt}\nSOFIFA_PLATFORM_ENV_FILE={plat_env}\n",
        encoding="utf-8",
    )
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    fake_docker = bin_dir / "docker"
    fake_docker.write_text(
        """#!/usr/bin/env bash
out=""
prev=""
for a in "$@"; do
  if [ "$prev" = "--output" ]; then out="$a"; fi
  prev="$a"
done
if [ -n "$out" ]; then
  host_out="${FAKE_RECEIPT_DIR}/$(basename "$out")"
  printf '%s\n' "${FAKE_RECEIPT_JSON}" > "$host_out"
fi
exit "${FAKE_DOCKER_RC:-0}"
""",
        encoding="utf-8",
    )
    fake_docker.chmod(0o755)
    base_env = {
        **os.environ,
        "PATH": f"{bin_dir}:/usr/local/bin:/usr/bin:/bin",
        "SOFIFA_ENV_FILE": str(env_file),
        "FAKE_RECEIPT_DIR": str(rt / "logs"),
    }

    good_receipt = json.dumps(
        {
            "action": "collect",
            "cadence": "list",
            "status": "success",
            "failed": 0,
            "errors": [],
            "raw_saved": 3,
            "committed_snapshots": 1,
            "tables_rows": {"sofifa_roster": 1, "sofifa_league": 1, "sofifa_player": 10},
            "verify_parity_requested": True,
            "replay_parity_verified": True,
        }
    )
    res_ok = subprocess.run(
        ["bash", str(SF_DIR / "run_oneshot.sh"), "--run-id", "sf_ok"],
        env={**base_env, "FAKE_RECEIPT_JSON": good_receipt},
        capture_output=True,
        text=True,
    )
    assert res_ok.returncode == 0, res_ok.stderr
    assert json.loads((rt / "logs" / "timer_last.json").read_text(encoding="utf-8"))["status"] == "success"

    # --dry-run does not clobber timer_last.json
    res_dry = subprocess.run(
        ["bash", str(SF_DIR / "run_oneshot.sh"), "--run-id", "sf_dry", "--dry-run"],
        env={**base_env, "FAKE_RECEIPT_JSON": '{"status":"dry_run","failed":0,"errors":[]}'},
        capture_output=True,
        text=True,
    )
    assert res_dry.returncode == 0
    assert json.loads((rt / "logs" / "timer_last_dryrun.json").read_text(encoding="utf-8"))["run_id"] == "sf_dry"
    assert json.loads((rt / "logs" / "timer_last.json").read_text(encoding="utf-8"))["run_id"] == "sf_ok"

    # Invalid receipt (missing mandatory table) -> rc=6, status=failed
    bad_receipt = json.dumps(
        {
            "action": "collect",
            "cadence": "list",
            "status": "success",
            "failed": 0,
            "errors": [],
            "raw_saved": 3,
            "tables_rows": {"sofifa_roster": 1},
            "verify_parity_requested": True,
            "replay_parity_verified": True,
        }
    )
    res_bad = subprocess.run(
        ["bash", str(SF_DIR / "run_oneshot.sh"), "--run-id", "sf_bad"],
        env={**base_env, "FAKE_RECEIPT_JSON": bad_receipt},
        capture_output=True,
        text=True,
    )
    assert res_bad.returncode == 6
    last_bad = json.loads((rt / "logs" / "timer_last.json").read_text(encoding="utf-8"))
    assert last_bad["status"] == "failed" and last_bad["rc"] == 6

    # Busy deploy.lock -> exit 4
    with (rt / "deploy.lock").open("a+") as lf:
        fcntl.flock(lf.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        res_busy = subprocess.run(
            ["bash", str(SF_DIR / "run_oneshot.sh"), "--run-id", "sf_busy"],
            env={**base_env, "FAKE_RECEIPT_JSON": good_receipt},
            capture_output=True,
            text=True,
        )
        assert res_busy.returncode == 4


def test_stage3_cutover_check_and_pin_cpus_pattern(tmp_path: Path) -> None:
    pin_text = (WD_DIR / "pin_cpus.sh").read_text(encoding="utf-8")
    assert "identity-*|sofifa-*|" in pin_text

    res = subprocess.run(
        ["bash", str(WD_DIR / "stage3_timers_cutover.sh"), "--check"],
        env={
            **os.environ,
            "DPF_REPO": str(ROOT),
            "IDENTITY_ENV_FILE": str(tmp_path / "missing-id.env"),
            "SOFIFA_ENV_FILE": str(tmp_path / "missing-sf.env"),
        },
        capture_output=True,
        text=True,
    )
    assert res.returncode == 0, res.stderr
    assert "DRY-RUN complete" in res.stdout


def test_audit_local_cleanup_classifies_and_never_deletes(tmp_path: Path) -> None:
    mod = _load_auditor()
    tasks = tmp_path / ".local" / "tasks"
    tasks.mkdir(parents=True)
    now = time.time()
    old_ts = now - 30 * 86400

    for name, mtime in (
        ("old-unreferenced", old_ts),
        ("old-referenced-docker", old_ts),
        ("old-referenced-handoff", old_ts),
        ("recent-task", now - 2 * 86400),
        ("infra-active-old", old_ts),
    ):
        d = tasks / name
        d.mkdir()
        (d / "data.txt").write_text("x" * 2048, encoding="utf-8")
        os.utime(d, (mtime, mtime))

    corpus = [
        ("docker", "trino /root/repo/.local/tasks/old-referenced-docker/cfg.yaml"),
        ("handoff:test-latest.md", "See .local/tasks/old-referenced-handoff/report.md"),
    ]
    res = mod.audit_tasks(tasks_dir=tasks, keep_days=14, corpus=corpus, measure_sizes=True, now_ts=now)
    safe_names = {r["name"] for r in res["safe_to_delete"]}
    prot_names = {r["name"] for r in res["protected"]}
    assert safe_names == {"old-unreferenced"}
    assert prot_names == {"old-referenced-docker", "old-referenced-handoff", "recent-task", "infra-active-old"}
    # Zero deletion guarantee
    assert (tasks / "old-unreferenced" / "data.txt").is_file()
    assert "rmtree" not in (WD_DIR / "audit_local_cleanup.py").read_text(encoding="utf-8")
    assert "unlink" not in (WD_DIR / "audit_local_cleanup.py").read_text(encoding="utf-8")
