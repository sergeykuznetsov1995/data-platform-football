"""Static tests for isolated identity-airflow contour, blocklist, Dockerfile, and hash lock (#2888)."""

from __future__ import annotations

import re
from pathlib import Path

import pytest
import yaml

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[3]
DEPLOY = ROOT / "deploy" / "identity"
COMPOSE = DEPLOY / "airflow.compose.yaml"
BLOCKLIST = DEPLOY / ".airflowignore"
ENV_EXAMPLE = DEPLOY / "identity.env.example"
DOCKERFILE = ROOT / "docker" / "images" / "identity" / "Dockerfile"
LOCKFILE = ROOT / "docker" / "images" / "identity" / "requirements-identity-runner.lock"
IDENTITY_DAG = "dag_identity_daily.py"

FOREIGN_BLOCKLISTS = (
    ROOT / "dags" / ".airflowignore",
    ROOT / "deploy" / "fotmob" / "isolated.airflowignore",
    ROOT / "deploy" / "sofascore" / ".airflowignore",
    ROOT / "deploy" / "transfermarkt" / ".airflowignore",
)


def _patterns(path: Path) -> list[str]:
    return [
        line.strip()
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.strip().startswith("#")
    ]


def test_identity_airflowignore_is_re2_safe_and_leaves_only_identity_dag():
    patterns = _patterns(BLOCKLIST)
    assert "(?!" not in "".join(patterns), "RE2 silently ignores negative lookahead"
    compiled = [re.compile(p) for p in patterns]

    # Must allow dag_identity_daily.py
    assert not any(p.match(IDENTITY_DAG) for p in compiled)

    # Must hide every other DAG in dags/
    all_dags = sorted(p.name for p in (ROOT / "dags").glob("dag_*.py"))
    assert IDENTITY_DAG in all_dags
    leaked = [name for name in all_dags if name != IDENTITY_DAG and not any(p.match(name) for p in compiled)]
    assert not leaked, f"Leaked foreign DAGs into identity DagBag: {leaked}"

    # Must hide edge cases & helper dirs
    for hidden in (
        "dag_identity_daily",
        "dag_identity_daily.pyc",
        "dag_identity_daily.py.bak",
        "Xdag_identity_daily.py",
        "configs/x.py",
        "scripts/x.py",
        "utils/x.py",
        "__pycache__/x.pyc",
    ):
        assert any(p.match(hidden) for p in compiled), hidden


def test_other_schedulers_hide_dag_identity_daily():
    for bl in FOREIGN_BLOCKLISTS:
        patterns = [re.compile(p) for p in _patterns(bl)]
        assert any(p.match(IDENTITY_DAG) for p in patterns), f"{bl} does not hide {IDENTITY_DAG}"


def test_identity_compose_isolation_mounts_and_no_root_literals():
    raw = COMPOSE.read_text(encoding="utf-8")
    assert "/root/" not in raw
    assert "/root/" not in ENV_EXAMPLE.read_text(encoding="utf-8")

    cfg = yaml.safe_load(raw)
    assert cfg["name"] == "identity-airflow"
    assert "dp-backend" not in cfg["networks"], "dp-backend aliases shared postgres!"
    assert cfg["networks"]["dp-storage"]["external"] is True
    assert cfg["volumes"]["identity_airflow_pgdata"]["name"] == "identity_airflow_pgdata"

    services = cfg["services"]
    sched = services["airflow-scheduler"]
    assert "dp-storage" in sched["networks"]
    assert "no-new-privileges:true" in sched["security_opt"]
    assert "ALL" in sched["cap_drop"]
    assert sched["deploy"]["resources"]["limits"]["memory"] == "6G"

    for vol in sched["volumes"]:
        assert vol["type"] == "bind"
        assert vol["bind"]["create_host_path"] is False

    init_cmd = " ".join(services["airflow-init"]["command"])
    assert "airflow pools set 'identity_writer' \"1\"" in init_cmd
    assert services["airflow-webserver"]["profiles"] == ["ui"]
    assert services["airflow-metadb"]["deploy"]["resources"]["limits"]["memory"] == "512M"

    env_text = ENV_EXAMPLE.read_text(encoding="utf-8")
    assert "IDENTITY_RELEASE_ROOT=/opt/dpf/" in env_text
    assert "IDENTITY_RUNTIME_DIR=/var/lib/dpf/identity" in env_text

    # Stage 3: Trino HTTPS 8443 with required password auth (zero plaintext 8080 literals)
    assert "8080" not in raw
    assert "8080" not in env_text
    sched_env = sched["environment"]
    assert sched_env["TRINO_PORT"] == "${IDENTITY_TRINO_PORT:-8443}"
    assert sched_env["TRINO_HTTP_SCHEME"] == "${IDENTITY_TRINO_HTTP_SCHEME:-https}"
    assert sched_env["TRINO_PASSWORD"].startswith("${IDENTITY_TRINO_PASSWORD:?")
    assert sched_env["IDENTITY_SLICES_DIR"] == "/opt/airflow/slices"
    assert "IDENTITY_TRINO_PORT=8443" in env_text
    assert "IDENTITY_TRINO_PASSWORD=REPLACE_ME" in env_text
    assert "IDENTITY_TRINO_HTTP_SCHEME=https" in env_text


def test_identity_dockerfile_and_hash_lock():
    dockerfile = DOCKERFILE.read_text(encoding="utf-8")
    assert "FROM apache/airflow:2.11.2-python3.11@sha256:" in dockerfile
    assert "--no-deps --require-hashes --only-binary=:all:" in dockerfile
    assert "include-system-site-packages = " in dockerfile
    assert "/opt/identity-runner-venv/bin/python -I -m pip check" in dockerfile
    assert "ENV IDENTITY_RUNNER_PYTHON=/opt/identity-runner-venv/bin/python" in dockerfile

    lock_text = LOCKFILE.read_text(encoding="utf-8")
    packages: dict[str, int] = {}
    cur_pkg: str | None = None
    for line in lock_text.splitlines():
        s = line.strip()
        if not s or s.startswith("#"):
            continue
        m = re.match(r"^([A-Za-z0-9_.-]+)==[^\s\\]+", s)
        if m:
            cur_pkg = m.group(1).lower()
            packages[cur_pkg] = 0
        elif "--hash=sha256:" in s and cur_pkg is not None:
            packages[cur_pkg] += 1
        assert "git+" not in s and "file://" not in s, s

    assert len(packages) >= 40
    assert all(cnt > 0 for cnt in packages.values()), [k for k, v in packages.items() if v == 0]
    for req in ("duckdb", "pandas", "sqlalchemy", "pyiceberg", "pyarrow", "scipy", "splink", "python-ulid", "trino", "boto3"):
        assert req in packages, f"Missing required package {req} in lockfile"
