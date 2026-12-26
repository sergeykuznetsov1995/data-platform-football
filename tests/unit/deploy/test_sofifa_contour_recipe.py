"""Static & compose-render contract tests for deploy/sofifa/ (Epic #2868, Wave 3)."""

from __future__ import annotations

import json
import re
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[3]
DEPLOY = ROOT / "deploy" / "sofifa"
AIRFLOW_COMPOSE = DEPLOY / "airflow.compose.yaml"
AIRFLOWIGNORE = DEPLOY / ".airflowignore"
ENV_EXAMPLE = DEPLOY / "sofifa.env.example"
DEPLOY_README = DEPLOY / "README.md"
RUNBOOK = ROOT / "docs" / "operations" / "sofifa-production.md"
OPS_INDEX = ROOT / "docs" / "operations" / "README.md"
SCRIPTS = (
    DEPLOY / "freeze_release.sh",
    DEPLOY / "deploy.sh",
    DEPLOY / "postdeploy_checks.sh",
)

SOFIFA_DAG = "dag_ingest_sofifa_v2.py"
HOST_PATH_LITERAL = re.compile(r"(?<![\w$])/(root/|tmp/|home/(?!airflow/))")
FAIL_CLOSED_VAR = re.compile(r"^\$\{(?P<name>[A-Z0-9_]+):\?[^}]+\}")
FORBIDDEN_ENV_RE = re.compile(
    r"^(?:http_proxy|https_proxy|all_proxy|flaresolverr|proxy_filter|proxy_pool_json|trino_)|_proxy_control_",
    re.IGNORECASE,
)
MD_LINK_RE = re.compile(r"\[[^\]]+\]\(([^)]+)\)")


def _patterns() -> list[str]:
    return [
        line
        for line in AIRFLOWIGNORE.read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.startswith("#")
    ]


def _code_lines(path: Path) -> str:
    return "\n".join(
        line
        for line in path.read_text(encoding="utf-8").splitlines()
        if not line.lstrip().startswith("#")
    )


def _tracked_dag_files() -> list[str]:
    out = subprocess.run(
        ["git", "-C", str(ROOT), "ls-files", "dags"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.split()
    return [p[len("dags/") :] for p in out if p.endswith(".py")]


@pytest.mark.unit
def test_airflowignore_is_re2_safe_and_leaves_only_sofifa_v2_dag() -> None:
    patterns = _patterns()
    assert "(?!" not in "".join(patterns), "RE2 ignores negative lookahead"
    for pat in patterns:
        assert "#" not in pat, f"Airflow strips '#' as comment in pattern: {pat!r}"
        re.compile(pat)

    tracked = _tracked_dag_files()
    assert SOFIFA_DAG in tracked
    assert "dag_ingest_sofifa.py" in tracked
    assert "dag_transform_sofifa_silver.py" in tracked

    visible = [
        rel for rel in tracked if not any(re.search(p, rel) for p in patterns)
    ]
    assert visible == [SOFIFA_DAG], f"Unexpected DagBag entries: {visible}"

    synthetic_foreign = [
        "",
        "__init__.py",
        "dag_ingest_newsource.py",
        "dag_ingest_sofifa.py",
        "dag_ingest_sofifa_v2",
        "dag_ingest_sofifa_v2.pyc",
        "dag_ingest_sofifa_v2.py.bak",
        "dag_ingest_sofifa_v2.py~",
        "dag_ingest_sofifa_v3.py",
        "Xdag_ingest_sofifa_v2.py",
        "configs/x.py",
        "plugins/x.py",
        "scripts/run_sofifa_v2_scraper.py",
        "sql/x.sql",
        "utils/x.py",
        "__pycache__/x.pyc",
    ]
    for name in synthetic_foreign:
        assert any(re.search(p, name) for p in patterns), f"RE2 complement leaked: {name!r}"


@pytest.mark.unit
def test_airflow_compose_is_self_contained_zero_trino_zero_proxy() -> None:
    text = _code_lines(AIRFLOW_COMPOSE)
    assert "!override" not in text and "!reset" not in text
    assert not HOST_PATH_LITERAL.search(text), "host paths must come from env file"
    cfg = yaml.safe_load(text)
    assert cfg["name"] == "sofifa-airflow"
    assert set(cfg["services"]) == {
        "airflow-metadb",
        "airflow-init",
        "airflow-scheduler",
        "airflow-webserver",
    }

    for name, service in cfg["services"].items():
        assert "build" not in service, f"{name}: must not build image in place"
        assert FAIL_CLOSED_VAR.match(str(service.get("image", ""))), name
        for volume in service.get("volumes", []):
            if isinstance(volume, dict) and volume.get("type") == "bind":
                assert FAIL_CLOSED_VAR.match(volume["source"]), (name, volume["source"])
                assert volume["bind"]["create_host_path"] is False, (name, volume["target"])
        logging_cfg = service.get("logging") or cfg.get("x-sf-logging")
        assert logging_cfg["options"] == {"max-size": "50m", "max-file": "5"}, name
        env = service.get("environment") or {}
        bad_env = sorted(k for k in env if FORBIDDEN_ENV_RE.search(k))
        assert not bad_env, f"{name}: forbidden proxy/trino env keys: {bad_env}"

    assert cfg["networks"]["dp-storage"]["external"] is True
    assert "dp-backend" not in cfg["networks"]
    assert cfg["volumes"]["sf_airflow_pgdata"]["name"] == "sofifa_airflow_pgdata"

    scheduler = cfg["services"]["airflow-scheduler"]
    env = scheduler["environment"]
    assert env["AIRFLOW__CORE__EXECUTOR"] == "LocalExecutor"
    assert env["AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION"] == "true"
    assert "@sofifa-airflow-metadb:5432/airflow" in env["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"]
    assert env["SOFIFA_V2_RAW_ROOT"] == "/opt/airflow/raw"
    assert env["SOFIFA_V2_CHECKPOINT_ROOT"] == "/opt/airflow/checkpoints"
    assert env["ALERT_ENV"] == "sofifa-isolated"
    assert scheduler["networks"] == ["default", "dp-storage"]

    binds = {v["target"]: v for v in scheduler["volumes"]}
    assert set(binds) == {
        "/opt/airflow/dags",
        "/opt/airflow/dags/.airflowignore",
        "/opt/airflow/scrapers",
        "/opt/airflow/scripts",
        "/opt/airflow/configs",
        "/opt/airflow/logs",
        "/opt/airflow/raw",
        "/opt/airflow/checkpoints",
    }
    assert binds["/opt/airflow/dags/.airflowignore"]["source"].endswith(
        "/deploy/sofifa/.airflowignore"
    )
    for target in (
        "/opt/airflow/dags",
        "/opt/airflow/dags/.airflowignore",
        "/opt/airflow/scrapers",
        "/opt/airflow/scripts",
        "/opt/airflow/configs",
    ):
        assert binds[target]["read_only"] is True, target
        assert binds[target]["source"].startswith("${SOFIFA_RELEASE_ROOT:?"), target
    for target in ("/opt/airflow/logs", "/opt/airflow/raw", "/opt/airflow/checkpoints"):
        assert binds[target].get("read_only", False) is False, target
        assert binds[target]["source"].startswith("${SOFIFA_RUNTIME_DIR:?"), target

    init_cmd = "\n".join(cfg["services"]["airflow-init"]["command"])
    assert "airflow pools set 'ingest_scraper_pool'" in init_cmd
    web = cfg["services"]["airflow-webserver"]
    assert web["profiles"] == ["ui"]
    assert web["ports"] == ["127.0.0.1:8086:8080"]


@pytest.mark.unit
def test_env_example_uses_only_sofifa_keys_and_covers_compose_vars() -> None:
    raw = ENV_EXAMPLE.read_text(encoding="utf-8")
    assert not HOST_PATH_LITERAL.search(_code_lines(ENV_EXAMPLE))
    keys = {
        line.split("=", 1)[0].strip()
        for line in raw.splitlines()
        if line and not line.startswith("#") and "=" in line
    }
    assert keys, "sofifa.env.example must define SOFIFA_* keys"
    assert all(k.startswith("SOFIFA_") for k in keys), sorted(keys)
    assert all(not FORBIDDEN_ENV_RE.search(k) for k in keys), sorted(keys)

    platform_keys = {
        line.split("=", 1)[0].strip()
        for line in (ROOT / ".env.example").read_text(encoding="utf-8").splitlines()
        if line and not line.startswith("#") and "=" in line
    }
    required = set(
        re.findall(r"\$\{([A-Z0-9_]+):\?", AIRFLOW_COMPOSE.read_text(encoding="utf-8"))
    )
    missing = required - keys - platform_keys
    assert not missing, f"Undocumented fail-closed compose vars: {sorted(missing)}"


@pytest.mark.unit
@pytest.mark.parametrize("script", SCRIPTS, ids=[p.name for p in SCRIPTS])
def test_scripts_parse_and_load_contour_env_without_host_literals(script: Path) -> None:
    text = _code_lines(script)
    assert not HOST_PATH_LITERAL.search(text), f"{script.name}: host path literal"
    assert "SOFIFA_ENV_FILE" in text
    assert 'sofifa_load_env "$ENV_FILE"' in text
    assert "set -a" not in text
    subprocess.run(["bash", "-n", str(script)], check=True)


@pytest.mark.unit
def test_every_compose_up_command_uses_no_deps() -> None:
    for path in (AIRFLOW_COMPOSE, DEPLOY / "deploy.sh", DEPLOY_README, RUNBOOK):
        lines = path.read_text(encoding="utf-8").splitlines()
        for idx, line in enumerate(lines):
            if re.search(r"\bup\b", line) and (
                "compose" in line or "docker compose" in "\n".join(lines[max(0, idx - 3) : idx + 1])
            ):
                if re.search(r"\bup\s+-d\b", line):
                    assert "--no-deps" in line, f"{path.name}:{idx + 1}: {line.strip()}"


@pytest.mark.unit
def test_runbook_and_source_map_links_resolve() -> None:
    ops_text = OPS_INDEX.read_text(encoding="utf-8")
    sofifa_lines = [line for line in ops_text.splitlines() if line.startswith("| SoFIFA |")]
    assert len(sofifa_lines) == 1
    assert "sofifa-production.md" in sofifa_lines[0]
    assert "deploy/sofifa/README.md" in sofifa_lines[0]

    for doc, snippet in (
        (RUNBOOK, RUNBOOK.read_text(encoding="utf-8")),
        (DEPLOY_README, DEPLOY_README.read_text(encoding="utf-8")),
        (OPS_INDEX, sofifa_lines[0]),
    ):
        for target in MD_LINK_RE.findall(snippet):
            if target.startswith(("http://", "https://", "#")):
                continue
            rel = target.split("#", 1)[0]
            resolved = (doc.parent / rel).resolve()
            assert resolved.exists(), f"{doc.name}: broken link {target!r} -> {resolved}"


@pytest.mark.unit
@pytest.mark.skipif(shutil.which("docker") is None, reason="docker CLI is not available")
def test_compose_config_renders_cleanly_with_fake_env(tmp_path: Path) -> None:
    platform = tmp_path / "platform.env"
    platform.write_text(
        "AIRFLOW__CORE__FERNET_KEY=f\n"
        "AIRFLOW__WEBSERVER__SECRET_KEY=s\n"
        "S3_ACCESS_KEY=a\n"
        "S3_SECRET_KEY=b\n"
        "ICEBERG_WAREHOUSE=football\n"
        "_AIRFLOW_WWW_USER_USERNAME=u\n"
        "_AIRFLOW_WWW_USER_PASSWORD=p\n"
        "HTTP_PROXY=http://ambient-proxy:8080\n"
        "TRINO_PASSWORD=ambient-trino\n",
        encoding="utf-8",
    )
    contour = tmp_path / "sofifa.env"
    contour.write_text(
        "SOFIFA_RELEASE_ROOT=/opt/sofifa/releases/release-00000000\n"
        "SOFIFA_RUNTIME_DIR=/var/lib/dpf/sofifa\n"
        "SOFIFA_AIRFLOW_IMAGE=img:pinned\n"
        "SOFIFA_POSTGRES_IMAGE=postgres:16-alpine\n"
        "SOFIFA_AIRFLOW_DB_PASSWORD=sf-db\n",
        encoding="utf-8",
    )
    res = subprocess.run(
        [
            "docker",
            "compose",
            "-f",
            str(AIRFLOW_COMPOSE),
            "--env-file",
            str(platform),
            "--env-file",
            str(contour),
            "config",
            "--format",
            "json",
        ],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        env={"PATH": "/usr/local/bin:/usr/bin:/bin"},
    )
    if res.returncode != 0 and "is not a docker command" in res.stderr:
        pytest.skip("docker compose plugin is not available")
    assert res.returncode == 0, res.stderr
    rendered = json.loads(res.stdout)
    env = rendered["services"]["airflow-scheduler"]["environment"]
    assert not any(FORBIDDEN_ENV_RE.search(k) for k in env), sorted(env)
    assert "ambient-proxy" not in res.stdout
    assert "ambient-trino" not in res.stdout
    assert env["ICEBERG_REST_URI"] == "http://lakekeeper:8181/catalog"
    assert env["S3_ENDPOINT"] == "seaweedfs:8333"
