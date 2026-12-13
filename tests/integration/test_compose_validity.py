"""
Smoke tests for ``compose.yaml`` and BI/Catalog YAML configs.

These tests confirm the **shape** of the compose file and supporting YAML
configs without actually starting any container. They run on the host
where docker is present (CI + dev workstations).

Marker policy:
  * ``docker compose config`` checks need the docker CLI → ``integration``.
  * Pure YAML structural checks are fast → ``unit``.

If docker is missing the ``compose config`` test is skipped (so PRs from
forks without docker still pass the rest of the suite).
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml


PROJECT_ROOT = Path(__file__).resolve().parents[2]
COMPOSE_FILE = PROJECT_ROOT / "compose.yaml"
SOFASCORE_GATEWAY_COMPOSE = (
    PROJECT_ROOT / "deploy" / "sofascore" / "gateway.compose.yaml"
)
SOFASCORE_AIRFLOW_COMPOSE = (
    PROJECT_ROOT / "deploy" / "sofascore" / "airflow.compose.yaml"
)
FOTMOB_ISOLATED_COMPOSE = (
    PROJECT_ROOT / "deploy" / "fotmob" / "isolated.compose.yaml"
)
SUPERVISED_OVERLAY = PROJECT_ROOT / "compose.seaweedfs-supervised.yaml"
SUPERSET_DIR = PROJECT_ROOT / "configs" / "superset"
OPENMETADATA_DIR = PROJECT_ROOT / "configs" / "openmetadata"
DESCRIPTIONS_DIR = OPENMETADATA_DIR / "descriptions"
COMPOSE_TEST_ENV = {
    **os.environ,
    "OIDC_ISSUER": "https://ci.invalid",
    "PUBLIC_IP": "127.0.0.1",
    "KC_PUBLIC_URL": "https://auth.ci.invalid",
    "TRINO_PUBLIC_HOST": "trino.ci.invalid",
    "JUPYTER_PUBLIC_HOST": "jupyter.ci.invalid",
    "LAKEKEEPER_DB_PASSWORD": "ci-not-a-secret",
    "LAKEKEEPER_PG_ENCRYPTION_KEY": "0" * 32,
    "SEAWEEDFS_VOLUME_SIZE_LIMIT_MB": "1024",
    # Required deployment-owned SofaScore binds.  Config rendering does not
    # start containers; explicit dummy sources keep this test independent of a
    # production host layout while exercising fail-closed interpolation.
    "SOFASCORE_PROXY_BUDGET_ARTIFACT_HOST": "/tmp/compose-test-sofascore-budget.json",
    "SOFASCORE_GATEWAY_STATE_HOST_DIR": "/tmp/compose-test-sofascore-gateway-state",
    # Свой каталог состояния у каждой полосы (#1244): WAL/ledger шлюза
    # рассчитаны на единственного писателя.
    "SOFASCORE_HISTORY_GW_STATE_HOST_DIR": "/tmp/compose-test-sofascore-gateway-state-history",
    "SOFASCORE_PLAYERS_GW_STATE_HOST_DIR": "/tmp/compose-test-sofascore-gateway-state-players",
    "SOFASCORE_ALL_MENS_RUNTIME_HOST_DIR": "/tmp/compose-test-sofascore-all-men",
    # The isolated SofaScore contour (deploy/sofascore/*.compose.yaml) is
    # fail-closed on every host path and image; dummies keep the render
    # independent of the production host (#1155).
    "SOFASCORE_RELEASE_ROOT": "/tmp/compose-test-sofascore-release",
    "SOFASCORE_AIRFLOW_IMAGE": "data-platform-airflow-scheduler:compose-test",
    "SOFASCORE_GATEWAY_IMAGE": "data-platform-airflow-scheduler:compose-test",
    "SOFASCORE_GATEWAY_FALLBACK_PROXY_FILE": "/tmp/compose-test-sofascore-fallback.txt",
    "SOFASCORE_PROXY_POOL_FILE": "/tmp/compose-test-sofascore-proxys.txt",
    "SOFASCORE_PROXY_POOL_JSON": "[]",
    "SOFASCORE_LEGACY_SCRAPER_VENV_HOST_DIR": "/tmp/compose-test-sofascore-legacy-venv",
    "SOFASCORE_AIRFLOW_DB_PASSWORD": "ci-not-a-secret",
    "SOFASCORE_POSTGRES_IMAGE": "postgres:16-alpine",
    # The isolated FotMob contour (deploy/fotmob/isolated.compose.yaml) takes
    # every host path, image and its metadata-DB password from the contour env
    # file; dummy values keep the render independent of a production host.
    "FOTMOB_RELEASE_ROOT": "/tmp/compose-test-fotmob-release",
    "FOTMOB_DAGBAG_IGNORE_FILE": "/tmp/compose-test-fotmob-airflowignore",
    "FOTMOB_AIRFLOW_IMAGE": "data-platform-airflow-scheduler:compose-test",
    "FOTMOB_POSTGRES_IMAGE": "postgres:16-alpine",
    "FOTMOB_AIRFLOW_DB_PASSWORD": "ci-not-a-secret",
}


# ---------------------------------------------------------------------------
# 1. docker compose config — syntax + interpolation
# ---------------------------------------------------------------------------


def _docker_available() -> bool:
    return shutil.which("docker") is not None


def _compose_config_json(*extra_files: Path) -> dict:
    """Run `docker compose config --format json` and return parsed dict.

    Skips the test if docker is missing or compose is unavailable.
    """
    if not _docker_available():
        pytest.skip("docker CLI not available on this host")

    command = ["docker", "compose", "-f", str(COMPOSE_FILE)]
    for path in extra_files:
        command.extend(("-f", str(path)))
    command.extend(
        (
            "--env-file",
            str(PROJECT_ROOT / ".env.example"),
            "--profile",
            "*",
            "config",
            "--format",
            "json",
        )
    )
    proc = subprocess.run(
        command,
        cwd=str(PROJECT_ROOT),
        env=COMPOSE_TEST_ENV,
        capture_output=True,
        text=True,
        timeout=60,
    )
    if proc.returncode != 0:
        pytest.fail(
            f"docker compose config failed (rc={proc.returncode}):\n"
            f"STDOUT: {proc.stdout[:1000]}\nSTDERR: {proc.stderr[:1000]}"
        )
    return json.loads(proc.stdout)


def _sofascore_gateway_config_json() -> dict:
    """Render the separately owned SofaScore gateway compose project."""
    if not _docker_available():
        pytest.skip("docker CLI not available on this host")

    proc = subprocess.run(
        [
            "docker",
            "compose",
            "--project-name",
            "sofascore-gw-config-test",
            "--file",
            str(SOFASCORE_GATEWAY_COMPOSE),
            "--project-directory",
            str(PROJECT_ROOT),
            "--env-file",
            str(PROJECT_ROOT / ".env.example"),
            "config",
            "--format",
            "json",
        ],
        cwd=str(PROJECT_ROOT),
        env=COMPOSE_TEST_ENV,
        capture_output=True,
        text=True,
        timeout=60,
    )
    if proc.returncode != 0:
        pytest.fail(
            "SofaScore gateway compose config failed "
            f"(rc={proc.returncode}):\nSTDOUT: {proc.stdout[:1000]}\n"
            f"STDERR: {proc.stderr[:1000]}"
        )
    return json.loads(proc.stdout)


def _sofascore_airflow_config_json() -> dict:
    """Render the isolated SofaScore scheduler compose project."""
    if not _docker_available():
        pytest.skip("docker CLI not available on this host")

    proc = subprocess.run(
        [
            "docker",
            "compose",
            "--project-name",
            "sofascore-airflow-config-test",
            "--file",
            str(SOFASCORE_AIRFLOW_COMPOSE),
            "--env-file",
            str(PROJECT_ROOT / ".env.example"),
            "--profile",
            "*",
            "config",
            "--format",
            "json",
        ],
        cwd=str(PROJECT_ROOT),
        env=COMPOSE_TEST_ENV,
        capture_output=True,
        text=True,
        timeout=60,
    )
    if proc.returncode != 0:
        pytest.fail(
            "SofaScore airflow compose config failed "
            f"(rc={proc.returncode}):\nSTDOUT: {proc.stdout[:1000]}\n"
            f"STDERR: {proc.stderr[:1000]}"
        )
    return json.loads(proc.stdout)


def _fotmob_isolated_config_json() -> dict:
    """Render the isolated FotMob contour (all profiles, so the UI service shows)."""
    if not _docker_available():
        pytest.skip("docker CLI not available on this host")

    proc = subprocess.run(
        [
            "docker",
            "compose",
            "--project-name",
            "fotmob-airflow-config-test",
            "--file",
            str(FOTMOB_ISOLATED_COMPOSE),
            "--project-directory",
            str(PROJECT_ROOT),
            "--env-file",
            str(PROJECT_ROOT / ".env.example"),
            "--profile",
            "*",
            "config",
            "--format",
            "json",
        ],
        cwd=str(PROJECT_ROOT),
        env=COMPOSE_TEST_ENV,
        capture_output=True,
        text=True,
        timeout=60,
    )
    if proc.returncode != 0:
        pytest.fail(
            "FotMob isolated compose config failed "
            f"(rc={proc.returncode}):\nSTDOUT: {proc.stdout[:1000]}\n"
            f"STDERR: {proc.stderr[:1000]}"
        )
    return json.loads(proc.stdout)


@pytest.mark.integration
class TestComposeFile:
    def test_compose_file_exists(self):
        assert COMPOSE_FILE.exists(), f"compose file not found: {COMPOSE_FILE}"

    def test_compose_syntax_valid(self):
        """``docker compose config --quiet`` exit 0 ⇒ YAML + interpolation OK."""
        if not _docker_available():
            pytest.skip("docker CLI not available")
        proc = subprocess.run(
            [
                "docker",
                "compose",
                "-f",
                str(COMPOSE_FILE),
                "--env-file",
                str(PROJECT_ROOT / ".env.example"),
                "config",
                "--quiet",
            ],
            cwd=str(PROJECT_ROOT),
            env=COMPOSE_TEST_ENV,
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert proc.returncode == 0, (
            f"compose validation failed:\n{proc.stderr[:2000]}"
        )

    def test_sofascore_gateway_renders_with_durable_exact_binds(self):
        cfg = _sofascore_gateway_config_json()
        service = cfg["services"]["sofascore_proxy_filter"]
        volumes = {volume["target"]: volume for volume in service["volumes"]}
        artifact_target = (
            "/opt/airflow/runtime/sofascore/proxy_budget_canary.json"
        )
        state_target = "/opt/airflow/logs/sofascore_proxy_filter"

        assert volumes[artifact_target]["source"] == (
            COMPOSE_TEST_ENV["SOFASCORE_PROXY_BUDGET_ARTIFACT_HOST"]
        )
        assert volumes[artifact_target]["read_only"] is True
        # Compose normalizes explicit false to an empty bind-options object in
        # some releases; the raw unit contract separately pins the source YAML.
        assert volumes[artifact_target]["bind"].get("create_host_path", False) is False
        assert volumes[state_target]["source"] == (
            COMPOSE_TEST_ENV["SOFASCORE_GATEWAY_STATE_HOST_DIR"]
        )
        assert volumes[state_target].get("read_only", False) is False
        assert volumes[state_target]["bind"].get("create_host_path", False) is False
        assert "/opt/airflow/logs" not in volumes
        # The whole frozen release tree is the code mount (#999/#1000, #1155):
        # filter_proxy.py needs the WhoScored anchor from the tree, not from
        # /opt/airflow of the pinned image.
        assert volumes["/opt/sofascore-repo"]["source"] == (
            COMPOSE_TEST_ENV["SOFASCORE_RELEASE_ROOT"]
        )
        assert volumes["/opt/sofascore-repo"]["read_only"] is True
        assert service["environment"]["PYTHONPATH"] == "/opt/sofascore-repo"
        assert service["command"][:2] == [
            "python",
            "/opt/sofascore-repo/scripts/proxy_filter/filter_proxy.py",
        ]
        assert service["healthcheck"]["test"][0:4] == [
            "CMD",
            "python",
            "/opt/sofascore-repo/scripts/sofascore_runtime_preflight.py",
            "gateway-health",
        ]
        assert service["environment"]["SOFASCORE_PROXY_BUDGET_ARTIFACT_ID"] == (
            "0" * 64
        )
        assert service["environment"]["PROXY_POOL_JSON"] == (
            COMPOSE_TEST_ENV["SOFASCORE_PROXY_POOL_JSON"]
        )
        assert set(service["networks"]) == {"sofascore-net"}
        assert cfg["networks"]["sofascore-net"]["external"] is True
        assert "build" not in service
        for volume in volumes.values():
            assert volume["source"].startswith("/tmp/compose-test-sofascore-"), volume

        # Три полосы (#1244): свой контейнер и свой каталог состояния у каждой.
        lanes = {
            "sofascore_proxy_filter": (
                "sofascore_gw_951",
                COMPOSE_TEST_ENV["SOFASCORE_GATEWAY_STATE_HOST_DIR"],
            ),
            "sofascore_gw_history": (
                "sofascore_gw_history",
                COMPOSE_TEST_ENV["SOFASCORE_HISTORY_GW_STATE_HOST_DIR"],
            ),
            "sofascore_gw_players": (
                "sofascore_gw_players",
                COMPOSE_TEST_ENV["SOFASCORE_PLAYERS_GW_STATE_HOST_DIR"],
            ),
        }
        assert set(cfg["services"]) == set(lanes)
        for name, (container, state_source) in lanes.items():
            lane = cfg["services"][name]
            assert lane["container_name"] == container, name
            lane_volumes = {v["target"]: v for v in lane["volumes"]}
            assert lane_volumes[state_target]["source"] == state_source, name
            assert lane["deploy"]["resources"]["limits"]["memory"] == "1073741824", name

    def test_sofascore_airflow_renders_from_one_release_root(self):
        """Every code bind of the isolated scheduler comes from one frozen
        release root; state, artifact and secrets from explicit durable paths
        (#1155 stage 3).  The mini-DAGs are repository files, so no file bind
        may shadow them."""
        cfg = _sofascore_airflow_config_json()
        assert set(cfg["services"]) == {
            "airflow-metadb",
            "airflow-init",
            "airflow-scheduler",
            "airflow-webserver",
        }
        scheduler = cfg["services"]["airflow-scheduler"]
        release_root = COMPOSE_TEST_ENV["SOFASCORE_RELEASE_ROOT"]
        binds = {
            volume["target"]: volume
            for volume in scheduler["volumes"]
            if volume["type"] == "bind"
        }
        code_targets = {
            "/opt/airflow/dags",
            "/opt/airflow/dags/.airflowignore",
            "/opt/airflow/logs",
            "/opt/airflow/scrapers",
            "/opt/airflow/scripts",
            "/opt/airflow/configs/medallion",
            "/opt/airflow/configs/soccerdata",
            "/opt/airflow/configs/sofascore",
            "/opt/airflow/configs/proxy_filter",
            "/opt/airflow/docker",
        }
        for target in code_targets:
            assert binds[target]["source"].startswith(release_root + "/"), target
        assert binds["/opt/airflow/dags/.airflowignore"]["source"] == (
            f"{release_root}/deploy/sofascore/.airflowignore"
        )
        assert not any(
            target.endswith(
                (
                    "dag_trigger_sofascore_daily.py",
                    "dag_trigger_sofascore_daily_tail.py",
                    "dag_sofascore_manifest_maintenance.py",
                    "dag_sofascore_schedule_maintenance.py",
                )
            )
            for target in binds
        )
        artifact_target = "/opt/airflow/runtime/sofascore/proxy_budget_canary.json"
        assert binds[artifact_target]["source"] == (
            COMPOSE_TEST_ENV["SOFASCORE_PROXY_BUDGET_ARTIFACT_HOST"]
        )
        assert binds[artifact_target]["read_only"] is True
        assert binds[artifact_target]["bind"].get("create_host_path", False) is False
        campaign_target = "/opt/airflow/runtime/sofascore/all-men"
        assert binds[campaign_target]["source"] == (
            COMPOSE_TEST_ENV["SOFASCORE_ALL_MENS_RUNTIME_HOST_DIR"]
        )
        assert binds[campaign_target]["bind"].get("create_host_path", False) is False
        assert binds["/opt/airflow/proxys.txt"]["source"] == (
            COMPOSE_TEST_ENV["SOFASCORE_PROXY_POOL_FILE"]
        )
        for volume in binds.values():
            assert volume["source"].startswith("/tmp/compose-test-sofascore-"), volume
            # A missing source must fail the start, never become an empty dir.
            assert volume["bind"].get("create_host_path", False) is False, volume
        env = scheduler["environment"]
        assert env["SOFASCORE_PROXY_CONTROL_URL"] == "http://sofascore_proxy_filter:8899"
        assert env["SOFASCORE_ALL_MENS_STATE"] == (
            "/opt/airflow/runtime/sofascore/all-men/state.json"
        )
        assert env["SOFASCORE_PROXY_BUDGET_ARTIFACT_ID"] == "0" * 64
        assert env["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"] == (
            "postgresql+psycopg2://airflow:ci-not-a-secret@airflow-metadb:5432/airflow"
        )
        assert set(scheduler["networks"]) == {"sofascore-net", "dp-storage"}
        assert "dp-backend" not in cfg["networks"]
        assert int(scheduler["deploy"]["resources"]["limits"]["memory"]) == 10 << 30
        assert cfg["volumes"]["ss_airflow_pgdata"]["name"] == "sofascore_airflow_pgdata"

    def test_sofascore_gateway_memory_limit_survives_wal_replay(self):
        """The gateway replays its allocation WAL (~135 MiB) into memory on
        every start; 256 MiB OOM-crashlooped recovery on 2026-07-24 and the
        ``docker update --memory 1g`` workaround was lost on the 2026-08-23
        recreate.  The limit must live in compose, at >= 1 GiB."""
        cfg = _sofascore_gateway_config_json()
        resources = cfg["services"]["sofascore_proxy_filter"]["deploy"]["resources"]
        # Compose renders memory sizes as byte-count strings.
        assert int(resources["limits"]["memory"]) >= 1 << 30
        assert int(resources["reservations"]["memory"]) >= 256 << 20

    def test_fotmob_isolated_renders_from_one_release_root(self):
        """Every code bind of the contour comes from FOTMOB_RELEASE_ROOT, the DAG
        block-list from its own host file (a file-bind out of a tree that
        ``git checkout`` rewrites would go stale by inode), and the contour keeps
        the container names, the metadata-DB volume and the networks the live
        automaton and runbook depend on."""
        cfg = _fotmob_isolated_config_json()
        services = cfg["services"]
        assert set(services) == {
            "airflow-metadb", "airflow-init", "airflow-scheduler", "airflow-webserver",
        }
        release_root = COMPOSE_TEST_ENV["FOTMOB_RELEASE_ROOT"]
        scheduler = services["airflow-scheduler"]
        volumes = {volume["target"]: volume for volume in scheduler["volumes"]}
        assert len(volumes) == len(scheduler["volumes"])
        expected = {
            "/opt/airflow/dags": f"{release_root}/dags",
            "/opt/airflow/dags/.airflowignore": COMPOSE_TEST_ENV["FOTMOB_DAGBAG_IGNORE_FILE"],
            "/opt/airflow/logs": f"{release_root}/logs",
            "/opt/airflow/scrapers": f"{release_root}/scrapers",
            "/opt/airflow/scripts": f"{release_root}/scripts",
            "/opt/airflow/configs/medallion": f"{release_root}/configs/medallion",
            "/opt/airflow/configs/fotmob": f"{release_root}/configs/fotmob",
        }
        assert {target: volume["source"] for target, volume in volumes.items()} == expected
        for target, volume in volumes.items():
            assert volume["type"] == "bind", target
            assert volume["bind"].get("create_host_path", False) is False, target
            assert volume.get("read_only", False) is (target != "/opt/airflow/logs"), target
        init_volumes = {volume["target"]: volume["source"] for volume in services["airflow-init"]["volumes"]}
        assert init_volumes == expected, "init must not resurrect the v1 block-list or a mini-DAG file bind"
        assert scheduler["container_name"] == "fotmob-airflow-scheduler"
        assert services["airflow-metadb"]["container_name"] == "fotmob-airflow-metadb"
        assert scheduler["image"] == COMPOSE_TEST_ENV["FOTMOB_AIRFLOW_IMAGE"]
        assert services["airflow-metadb"]["image"] == COMPOSE_TEST_ENV["FOTMOB_POSTGRES_IMAGE"]
        env = scheduler["environment"]
        assert env["FOTMOB_ISOLATED_STACK"] == "1"
        assert env["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"] == (
            "postgresql+psycopg2://airflow:ci-not-a-secret@fotmob-airflow-metadb:5432/airflow"
        )
        assert services["airflow-metadb"]["environment"]["POSTGRES_PASSWORD"] == "ci-not-a-secret"
        assert set(scheduler["networks"]) == {"default", "dp-storage"}
        assert "dp-backend" not in cfg["networks"]
        assert cfg["volumes"]["fm_airflow_pgdata"]["name"] == "fotmob_airflow_pgdata"
        assert int(scheduler["deploy"]["resources"]["limits"]["memory"]) == 10 << 30
        assert services["airflow-webserver"]["profiles"] == ["ui"]

    def test_scheduler_renders_with_exact_sofascore_artifact_bind(self):
        cfg = _compose_config_json()
        scheduler = cfg["services"]["airflow-scheduler"]
        volumes = {volume["target"]: volume for volume in scheduler["volumes"]}
        artifact_target = (
            "/opt/airflow/runtime/sofascore/proxy_budget_canary.json"
        )
        campaign_target = "/opt/airflow/runtime/sofascore/all-men"

        assert volumes[artifact_target]["source"] == (
            COMPOSE_TEST_ENV["SOFASCORE_PROXY_BUDGET_ARTIFACT_HOST"]
        )
        assert volumes[artifact_target]["read_only"] is True
        assert volumes[artifact_target]["bind"].get(
            "create_host_path", False
        ) is False
        assert volumes[campaign_target]["source"] == (
            COMPOSE_TEST_ENV["SOFASCORE_ALL_MENS_RUNTIME_HOST_DIR"]
        )
        assert volumes[campaign_target].get("read_only", False) is False
        assert volumes[campaign_target]["bind"].get(
            "create_host_path", False
        ) is False
        assert "/opt/airflow/configs/proxy_filter" in volumes
        assert len(volumes) == len(scheduler["volumes"])
        assert not any(
            target != artifact_target and artifact_target.startswith(f"{target}/")
            for target in volumes
        )
        assert scheduler["environment"]["SOFASCORE_PROXY_BUDGET_ARTIFACT"] == (
            artifact_target
        )
        assert scheduler["environment"]["SOFASCORE_PROXY_BUDGET_ARTIFACT_ID"] == (
            "0" * 64
        )
        # The artifact/campaign binds above stay; the healthcheck does not.
        # This is the SHARED platform scheduler — it holds the other five
        # sources and does not run the SofaScore contour (that lives in project
        # ``sofascore-airflow`` with its own compose and its own healthcheck,
        # and every SofaScore DAG registered here is paused).  Gating five
        # foreign sources on the SofaScore gateway answering, and writing a
        # probe file into the campaign directory every 30 s, was collateral
        # damage (code review of PR #1216).
        assert scheduler["healthcheck"]["test"] == [
            "CMD-SHELL",
            'airflow jobs check --job-type SchedulerJob --hostname "$${HOSTNAME}"',
        ]

    def test_fbref_filter_renders_one_production_safety_circuit(self):
        cfg = _compose_config_json()
        service = cfg["services"]["fbref_proxy_filter"]
        command = service["command"]

        assert service["environment"]["FBREF_PROXY_SAFETY_CIRCUIT_MIB"] == "2048"
        assert command[command.index("--max-active-leases") + 1] == "1"
        for stale_flag in (
            "--daily-budget-mb",
            "--max-lease-mb",
            "--dagrun-budget-bytes",
            "--url-budget-bytes",
        ):
            assert stale_flag not in command

    def test_fbref_persistent_http_session_is_explicitly_default_off(self):
        cfg = _compose_config_json()

        assert cfg["services"]["airflow-scheduler"]["environment"][
            "FBREF_PERSISTENT_HTTP_SESSION"
        ] == "0"
        env_example = (PROJECT_ROOT / ".env.example").read_text(
            encoding="utf-8"
        )
        assert env_example.count("FBREF_PERSISTENT_HTTP_SESSION=0") == 1

    def test_required_bi_catalog_services_present(self):
        cfg = _compose_config_json()
        services = cfg.get("services", {})
        required = {
            "superset",
            "superset-worker",
            "superset-beat",
            "opensearch",
            "openmetadata-server",
            "openmetadata-ingestion",
        }
        missing = required - set(services.keys())
        assert not missing, f"Missing services in compose: {missing}"

    def test_supervised_seaweedfs_overlay_renders_with_real_compose(self):
        cfg = _compose_config_json(SUPERVISED_OVERLAY)
        services = cfg["services"]

        assert services["seaweedfs"]["command"][0] == "s3"
        assert all(
            mount.get("target") != "/data"
            for mount in services["seaweedfs"]["volumes"]
        )
        for name in ("seaweedfs-master", "seaweedfs-volume", "seaweedfs-filer"):
            assert services[name]["environment"][
                "SEAWEEDFS_VOLUME_SIZE_LIMIT_MB"
            ] == "1024"
            assert any(
                mount.get("target") == "/data"
                for mount in services[name]["volumes"]
            )

    def test_heavy_profile_includes_rollout_services_without_paid_proxy(self):
        if not _docker_available():
            pytest.skip("docker CLI not available")
        proc = subprocess.run(
            [
                "docker",
                "compose",
                "-f",
                str(COMPOSE_FILE),
                "--env-file",
                str(PROJECT_ROOT / ".env.example"),
                "--profile",
                "heavy",
                "config",
                "--services",
            ],
            cwd=str(PROJECT_ROOT),
            env=COMPOSE_TEST_ENV,
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert proc.returncode == 0, proc.stderr
        services = set(proc.stdout.splitlines())
        assert {
            "tor",
            "superset-worker",
            "superset-beat",
            "opensearch",
            "openmetadata-migrate",
            "openmetadata-server",
            "openmetadata-ingestion",
        } <= services
        assert {
            "whoscored_proxy_filter",
            "whoscored_paid_gateway",
            "flaresolverr_whoscored_paid",
        }.isdisjoint(services)

    def test_retired_paid_profile_cannot_restore_external_whoscored_services(self):
        if not _docker_available():
            pytest.skip("docker CLI not available")
        proc = subprocess.run(
            [
                "docker",
                "compose",
                "-f",
                str(COMPOSE_FILE),
                "--env-file",
                str(PROJECT_ROOT / ".env.example"),
                "--profile",
                "whoscored-paid",
                "config",
                "--services",
            ],
            cwd=str(PROJECT_ROOT),
            env=COMPOSE_TEST_ENV,
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert proc.returncode == 0, proc.stderr
        services = set(proc.stdout.splitlines())
        assert {
            "whoscored_proxy_filter",
            "whoscored_paid_gateway",
            "flaresolverr_whoscored_paid",
        }.isdisjoint(services)

    def test_superset_exposes_8088(self):
        cfg = _compose_config_json()
        ports = cfg["services"]["superset"].get("ports", []) or []
        published = [str(p.get("published")) for p in ports if isinstance(p, dict)]
        assert "8088" in published, (
            f"superset must publish port 8088 (found published={published})"
        )

    def test_superset_dependencies(self):
        cfg = _compose_config_json()
        deps = cfg["services"]["superset"].get("depends_on", {}) or {}
        # depends_on may be list or dict (compose v3+ short/long form)
        dep_names = set(deps) if isinstance(deps, dict) else set(deps)
        for required in ("postgres", "redis", "trino"):
            assert required in dep_names, (
                f"superset must depend_on '{required}' (got {sorted(dep_names)})"
            )

    def test_opensearch_no_published_ports(self):
        """Security: OpenSearch must not expose 9200 to the host."""
        cfg = _compose_config_json()
        opensearch = cfg["services"]["opensearch"]
        ports = opensearch.get("ports") or []
        # Allow empty list or absent key. Anything else is a leak.
        assert ports == [] or ports is None, (
            f"opensearch must NOT publish ports (got {ports})"
        )

    @pytest.mark.parametrize(
        "service",
        [
            "superset",
            "superset-worker",
            "superset-beat",
            "opensearch",
            "openmetadata-server",
            "openmetadata-ingestion",
        ],
    )
    def test_service_has_mem_limit(self, service):
        cfg = _compose_config_json()
        svc = cfg["services"][service]
        # Compose normalises mem_limit into deploy.resources.limits.memory
        deploy = svc.get("deploy", {}) or {}
        limits = (deploy.get("resources") or {}).get("limits") or {}
        memory_limit = svc.get("mem_limit") or limits.get("memory")
        assert memory_limit, (
            f"service '{service}' must declare mem_limit (got {svc.get('mem_limit')})"
        )


@pytest.mark.unit
class TestSofaScoreRegistryMount:
    """Airflow consumes activation state but must never mutate the registry."""

    @staticmethod
    def _airflow_services() -> list[dict]:
        with COMPOSE_FILE.open("r", encoding="utf-8") as fh:
            services = yaml.safe_load(fh)["services"]
        return [
            services[name]
            for name in ("airflow-init", "airflow-scheduler", "airflow-webserver")
        ]

    def test_registry_path_is_explicit_in_all_airflow_services(self):
        for service in self._airflow_services():
            assert service["environment"]["SOFASCORE_REGISTRY_PATH"] == (
                "/opt/airflow/configs/sofascore/tournaments.json"
            )

    def test_registry_directory_is_mounted_read_only(self):
        for service in self._airflow_services():
            matches = []
            for volume in service["volumes"]:
                if isinstance(volume, str):
                    parts = volume.split(":")
                    if len(parts) >= 2 and parts[1] == (
                        "/opt/airflow/configs/sofascore"
                    ):
                        matches.append(parts[-1] == "ro")
                elif volume.get("target") == "/opt/airflow/configs/sofascore":
                    matches.append(volume.get("read_only") is True)

            assert matches == [True]


# ---------------------------------------------------------------------------
# 2. Superset datasources YAML
# ---------------------------------------------------------------------------


@pytest.mark.unit
class TestSupersetDatasourcesYaml:
    def test_file_exists(self):
        assert (SUPERSET_DIR / "datasources.yaml").exists()

    def test_parses(self):
        with (SUPERSET_DIR / "datasources.yaml").open("r", encoding="utf-8") as fh:
            data = yaml.safe_load(fh)
        assert isinstance(data, dict)
        assert "databases" in data
        assert isinstance(data["databases"], list)
        assert data["databases"], "datasources.yaml has no databases"

    def test_first_database_minimal_shape(self):
        with (SUPERSET_DIR / "datasources.yaml").open("r", encoding="utf-8") as fh:
            data = yaml.safe_load(fh)
        db = data["databases"][0]
        assert "database_name" in db
        assert "sqlalchemy_uri" in db
        # Tables list may be empty, but the key should exist
        assert "tables" in db

    def test_extra_field_is_valid_json(self):
        """``extra:`` is a YAML literal block string; must parse as JSON."""
        with (SUPERSET_DIR / "datasources.yaml").open("r", encoding="utf-8") as fh:
            data = yaml.safe_load(fh)
        for db in data["databases"]:
            extra = db.get("extra")
            if extra is None:
                continue
            if isinstance(extra, str):
                json.loads(extra)  # raises if invalid


# ---------------------------------------------------------------------------
# 3. OpenMetadata description YAMLs
# ---------------------------------------------------------------------------


@pytest.mark.unit
class TestOpenMetadataDescriptions:
    def test_descriptions_dir_exists(self):
        assert DESCRIPTIONS_DIR.is_dir()

    def test_at_least_one_yaml_present(self):
        yamls = list(DESCRIPTIONS_DIR.glob("*.yaml"))
        assert yamls, f"no YAML files in {DESCRIPTIONS_DIR}"

    @pytest.mark.parametrize(
        "path",
        sorted(p.name for p in DESCRIPTIONS_DIR.glob("*.yaml"))
        if DESCRIPTIONS_DIR.exists()
        else [],
    )
    def test_each_yaml_parses_and_has_table_fqn(self, path):
        full = DESCRIPTIONS_DIR / path
        with full.open("r", encoding="utf-8") as fh:
            data = yaml.safe_load(fh)
        assert isinstance(data, dict), f"{path}: top-level must be mapping"
        table = data.get("table") or {}
        assert "fullyQualifiedName" in table, (
            f"{path}: missing table.fullyQualifiedName"
        )
        # FQN should follow the trino_iceberg.iceberg.<schema>.<table> pattern
        fqn = table["fullyQualifiedName"]
        assert fqn.startswith("trino_iceberg."), (
            f"{path}: unexpected FQN prefix: {fqn}"
        )


# ---------------------------------------------------------------------------
# 4. OpenMetadata ingestion / lineage YAMLs
# ---------------------------------------------------------------------------


@pytest.mark.unit
class TestOpenMetadataIngestionYaml:
    @pytest.mark.parametrize(
        "filename", ["trino_ingestion.yaml", "trino_lineage.yaml"]
    )
    def test_file_parses_with_required_top_level_keys(self, filename):
        path = OPENMETADATA_DIR / filename
        assert path.exists(), f"missing {path}"
        with path.open("r", encoding="utf-8") as fh:
            data = yaml.safe_load(fh)
        assert isinstance(data, dict)
        for required in ("source", "sink", "workflowConfig"):
            assert required in data, f"{filename}: missing top-level '{required}'"

    def test_ingestion_targets_iceberg_catalog(self):
        path = OPENMETADATA_DIR / "trino_ingestion.yaml"
        with path.open("r", encoding="utf-8") as fh:
            data = yaml.safe_load(fh)
        cfg = data["source"]["serviceConnection"]["config"]
        assert cfg["catalog"] == "iceberg"
        # Filters must include bronze/silver/gold; do not assume order.
        schema_inc = data["source"]["sourceConfig"]["config"]["schemaFilterPattern"][
            "includes"
        ]
        assert any("bronze" in s for s in schema_inc)
        assert any("silver" in s for s in schema_inc)
        assert any("gold" in s for s in schema_inc)


# ---------------------------------------------------------------------------
# 5. OpenMetadata auth env — break-glass defaults (#866)
# ---------------------------------------------------------------------------


@pytest.mark.unit
class TestOpenMetadataAuthEnv:
    """SSO включается только через .env; пустой .env обязан давать basic-режим.

    Дефолты ${VAR:-…} в anchor'е — это break-glass: закомментировал OM_AUTH_*
    в .env → OM вернулся к basic-логину, бот-JWT продолжает валидироваться.
    """

    OM_SERVICES = ("openmetadata-migrate", "openmetadata-server")

    @staticmethod
    def _services() -> dict:
        with COMPOSE_FILE.open("r", encoding="utf-8") as fh:
            return yaml.safe_load(fh)["services"]

    def test_break_glass_defaults_are_basic_mode(self):
        # (env-ключ, дефолт при пустом .env) — дефолты = сегодняшний basic-режим
        expected = {
            "AUTHENTICATION_PROVIDER": "${OM_AUTH_PROVIDER:-basic}",
            "AUTHENTICATION_CLIENT_TYPE": "${OM_AUTH_CLIENT_TYPE:-public}",
            "OIDC_CLIENT_SECRET": "${OPENMETADATA_OIDC_CLIENT_SECRET:-}",
            "AUTHORIZER_ADMIN_PRINCIPALS": "${OM_ADMIN_PRINCIPALS:-[admin]}",
        }
        services = self._services()
        for name in self.OM_SERVICES:
            env = services[name]["environment"]
            for key, raw in expected.items():
                assert env[key] == raw, f"{name}.{key}: {env.get(key)!r}"

    def test_public_keys_default_keeps_om_own_jwks(self):
        # Иначе break-glass/дефолтный запуск ломает валидацию бот-JWT.
        services = self._services()
        for name in self.OM_SERVICES:
            keys = services[name]["environment"]["AUTHENTICATION_PUBLIC_KEYS"]
            assert "api/v1/system/config/jwks" in keys, f"{name}: {keys!r}"

    def test_jwt_key_paths_default_to_generated_jwtkeys_mount(self):
        # Fail-closed: дефолт указывает в /etc/openmetadata/jwtkeys (make gen-om-jwt-keys),
        # а НЕ на публично известный ./conf/private_key.der + kid Gb389a-… из образа.
        services = self._services()
        for name in self.OM_SERVICES:
            env = services[name]["environment"]
            assert env["RSA_PUBLIC_KEY_FILE_PATH"] == (
                "${OM_RSA_PUBLIC_KEY_FILE_PATH:-/etc/openmetadata/jwtkeys/public_key.der}"
            )
            assert env["RSA_PRIVATE_KEY_FILE_PATH"] == (
                "${OM_RSA_PRIVATE_KEY_FILE_PATH:-/etc/openmetadata/jwtkeys/private_key.der}"
            )
            assert "Gb389a-9f76-gdjs-a92j-0242bk94356" not in env["JWT_KEY_ID"]

    def test_jwtkeys_volume_mounted_read_only_in_both_services(self):
        # migrate парсит тот же openmetadata.yaml → ключи нужны обоим.
        services = self._services()
        for name in self.OM_SERVICES:
            assert (
                "./configs/openmetadata/jwtkeys:/etc/openmetadata/jwtkeys:ro"
                in services[name].get("volumes", [])
            ), f"{name}: jwtkeys volume missing"

    def test_ingestion_bot_principal_untouched(self):
        services = self._services()
        for name in self.OM_SERVICES:
            env = services[name]["environment"]
            assert env["AUTHORIZER_INGESTION_PRINCIPALS"] == "[ingestion-bot]"
