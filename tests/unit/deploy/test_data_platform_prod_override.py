"""Contract tests for deploy/data_platform/ unified override and parity verifier."""

from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest
import yaml

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[3]
DP_DIR = ROOT / "deploy" / "data_platform"
OVERRIDE = DP_DIR / "prod.override.yaml"
REGISTRY = DP_DIR / "whoscored-release-registry.compose.yaml"
PARITY_SCRIPT = DP_DIR / "verify_live_parity.py"


class _ResetLoader(yaml.SafeLoader):
    pass


def _construct_override(loader: yaml.Loader, node: yaml.Node):
    if isinstance(node, yaml.MappingNode):
        return loader.construct_mapping(node)
    if isinstance(node, yaml.SequenceNode):
        return loader.construct_sequence(node)
    return loader.construct_scalar(node)


_ResetLoader.add_constructor("!reset", lambda loader, node: None)
_ResetLoader.add_constructor("!override", _construct_override)


def _load_yaml(path: Path) -> dict:
    return yaml.load(path.read_text(encoding="utf-8"), Loader=_ResetLoader)


def _load_parity_module():
    spec = importlib.util.spec_from_file_location("verify_live_parity", PARITY_SCRIPT)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_prod_override_covers_all_14_services_and_excludes_hazardous_overlays() -> None:
    raw = OVERRIDE.read_text(encoding="utf-8")
    assert "compose.seaweedfs-supervised.yaml" not in raw.split("services:", 1)[1]
    assert "digest-only.yaml" not in raw.split("services:", 1)[1]
    assert ".local/tasks/" not in raw.split("services:", 1)[1]

    cfg = _load_yaml(OVERRIDE)
    svcs = cfg["services"]
    expected = {
        "postgres",
        "seaweedfs",
        "seaweedfs-s3",
        "seaweedfs-s3-proxy",
        "lakekeeper",
        "trino",
        "caddy",
        "keycloak",
        "jupyterhub",
        "flaresolverr",
        "proxy_filter",
        "fbref_proxy_filter",
        "airflow-webserver",
        "airflow-scheduler",
    }
    assert set(svcs) == expected
    assert "seaweedfs-master" not in svcs
    assert "seaweedfs-volume" not in svcs
    assert "seaweedfs-filer" not in svcs

    assert svcs["trino"]["image"].startswith("trinodb/trino:484@sha256:")
    assert svcs["trino"]["memswap_limit"] == "20G"
    assert svcs["trino"]["cpu_shares"] == 1024
    assert svcs["seaweedfs"]["environment"]["GOMEMLIMIT"] == "4608MiB"
    assert svcs["seaweedfs"]["cpu_shares"] == 2048
    assert svcs["airflow-scheduler"]["cpu_shares"] == 2048
    assert "basic_auth" in svcs["airflow-webserver"]["environment"]["AIRFLOW__API__AUTH_BACKENDS"]
    assert svcs["airflow-scheduler"]["environment"]["CONNECTION_CHECK_MAX_COUNT"] == "0"
    assert svcs["proxy_filter"]["environment"]["CONNECTION_CHECK_MAX_COUNT"] == "0"


def test_registry_compose_is_self_contained_and_localhost_bound() -> None:
    cfg = _load_yaml(REGISTRY)
    assert cfg["name"] == "whoscored-registry"
    svc = cfg["services"]["whoscored-release-registry"]
    assert svc["ports"] == ["127.0.0.1:5000:5000"]
    assert svc["deploy"]["resources"]["limits"]["memory"] == "512M"
    assert svc["deploy"]["resources"]["limits"]["pids"] == 4096
    assert "pids_limit" not in svc
    assert svc["healthcheck"]["test"] == ["CMD", "wget", "-q", "--spider", "http://127.0.0.1:5000/v2/"]
    assert svc["memswap_limit"] == "512M"
    assert svc["cpu_shares"] == 1024


def test_prod_override_pids_limits_and_parameterized_volumes() -> None:
    cfg = _load_yaml(OVERRIDE)
    svcs = cfg["services"]
    for name, svc in svcs.items():
        assert "pids_limit" not in svc, f"use deploy.resources.limits.pids on {name}"
        want_pids = 8192 if name in ("trino", "flaresolverr") else 4096
        assert svc["deploy"]["resources"]["limits"]["pids"] == want_pids, name

    assert "${DPF_GATEWAY_LOGS_HOST_DIR:-./logs}:/opt/airflow/logs" in svcs["proxy_filter"]["volumes"]
    assert "${DPF_GATEWAY_LOGS_HOST_DIR:-./logs}:/opt/airflow/logs" in svcs["fbref_proxy_filter"]["volumes"]
    assert "${DPF_GATEWAY_LOGS_HOST_DIR:-./logs}:/opt/airflow/logs" in svcs["airflow-webserver"]["volumes"]
    assert any(
        "DPF_WEBSERVER_PROXY_FILE:-./proxys.txt" in v and v.endswith(":/opt/airflow/proxys.txt:ro")
        for v in svcs["airflow-webserver"]["volumes"]
    )


def test_verify_live_parity_layout_and_services_filter(tmp_path: Path) -> None:
    mod = _load_parity_module()
    assert mod.select_layout(Path("/root/dpf-whoscored-merge"), "auto") == "legacy"
    assert mod.select_layout(Path("/opt/data-platform/base-tree"), "auto") == "target"
    assert mod.select_layout(tmp_path, "target") == "target"
    assert mod.select_layout(tmp_path, "legacy") == "legacy"
    assert mod.parse_services_arg(None) == mod.TARGET_SERVICES
    assert mod.parse_services_arg("caddy, trino") == ("caddy", "trino")
    with pytest.raises(ValueError, match="unknown service"):
        mod.parse_services_arg("caddy,bogus")


def test_compare_service_detects_drift_and_ignores_cpu_shares() -> None:
    mod = _load_parity_module()
    svc = {
        "image": "trinodb/trino:484@sha256:abc",
        "deploy": {"resources": {"limits": {"memory": "20G"}}},
        "memswap_limit": "20G",
        "cpu_shares": 1024,
        "networks": {"backend": None},
        "volumes": [{"type": "bind", "source": "./configs/trino", "target": "/etc/trino", "read_only": False}],
        "environment": {"GOMEMLIMIT": "4608MiB"},
    }
    live = {
        "Config": {"Image": "trinodb/trino:484@sha256:abc", "Env": ["GOMEMLIMIT=4608MiB", "SECRET_TOKEN=hidden"]},
        "HostConfig": {"Memory": 20 * 1024**3, "MemorySwap": 20 * 1024**3, "CpuShares": 0},
        "NetworkSettings": {"Networks": {"dp-backend": {}}},
        "Mounts": [{"Type": "bind", "Source": "/base/configs/trino", "Destination": "/etc/trino", "RW": True}],
    }
    nets = {"backend": {"name": "dp-backend"}}
    assert mod.compare_service("trino", svc, live, Path("/base"), nets) == []

    bad_live = dict(live)
    bad_live["HostConfig"] = {**live["HostConfig"], "MemorySwap": 21 * 1024**3}
    diffs = mod.compare_service("trino", svc, bad_live, Path("/base"), nets)
    assert any("memswap" in d for d in diffs)
    assert all("hidden" not in d for d in diffs)
