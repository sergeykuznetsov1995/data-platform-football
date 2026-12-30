"""Contract tests ensuring Compose memory and swap ceilings stay bounded."""

from __future__ import annotations

from pathlib import Path
import re

import pytest
import yaml


ROOT = Path(__file__).resolve().parents[3]
GIB = 1024**3
MIB = 1024**2

ACTIVE_FILES: dict[str, tuple[str, ...]] = {
    "compose.yaml": (
        "seaweedfs",
        "seaweedfs-s3",
        "seaweedfs-s3-proxy",
        "lakekeeper",
        "postgres",
        "airflow-scheduler",
        "airflow-webserver",
        "trino",
        "flaresolverr",
        "fbref_proxy_filter",
        "proxy_filter",
        "caddy",
        "keycloak",
        "jupyterhub",
    ),
    "deploy/sofascore/airflow.compose.yaml": ("airflow-metadb", "airflow-scheduler"),
    "deploy/sofascore/gateway.compose.yaml": (
        "sofascore_proxy_filter",
        "sofascore_gw_history",
        "sofascore_gw_players",
    ),
    "deploy/fotmob/isolated.compose.yaml": ("airflow-metadb", "airflow-scheduler"),
    "deploy/whoscored/airflow.compose.yaml": ("airflow-metadb", "airflow-scheduler"),
    "deploy/whoscored/gw.compose.yaml": ("whoscored_flaresolverr",),
    "deploy/transfermarkt/airflow.compose.yaml": ("airflow-metadb", "airflow-scheduler"),
    "deploy/transfermarkt/gateway.compose.yaml": ("transfermarkt_gw",),
    "deploy/espn/airflow.compose.yaml": (
        "airflow-metadb",
        "airflow-scheduler",
        "airflow-webserver",
    ),
    "deploy/identity/airflow.compose.yaml": ("airflow-metadb", "airflow-scheduler"),
    "deploy/sofifa/airflow.compose.yaml": ("airflow-metadb", "airflow-scheduler"),
    "deploy/clubelo/gateway.compose.yaml": ("clubelo_proxy_filter",),
}

ALL_CHECKED_FILES = (
    *ACTIVE_FILES,
    "compose.seaweedfs-supervised.yaml",
    "deploy/identity/oneshot.compose.yaml",
    "deploy/sofifa/oneshot.compose.yaml",
)


def _parse_bytes(raw: object) -> int:
    text = str(raw).strip()
    match = re.fullmatch(r"(\d+)([KMG]?)", text, re.IGNORECASE)
    assert match, f"unsupported memory literal: {raw!r}"
    value = int(match.group(1))
    unit = match.group(2).upper()
    scale = {"": 1, "K": 1024, "M": MIB, "G": GIB}[unit]
    return value * scale


def _load_compose(rel_path: str) -> dict:
    # Handle Compose-specific YAML tags (!override, !reset) cleanly.
    class _ComposeLoader(yaml.SafeLoader):
        pass

    for tag in ("!override", "!reset"):
        _ComposeLoader.add_constructor(
            tag,
            lambda loader, node: None
            if isinstance(node, yaml.ScalarNode) and node.value in ("", "null")
            else loader.construct_mapping(node)
            if isinstance(node, yaml.MappingNode)
            else loader.construct_sequence(node)
            if isinstance(node, yaml.SequenceNode)
            else loader.construct_scalar(node),
        )
    return yaml.load((ROOT / rel_path).read_text(encoding="utf-8"), Loader=_ComposeLoader)


@pytest.mark.unit
def test_all_checked_compose_services_bound_memory_and_swap() -> None:
    for rel_path in ALL_CHECKED_FILES:
        doc = _load_compose(rel_path)
        for name, svc in (doc.get("services") or {}).items():
            if svc is None:
                continue
            limits = (((svc.get("deploy") or {}).get("resources") or {}).get("limits") or {})
            mem_raw = limits.get("memory")
            msw_raw = svc.get("memswap_limit")
            if mem_raw is None and msw_raw is None:
                # One-shot migrate/init helpers without memory specs (e.g. lakekeeper-migrate),
                # and overlay patch entries that inherit limits from compose.yaml.
                if (
                    name.endswith("-migrate")
                    or name.endswith("-init")
                    or (rel_path == "compose.seaweedfs-supervised.yaml" and name == "seaweedfs-s3-proxy")
                ):
                    continue
                raise AssertionError(f"{rel_path}:{name} missing memory & memswap_limit")
            assert mem_raw is not None, f"{rel_path}:{name} missing deploy.resources.limits.memory"
            assert msw_raw is not None, f"{rel_path}:{name} missing memswap_limit"
            mem_b = _parse_bytes(mem_raw)
            msw_b = _parse_bytes(msw_raw)
            assert msw_b >= mem_b, f"{rel_path}:{name} memswap_limit < memory ({msw_raw} < {mem_raw})"
            extra_swap = msw_b - mem_b
            assert extra_swap <= 2 * GIB, (
                f"{rel_path}:{name} extra swap {extra_swap / GIB:.2f} GiB exceeds 2 GiB cap"
            )


@pytest.mark.unit
def test_total_active_swap_allowance_fits_host_swap() -> None:
    total_extra_swap = 0
    total_ram = 0
    seen = 0
    for rel_path, names in ACTIVE_FILES.items():
        services = _load_compose(rel_path)["services"]
        for name in names:
            svc = services[name]
            mem_b = _parse_bytes(svc["deploy"]["resources"]["limits"]["memory"])
            msw_b = _parse_bytes(svc["memswap_limit"])
            total_ram += mem_b
            total_extra_swap += msw_b - mem_b
            seen += 1
    assert seen == 35
    assert total_extra_swap <= 10 * GIB, (
        f"total extra swap {total_extra_swap / GIB:.2f} GiB exceeds 10 GiB budget"
    )
    assert total_ram <= 120 * GIB, (
        f"total RAM limits {total_ram / GIB:.2f} GiB exceeded expected <= 120 GiB"
    )
