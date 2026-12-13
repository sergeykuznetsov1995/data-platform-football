"""Storage, Trino, Lakekeeper, and SeaweedFS configuration hardening tests."""

from __future__ import annotations

import json
from pathlib import Path
import re

import pytest
import yaml

from tests.unit.configs.test_whoscored_production_compose import (
    _compose,
    _supervised_overlay,
)

ROOT = Path(__file__).resolve().parents[3]
TRINO = ROOT / "configs" / "trino"


@pytest.mark.unit
def test_trino_event_listener_is_versioned_and_bounded() -> None:
    path = TRINO / "event-listener.properties"
    assert path.is_file(), "configs/trino/event-listener.properties must be versioned in git"
    props = dict(
        line.split("=", 1)
        for line in path.read_text(encoding="utf-8").splitlines()
        if "=" in line and not line.lstrip().startswith("#")
    )
    assert props["event-listener.name"] == "http"
    assert props["http-event-listener.log-completed"] == "true"
    assert props["http-event-listener.log-created"] == "false"
    assert props["http-event-listener.connect-ingest-uri"] == "http://172.22.0.1:18084/ingest"
    assert int(props["http-event-listener.connect-retry-count"]) <= 3


@pytest.mark.unit
def test_trino_jvm_and_spill_quotas_prevent_overlay_exhaustion() -> None:
    jvm_lines = [
        line.strip()
        for line in (TRINO / "jvm.config").read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.lstrip().startswith("#")
    ]
    assert "-Xms14g" in jvm_lines
    assert "-Xmx14g" in jvm_lines
    assert "-XX:G1HeapRegionSize=16M" in jvm_lines
    assert "-XX:MaxMetaspaceSize=1536M" in jvm_lines
    assert "-XX:-HeapDumpOnOutOfMemoryError" in jvm_lines
    assert "-XX:+HeapDumpOnOutOfMemoryError" not in jvm_lines

    props = dict(
        line.split("=", 1)
        for line in (TRINO / "config.properties").read_text(encoding="utf-8").splitlines()
        if "=" in line and not line.lstrip().startswith("#")
    )
    assert props["spill-enabled"] == "true"
    assert props["max-spill-per-node"] == "20GB"
    assert props["query-max-spill-per-node"] == "5GB"
    assert float(props["spiller-max-used-space-threshold"]) == pytest.approx(0.85)

    iceberg_props = dict(
        line.split("=", 1)
        for line in (TRINO / "catalog" / "iceberg.properties").read_text(encoding="utf-8").splitlines()
        if "=" in line and not line.lstrip().startswith("#")
    )
    lakekeeper_props = dict(
        line.split("=", 1)
        for line in (TRINO / "catalog" / "lakekeeper.properties").read_text(encoding="utf-8").splitlines()
        if "=" in line and not line.lstrip().startswith("#")
    )
    assert int(iceberg_props["s3.max-connections"]) <= 250
    assert int(lakekeeper_props["s3.max-connections"]) <= 50


@pytest.mark.unit
def test_trino_rules_enforce_read_only_for_superset_and_openmetadata() -> None:
    rules = json.loads((TRINO / "rules.json").read_text(encoding="utf-8"))

    def match_first(section: list[dict], ctx: dict[str, str]) -> dict:
        for rule in section:
            keys = [k for k in rule if k not in {"allow", "owner", "privileges"}]
            if all(k in ctx and re.fullmatch(rule[k], ctx[k]) for k in keys):
                return rule
        return {}

    for ro_user in ("superset", "openmetadata"):
        cat_rule = match_first(rules["catalogs"], {"user": ro_user, "catalog": "iceberg"})
        assert cat_rule.get("allow") == "read-only", ro_user
        lk_rule = match_first(rules["catalogs"], {"user": ro_user, "catalog": "lakekeeper"})
        assert lk_rule.get("allow") == "none", ro_user

        schema_rule = match_first(rules["schemas"], {"user": ro_user, "schema": "bronze"})
        assert schema_rule.get("owner") is False, ro_user

        for schema in ("bronze", "silver", "gold"):
            tbl_rule = match_first(
                rules["tables"],
                {"user": ro_user, "catalog": "iceberg", "schema": schema, "table": "any_tbl"},
            )
            assert tbl_rule.get("privileges") == ["SELECT"], (ro_user, schema)

        ops_rule = match_first(
            rules["tables"],
            {"user": ro_user, "catalog": "iceberg", "schema": "ops", "table": "any_ops"},
        )
        assert ops_rule.get("privileges") == [], ro_user

        jdbc_rule = match_first(
            rules["tables"],
            {"user": ro_user, "catalog": "system", "schema": "jdbc", "table": "tables"},
        )
        assert jdbc_rule.get("privileges") == ["SELECT"], ro_user

        meta_rule = match_first(
            rules["tables"],
            {"user": ro_user, "catalog": "system", "schema": "metadata", "table": "table_comments"},
        )
        assert meta_rule.get("privileges") == ["SELECT"], ro_user

        proc_rule = match_first(rules["procedures"], {"user": ro_user})
        assert proc_rule == {}, ro_user

    # OpenMetadata lineage needs system.runtime.queries, while Superset/analysts must NOT read query texts.
    assert (
        match_first(
            rules["tables"],
            {"user": "openmetadata", "catalog": "system", "schema": "runtime", "table": "queries"},
        ).get("privileges")
        == ["SELECT"]
    )
    for blocked_runtime_user in ("superset", "analyst_ivan"):
        assert (
            match_first(
                rules["tables"],
                {
                    "user": blocked_runtime_user,
                    "catalog": "system",
                    "schema": "runtime",
                    "table": "queries",
                },
            ).get("privileges")
            == []
        ), blocked_runtime_user
    assert (
        match_first(
            rules["tables"],
            {"user": "analyst_ivan", "catalog": "system", "schema": "jdbc", "table": "tables"},
        ).get("privileges")
        == ["SELECT"]
    )

    imp = rules["impersonation"]
    assert len(imp) == 1 and imp[0]["original_user"] == "superset"
    pattern = imp[0]["new_user"]
    assert re.fullmatch(pattern, "analyst_ivan")
    for privileged in ("airflow", "superset", "openmetadata", "sergey", "src_fbref", "src_whoscored"):
        assert not re.fullmatch(pattern, privileged), f"superset must not impersonate {privileged}"


@pytest.mark.unit
def test_compose_storage_services_pin_readonly_mounts_shm_memswap_and_logs() -> None:
    services = _compose()["services"]

    assert "./configs/trino:/etc/trino:ro" in services["trino"]["volumes"]
    assert services["trino"]["memswap_limit"] == "20G"
    assert services["postgres"]["shm_size"] == "1g"
    assert services["postgres"]["deploy"]["resources"]["limits"]["memory"] == "8G"
    assert services["postgres"]["memswap_limit"] == "9G"
    assert any(
        isinstance(v, str) and v.endswith(":/docker-entrypoint-initdb.d/init-databases.sh:ro")
        for v in services["postgres"]["volumes"]
    )
    assert services["redis"]["restart"] == "unless-stopped"
    assert services["redis"]["memswap_limit"] == "256M"
    assert services["lakekeeper"]["memswap_limit"] == "3G"
    assert services["seaweedfs"]["environment"]["GOMEMLIMIT"] == "4608MiB"
    assert services["seaweedfs"]["memswap_limit"] == "8G"
    assert "-concurrentFileUploadLimit=64" in services["seaweedfs-s3"]["command"]
    assert services["seaweedfs-s3"]["memswap_limit"] == "3G"
    assert services["seaweedfs-s3-proxy"]["deploy"]["resources"]["limits"]["memory"] == "512M"
    assert services["seaweedfs-s3-proxy"]["memswap_limit"] == "1G"

    for svc in ("seaweedfs", "seaweedfs-s3", "seaweedfs-s3-proxy", "lakekeeper", "postgres", "redis", "trino"):
        log_cfg = services[svc].get("logging", {})
        assert log_cfg.get("driver") == "json-file", svc
        assert "max-size" in log_cfg.get("options", {}), svc
        assert "max-file" in log_cfg.get("options", {}), svc

    init_cmd = "\n".join(services["airflow-init"]["command"])
    assert "airflow pools set 'iceberg_maintenance_pool' 1" in init_cmd


@pytest.mark.unit
def test_supervised_seaweedfs_overlay_sets_gomemlimit_and_production_memory() -> None:
    services = _supervised_overlay()["services"]

    expected = {
        "seaweedfs-master": ("1G", "768MiB", "1G"),
        "seaweedfs-volume": ("3G", "2GiB", "4G"),
        "seaweedfs-filer": ("3G", "2GiB", "4G"),
        "seaweedfs": ("3G", "2GiB", "3G"),
    }
    for name, (mem, gomem, swap) in expected.items():
        svc = services[name]
        assert svc["deploy"]["resources"]["limits"]["memory"] == mem, name
        assert svc["environment"]["GOMEMLIMIT"] == gomem, name
        assert svc["memswap_limit"] == swap, name
    assert "-concurrentFileUploadLimit=64" in services["seaweedfs"]["command"]
