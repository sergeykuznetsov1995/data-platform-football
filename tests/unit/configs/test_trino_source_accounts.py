"""#1937: per-source Trino accounts and memory sizing stay consistent.

Checks the committed Trino config, not a live server: every src_<source>
account that the resource-group selector routes must be allowed to write by
rules.json, and the JVM/query memory numbers must fit the compose limit.
"""
import json
import re
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
TRINO = ROOT / "configs" / "trino"
SOURCES = ["fbref", "fotmob", "sofascore", "whoscored", "transfermarkt",
           "espn", "understat", "clubelo"]


def _selector_for(user):
    rg = json.loads((TRINO / "resource-groups.json").read_text())
    for sel in rg["selectors"]:
        if "user" in sel and re.fullmatch(sel["user"], user):
            return sel
    return None


def _table_rule_for(rules, user, table, schema="bronze", catalog="iceberg", group=None):
    for rule in rules["tables"]:
        if "group" in rule:
            if group is None or not re.fullmatch(rule["group"], group):
                continue
        fields = {"user": user, "catalog": catalog, "schema": schema, "table": table}
        if all(re.fullmatch(rule.get(key, ".*"), value) for key, value in fields.items()):
            return rule
    raise AssertionError(f"no table rule for {user} on {catalog}.{schema}.{table}")


@pytest.mark.unit
@pytest.mark.parametrize("source", SOURCES)
def test_source_user_routed_to_own_resource_group(source):
    user = f"src_{source}"
    sel = _selector_for(user)
    assert sel is not None, f"{user} has no resource-group selector"
    assert sel["group"] == "sources.${USER}"
    rg = json.loads((TRINO / "resource-groups.json").read_text())
    sources = next(g for g in rg["rootGroups"] if g["name"] == "sources")
    sub = sources["subGroups"][0]
    assert sub["name"] == "${USER}"
    assert sub["softMemoryLimit"].endswith("%") and int(sub["softMemoryLimit"][:-1]) < 100


@pytest.mark.unit
@pytest.mark.parametrize("source", SOURCES)
def test_source_user_may_write_like_airflow(source):
    user = f"src_{source}"
    rules = json.loads((TRINO / "rules.json").read_text())
    for section in ("catalogs", "schemas", "tables", "procedures"):
        first = (
            _table_rule_for(rules, user, "fotmob_ingest_manifest")
            if section == "tables" else next(r for r in rules[section] if "user" in r)
        )
        assert re.fullmatch(first["user"], user), f"{user} not in rules.{section}"
        assert re.fullmatch(first["user"], "airflow")
    # humans and unapproved src_* names must not match any machine regex
    machine_rules = [r for r in rules["tables"] if "user" in r]
    assert len(machine_rules) >= 2
    for stranger in ("sergey", "src_alice", "src_fbref2", "xsrc_fbref"):
        for machine in machine_rules:
            assert not re.fullmatch(machine["user"], stranger), stranger
        sel = _selector_for(stranger)
        assert sel is None or sel["group"] == "humans", stranger


@pytest.mark.unit
def test_pipeline_definer_owners_can_share_iceberg_views():
    rules = json.loads((TRINO / "rules.json").read_text())
    expected_privs = [
        "SELECT", "INSERT", "DELETE", "UPDATE", "OWNERSHIP", "GRANT_SELECT",
    ]
    pipeline_users = ["airflow", *(f"src_{s}" for s in SOURCES)]
    targets = [
        ("bronze", "fotmob_ingest_manifest"),
        ("bronze", "whoscored_player_profile_versions"),
        ("bronze", "espn_schedule"),
        ("silver", "fotmob_match_player_stats_a"),
        ("silver", "whoscored_matches"),
        ("ops", "fotmob_reader_state"),
    ]
    for schema, table in targets:
        for user in pipeline_users:
            rule = _table_rule_for(rules, user, table, schema=schema)
            assert rule["catalog"] == "iceberg"
            assert rule["privileges"] == expected_privs
        for user in ("superset", "openmetadata", "sergey", "analyst_svc"):
            assert "GRANT_SELECT" not in _table_rule_for(rules, user, table, schema=schema)["privileges"]
        admin_rule = _table_rule_for(rules, "sergey", table, schema=schema, group="platform-admins")
        assert admin_rule["privileges"] == ["SELECT", "INSERT", "DELETE", "UPDATE", "OWNERSHIP"]
    # GRANT_SELECT is scoped to iceberg only — never system tables.
    for user in ("airflow", "src_fotmob"):
        system_rule = _table_rule_for(rules, user, "queries", schema="runtime", catalog="system")
        assert "GRANT_SELECT" not in system_rule["privileges"]
    # Analysts can read silver views but still have zero direct privileges on bronze/ops.
    assert _table_rule_for(rules, "analyst_svc", "fotmob_match_player_stats", schema="silver")["privileges"] == ["SELECT"]
    assert _table_rule_for(rules, "analyst_svc", "fotmob_reader_state", schema="ops")["privileges"] == []
    assert _table_rule_for(rules, "analyst_svc", "whoscored_player_profile_versions", schema="bronze")["privileges"] == []


SCRIPT = ROOT / "scripts" / "trino" / "sync_source_users.sh"


@pytest.mark.unit
def test_env_example_lists_every_source_password():
    env_example = (ROOT / ".env.example").read_text()
    for source in SOURCES:
        assert f"TRINO_SRC_{source.upper()}_PASSWORD=" in env_example


@pytest.mark.unit
def test_sync_script_renders_eight_bcrypt_accounts(tmp_path):
    if shutil.which("htpasswd") is None:
        pytest.skip("htpasswd (apache2-utils) not installed")
    env = tmp_path / ".env"
    # the shared .env contains lines bash cannot source — the script must not
    # `. .env` (29.10: OM_AUTH_PUBLIC_KEYS=[https://...] broke the prod render)
    env.write_text("OM_AUTH_PUBLIC_KEYS=[https://a.example/certs, https://b.example/certs]\n"
                   + "".join(f"TRINO_SRC_{s.upper()}_PASSWORD=pw-{s}\n" for s in SOURCES)
                   + "TRINO_SRC_NOT_A_SOURCE_PASSWORD=ignored\n")
    db = tmp_path / "password.db"
    db.write_text("airflow:$2y$10$existinghash\n")
    db.chmod(0o600)  # a stricter mode left by an operator must be repaired
    res = subprocess.run([str(SCRIPT), str(db), str(env)], capture_output=True, text=True)
    assert res.returncode == 0, res.stderr
    lines = db.read_text().splitlines()
    assert lines[0] == "airflow:$2y$10$existinghash", "other users untouched"
    users = {l.split(":", 1)[0]: l.split(":", 1)[1] for l in lines[1:]}
    assert set(users) == {f"src_{s}" for s in SOURCES}
    assert all(h.startswith("$2y$10$") for h in users.values()), users
    # bind-mounted into the container, read by uid 1000, not root: must stay 644
    assert oct(db.stat().st_mode & 0o777) == "0o644", oct(db.stat().st_mode)
    # second run replaces, never duplicates
    res = subprocess.run([str(SCRIPT), str(db), str(env)], capture_output=True, text=True)
    assert res.returncode == 0 and len(db.read_text().splitlines()) == 9


@pytest.mark.unit
def test_sync_script_refuses_missing_or_placeholder_password(tmp_path):
    if shutil.which("htpasswd") is None:
        pytest.skip("htpasswd (apache2-utils) not installed")
    env = tmp_path / ".env"
    env.write_text("".join(f"TRINO_SRC_{s.upper()}_PASSWORD=pw-{s}\n" for s in SOURCES[:-1])
                   + f"TRINO_SRC_{SOURCES[-1].upper()}_PASSWORD=change-me\n")
    db = tmp_path / "password.db"
    res = subprocess.run([str(SCRIPT), str(db), str(env)], capture_output=True, text=True)
    assert res.returncode == 1
    assert f"TRINO_SRC_{SOURCES[-1].upper()}_PASSWORD" in res.stderr
    assert not db.exists() or db.read_text() == "", "nothing rendered on refusal"


def _gb(value):
    m = re.fullmatch(r"(\d+)\s*(G|GB|g)", value.strip())
    assert m, value
    return int(m.group(1))


@pytest.mark.unit
def test_memory_sizing_fits_compose_limit():
    compose = (ROOT / "compose.yaml").read_text()
    trino_block = compose[compose.index("\n  trino:\n"):compose.index("\n  superset:\n")]
    limit = _gb(re.search(r"limits:\s*(?:#.*\n\s*)*memory:\s*(\S+)", trino_block).group(1))
    swap = _gb(re.search(r"memswap_limit:\s*(\S+)", trino_block).group(1))
    jvm = (TRINO / "jvm.config").read_text()
    xmx = _gb(re.search(r"^-Xmx(\S+)$", jvm, re.M).group(1))
    props = dict(
        line.split("=", 1)
        for line in (TRINO / "config.properties").read_text().splitlines()
        if "=" in line and not line.startswith("#")
    )
    per_node = _gb(props["query.max-memory-per-node"])
    headroom = _gb(props["memory.heap-headroom-per-node"])
    assert swap == limit, "no swap for the JVM"
    assert xmx * 2 <= limit, "heap must leave >= 50% of the cgroup for off-heap"
    assert per_node + headroom <= xmx
    assert headroom >= 3, "planning memory of 100k-file bronze tables lives in headroom"
    # #1620 kept task graphs at 10s; #2126 raised only query history to 600s for
    # the load-meter watermark (K2 needs >=300s) — QueryInfo retention is cheap
    # next to task graphs, and the heap doubled (5g -> 10g) between the two.
    assert props["query.min-expire-age"] == "600s" and props["task.info.max-age"] == "10s"


@pytest.mark.unit
def test_native_memory_guards_present():
    """#2122: the 01.11/03.11.2026 restarts were memcg OOM kills with a 10g heap —
    native memory must be capped (glibc arenas) and measurable (NMT)."""
    compose = (ROOT / "compose.yaml").read_text()
    trino_block = compose[compose.index("\n  trino:\n"):compose.index("\n  superset:\n")]
    assert re.search(r"^\s+- MALLOC_ARENA_MAX=2$", trino_block, re.M)
    jvm = (TRINO / "jvm.config").read_text()
    assert "-XX:NativeMemoryTracking=summary" in jvm.splitlines()
    log_levels = (TRINO / "log.properties").read_text()
    assert "DEBUG" not in [
        line.split("=", 1)[1].strip() for line in log_levels.splitlines() if "=" in line and not line.startswith("#")
    ], "DEBUG http/security logging wrote 2.6M lines in 3 days on the shared server"
    assert "org.apache.iceberg.metrics.LoggingMetricsReporter=WARN" in log_levels.splitlines(), (
        "Iceberg CommitReport/ScanReport INFO lines were 683k (~2 GB) in 3 days"
    )
    for catalog in ("iceberg", "lakekeeper"):
        text = (TRINO / "catalog" / f"{catalog}.properties").read_text()
        assert "fs.s3.enabled=true" in text and "fs.native-s3.enabled" not in text
