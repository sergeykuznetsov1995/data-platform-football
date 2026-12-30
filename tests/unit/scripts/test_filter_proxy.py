"""Unit tests for the dedicated scripts/fbref_proxy/filter_proxy.py runtime.

``filter_proxy`` is a standalone script (not a package). Its only container-only
import (``scrapers.utils.proxy_manager``) is lazy — inside ``_residential`` — so the
module loads on the host with no stubbing and no network.

What we cover (the safety-critical, pure logic):
  - ``_is_blocked``: dot-boundary suffix matching, case-insensitivity, and the
    invariant that the Cloudflare challenge + target sites are NEVER blocked.
  - ``_load_blocklist``: comment/blank stripping, lowercasing, None -> empty.
  - ``_dump``: report shape (total_mb / allowed_hosts / blocked_hosts).
  - the SHIPPED ``configs/proxy_filter/blocklist.txt`` does not footgun CF/the sites.
"""

from __future__ import annotations

import importlib.util
import asyncio
import base64
import hashlib
import json
import time
from collections import defaultdict, deque
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from scrapers.transfermarkt.client import (
    TRANSFERMARKT_REQUEST_PERMIT_MAX_WAIT_SECONDS,
)
from scrapers.sofascore.workload_plan import (
    WorkloadAllocation,
    _signed_plan,
    match_workload_class,
    player_workload_class,
)


# The class names are now derived from the measured production workload shape
# rather than hard-coded, but every assertion below still means "the class this
# deployment actually signs".
MATCH_WORKLOAD_CLASS = match_workload_class()
PLAYER_WORKLOAD_CLASS = player_workload_class()

REPO_ROOT = Path(__file__).resolve().parents[3]
_SCRIPT_PATH = REPO_ROOT / "scripts" / "fbref_proxy" / "filter_proxy.py"
_SHARED_SCRIPT_PATH = REPO_ROOT / "scripts" / "proxy_filter" / "filter_proxy.py"
_BLOCKLIST_PATH = REPO_ROOT / "configs" / "proxy_filter" / "blocklist.txt"
# #1245: the paid canary artifact is gone; the budget classes ship in git.
SHIPPED_WORKLOAD_POLICY = REPO_ROOT / "configs" / "sofascore" / "workload_policy.json"
_COMPOSE_PATH = REPO_ROOT / "compose.yaml"
# #951 (инцидент 2026-07-17): выделенный SofaScore-шлюз вынесен в СВОЙ
# compose-проект, чтобы чужой `docker compose up` его не пересоздавал.
_SOFASCORE_GATEWAY_COMPOSE_PATH = REPO_ROOT / "deploy/sofascore/gateway.compose.yaml"
_FBREF_ACCEPTANCE_COMPOSE_PATH = REPO_ROOT / "deploy/fbref/acceptance.compose.yaml"
_ENV_EXAMPLE_PATH = REPO_ROOT / ".env.example"
_SCHEDULER_DOCKERFILE_PATH = (
    # master consolidated the scheduler runtime overlay into the single
    # multi-stage Dockerfile (target airflow-scheduler); the pinned Windows
    # fontconfig assertion lives there now.
    REPO_ROOT / "docker/images/airflow/Dockerfile"
)
_ACCEPTANCE_DOCKERFILE_PATH = (
    REPO_ROOT / "docker/images/airflow/Dockerfile.fbref-acceptance"
)
_ACCEPTANCE_BUILD_SCRIPT_PATH = REPO_ROOT / "scripts/build_fbref_acceptance_image.sh"


def _load_module():
    spec = importlib.util.spec_from_file_location("filter_proxy", _SCRIPT_PATH)
    assert spec is not None and spec.loader is not None, f"cannot load {_SCRIPT_PATH}"
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _load_shared_module():
    spec = importlib.util.spec_from_file_location(
        "shared_filter_proxy", _SHARED_SCRIPT_PATH
    )
    assert spec is not None and spec.loader is not None
    loaded = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(loaded)
    return loaded


def _prepared_module(loaded, tmp_path):
    loaded.LEDGER_PATH = str(tmp_path / "paid_requests.jsonl")
    loaded.CONTROL_TOKEN = "c" * 32
    loaded.TRANSFERMARKT_CONTROL_TOKEN = "t" * 32
    loaded.TRANSFERMARKT_BACKFILL_CONTROL_TOKEN = "b" * 32


    loaded.SOFASCORE_BUDGET_ARTIFACT_ID = "a" * 64
    loaded.SOFASCORE_ALLOCATION_LEDGER_PATH = str(tmp_path / "allocations.json")
    loaded.SOFASCORE_ALLOCATION_WAL_PATH = str(tmp_path / "allocation-wal.jsonl")
    loaded.SOFASCORE_ALLOCATION_LEDGER = None
    loaded._SOFASCORE_ALLOCATION_LEDGER_KEY = None
    loaded.SOFASCORE_PARENT_ENVELOPE_PATH = str(tmp_path / "parent-envelopes.json")
    loaded.SOFASCORE_PARENT_ENVELOPE_LEDGER = None
    loaded._SOFASCORE_PARENT_ENVELOPE_LEDGER_PATH = ""


    # Individual tests cover each production mode; the general accounting
    # fixture exercises both source families without a service boundary.
    loaded.SOURCE_MODE = "test-all"
    # Unit tests below exercise the internal accounting state machine behind an
    # already-proven provider guard. Production keeps this code-owned gate false.


    return loaded


@pytest.fixture()
def mod(tmp_path):
    return _prepared_module(_load_module(), tmp_path)


@pytest.fixture()
def shared_mod(tmp_path):
    """#1245: the SofaScore paid path now lives only in the shared runtime.

    ``mod`` is the frozen FBref copy; the static workload policy, the retired
    canary and the players lane are contracts of ``scripts/proxy_filter``.
    """

    return _prepared_module(_load_shared_module(), tmp_path)


# --- _is_blocked --------------------------------------------------------------


def test_blocks_exact_domain(mod):
    # Arrange
    mod.BLOCKLIST = {"doubleclick.net"}
    # Act / Assert
    assert mod._is_blocked("doubleclick.net") is True


def test_blocks_subdomain_via_dot_suffix(mod):
    # Arrange
    mod.BLOCKLIST = {"doubleclick.net"}
    # Act / Assert — a real ad subdomain must be caught by the suffix rule
    assert mod._is_blocked("securepubads.g.doubleclick.net") is True


def test_does_not_block_lookalike_without_dot_boundary(mod):
    # Arrange — "notdoubleclick.net" merely ends with the string, not ".doubleclick.net"
    mod.BLOCKLIST = {"doubleclick.net"}
    # Act / Assert
    assert mod._is_blocked("notdoubleclick.net") is False


def test_matching_is_case_insensitive(mod):
    # Arrange
    mod.BLOCKLIST = {"doubleclick.net"}
    # Act / Assert
    assert mod._is_blocked("SecurePubAds.G.DoubleClick.NET") is True


@pytest.mark.parametrize(
    "host",
    [
        "challenges.cloudflare.com",  # CF Turnstile — blocking it breaks the bypass
        "sofifa.com",
        "cdn.sofifa.net",
        "www.whoscored.com",
        "cdn.whoscored.com",
    ],
)
def test_never_blocks_cf_or_target_sites(mod, host):
    # Arrange — even with a broad ad blocklist, these must always pass
    mod.BLOCKLIST = {"doubleclick.net", "googletagmanager.com", "adnxs.com"}
    # Act / Assert
    assert mod._is_blocked(host) is False


def test_empty_blocklist_blocks_nothing(mod):
    # Arrange — observe mode: no blocklist
    mod.BLOCKLIST = set()
    # Act / Assert
    assert mod._is_blocked("securepubads.g.doubleclick.net") is False


@pytest.mark.parametrize(
    "host",
    ["www.transfermarkt.com", "www.transfermarkt.us", "tmapi.transfermarkt.technology"],
)
def test_transfermarkt_paid_lease_has_an_exact_https_host_scope(shared_mod, host):
    lease = SimpleNamespace(source="transfermarkt")
    assert shared_mod._lease_host_allowed(lease, host, 443)
    assert not shared_mod._lease_host_allowed(lease, host, 80)
    assert not shared_mod._lease_host_allowed(lease, f"evil.{host}", 443)


def test_unknown_paid_lease_source_has_no_host_scope(mod):
    assert not mod._lease_host_allowed(
        SimpleNamespace(source="caller_supplied"), "evil.example", 443
    )


@pytest.mark.parametrize(
    "host",
    ["sofascore.com", "api.sofascore.com", "www.sofascore.com"],
)
def test_sofascore_discovery_lease_reaches_the_catalog_hosts(mod, host):
    """#1093: metered registry discovery scans the same catalog hosts as
    production sofascore leases; the source must not fall into the unknown
    default that refuses every dial with 403."""
    lease = SimpleNamespace(source="sofascore_discovery")
    assert mod._lease_host_allowed(lease, host, 443)
    assert not mod._lease_host_allowed(lease, host, 80)
    assert not mod._lease_host_allowed(lease, "evil.example", 443)


def test_control_lease_rejects_unknown_dag_before_provider_selection(mod):
    mgr = _FakeManager(["http://u:p@pool.proxys.io:10000"])

    with pytest.raises(ValueError, match="closed source allowlist"):
        mod._create_lease(
            mgr,
            max_bytes=1_000,
            ttl_seconds=30,
            metadata={
                "dag_id": "attacker_dag",
                "run_id": "run-1",
                "task_id": "task-1",
                "canonical_url": "https://evil.example/",
            },
            require_context=True,
        )

    assert mgr.calls == 0
    assert mod.LEASES == {}


def test_finalized_lease_cache_is_count_bounded(mod):
    mod.MAX_FINALIZED_LEASES = 8
    mod.FINALIZED_LEASE_TTL_SECONDS = 10_000
    for index in range(100):
        lease = mod.Lease(
            lease_id=f"lease-{index:03d}",
            token=f"token-{index:03d}",
            upstream=("provider.invalid", 443, "u", "p"),
            created_at=float(index),
            expires_at=10_000.0,
            max_bytes=1,
            closed=True,
            close_recorded=True,
            finalized_at=float(index + 1),
        )
        mod.LEASES[lease.lease_id] = lease
        mod.LEASE_TOKENS[lease.token] = lease.lease_id

    assert mod._prune_finalized_leases(now=101.0) == 92
    assert len(mod.LEASES) == 8
    assert len(mod.LEASE_TOKENS) == 8
    assert set(mod.LEASES) == {f"lease-{index:03d}" for index in range(92, 100)}


# --- _load_blocklist ----------------------------------------------------------


def test_load_blocklist_none_returns_empty(mod):
    assert mod._load_blocklist(None) == set()


def test_load_blocklist_strips_comments_blanks_and_lowercases(mod, tmp_path):
    # Arrange
    f = tmp_path / "bl.txt"
    f.write_text("# header comment\n\nDoubleClick.net\n  adnxs.com  \n# trailing\n")
    # Act
    result = mod._load_blocklist(str(f))
    # Assert
    assert result == {"doubleclick.net", "adnxs.com"}


# --- production proxy-pool secret --------------------------------------------


def _pool_json(**overrides):
    entry = {
        "host": "Pool.Example.COM",
        "port": 10000,
        "username": "account-zone-production",
        "password": "test-only:p@ssword",
    }
    entry.update(overrides)
    return json.dumps([entry])


def test_proxy_pool_json_is_strictly_parsed_and_normalised(mod):
    records = mod._parse_proxy_pool_json(_pool_json())

    assert records == (
        {
            "host": "pool.example.com",
            "port": 10000,
            "username": "account-zone-production",
            "password": "test-only:p@ssword",
        },
    )


@pytest.mark.parametrize(
    "payload, expected_field",
    [
        ("", "PROXY_POOL_JSON"),
        ("not-json", "PROXY_POOL_JSON"),
        ("{}", "PROXY_POOL_JSON"),
        ("[]", "PROXY_POOL_JSON"),
        (json.dumps(["not-an-object"]), "entry"),
        (json.dumps([{"host": "pool.example"}]), "fields"),
        (_pool_json(extra="not-allowed"), "fields"),
        (_pool_json(host=" bad.example"), "host"),
        (_pool_json(host="bad_host.example"), "host"),
        (_pool_json(port=True), "port"),
        (_pool_json(port=0), "port"),
        (_pool_json(username="bad:name"), "username"),
        (_pool_json(password="bad\npassword"), "password"),
        (_pool_json(password="\ud800"), "password"),
    ],
)
def test_proxy_pool_json_rejects_invalid_shapes_without_echoing_values(
    mod, payload, expected_field
):
    with pytest.raises(mod.ProxyPoolConfigurationError) as caught:
        mod._parse_proxy_pool_json(payload)

    message = str(caught.value)
    assert expected_field in message
    assert "not-allowed" not in message
    assert "bad:name" not in message
    assert "bad password" not in message


def test_proxy_pool_json_rejects_duplicate_json_fields_without_echoing_secret(mod):
    payload = (
        '[{"host":"pool.example","port":10000,"username":"user",'
        '"password":"test-secret-one","password":"test-secret-two"}]'
    )

    with pytest.raises(mod.ProxyPoolConfigurationError) as caught:
        mod._parse_proxy_pool_json(payload)

    assert "duplicate object field" in str(caught.value)
    assert "test-secret" not in str(caught.value)


def test_proxy_pool_json_rejects_duplicate_endpoint_identity(mod):
    first = json.loads(_pool_json())[0]
    payload = json.dumps([first, {**first, "password": "different-test-password"}])

    with pytest.raises(mod.ProxyPoolConfigurationError, match="duplicates"):
        mod._parse_proxy_pool_json(payload)


def test_shared_upstream_transport_remains_plain_tcp(mod, monkeypatch):
    mod.SOURCE_MODE = "shared-no-whoscored"
    opened = []

    async def fake_open(host, port, **kwargs):
        opened.append((host, port, kwargs))
        return object(), object()

    monkeypatch.setattr(mod.asyncio, "open_connection", fake_open)
    asyncio.run(mod._open_upstream_connection("pool.example", 10000))

    assert opened == [("pool.example", 10000, {})]


def test_residential_manager_loads_env_secret_without_file_access(mod, tmp_path):
    mgr, source = mod._residential_manager(
        proxy_pool_json=_pool_json(),
        proxy_file=str(tmp_path / "does-not-exist"),
        allow_file_fallback=True,
    )

    assert source == "PROXY_POOL_JSON"
    assert mgr.total_count == 1
    assert mod._pick_upstream(mgr) == (
        "pool.example.com",
        10000,
        "account-zone-production",
        "test-only:p@ssword",
    )


def test_residential_manager_fails_closed_when_env_is_missing(mod, tmp_path):
    fallback = tmp_path / "proxys.txt"
    fallback.write_text("pool.example:10000:user:test-only-password\n")

    with pytest.raises(mod.ProxyPoolConfigurationError, match="fallback is disabled"):
        mod._residential_manager(
            proxy_pool_json=None,
            proxy_file=str(fallback),
            allow_file_fallback=False,
        )


def test_residential_manager_uses_file_only_with_explicit_opt_in(mod, tmp_path):
    fallback = tmp_path / "proxys.txt"
    fallback.write_text("pool.example:10000:user:test-only-password\n")

    mgr, source = mod._residential_manager(
        proxy_pool_json=None,
        proxy_file=str(fallback),
        allow_file_fallback=True,
    )

    assert source == "explicit file fallback"
    assert mgr.total_count == 1


def test_malformed_env_never_silently_falls_back_to_file(mod, tmp_path):
    fallback = tmp_path / "proxys.txt"
    fallback.write_text("pool.example:10000:user:test-only-password\n")

    with pytest.raises(mod.ProxyPoolConfigurationError, match="valid JSON"):
        mod._residential_manager(
            proxy_pool_json="malformed-test-secret",
            proxy_file=str(fallback),
            allow_file_fallback=True,
        )


def test_proxy_filter_compose_is_env_only_by_default():
    compose = _COMPOSE_PATH.read_text()
    # The dedicated sofascore_proxy_filter service (#951) was moved into its own
    # compose project; a breadcrumb comment now marks its old spot between the
    # shared proxy_filter and caddy — bound the slice on that breadcrumb.
    service = compose.split("  proxy_filter:\n", 1)[1].split(
        "\n  # sofascore_proxy_filter ВЫНЕСЕН", 1
    )[0]

    assert "PROXY_POOL_JSON: ${PROXY_POOL_JSON:-}" in service
    assert 'PROXY_FILTER_ALLOW_FILE_FALLBACK: "false"' in service
    assert "proxys.txt:/opt/airflow/proxys.txt" not in service
    # The lease concurrency limit is operator-tunable; the serial guarantees
    # that matter are per source (SofaScore production), not global.
    assert "${PROXY_FILTER_MAX_ACTIVE_LEASES:-4}" in service


def test_sofascore_has_a_dedicated_production_metered_proxy_service():
    # The gateways live in their OWN compose project (#951, инцидент 2026-07-17):
    # a foreign `docker compose up` on the shared project must not recreate them.
    document = yaml.safe_load(_SOFASCORE_GATEWAY_COMPOSE_PATH.read_text())
    artifact_target = "/opt/airflow/runtime/sofascore/proxy_budget_canary.json"
    state_target = "/opt/airflow/logs/sofascore_proxy_filter"
    # Три полосы источника (#1244) — три сервиса одного проекта. Общая часть
    # приезжает YAML-якорем, поэтому контракт читается из разобранной модели,
    # а не из текстового среза файла. Свой каталог состояния у каждой полосы:
    # WAL/ledger шлюза рассчитаны на единственного писателя.
    lane_state_vars = {
        "sofascore_proxy_filter": "${SOFASCORE_GATEWAY_STATE_HOST_DIR:?",
        "sofascore_gw_history": "${SOFASCORE_HISTORY_GW_STATE_HOST_DIR:?",
        "sofascore_gw_players": "${SOFASCORE_PLAYERS_GW_STATE_HOST_DIR:?",
    }
    assert set(document["services"]) == set(lane_state_vars)

    for name, state_var in lane_state_vars.items():
        model = document["services"][name]
        command, env = model["command"], model["environment"]
        # Dedicated pool secret (fail-closed, never the platform-wide
        # PROXY_POOL_JSON) + file fallback from a deployment-owned host file.
        assert env["PROXY_POOL_JSON"] == (
            "${SOFASCORE_PROXY_POOL_JSON:?set the SofaScore paid proxy pool JSON}"
        ), name
        assert env["PROXY_FILTER_ALLOW_FILE_FALLBACK"] == "true", name
        # Каждая полоса арендует прокси у СВОЕГО шлюза: общий lease-url свёл бы
        # три полосы обратно в один слот аренды — дефект, который чинит #1244.
        assert command[command.index("--lease-proxy-url") + 1] == f"http://{name}:8900", name
        # Stage 1 lease concurrency ceilings by lane (players + heatmaps = 5).
        expected_leases = {
            "sofascore_proxy_filter": ":-2}",
            "sofascore_gw_history": ":-3}",
            "sofascore_gw_players": ":-5}",
        }[name]
        assert command[command.index("--max-active-leases") + 1].endswith(expected_leases), name
        # Isolation contract: the contour's own EXTERNAL network (the isolated
        # scheduler reaches every gateway by service alias; #1155 stage 3 dropped
        # dp-backend).
        assert model["networks"] == ["sofascore-net"], name
        # The whole frozen release tree is the code mount; nothing is built in place.
        assert "build" not in model, name
        assert env["PYTHONPATH"] == "/opt/sofascore-repo", name
        assert env["SOFASCORE_PROXY_BUDGET_ARTIFACT"] == artifact_target, name
        assert env["SOFASCORE_PROXY_BUDGET_ARTIFACT_ID"] == (
            "${SOFASCORE_PROXY_BUDGET_ARTIFACT_ID:?set the exact verified "
            "SofaScore artifact SHA-256}"
        ), name
        assert command[command.index("--sofascore-budget-artifact") + 1] == artifact_target, name

        volumes = model["volumes"]
        long_volumes = {
            volume["target"]: volume for volume in volumes if isinstance(volume, dict)
        }
        targets = [
            volume["target"] if isinstance(volume, dict) else volume.split(":")[1]
            for volume in volumes
        ]
        assert len(targets) == len(set(targets)), name
        artifact_mount = long_volumes[artifact_target]
        assert artifact_mount["source"].startswith(
            "${SOFASCORE_PROXY_BUDGET_ARTIFACT_HOST:?"
        ), name
        assert artifact_mount["read_only"] is True, name
        assert artifact_mount["bind"]["create_host_path"] is False, name
        assert not artifact_target.startswith("/opt/airflow/configs/sofascore/")
        assert not any(
            target != artifact_target and artifact_target.startswith(f"{target}/")
            for target in targets
        ), name

        state_mount = long_volumes[state_target]
        assert state_mount["source"].startswith(state_var), name
        assert state_mount.get("read_only", False) is False, name
        assert state_mount["bind"]["create_host_path"] is False, name
        assert "/opt/airflow/logs" not in targets, name
        repo_mount = long_volumes["/opt/sofascore-repo"]
        assert repo_mount["source"].startswith("${SOFASCORE_RELEASE_ROOT:?"), name
        assert repo_mount["read_only"] is True, name
        assert repo_mount["bind"]["create_host_path"] is False, name
        fallback_mount = long_volumes["/opt/airflow/proxys.txt"]
        assert fallback_mount["source"].startswith(
            "${SOFASCORE_GATEWAY_FALLBACK_PROXY_FILE:?"
        ), name
        assert fallback_mount["read_only"] is True, name
        assert fallback_mount["bind"]["create_host_path"] is False, name
        # Ledger/WAL on the narrow persistent state root, isolated from the shared
        # gateway, from the release checkout and from the other lanes.
        for flag in (
            "--out",
            "--ledger",
            "--sofascore-allocation-ledger",
            "--sofascore-allocation-wal",
            "--sofascore-parent-envelope",
        ):
            assert command[command.index(flag) + 1].startswith(f"{state_target}/"), (name, flag)
        assert model["healthcheck"]["test"] == [
            "CMD",
            "python",
            "/opt/sofascore-repo/scripts/sofascore_runtime_preflight.py",
            "gateway-health",
            "--artifact",
            artifact_target,
            "--state-dir",
            state_target,
            "--health-url",
            "http://localhost:8899/health",
        ], name

    # Каталог состояния у каждой полосы свой — иначе три писателя на один WAL.
    assert len({
        next(
            v["source"] for v in service["volumes"] if v["target"] == state_target
        )
        for service in document["services"].values()
    }) == 3
    assert document["name"] == "sofascore-gw"
    assert document["networks"] == {
        "sofascore-net": {"external": True, "name": "sofascore-net"}
    }
    # ABSENT from the shared compose.yaml, so foreign deploys can't sweep them.
    shared = _COMPOSE_PATH.read_text()
    for name in document["services"]:
        assert f"\n  {name}:\n" not in shared, name


def test_sofascore_scheduler_mounts_exact_artifact_and_fingerprint_config():
    document = yaml.safe_load(_COMPOSE_PATH.read_text())
    scheduler = document["services"]["airflow-scheduler"]
    artifact_target = "/opt/airflow/runtime/sofascore/proxy_budget_canary.json"
    campaign_target = "/opt/airflow/runtime/sofascore/all-men"
    volumes = scheduler["volumes"]
    targets = [
        volume["target"] if isinstance(volume, dict) else volume.split(":")[1]
        for volume in volumes
    ]

    assert len(targets) == len(set(targets))
    assert "/opt/airflow/configs/proxy_filter" in targets
    artifact_mount = next(
        volume
        for volume in volumes
        if isinstance(volume, dict) and volume.get("target") == artifact_target
    )
    assert artifact_mount["source"].startswith(
        "${SOFASCORE_PROXY_BUDGET_ARTIFACT_HOST:?"
    )
    assert artifact_mount["read_only"] is True
    assert artifact_mount["bind"]["create_host_path"] is False
    campaign_mount = next(
        volume
        for volume in volumes
        if isinstance(volume, dict) and volume.get("target") == campaign_target
    )
    assert campaign_mount["source"].startswith(
        "${SOFASCORE_ALL_MENS_RUNTIME_HOST_DIR:?"
    )
    assert campaign_mount.get("read_only", False) is False
    assert campaign_mount["bind"]["create_host_path"] is False
    assert scheduler["environment"]["SOFASCORE_PROXY_BUDGET_ARTIFACT"] == (
        artifact_target
    )
    assert scheduler["environment"]["SOFASCORE_PROXY_BUDGET_ARTIFACT_ID"].startswith(
        "${SOFASCORE_PROXY_BUDGET_ARTIFACT_ID:?"
    )
    # This service is the SHARED platform scheduler — it holds the other five
    # sources, and the SofaScore contour runs on its own scheduler in project
    # ``sofascore-airflow`` (its own compose file, its own healthcheck), where
    # every SofaScore DAG registered here is paused.  Its healthcheck must
    # therefore answer one question only: is THIS scheduler alive.  Wiring the
    # SofaScore runtime preflight in here gated all five other sources on the
    # SofaScore gateway answering and on ``snapshot.json`` being present, and
    # wrote a probe file into the campaign directory every 30 s, for a contour
    # this scheduler does not run (code review of PR #1216).  The mounts above
    # stay: they cost nothing and keep the artifact/campaign paths honest.
    assert scheduler["healthcheck"]["test"] == [
        "CMD-SHELL",
        'airflow jobs check --job-type SchedulerJob --hostname "$${HOSTNAME}"',
    ]
    assert not any(
        target != artifact_target and artifact_target.startswith(f"{target}/")
        for target in targets
    )


def test_sofascore_durable_mount_variables_are_documented():
    example = _ENV_EXAMPLE_PATH.read_text()

    assert "\nSOFASCORE_PROXY_BUDGET_ARTIFACT_HOST=" in example
    assert "\nSOFASCORE_PROXY_BUDGET_ARTIFACT_ID=" in example
    assert "\nSOFASCORE_GATEWAY_STATE_HOST_DIR=" in example
    assert "\nSOFASCORE_ALL_MENS_RUNTIME_HOST_DIR=" in example


def test_fbref_has_an_isolated_metered_proxy_service():
    compose = _COMPOSE_PATH.read_text()
    service = compose.split("  fbref_proxy_filter:\n", 1)[1].split(
        "\n  proxy_filter:\n", 1
    )[0]

    assert 'PROXY_POOL_JSON: ""' in service
    assert 'PROXY_FILTER_ALLOW_FILE_FALLBACK: "true"' in service
    assert (
        "${FBREF_PROXY_POOL_FILE:-./proxys.txt}:/opt/airflow/proxys.txt:ro"
    ) in service
    assert "PROXY_FILTER_CONTROL_TOKEN: ${FBREF_PROXY_CONTROL_TOKEN:-}" in service
    assert "SOFASCORE_PROXY_CONTROL_TOKEN" not in service
    assert "http://fbref_proxy_filter:8900" in service
    assert service.count("${FBREF_PROXY_SAFETY_CIRCUIT_MIB:-2048}") == 1
    assert "FBREF_PROXY_DAILY_BUDGET_MB" not in service
    assert "FBREF_PROXY_MAX_LEASE_MB" not in service
    assert "FBREF_PROXY_DAGRUN_BUDGET_BYTES" not in service
    assert "FBREF_PROXY_URL_BUDGET_BYTES" not in service
    assert '\n      - "1"' in service
    assert "/logs/fbref/proxy_filter/unused_sofascore_claims.jsonl" in service
    assert "/logs/proxy_filter/sofascore_allocation_claims.jsonl" not in service


def test_fbref_control_secret_is_explicit_in_airflow_and_example_env():
    compose = _COMPOSE_PATH.read_text()
    common = compose.split("x-airflow-common: &airflow-common", 1)[1].split(
        "services:", 1
    )[0]
    assert "FBREF_PROXY_CONTROL_TOKEN: ${FBREF_PROXY_CONTROL_TOKEN:-}" in common
    assert "FBREF_PROXY_CONTROL_TOKEN: ${SOFASCORE_PROXY_CONTROL_TOKEN:-}" not in (
        compose
    )

    example = _ENV_EXAMPLE_PATH.read_text()
    assert "FBREF_PROXY_SAFETY_CIRCUIT_MIB=2048" in example
    for stale in (
        "FBREF_PROXY_DAILY_BUDGET_MB",
        "FBREF_PROXY_MAX_LEASE_MB",
        "FBREF_PROXY_DAGRUN_BUDGET_BYTES",
        "FBREF_PROXY_URL_BUDGET_BYTES",
    ):
        assert stale not in example

    example = _ENV_EXAMPLE_PATH.read_text()
    assert "\nFBREF_PROXY_CONTROL_TOKEN=\n" in example
    assert "FBREF_PROXY_POOL_FILE=/root/fbref-949-runtime/proxys.txt" in example


def test_fbref_acceptance_compose_is_a_separate_project_scoped_stack():
    acceptance = _FBREF_ACCEPTANCE_COMPOSE_PATH.read_text()
    proxy = acceptance.split("  fbref_acceptance_proxy_filter:\n", 1)[1].split(
        "\n  fbref_acceptance_runner:\n", 1
    )[0]
    runner = acceptance.split("  fbref_acceptance_runner:\n", 1)[1].split(
        "\nnetworks:\n", 1
    )[0]

    assert "-p fbref-acceptance-949" in acceptance
    assert "container_name:" not in acceptance
    assert "ports:" not in acceptance
    assert "build:" not in acceptance
    assert acceptance.count("image: ${FBREF_ACCEPTANCE_AIRFLOW_IMAGE:?") == 2
    assert acceptance.count("/opt/airflow/scripts/fbref_acceptance_entrypoint.sh") == 2
    assert acceptance.count("user: ${AIRFLOW_UID:-50000}:0") == 2
    assert "FBREF_EXPECTED_GIT_SHA: ${FBREF_ACCEPTANCE_GIT_SHA:?" in proxy
    assert "FBREF_EXPECTED_IMAGE_DIGEST: ${FBREF_ACCEPTANCE_AIRFLOW_IMAGE:?" in proxy
    assert "FBREF_IMAGE_DIGEST: ${FBREF_ACCEPTANCE_AIRFLOW_IMAGE:?" in runner
    assert "FBREF_ACCEPTANCE_OUTPUT_ROOT: /opt/airflow/logs/fbref_acceptance" in runner
    assert acceptance.count(":/opt/airflow/logs/fbref_acceptance") == 2
    assert "PROXY_FILTER_CONTROL_TOKEN: ${FBREF_PROXY_CONTROL_TOKEN:?" in proxy
    assert "SOFASCORE_PROXY_CONTROL_TOKEN" not in acceptance
    assert "${FBREF_PROXY_POOL_FILE:?" in proxy
    assert ":/run/secrets/fbref-proxys.txt:ro" in proxy
    assert "./proxys.txt" not in proxy
    assert "http://fbref_acceptance_proxy_filter:8900" in proxy
    assert "\n      - acceptance_proxy\n" in proxy
    assert "production_backend" not in proxy
    assert "production_storage" not in proxy
    assert "FBREF_PROXY_CONTROL_URL: http://fbref_acceptance_proxy_filter:8899" in (
        runner
    )
    assert "\n      - production_backend\n" in runner
    assert "\n      - production_storage\n" in runner
    assert "/var/lib/postgresql/data:rw,noexec,nosuid,size=1g" in acceptance
    assert "name: dp-backend" in acceptance
    assert "name: dp-storage" in acceptance


def test_fbref_acceptance_image_is_built_from_one_exact_git_archive():
    dockerfile = _ACCEPTANCE_DOCKERFILE_PATH.read_text()
    builder = _ACCEPTANCE_BUILD_SCRIPT_PATH.read_text()

    assert "COPY source.tar /tmp/fbref-acceptance-source.tar" in dockerfile
    assert "sha256sum -c -" in dockerfile
    assert "rm -rf /opt/airflow/dags /opt/airflow/scrapers" in dockerfile
    assert "verify_fbref_acceptance_image.py" in dockerfile
    assert "fbref_proxy/filter_proxy.py --help" in dockerfile
    assert "org.opencontainers.image.revision" in dockerfile
    assert "COPY dags" not in dockerfile
    assert 'git -C "$repo_root" archive --format=tar "$git_sha"' in builder
    assert "dags scrapers scripts configs" in builder
    assert "${git_sha}:docker/images/airflow/Dockerfile.fbref-acceptance" in (builder)
    assert "runtime_base_id=" in builder
    assert "local/fbref-acceptance-base:" in builder
    assert 'docker image tag "$runtime_base_id" "$base_build_ref"' in builder
    assert 'docker image rm "$base_build_ref"' in builder
    assert "docker image inspect" in builder
    assert "FBREF_ACCEPTANCE_AIRFLOW_IMAGE=%s" in builder


def test_fbref_scheduler_image_requires_the_pinned_fontconfig():
    dockerfile = _SCHEDULER_DOCKERFILE_PATH.read_text()
    assert "test -r /opt/fbref-camoufox/fontconfig/windows/fonts.conf" in dockerfile


def test_fbref_lease_is_scoped_metered_and_host_restricted(mod):
    assert mod.FBREF_DAG_IDS == frozenset(
        {
            "dag_ingest_fbref",
            "dag_bootstrap_fbref",
            "dag_backfill_fbref",
            "dag_fbref_history_controller",
            "dag_accept_fbref_bronze",
        }
    )
    assert mod._source_for_dag("dag_ingest_fbref") == "fbref"
    assert mod._source_for_dag("dag_bootstrap_fbref") == "fbref"
    assert mod._source_for_dag("dag_backfill_fbref") == "fbref"
    assert mod._source_for_dag("dag_fbref_history_controller") == "fbref"
    assert mod._source_for_dag("dag_accept_fbref_bronze") == "fbref"
    assert mod._source_for_dag("dag_replay_fbref_bronze") == ""
    lease = mod.Lease(
        lease_id="fbref-lease",
        token="secret",
        upstream=("proxy.example", 10000, "user", "password"),
        created_at=0.0,
        expires_at=9999999999.0,
        max_bytes=1000,
        dag_id="dag_ingest_fbref",
        run_id="run",
        source="fbref",
    )

    assert lease.report()["meter"] == "proxy_filter_provider_path_v2"
    assert mod._lease_host_allowed(lease, "fbref.com") is True
    assert mod._lease_host_allowed(lease, "www.fbref.com") is True
    assert mod._lease_host_allowed(lease, "challenges.cloudflare.com") is True
    assert mod._lease_host_allowed(lease, "api.ipify.org") is True
    assert mod._lease_host_allowed(lease, "ipinfo.io") is False
    assert mod._lease_host_allowed(lease, "example.com") is False
    assert mod._lease_url_budget_bytes(lease) == mod.DAGRUN_BUDGET_BYTES


def test_production_airflow_enables_safe_fbref_stage_janitor():
    compose = _COMPOSE_PATH.read_text()
    common = compose.split("x-airflow-common:", 1)[1].split("\nservices:", 1)[0]

    assert "FBREF_STAGE_JANITOR_MODE: ${FBREF_STAGE_JANITOR_MODE:-apply}" in common


# --- _dump --------------------------------------------------------------------


def test_dump_writes_expected_report_shape(mod, tmp_path):
    # Arrange — populate the module-level byte counters
    mod.up_bytes = defaultdict(int, {"sofifa.com": 1000})
    mod.down_bytes = defaultdict(int, {"sofifa.com": 1_048_576})  # 1 MiB down
    mod.conn_count = defaultdict(int, {"sofifa.com": 2})
    mod.blocked_count = defaultdict(int, {"doubleclick.net": 5})
    out = tmp_path / "report.json"
    # Act
    mod._dump(str(out), quiet=True)
    # Assert
    report = json.loads(out.read_text())
    assert {
        "total_mb",
        "daily",
        "leases",
        "dagruns",
        "allowed_hosts",
        "blocked_hosts",
    }.issubset(report)
    assert report["allowed_hosts"][0]["host"] == "sofifa.com"
    assert report["allowed_hosts"][0]["down_mb"] == pytest.approx(1.0, abs=0.01)
    assert report["blocked_hosts"] == [{"host": "doubleclick.net", "attempts": 5}]


def test_daily_budget_is_restored_from_atomic_report(mod, tmp_path):
    out = tmp_path / "report.json"
    today = mod._utc_day()
    out.write_text(
        json.dumps({"daily": {"day": today, "up_bytes": 123, "down_bytes": 456}})
    )
    mod._daily_day = ""
    mod._daily_up_bytes = mod._daily_down_bytes = mod._daily_reserved_bytes = 0

    mod._restore_daily_counter(str(out))

    assert mod._daily_day == today
    assert mod._daily_up_bytes == 123
    assert mod._daily_down_bytes == 456
    assert mod._daily_total_bytes() == 579


def test_budgeted_dump_exposes_exact_provider_bytes_for_canary(mod, tmp_path):
    mod.up_bytes = defaultdict(int, {"www.sofascore.com": 19})
    mod.down_bytes = defaultdict(int, {"www.sofascore.com": 23})
    mod.provider_budget_guard = object()
    mod.provider_budget_endpoint = "event"
    out = tmp_path / "provider.json"
    mod._dump(str(out), quiet=True)
    report = json.loads(out.read_text())
    assert report["total_provider_bytes"] == 42
    assert report["endpoint_provider_bytes"] == {"event": 42}
    assert report["endpoint_request_provider_bytes"] == {"event": [42]}


def test_pump_charges_provider_guard_before_forwarding(mod):
    class Reader:
        def __init__(self):
            self.chunks = [b"provider-bytes", b""]

        async def read(self, size):
            return self.chunks.pop(0)

    class Writer:
        def __init__(self):
            self.writes = []
            self.closed = False

        def write(self, chunk):
            self.writes.append(chunk)

        async def drain(self):
            return None

        def close(self):
            self.closed = True

    class Guard:
        def __init__(self):
            self.charges = []

        def consume(self, amount):
            self.charges.append(amount)

    writer = Writer()
    guard = Guard()
    counter = defaultdict(int)
    asyncio.run(mod._pump(Reader(), writer, "www.sofascore.com", counter, guard))
    assert guard.charges == [len(b"provider-bytes")]
    assert counter["www.sofascore.com"] == len(b"provider-bytes")
    assert writer.writes == [b"provider-bytes"]
    assert writer.closed is True


def test_pump_does_not_double_charge_a_preclaimed_provider_read(mod):
    class Reader:
        def __init__(self):
            self.chunks = [b"preclaimed", b""]

        async def read(self, size):
            return self.chunks.pop(0)

    class Writer:
        def __init__(self):
            self.writes = []

        def write(self, chunk):
            self.writes.append(chunk)

        async def drain(self):
            return None

        def close(self):
            return None

    class Guard:
        def __init__(self):
            self.claimed = []

        async def read_metered(self, reader, max_bytes):
            chunk = await reader.read(max_bytes)
            self.claimed.append(len(chunk))
            return chunk

        def consume(self, amount):
            raise AssertionError("preclaimed bytes must not be charged twice")

    writer = Writer()
    guard = Guard()
    counter = defaultdict(int)
    asyncio.run(mod._pump(Reader(), writer, "www.sofascore.com", counter, guard))
    assert guard.claimed == [len(b"preclaimed"), 0]
    assert counter["www.sofascore.com"] == len(b"preclaimed")
    assert writer.writes == [b"preclaimed"]


@pytest.mark.parametrize(
    "configured_pin",
    [None, "", "a" * 63, "A" * 64, "g" * 64, "a" * 64 + " "],
)
def test_sofascore_policy_admission_rejects_noncanonical_pin_before_policy_load(
    mod, monkeypatch, configured_pin
):
    if configured_pin is None:
        monkeypatch.delenv("SOFASCORE_PROXY_BUDGET_ARTIFACT_ID", raising=False)
    else:
        monkeypatch.setenv("SOFASCORE_PROXY_BUDGET_ARTIFACT_ID", configured_pin)
    policy_loads = []
    monkeypatch.setattr(
        mod,
        "load_verified_workload_policy",
        lambda _path: policy_loads.append(True),
    )

    with pytest.raises(SystemExit, match="64 lowercase hexadecimal") as exc_info:
        mod._load_pinned_sofascore_workload_policy("/verified-policy.json")

    assert policy_loads == []
    if configured_pin:
        assert configured_pin not in str(exc_info.value)


@pytest.mark.parametrize(
    ("required_artifact_id", "expected_error", "expected_policy_loads"),
    (
        ("a" * 64, "required artifact pin", 1),
        ("0" * 64, "zero placeholder", 0),
    ),
)
def test_sofascore_policy_pin_rejection_stops_main_before_pool_or_listener(
    mod,
    monkeypatch,
    caplog,
    required_artifact_id,
    expected_error,
    expected_policy_loads,
):
    loaded_artifact_id = "b" * 64
    args = SimpleNamespace(
        source_mode="shared-no-whoscored",
        sofascore_budget_artifact="/verified-policy.json",
    )
    monkeypatch.setattr(mod.argparse.ArgumentParser, "parse_args", lambda self: args)

    policy_loads = []

    def load_policy(_path):
        policy_loads.append(True)
        return SimpleNamespace(artifact_id=loaded_artifact_id)

    monkeypatch.setattr(mod, "load_verified_workload_policy", load_policy)
    pool_calls = []
    monkeypatch.setattr(
        mod,
        "_residential_manager",
        lambda **_kwargs: pool_calls.append(True),
    )
    monkeypatch.setattr(
        mod.asyncio,
        "start_server",
        lambda *_args, **_kwargs: pytest.fail("listener must not start"),
    )
    monkeypatch.setenv("PROXY_FILTER_CONTROL_TOKEN", "c" * 32)
    monkeypatch.setenv("SOFASCORE_PROXY_BUDGET_ARTIFACT_ID", required_artifact_id)

    with pytest.raises(SystemExit, match=expected_error) as exc_info:
        asyncio.run(mod.main())

    assert pool_calls == []
    assert len(policy_loads) == expected_policy_loads
    assert required_artifact_id not in str(exc_info.value)
    assert loaded_artifact_id not in str(exc_info.value)
    assert required_artifact_id not in caplog.text
    assert loaded_artifact_id not in caplog.text


def _initialize_real_metered_guard(mod, monkeypatch, tmp_path):
    """Run only filter_proxy's budget initialization and return its real guard."""
    from scripts.proxy_filter.budget import SharedBudgetLedger

    artifact = SHIPPED_WORKLOAD_POLICY
    policy = mod.load_verified_policy(artifact, workload_class=MATCH_WORKLOAD_CLASS)
    ledger_path = tmp_path / "ledger.json"
    ledger = SharedBudgetLedger(ledger_path, policy)
    token, limit = ledger.reserve("logical-run", "event")
    args = SimpleNamespace(
        source_mode="shared-no-whoscored",
        listen="127.0.0.1:0",
        proxy_file=str(tmp_path / "unused-proxies.txt"),
        blocklist=None,
        out=str(tmp_path / "meter.json"),
        pidfile=str(tmp_path / "filter.pid"),
        budget_artifact=str(artifact),
        budget_ledger=str(ledger_path),
        budget_run_id="logical-run",
        budget_reservation_token=token,
        budget_endpoint="event",
        budget_workload_class=MATCH_WORKLOAD_CLASS,
    )
    monkeypatch.setattr(mod.argparse.ArgumentParser, "parse_args", lambda self: args)
    monkeypatch.setattr(
        mod,
        "_residential_manager",
        lambda **kwargs: (SimpleNamespace(total_count=1), "test pool"),
    )

    class Server:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

    async def start_server(*args, **kwargs):
        return Server()

    class StopEvent:
        def set(self):
            return None

        async def wait(self):
            return None

    monkeypatch.setattr(mod.asyncio, "start_server", start_server)
    monkeypatch.setattr(mod.asyncio, "Event", StopEvent)
    monkeypatch.setattr(
        mod.asyncio,
        "get_running_loop",
        lambda: SimpleNamespace(add_signal_handler=lambda *args: None),
    )

    def discard_background(coro):
        coro.close()
        return None

    monkeypatch.setattr(mod.asyncio, "ensure_future", discard_background)

    monkeypatch.setenv("PROXY_FILTER_CONTROL_TOKEN", mod.CONTROL_TOKEN)
    asyncio.run(mod.main())
    assert mod.provider_budget_guard is not None
    return mod.provider_budget_guard, ledger, token, limit


def test_real_metered_read_refunds_short_socket_reads_without_double_charge(
    mod,
    monkeypatch,
    tmp_path,
):
    guard, ledger, token, _ = _initialize_real_metered_guard(mod, monkeypatch, tmp_path)

    class ShortReader:
        def __init__(self):
            self.chunks = [b"short-read", b""]

        async def read(self, size):
            chunk = self.chunks.pop(0)
            assert len(chunk) <= size
            return chunk

    reader = ShortReader()
    first = asyncio.run(guard.read_metered(reader, 65536))
    assert first == b"short-read"
    assert ledger.snapshot("logical-run")["spent_provider_bytes"] == len(first)

    # EOF is also a short read: its entire preclaim must be refunded.
    assert asyncio.run(guard.read_metered(reader, 65536)) == b""
    assert ledger.snapshot("logical-run")["spent_provider_bytes"] == len(first)

    # finish validates the provider report against already-claimed bytes; it
    # must not add the same traffic a second time.
    assert ledger.finish(
        "logical-run", token, reported_provider_bytes=len(first)
    ) == len(first)
    assert ledger.snapshot("logical-run")["spent_provider_bytes"] == len(first)


def test_pump_forwards_only_the_atomic_final_provider_chunk(
    mod,
    monkeypatch,
    tmp_path,
):
    guard, ledger, _, limit = _initialize_real_metered_guard(mod, monkeypatch, tmp_path)

    class Reader:
        def __init__(self):
            self.payload = b"x" * (limit + 23)

        async def read(self, size):
            chunk, self.payload = self.payload[:size], self.payload[size:]
            return chunk

    class Writer:
        def __init__(self):
            self.writes = []
            self.closed = False

        def write(self, chunk):
            self.writes.append(chunk)

        async def drain(self):
            return None

        def close(self):
            self.closed = True

    writer = Writer()
    counter = defaultdict(int)
    asyncio.run(
        mod._pump(
            Reader(),
            writer,
            "www.sofascore.com",
            counter,
            guard,
        )
    )

    # The second read is refused before bytes move. _pump must not call
    # consume after a precharged read and cannot forward the 23-byte tail.
    assert sum(map(len, writer.writes)) == limit
    assert counter["www.sofascore.com"] == limit
    assert ledger.snapshot("logical-run")["spent_provider_bytes"] == limit
    assert writer.closed is True


# --- _pick_upstream / _acquire_upstream (idle-refresh rotation) ---------------


class _FakeProxy:
    def __init__(self, url):
        self.url = url


class _FakeManager:
    """Stand-in for ProxyManager: hands out a different proxy on each get_proxy()."""

    def __init__(self, urls):
        self._urls = list(urls)
        self.calls = 0

    def get_proxy(self):
        url = self._urls[self.calls % len(self._urls)]
        self.calls += 1
        return _FakeProxy(url)

    @property
    def total_count(self):
        return len(self._urls)


def test_pick_upstream_parses_creds_from_url(mod):
    # Arrange
    mgr = _FakeManager(["http://user:pass@pool.proxys.io:10000"])
    # Act
    host, port, user, pw = mod._pick_upstream(mgr)
    # Assert
    assert (host, port, user, pw) == ("pool.proxys.io", 10000, "user", "pass")


def test_acquire_upstream_draws_fresh_exit_when_idle(mod):
    # Arrange — pool of two exits, no tunnel open
    mgr = _FakeManager(
        ["http://u:p@pool.proxys.io:10000", "http://u:p@pool.proxys.io:10001"]
    )
    mod._current_up, mod._active = None, 0
    # Act / Assert — idle → draw the first exit
    assert mod._acquire_upstream(mgr)[1] == 10000
    assert mgr.calls == 1


def test_acquire_upstream_reuses_exit_while_a_tunnel_is_open(mod):
    # Arrange — the page's tunnel is open on the first exit (_active == 1)
    mgr = _FakeManager(
        ["http://u:p@pool.proxys.io:10000", "http://u:p@pool.proxys.io:10001"]
    )
    mod._current_up, mod._active = None, 0
    first = mod._acquire_upstream(mgr)  # mgr.calls -> 1
    mod._active = 1  # that tunnel stays open
    # Act — a sibling CONNECT in the SAME CF session asks for an upstream
    second = mod._acquire_upstream(mgr)
    # Assert — same exit IP (page + Turnstile on one IP = CF-safe), no new draw
    assert second == first
    assert mgr.calls == 1


def test_acquire_upstream_refreshes_for_next_session_once_idle(mod):
    # Arrange — session 1 ran and every tunnel closed (back to idle)
    mgr = _FakeManager(
        ["http://u:p@pool.proxys.io:10000", "http://u:p@pool.proxys.io:10001"]
    )
    mod._current_up, mod._active = None, 0
    mod._acquire_upstream(mgr)  # session 1 -> 10000, mgr.calls -> 1
    mod._active = 0  # all tunnels closed
    # Act — the next FlareSolverr session opens its first tunnel
    nxt = mod._acquire_upstream(mgr)
    # Assert — a fresh exit is drawn for the new session (#652 idle-refresh)
    assert nxt[1] == 10001
    assert mgr.calls == 2


# --- explicit sticky leases (legacy, credential-less callers) -----------------


def test_create_lease_pins_one_upstream_and_has_hard_limits(mod):
    mgr = _FakeManager(
        ["http://u:p@pool.proxys.io:10000", "http://u:p@pool.proxys.io:10001"]
    )
    mod.LEASES.clear()
    mod.LEASE_TOKENS.clear()
    mod._daily_day = ""
    mod._daily_up_bytes = mod._daily_down_bytes = 0

    lease = mod._create_lease(mgr, max_bytes=4096, ttl_seconds=30)

    assert lease.upstream[1] == 10000
    assert lease.max_bytes == 4096
    assert lease.expires_at > lease.created_at
    assert mod.LEASES[lease.lease_id] is lease
    assert mod.LEASE_TOKENS[lease.token] == lease.lease_id
    # Re-reading a lease never asks the pool for a different exit.
    assert lease.upstream[1] == 10000
    assert mgr.calls == 1


def test_proxy_basic_auth_resolves_only_the_matching_lease(mod):
    mgr = _FakeManager(["http://u:p@pool.proxys.io:10000"])
    mod.LEASES.clear()
    mod.LEASE_TOKENS.clear()
    mod._daily_day = ""
    mod._daily_up_bytes = mod._daily_down_bytes = 0
    lease = mod._create_lease(mgr, max_bytes=4096, ttl_seconds=30)
    encoded = base64.b64encode(f"lease:{lease.token}".encode()).decode()

    assert mod._lease_from_proxy_authorization(f"Basic {encoded}") is lease
    assert mod._lease_from_proxy_authorization("Basic bm9wZTpub3Bl") is None
    assert mod._lease_from_proxy_authorization(None) is None


def test_lease_accounting_is_exact_and_budget_is_fail_closed(mod):
    mgr = _FakeManager(["http://u:p@pool.proxys.io:10000"])
    mod.LEASES.clear()
    mod.LEASE_TOKENS.clear()
    mod.up_bytes = defaultdict(int)
    mod.down_bytes = defaultdict(int)
    mod._daily_day = ""
    mod._daily_up_bytes = mod._daily_down_bytes = 0
    lease = mod._create_lease(mgr, max_bytes=1000, ttl_seconds=30)

    mod._account_lease_bytes(lease, "www.whoscored.com", "up", 125)
    mod._account_lease_bytes(lease, "www.whoscored.com", "down", 875)

    assert lease.report()["up_bytes"] == 125
    assert lease.report()["down_bytes"] == 875
    assert lease.report()["total_bytes"] == 1000
    assert lease.report()["hosts"]["www.whoscored.com"] == {
        "up_bytes": 125,
        "down_bytes": 875,
    }
    assert lease.budget_exceeded is True
    assert mod._lease_remaining(lease) == 0


def test_closed_or_expired_lease_cannot_open_another_tunnel(mod):
    mgr = _FakeManager(["http://u:p@pool.proxys.io:10000"])
    mod.LEASES.clear()
    mod.LEASE_TOKENS.clear()
    mod._daily_day = ""
    mod._daily_up_bytes = mod._daily_down_bytes = 0
    lease = mod._create_lease(mgr, max_bytes=4096, ttl_seconds=30)

    lease.closed = True
    assert lease.usable is False
    assert mod._lease_remaining(lease) == 0
    lease.closed = False
    lease.expires_at = time.time() - 1
    assert lease.usable is False


def test_only_one_paid_lease_can_be_active(mod):
    mgr = _FakeManager(
        ["http://u:p@pool.proxys.io:10000", "http://u:p@pool.proxys.io:10001"]
    )
    # The shipped default is now a configurable pool of parallel leases (with
    # per-source serialization); pinning it back to one proves the global
    # concurrency ceiling is still enforced and still fails closed.
    mod.MAX_ACTIVE_LEASES = 1
    first = mod._create_lease(mgr, max_bytes=1000, ttl_seconds=30)

    with pytest.raises(RuntimeError, match="concurrency"):
        mod._create_lease(mgr, max_bytes=1000, ttl_seconds=30)

    first.closed = True
    second = mod._create_lease(mgr, max_bytes=1000, ttl_seconds=30)
    assert second.upstream[1] == 10001


def test_control_plane_paid_lease_requires_airflow_identity(mod):
    mgr = _FakeManager(["http://u:p@pool.proxys.io:10000"])

    with pytest.raises(ValueError, match="dag_id, run_id, task_id"):
        mod._create_lease(
            mgr,
            max_bytes=1000,
            ttl_seconds=30,
            metadata={"canonical_url": "https://www.whoscored.com/x"},
            require_context=True,
        )


def test_canonical_paid_url_keeps_and_sorts_full_query(mod):
    assert (
        mod._canonical_url(
            "HTTPS://WWW.WHOSCORED.COM/Matches/1/Live?z=2&a=&a=1#ignored"
        )
        == "https://www.whoscored.com/Matches/1/Live?a=&a=1&z=2"
    )


def test_dagrun_and_canonical_url_budgets_are_shared_across_leases(mod):
    mgr = _FakeManager(["http://u:p@pool.proxys.io:10000"])
    mod.DAGRUN_BUDGET_BYTES = 1000
    mod.URL_BUDGET_BYTES = 600
    metadata = {
        "dag_id": "dag",
        "run_id": "run",
        "task_id": "task-a",
        "canonical_url": "https://www.whoscored.com/Matches/1/Live?x=1",
    }
    first = mod._create_lease(mgr, max_bytes=1000, ttl_seconds=30, metadata=metadata)
    assert first.max_bytes == 600
    mod._account_lease_bytes(first, "www.whoscored.com", "down", 600)
    first.closed = True

    with pytest.raises(RuntimeError, match="budget exhausted"):
        mod._create_lease(mgr, max_bytes=1000, ttl_seconds=30, metadata=metadata)

    second = mod._create_lease(
        mgr,
        max_bytes=1000,
        ttl_seconds=30,
        metadata={
            **metadata,
            "task_id": "task-b",
            "canonical_url": "https://www.whoscored.com/Matches/2/Live",
        },
    )
    assert second.max_bytes == 400


@pytest.mark.parametrize(
    "dag_id",
    [
        "dag_ingest_transfermarkt",
        "dag_discover_transfermarkt_registry",
    ],
)
def test_transfermarkt_dagruns_require_an_explicit_separate_cap(mod, dag_id):
    mgr = _FakeManager(["http://u:p@pool.proxys.io:10000"])
    mod.URL_BUDGET_BYTES = 24 * 1024 * 1024
    metadata = {
        "dag_id": dag_id,
        "run_id": "run",
        "task_id": "task",
        "canonical_url": "https://www.transfermarkt.com/x",
    }

    with pytest.raises(RuntimeError, match="source-scoped authorization"):
        mod._create_lease(
            mgr,
            max_bytes=15_728_640,
            ttl_seconds=3600,
            metadata=metadata,
        )

    mod.TRANSFERMARKT_DAGRUN_BUDGET_BYTES = 15_728_640
    lease = mod._create_lease(
        mgr,
        max_bytes=15_728_640,
        ttl_seconds=3600,
        metadata=metadata,
    )

    assert mod.DAGRUN_BUDGET_BYTES == 8_000_000
    assert mod._dagrun_budget_bytes(dag_id) == 15_728_640
    assert lease.max_bytes == 15_728_640
    assert lease.report()["dagrun_budget_bytes"] == 15_728_640


def test_transfermarkt_backfill_is_closed_separate_source_and_budget_namespace(mod):
    assert mod._source_for_dag("dag_ingest_transfermarkt_referees") == "transfermarkt"
    assert mod._source_for_dag("dag_backfill_transfermarkt_referees") == (
        "transfermarkt_backfill"
    )
    production_mgr = _FakeManager(["http://u:p@production.invalid:10000"])
    backfill_mgr = _FakeManager(["http://u:p@backfill.invalid:10000"])
    metadata = {
        "dag_id": "dag_backfill_transfermarkt",
        "run_id": "scheduled__history",
        "task_id": "capture_scope",
        "canonical_url": "https://www.transfermarkt.com/history",
    }
    mod.URL_BUDGET_BYTES = 24 * 1024 * 1024

    assert mod._source_for_dag("dag_backfill_transfermarkt") == (
        "transfermarkt_backfill"
    )
    assert mod._source_for_dag("dag_backfill_transfermarkt_typo") == ""
    with pytest.raises(RuntimeError, match="dedicated upstream pool"):
        mod._create_lease(
            production_mgr,
            max_bytes=1000,
            ttl_seconds=30,
            metadata=metadata,
            require_context=True,
        )
    assert production_mgr.calls == 0

    mod.TRANSFERMARKT_BACKFILL_PROXY_MANAGER = backfill_mgr
    with pytest.raises(RuntimeError, match="backfill authorization"):
        mod._create_lease(
            production_mgr,
            max_bytes=1000,
            ttl_seconds=30,
            metadata=metadata,
            require_context=True,
        )
    mod.TRANSFERMARKT_BACKFILL_DAGRUN_BUDGET_BYTES = 10_000
    lease = mod._create_lease(
        production_mgr,
        max_bytes=1000,
        ttl_seconds=30,
        metadata=metadata,
        require_context=True,
    )

    assert production_mgr.calls == 0
    assert backfill_mgr.calls == 1
    assert lease.source == "transfermarkt_backfill"
    assert lease.report()["traffic_class"] == "transfermarkt_backfill"
    assert lease.report()["budget_namespace"] == ("transfermarkt_backfill_dagrun")


def test_transfermarkt_backfill_neither_spends_day_cap_nor_blocks_production(mod):
    production_mgr = _FakeManager(["http://u:p@production.invalid:10000"])
    backfill_mgr = _FakeManager(["http://u:p@backfill.invalid:10000"])
    mod.TRANSFERMARKT_BACKFILL_PROXY_MANAGER = backfill_mgr
    mod.TRANSFERMARKT_BACKFILL_DAGRUN_BUDGET_BYTES = 10_000
    mod.TRANSFERMARKT_DAGRUN_BUDGET_BYTES = 10_000
    mod.URL_BUDGET_BYTES = 10_000
    mod.MAX_ACTIVE_LEASES = 1
    mod.DAILY_BUDGET_BYTES = 1000
    mod._daily_day = mod._utc_day()
    mod._daily_up_bytes = 400
    mod._daily_down_bytes = 500

    backfill = mod._create_lease(
        production_mgr,
        max_bytes=1000,
        ttl_seconds=30,
        metadata={
            "dag_id": "dag_backfill_transfermarkt",
            "run_id": "scheduled__history",
            "task_id": "capture_scope",
            "canonical_url": "https://www.transfermarkt.com/history",
        },
        require_context=True,
    )
    mod._account_lease_bytes(backfill, "www.transfermarkt.com", "down", 700)
    assert mod._daily_total_bytes() == 900

    # MAX_ACTIVE_LEASES=1 applies only to production namespaces.  An active
    # dedicated backfill lease therefore cannot consume production's slot.
    production = mod._create_lease(
        production_mgr,
        max_bytes=100,
        ttl_seconds=30,
        metadata={
            "dag_id": "dag_ingest_transfermarkt",
            "run_id": "scheduled__daily",
            "task_id": "capture_scope",
            "canonical_url": "https://www.transfermarkt.com/current",
        },
        require_context=True,
    )
    assert production.source == "transfermarkt"


def test_transfermarkt_backfill_ledger_restores_run_but_not_production_day(mod):
    production_mgr = _FakeManager(["http://u:p@production.invalid:10000"])
    mod.TRANSFERMARKT_BACKFILL_PROXY_MANAGER = _FakeManager(
        ["http://u:p@backfill.invalid:10000"]
    )
    mod.TRANSFERMARKT_BACKFILL_DAGRUN_BUDGET_BYTES = 10_000
    mod.URL_BUDGET_BYTES = 10_000
    lease = mod._create_lease(
        production_mgr,
        max_bytes=1000,
        ttl_seconds=30,
        metadata={
            "dag_id": "dag_backfill_transfermarkt",
            "run_id": "scheduled__history",
            "task_id": "capture_scope",
            "canonical_url": "https://www.transfermarkt.com/history",
        },
        require_context=True,
    )
    mod._account_lease_bytes(lease, "www.transfermarkt.com", "down", 700)
    mod._run_down_bytes.clear()
    mod._url_down_bytes.clear()
    mod._daily_day = ""
    mod._daily_up_bytes = mod._daily_down_bytes = 0

    assert mod._restore_budget_ledger(mod.LEDGER_PATH, restore_daily=True) == 1
    assert mod._run_total_bytes("dag_backfill_transfermarkt/scheduled__history") == 700
    assert mod._daily_total_bytes() == 0


def test_transfermarkt_request_permits_are_no_burst_and_production_first(mod):
    tokens = iter(["a" * 32, "b" * 32, "c" * 32])
    controller = mod.TransfermarktRequestPermitController(
        requests_per_minute=12,
        token_factory=lambda: next(tokens),
    )

    first = controller.request(
        traffic_class="transfermarkt_backfill",
        dag_id="dag_backfill_transfermarkt",
        run_id="history",
        request_id="backfill-1",
        now=0.0,
    )
    waiting_backfill = controller.request(
        traffic_class="transfermarkt_backfill",
        dag_id="dag_backfill_transfermarkt",
        run_id="history",
        request_id="backfill-2",
        now=1.0,
    )
    waiting_production = controller.request(
        traffic_class="transfermarkt",
        dag_id="dag_ingest_transfermarkt",
        run_id="daily",
        request_id="production-1",
        now=2.0,
    )
    assert first.granted is True
    assert waiting_backfill.granted is False
    assert waiting_production.granted is False

    # Polling the older backfill ticket at the next slot grants the queued
    # production ticket first; backfill reserves no future slot.
    still_waiting = controller.request(
        traffic_class="transfermarkt_backfill",
        dag_id="dag_backfill_transfermarkt",
        run_id="history",
        request_id="backfill-2",
        now=5.0,
    )
    production = controller.request(
        traffic_class="transfermarkt",
        dag_id="dag_ingest_transfermarkt",
        run_id="daily",
        request_id="production-1",
        now=5.0,
    )
    backfill = controller.request(
        traffic_class="transfermarkt_backfill",
        dag_id="dag_backfill_transfermarkt",
        run_id="history",
        request_id="backfill-2",
        now=10.0,
    )

    assert still_waiting.granted is False
    assert production.granted is True
    assert production.granted_at == 5.0
    assert backfill.granted is True
    assert backfill.granted_at == 10.0
    assert controller.interval_seconds == 5.0


def test_transfermarkt_request_permit_is_bound_and_consumed_exactly_once(mod):
    controller = mod.TransfermarktRequestPermitController(
        requests_per_minute=12,
        token_factory=lambda: "permit-secret-" + "x" * 32,
    )
    binding = {
        "traffic_class": "transfermarkt_backfill",
        "dag_id": "dag_backfill_transfermarkt",
        "run_id": "history-run",
        "request_id": "scope-1-attempt-1",
    }
    permit = controller.request(**binding, now=100.0)
    assert permit.granted is True
    assert permit.permit_token is not None

    with pytest.raises(mod.TransfermarktPermitError, match="binding"):
        controller.consume(
            **{**binding, "run_id": "another-run"},
            permit_id=permit.permit_id,
            permit_token=permit.permit_token,
            now=101.0,
        )
    with pytest.raises(mod.TransfermarktPermitError, match="binding"):
        controller.consume(
            **binding,
            permit_id=permit.permit_id,
            permit_token="wrong-" + "z" * 32,
            now=101.0,
        )

    assert (
        controller.consume(
            **binding,
            permit_id=permit.permit_id,
            permit_token=permit.permit_token,
            now=101.0,
        )
        == 101.0
    )
    with pytest.raises(mod.TransfermarktPermitConsumed):
        controller.consume(
            **binding,
            permit_id=permit.permit_id,
            permit_token=permit.permit_token,
            now=102.0,
        )
    with pytest.raises(mod.TransfermarktPermitConsumed):
        controller.request(**binding, now=102.0)


def test_transfermarkt_request_permit_pending_and_granted_ttls_are_bounded(mod):
    tokens = iter(["a" * 32, "b" * 32, "c" * 32])
    controller = mod.TransfermarktRequestPermitController(
        requests_per_minute=12,
        token_factory=lambda: next(tokens),
    )
    controller.request(
        traffic_class="transfermarkt",
        dag_id="dag_ingest_transfermarkt",
        run_id="daily",
        request_id="production",
        now=0.0,
    )
    pending = controller.request(
        traffic_class="transfermarkt_backfill",
        dag_id="dag_backfill_transfermarkt",
        run_id="history",
        request_id="pending",
        now=1.0,
    )
    replacement = controller.request(
        traffic_class="transfermarkt_backfill",
        dag_id="dag_backfill_transfermarkt",
        run_id="history",
        request_id="pending",
        now=91.0,
    )
    assert pending.granted is False
    assert replacement.granted is True
    assert replacement.permit_id != pending.permit_id

    with pytest.raises(mod.TransfermarktPermitExpired):
        controller.consume(
            traffic_class="transfermarkt_backfill",
            dag_id="dag_backfill_transfermarkt",
            run_id="history",
            request_id="pending",
            permit_id=replacement.permit_id,
            permit_token=replacement.permit_token,
            now=121.0,
        )


@pytest.mark.parametrize("jitter_poll_at", [60.0, 66.0])
def test_daily_priority_cannot_expire_a_waiting_backfill_permit(
    mod,
    jitter_poll_at,
):
    controller = mod.TransfermarktRequestPermitController(
        requests_per_minute=12,
        token_factory=lambda: "z" * 32,
    )
    assert (
        controller.BACKFILL_MAX_QUEUE_SECONDS
        < TRANSFERMARKT_REQUEST_PERMIT_MAX_WAIT_SECONDS
        < controller.PENDING_TTL_SECONDS
    )
    assert controller.BACKFILL_MAX_QUEUE_SECONDS == 55
    assert TRANSFERMARKT_REQUEST_PERMIT_MAX_WAIT_SECONDS == 65.0
    assert controller.PENDING_TTL_SECONDS == 90
    controller.request(
        traffic_class="transfermarkt",
        dag_id="dag_ingest_transfermarkt",
        run_id="daily",
        request_id="production-0",
        now=0.0,
    )
    pending = controller.request(
        traffic_class="transfermarkt_backfill",
        dag_id="dag_backfill_transfermarkt",
        run_id="history",
        request_id="history-1",
        now=1.0,
    )
    assert pending.granted is False

    for timestamp in range(5, 55, 5):
        granted = controller.request(
            traffic_class="transfermarkt",
            dag_id="dag_ingest_transfermarkt",
            run_id="daily",
            request_id=f"production-{timestamp}",
            now=float(timestamp),
        )
        assert granted.granted is True

    production = controller.request(
        traffic_class="transfermarkt",
        dag_id="dag_ingest_transfermarkt",
        run_id="daily",
        request_id=f"production-{jitter_poll_at:g}",
        now=jitter_poll_at,
    )
    backfill = controller.request(
        traffic_class="transfermarkt_backfill",
        dag_id="dag_backfill_transfermarkt",
        run_id="history",
        request_id="history-1",
        now=jitter_poll_at,
    )
    assert production.granted is False
    assert backfill.granted is True


def test_transfermarkt_request_limiter_restores_durable_last_grant(mod, tmp_path):
    state = tmp_path / "transfermarkt-permits.json"
    first = mod.TransfermarktRequestPermitController(
        requests_per_minute=12,
        token_factory=lambda: "a" * 32,
        state_path=str(state),
        clock=lambda: 95.0,
    )
    assert json.loads(state.read_text())["last_granted_at_epoch"] == 95.0
    granted = first.request(
        traffic_class="transfermarkt",
        dag_id="dag_ingest_transfermarkt",
        run_id="daily",
        request_id="request-1",
        now=100.0,
    )
    assert granted.granted is True
    assert state.stat().st_mode & 0o777 == 0o600

    restarted = mod.TransfermarktRequestPermitController(
        requests_per_minute=12,
        token_factory=lambda: "b" * 32,
        state_path=str(state),
    )
    pending = restarted.request(
        traffic_class="transfermarkt_backfill",
        dag_id="dag_backfill_transfermarkt",
        run_id="history",
        request_id="request-2",
        now=104.0,
    )
    resumed = restarted.request(
        traffic_class="transfermarkt_backfill",
        dag_id="dag_backfill_transfermarkt",
        run_id="history",
        request_id="request-2",
        now=105.0,
    )
    assert pending.granted is False
    assert pending.retry_after_seconds == 1.0
    assert resumed.granted is True
    assert json.loads(state.read_text()) == {
        "schema_version": 1,
        "last_granted_at_epoch": 105.0,
    }


def test_transfermarkt_request_limiter_rejects_corrupt_durable_state(mod, tmp_path):
    state = tmp_path / "transfermarkt-permits.json"
    state.write_text("{}")
    state.chmod(0o600)
    with pytest.raises(RuntimeError, match="corrupt"):
        mod.TransfermarktRequestPermitController(state_path=str(state))


def test_active_backfill_control_token_must_be_distinct_from_live_tokens(mod):
    distinct = {
        "shared_token": "s" * 32,
        "production_token": "p" * 32,
        "backfill_token": "b" * 32,
        "production_cap_bytes": 1,
        "backfill_cap_bytes": 1,
    }
    mod._validate_transfermarkt_control_token_separation(**distinct)

    # Preserve the deployed production/shared credential during rollout.
    mod._validate_transfermarkt_control_token_separation(
        **{**distinct, "production_token": distinct["shared_token"]}
    )
    with pytest.raises(ValueError, match="must be distinct"):
        mod._validate_transfermarkt_control_token_separation(
            **{**distinct, "backfill_token": distinct["shared_token"]}
        )
    with pytest.raises(ValueError, match="must be distinct"):
        mod._validate_transfermarkt_control_token_separation(
            **{**distinct, "backfill_token": distinct["production_token"]}
        )

    # Disabled source credentials do not activate an otherwise irrelevant
    # equality check.
    mod._validate_transfermarkt_control_token_separation(
        **{
            **distinct,
            "production_token": distinct["shared_token"],
            "production_cap_bytes": 0,
        }
    )


@pytest.mark.parametrize(
    ("source", "namespace"),
    [
        ("transfermarkt", "transfermarkt_production_utc_day"),
        ("transfermarkt_backfill", "transfermarkt_backfill_dagrun"),
        ("sofascore", "sofascore_signed_allocation"),
        ("fbref", "fbref_service_utc_day"),
        ("", "shared_proxy_utc_day"),
    ],
)
def test_budget_namespace_describes_the_real_source_authority(mod, source, namespace):
    assert mod._budget_namespace_for_source(source) == namespace


def test_paid_lease_rejects_ttl_above_configured_hour(mod):
    mgr = _FakeManager(["http://u:p@pool.proxys.io:10000"])

    lease = mod._create_lease(mgr, max_bytes=1000, ttl_seconds=3600)
    assert lease.expires_at > time.time() + 3500
    lease.closed = True

    with pytest.raises(ValueError, match="ttl_seconds must be in 1..3600"):
        mod._create_lease(mgr, max_bytes=1000, ttl_seconds=3601)


def test_durable_byte_ledger_restores_shared_run_and_url_usage(mod):
    mgr = _FakeManager(["http://u:p@pool.proxys.io:10000"])
    metadata = {
        "dag_id": "dag",
        "run_id": "run",
        "task_id": "task",
        "canonical_url": "https://www.whoscored.com/Matches/1/Live",
    }
    lease = mod._create_lease(mgr, max_bytes=1000, ttl_seconds=30, metadata=metadata)
    mod._account_lease_bytes(lease, "www.whoscored.com", "up", 125)
    mod._account_lease_bytes(lease, "www.whoscored.com", "down", 375)

    mod._run_up_bytes.clear()
    mod._run_down_bytes.clear()
    mod._url_up_bytes.clear()
    mod._url_down_bytes.clear()
    restored = mod._restore_budget_ledger(mod.LEDGER_PATH, restore_daily=False)

    assert restored == 2
    assert mod._run_total_bytes("dag/run") == 500
    assert (
        mod._url_total_bytes("dag/run", "https://www.whoscored.com/Matches/1/Live")
        == 500
    )


def test_corrupt_paid_byte_ledger_fails_closed_on_restore(mod):
    Path(mod.LEDGER_PATH).write_text("{broken\n")

    with pytest.raises(RuntimeError, match="line 1"):
        mod._restore_budget_ledger(mod.LEDGER_PATH, restore_daily=False)


def test_oversized_paid_byte_ledger_event_fails_closed_on_restore(mod):
    mod.MAX_LEDGER_EVENT_BYTES = 32
    Path(mod.LEDGER_PATH).write_bytes(b'{"value":"' + b"x" * 80)

    with pytest.raises(RuntimeError, match="line 1"):
        mod._restore_budget_ledger(mod.LEDGER_PATH, restore_daily=False)


# --- authenticated production leases -----------------------------------------


def _sofascore_context(**values):
    budget = int(values.pop("budget", 4096))
    artifact_id = str(values.pop("artifact_id", "a" * 64))
    context = {
        "source": "sofascore",
        "dag_id": "dag_ingest_sofascore",
        "run_id": "scheduled__2026-07-11::season",
        "task_id": "capture_match_batch_00000",
        "canonical_url": "https://www.sofascore.com/",
        "scope": "match",
        "capture_scope": "competition-season",
        "entity": "17/76986",
    }
    context.update(values)
    phase = context["run_id"].rsplit("::", 1)[-1]
    allocation_scope = (
        "season" if phase in {"season", "season_fields"}
        else "player" if phase == "players" else "match"
    )
    workload_class = (
        "season_test_shape"
        if phase in {"season", "season_fields"}
        else PLAYER_WORKLOAD_CLASS
        if phase == "players"
        else MATCH_WORKLOAD_CLASS
    )
    identity = (
        f"{context['dag_id']}\0{context['run_id']}\0{context['task_id']}\0{budget}"
    )
    allocation = WorkloadAllocation(
        allocation_id="alloc-" + hashlib.sha256(identity.encode()).hexdigest()[:32],
        task_id=context["task_id"],
        scope=allocation_scope,
        workload_class=workload_class,
        batch_index=0,
        units=("1",),
        budget_bytes=budget,
    )
    plan = _signed_plan(
        artifact_id=artifact_id,
        dag_id=context["dag_id"],
        run_id=context["run_id"],
        player_universe_ids=(("1",) if phase == "players" else ()),
        allocations=(allocation,),
        control_token="c" * 32,
    )
    context.update(
        scope=allocation_scope,
        workload_plan=plan.to_dict(),
        allocation_id=allocation.allocation_id,
        allocation=allocation.to_dict(),
        attempt_id="1",
    )
    return context


def _sofascore_canary_context(**values):
    context = {
        "source": "sofascore_canary",
        "dag_id": "dag_canary_sofascore_proxy",
        "run_id": "manual__cold-canary-01",
        "task_id": "capture_fixed_cohort",
        "canonical_url": "https://www.sofascore.com/",
        "scope": "25_matches_50_players",
        "entity": "cold",
    }
    context.update(values)
    return context


def test_sofascore_lease_is_disabled_without_verified_canary_budget(mod):
    mgr = _FakeManager(["http://provider-user:provider-pass@pool.invalid:10000"])
    mod.SOFASCORE_DAGRUN_BUDGET_BYTES = 0

    with pytest.raises(RuntimeError, match="verified canary required"):
        mod._create_lease(
            mgr,
            max_bytes=4096,
            ttl_seconds=30,
            metadata=_sofascore_context(),
            require_context=True,
        )

    # Fail before selecting or opening any paid upstream.
    assert mgr.calls == 0


def test_production_rejects_missing_or_tampered_signed_plan_before_upstream(mod):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    mod.SOFASCORE_DAGRUN_BUDGET_BYTES = 4096
    missing = _sofascore_context()
    missing.pop("workload_plan")
    with pytest.raises(mod.WorkloadPlanError):
        mod._create_lease(
            mgr,
            max_bytes=4096,
            ttl_seconds=30,
            metadata=missing,
            require_context=True,
        )
    tampered = _sofascore_context()
    tampered["workload_plan"]["signature"] = "0" * 64
    with pytest.raises(mod.WorkloadPlanError):
        mod._create_lease(
            mgr,
            max_bytes=4096,
            ttl_seconds=30,
            metadata=tampered,
            require_context=True,
        )
    assert mgr.calls == 0


def test_signed_allocation_is_concurrent_safe_and_retry_uses_remaining(mod):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    mod.SOFASCORE_DAGRUN_BUDGET_BYTES = 1000
    context = _sofascore_context(budget=1000)
    first = mod._create_lease(
        mgr,
        max_bytes=1000,
        ttl_seconds=30,
        metadata=context,
        require_context=True,
    )
    with pytest.raises(RuntimeError, match="concurrency"):
        mod._create_lease(
            mgr,
            max_bytes=1000,
            ttl_seconds=30,
            metadata={**context, "attempt_id": "concurrent"},
            require_context=True,
        )
    boundary = mod._begin_endpoint_request(first, "event")
    mod._account_lease_bytes(first, "www.sofascore.com", "down", 125)
    mod._finish_endpoint_request(first, boundary)
    report = asyncio.run(
        mod._close_lease(
            first,
            completed=False,
            endpoint_request_provider_bytes={"event": [125]},
        )
    )
    assert report["plan_digest"] == context["workload_plan"]["plan_digest"]
    assert report["allocation_id"] == context["allocation_id"]
    assert report["endpoint_request_provider_bytes"] == {"event": [125]}
    retry = mod._create_lease(
        mgr,
        max_bytes=1000,
        ttl_seconds=30,
        metadata={**context, "attempt_id": "retry-2", "try_number": 2},
        require_context=True,
    )
    assert retry.max_bytes == 875
    assert mgr.calls == 2


def test_ttl_reaps_abandoned_claim_and_retry_needs_no_sidecar_restart(mod, monkeypatch):
    clock = [1_000.0]
    monkeypatch.setattr(mod, "_wall_time", lambda: clock[0])
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    mod.SOFASCORE_DAGRUN_BUDGET_BYTES = 1000
    context = _sofascore_context(budget=1000)
    first = mod._create_lease(
        mgr,
        max_bytes=1000,
        ttl_seconds=30,
        metadata=context,
        require_context=True,
    )

    clock[0] = 1_031.0
    retry = mod._create_lease(
        mgr,
        max_bytes=1000,
        ttl_seconds=30,
        metadata={**context, "attempt_id": "retry-after-ttl"},
        require_context=True,
    )

    assert first.expired is True
    assert first.closed is True
    assert first.allocation_finished is True
    assert first.close_recorded is True
    assert retry.max_bytes == 1000
    assert retry.allocation_claim.spent_provider_bytes == 0
    assert mgr.calls == 2
    wal = [
        json.loads(line)
        for line in Path(mod.SOFASCORE_ALLOCATION_WAL_PATH).read_text().splitlines()
    ]
    expired = [
        event
        for event in wal
        if event["event_type"] == "allocation_finished" and event.get("expired") is True
    ]
    assert len(expired) == 1
    assert expired[0]["lease_id"] == first.lease_id
    assert expired[0]["completed"] is False


def test_ttl_preserves_open_endpoint_bytes_and_retries_only_remainder(mod, monkeypatch):
    clock = [2_000.0]
    monkeypatch.setattr(mod, "_wall_time", lambda: clock[0])
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    mod.SOFASCORE_DAGRUN_BUDGET_BYTES = 1000
    context = _sofascore_context(budget=1000)
    first = mod._create_lease(
        mgr,
        max_bytes=1000,
        ttl_seconds=30,
        metadata=context,
        require_context=True,
    )
    mod._begin_endpoint_request(first, "lineups")
    mod._account_lease_bytes(first, "www.sofascore.com", "down", 125)

    clock[0] = 2_031.0
    retry = mod._create_lease(
        mgr,
        max_bytes=1000,
        ttl_seconds=30,
        metadata={**context, "attempt_id": "retry-open-endpoint-after-ttl"},
        require_context=True,
    )

    assert first.current_request_id == ""
    assert first.endpoint_request_provider_bytes == {"lineups": [125]}
    assert retry.max_bytes == 875
    assert retry.allocation_claim.spent_provider_bytes == 125
    assert mod._run_total_bytes(first.dagrun_key) == 125
    plan = mod.SignedDagRunPlan.from_dict(
        context["workload_plan"], control_token=mod.CONTROL_TOKEN
    )
    allocation = mod._allocation_ledger().snapshot(plan)["allocations"][
        context["allocation_id"]
    ]
    assert allocation["spent_provider_bytes"] == 125
    assert (
        allocation["active_claim"]["attempt_id_hash"]
        == hashlib.sha256(b"retry-open-endpoint-after-ttl").hexdigest()
    )
    assert allocation["lease_stats"][-1]["endpoint_request_provider_bytes"] == {
        "lineups": [125]
    }
    assert allocation["lease_stats"][-1]["completed"] is False
    parent = json.loads(Path(mod.SOFASCORE_PARENT_ENVELOPE_PATH).read_text())
    parent_run = next(iter(parent["runs"].values()))
    assert parent_run["spent_provider_bytes"] == 125


def test_ttl_with_active_provider_state_revokes_and_never_releases_claim(
    mod, monkeypatch
):
    clock = [3_000.0]
    monkeypatch.setattr(mod, "_wall_time", lambda: clock[0])
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    mod.SOFASCORE_DAGRUN_BUDGET_BYTES = 1000
    context = _sofascore_context(budget=1000)
    first = mod._create_lease(
        mgr,
        max_bytes=1000,
        ttl_seconds=30,
        metadata=context,
        require_context=True,
    )
    first.active_tunnels = 1
    first.reserved_bytes = 1
    clock[0] = 3_031.0

    with pytest.raises(RuntimeError, match="concurrency"):
        mod._create_lease(
            mgr,
            max_bytes=1000,
            ttl_seconds=30,
            metadata={**context, "attempt_id": "retry-before-drain"},
            require_context=True,
        )
    assert first.allocation_finished is False
    assert first.accounting_uncertain is True

    # Inside the reclaim grace the drained latch still refuses retries: the
    # client's own close path gets the first shot at a clean finish.
    first.active_tunnels = 0
    first.reserved_bytes = 0
    with pytest.raises(RuntimeError, match="active attempt"):
        mod._create_lease(
            mgr,
            max_bytes=1000,
            ttl_seconds=30,
            metadata={**context, "attempt_id": "retry-after-drain"},
            require_context=True,
        )
    assert first.allocation_finished is False

    # #1060: past the grace the reaper performs the restart-equivalent
    # recovery — the durable claim finishes with its eagerly charged bytes
    # (completed=False, no new allowance minted), the slot frees, and the
    # retry claims the allocation's remainder. The latch itself is permanent.
    clock[0] = 3_031.0 + mod.LATCHED_SLOT_RECLAIM_GRACE_SECONDS + 1
    retry = mod._create_lease(
        mgr,
        max_bytes=1000,
        ttl_seconds=30,
        metadata={**context, "attempt_id": "retry-after-grace"},
        require_context=True,
    )
    assert first.allocation_finished is True
    assert first.accounting_uncertain is True
    assert retry.lease_id != first.lease_id
    wal = mod._read_allocation_wal()
    assert wal[first.lease_id]["finished"] is True


def test_restart_recovers_endpoint_provenance_without_minting_bytes(mod):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    mod.SOFASCORE_DAGRUN_BUDGET_BYTES = 1000
    context = _sofascore_context(budget=1000)
    lease = mod._create_lease(
        mgr,
        max_bytes=1000,
        ttl_seconds=30,
        metadata=context,
        require_context=True,
    )
    mod._begin_endpoint_request(lease, "lineups")
    mod._account_lease_bytes(lease, "www.sofascore.com", "down", 100)
    # #1350: per-chunk bytes live in memory until the gateway's timed flush;
    # this scenario starts from a ledger that the timer already persisted.
    mod._allocation_ledger().flush()

    # Provider sockets vanish on process restart.  The private WAL retains the
    # claim token and active endpoint, while the allocation ledger retains bytes.
    mod.LEASES.clear()
    mod.LEASE_TOKENS.clear()
    mod.SOFASCORE_ALLOCATION_LEDGER = None
    mod._SOFASCORE_ALLOCATION_LEDGER_KEY = None
    assert mod._recover_allocation_wal() == 1

    plan = mod.SignedDagRunPlan.from_dict(
        context["workload_plan"], control_token=mod.CONTROL_TOKEN
    )
    snapshot = mod._allocation_ledger().snapshot(plan)
    allocation = snapshot["allocations"][context["allocation_id"]]
    assert allocation["active_claim"] is None
    assert allocation["spent_provider_bytes"] == 100
    assert allocation["lease_stats"][-1]["endpoint_request_provider_bytes"] == {
        "lineups": [100]
    }
    retry = mod._create_lease(
        mgr,
        max_bytes=1000,
        ttl_seconds=30,
        metadata={**context, "attempt_id": "retry-after-restart"},
        require_context=True,
    )
    assert retry.max_bytes == 900


def _dirty_sofascore_lease(module, *, endpoint_finished: bool):
    module.SOFASCORE_DAGRUN_BUDGET_BYTES = 1000
    context = _sofascore_context(budget=1000)
    lease = module._create_lease(
        _FakeManager(["http://u:p@pool.invalid:10000"]),
        max_bytes=1000,
        ttl_seconds=30,
        metadata=context,
        require_context=True,
    )
    request_id = module._begin_endpoint_request(lease, "lineups")
    module._account_lease_bytes(lease, "www.sofascore.com", "down", 100)
    if endpoint_finished:
        module._finish_endpoint_request(lease, request_id)
    return context


def _allocation_on_disk(module, context) -> dict:
    stored = json.loads(Path(module.SOFASCORE_ALLOCATION_LEDGER_PATH).read_text())
    (run,) = [
        run for run in stored["runs"].values() if run["run_id"] == context["run_id"]
    ]
    return run["allocations"][context["allocation_id"]]


def _parent_spent_on_disk(module) -> int:
    stored = json.loads(Path(module.SOFASCORE_PARENT_ENVELOPE_PATH).read_text())
    (run,) = stored["runs"].values()
    return int(run["spent_provider_bytes"])


def _hard_crash_and_boot(module) -> int:
    """Drop every in-memory ledger/lease, then run the boot restore path."""

    module.LEASES.clear()
    module.LEASE_TOKENS.clear()
    module.SOFASCORE_ALLOCATION_LEDGER = None
    module._SOFASCORE_ALLOCATION_LEDGER_KEY = None
    module.SOFASCORE_PARENT_ENVELOPE_LEDGER = None
    module._SOFASCORE_PARENT_ENVELOPE_LEDGER_PATH = ""
    for counters in (
        module._run_up_bytes,
        module._run_down_bytes,
        module._url_up_bytes,
        module._url_down_bytes,
    ):
        counters.clear()
    module._restore_budget_ledger(module.LEDGER_PATH, restore_daily=False)
    return module._recover_allocation_wal()


@pytest.mark.parametrize("endpoint_finished", [True, False])
def test_restart_replays_journal_ahead_of_unflushed_ledgers(
    shared_mod, caplog, endpoint_finished
):
    """#1350: journals are primary; an unflushed ledger no longer blocks boot
    and a crash does not hand the lost bytes back to the allocation/parent."""

    context = _dirty_sofascore_lease(shared_mod, endpoint_finished=endpoint_finished)
    assert shared_mod._allocation_ledger().dirty is True
    assert shared_mod._parent_envelope_ledger().dirty is True
    assert _allocation_on_disk(shared_mod, context)["spent_provider_bytes"] == 0
    assert _parent_spent_on_disk(shared_mod) == 0

    with caplog.at_level("WARNING", logger="filter_proxy"):
        assert _hard_crash_and_boot(shared_mod) == 1

    assert "allocation journal ahead of ledger by 100 bytes, replayed" in caplog.text
    assert "parent envelope journal ahead of ledger by 100 bytes" in caplog.text
    allocation = _allocation_on_disk(shared_mod, context)
    assert allocation["active_claim"] is None
    assert allocation["spent_provider_bytes"] == 100
    assert allocation["lease_stats"][-1]["endpoint_request_provider_bytes"] == {
        "lineups": [100]
    }
    assert _parent_spent_on_disk(shared_mod) == 100
    # A second boot is idempotent: nothing left to replay.
    caplog.clear()
    with caplog.at_level("WARNING", logger="filter_proxy"):
        assert _hard_crash_and_boot(shared_mod) == 0
    assert "ahead of ledger" not in caplog.text
    assert _allocation_on_disk(shared_mod, context)["spent_provider_bytes"] == 100
    assert _parent_spent_on_disk(shared_mod) == 100


def test_report_tick_flushes_dirty_ledgers_after_the_interval(
    shared_mod, monkeypatch
):
    context = _dirty_sofascore_lease(shared_mod, endpoint_finished=False)
    allocations = shared_mod._allocation_ledger()
    envelopes = shared_mod._parent_envelope_ledger()
    assert allocations.dirty and envelopes.dirty
    assert _allocation_on_disk(shared_mod, context)["spent_provider_bytes"] == 0
    assert _parent_spent_on_disk(shared_mod) == 0
    monkeypatch.setattr(shared_mod, "_reap_expired_leases", lambda: None)
    monkeypatch.setattr(shared_mod, "_dump", lambda *a, **k: None)

    async def tick_for(seconds: float) -> None:
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(
                shared_mod._periodic_dump("unused", interval=0.01), seconds
            )

    monkeypatch.setattr(shared_mod, "LEDGER_FLUSH_INTERVAL_SECONDS", 3600.0)
    asyncio.run(tick_for(0.05))
    assert allocations.dirty and envelopes.dirty, "flushed before the interval"

    monkeypatch.setattr(shared_mod, "LEDGER_FLUSH_INTERVAL_SECONDS", 0.0)
    asyncio.run(tick_for(0.05))
    assert not allocations.dirty and not envelopes.dirty
    assert _allocation_on_disk(shared_mod, context)["spent_provider_bytes"] == 100
    assert _parent_spent_on_disk(shared_mod) == 100


def test_gateway_shutdown_flushes_dirty_ledgers(shared_mod, monkeypatch, tmp_path):
    """#1350: SIGTERM leaves the ledgers on disk as current as memory."""

    args = SimpleNamespace(
        source_mode="shared-no-whoscored",
        listen="127.0.0.1:0",
        proxy_file=str(tmp_path / "unused-proxies.txt"),
        blocklist=None,
        out=str(tmp_path / "meter.json"),
        pidfile=str(tmp_path / "filter.pid"),
        sofascore_budget_artifact=str(SHIPPED_WORKLOAD_POLICY),
        dagrun_budget_bytes=8_000_000,
    )
    monkeypatch.setattr(
        shared_mod.argparse.ArgumentParser, "parse_args", lambda self: args
    )

    monkeypatch.setattr(
        shared_mod,
        "_residential_manager",
        lambda **kwargs: (SimpleNamespace(total_count=1), "test pool"),
    )
    policy_id = hashlib.sha256(SHIPPED_WORKLOAD_POLICY.read_bytes()).hexdigest()
    served: dict = {}

    class Server:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

    class StopEvent:
        def set(self):
            return None

        async def wait(self):
            # Traffic while the gateway runs; SIGTERM arrives before a tick.
            policy = shared_mod.load_static_workload_policy(SHIPPED_WORKLOAD_POLICY)
            budget = policy.classes[MATCH_WORKLOAD_CLASS].hard_task_bytes
            context = _sofascore_context(
                run_id="scheduled__2026-09-23::targets",
                budget=budget,
                artifact_id=policy_id,
            )
            lease = shared_mod._create_lease(
                _FakeManager(["http://u:p@pool.invalid:10000"]),
                max_bytes=budget,
                ttl_seconds=30,
                metadata=context,
                require_context=True,
            )
            shared_mod._begin_endpoint_request(lease, "lineups")
            shared_mod._account_lease_bytes(lease, "www.sofascore.com", "down", 100)
            assert shared_mod._allocation_ledger().dirty
            served["context"] = context

    async def start_server(*_args, **_kwargs):
        return Server()

    monkeypatch.setattr(shared_mod.asyncio, "start_server", start_server)
    monkeypatch.setattr(shared_mod.asyncio, "Event", StopEvent)
    monkeypatch.setattr(
        shared_mod.asyncio,
        "get_running_loop",
        lambda: SimpleNamespace(add_signal_handler=lambda *a: None),
    )
    monkeypatch.setattr(
        shared_mod.asyncio, "ensure_future", lambda coro: coro.close()
    )
    monkeypatch.setenv("PROXY_FILTER_CONTROL_TOKEN", shared_mod.CONTROL_TOKEN)
    monkeypatch.setenv("SOFASCORE_PROXY_BUDGET_ARTIFACT_ID", policy_id)

    asyncio.run(shared_mod.main())

    assert not shared_mod._allocation_ledger().dirty
    assert not shared_mod._parent_envelope_ledger().dirty
    allocation = _allocation_on_disk(shared_mod, served["context"])
    assert allocation["spent_provider_bytes"] == 100
    assert _parent_spent_on_disk(shared_mod) == 100


def test_parent_envelope_sums_three_phases_and_stops_before_crossing(mod):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    mod.SOFASCORE_DAGRUN_BUDGET_BYTES = 1000
    base = "scheduled__parent-envelope"
    season_context = _sofascore_context(run_id=f"{base}::season", budget=300)
    season = mod._create_lease(
        mgr,
        max_bytes=300,
        ttl_seconds=30,
        metadata=season_context,
        require_context=True,
    )
    season_boundary = mod._begin_endpoint_request(season, "schedule")
    mod._account_lease_bytes(season, "www.sofascore.com", "down", 300)
    mod._finish_endpoint_request(season, season_boundary)
    asyncio.run(
        mod._close_lease(
            season,
            completed=False,
            endpoint_request_provider_bytes={"schedule": [300]},
        )
    )

    target_context = _sofascore_context(run_id=f"{base}::targets", budget=400)
    target = mod._create_lease(
        mgr,
        max_bytes=400,
        ttl_seconds=30,
        metadata=target_context,
        require_context=True,
    )
    assert target.parent_run_cap_bytes == 700
    assert target.parent_run_spent_provider_bytes == 300
    target_boundary = mod._begin_endpoint_request(target, "event")
    mod._account_lease_bytes(target, "www.sofascore.com", "down", 400)
    mod._finish_endpoint_request(target, target_boundary)
    asyncio.run(
        mod._close_lease(
            target,
            completed=False,
            endpoint_request_provider_bytes={"event": [400]},
        )
    )

    player_context = _sofascore_context(run_id=f"{base}::players", budget=300)
    player = mod._create_lease(
        mgr,
        max_bytes=300,
        ttl_seconds=30,
        metadata=player_context,
        require_context=True,
    )
    assert player.parent_run_cap_bytes == 1000
    assert player.parent_run_spent_provider_bytes == 700
    player_boundary = mod._begin_endpoint_request(player, "player_profile")
    mod._account_lease_bytes(player, "www.sofascore.com", "down", 299)
    reserved = mod._reserve_lease_bytes(player, 10)
    assert reserved == 1
    mod._release_lease_reservation(player, reserved)
    with pytest.raises(mod.ParentEnvelopeBudgetExceeded):
        mod._account_lease_bytes(player, "www.sofascore.com", "down", 2)
    mod._finish_endpoint_request(player, player_boundary)
    asyncio.run(
        mod._close_lease(
            player,
            completed=False,
            endpoint_request_provider_bytes={"player_profile": [299]},
        )
    )

    retry = mod._create_lease(
        mgr,
        max_bytes=300,
        ttl_seconds=30,
        metadata={**player_context, "attempt_id": "retry"},
        require_context=True,
    )
    assert retry.max_bytes == 1
    assert retry.parent_run_cap_bytes == 1000
    assert retry.parent_run_spent_provider_bytes == 999
    asyncio.run(mod._close_lease(retry))

    changed_player = _sofascore_context(run_id=f"{base}::players", budget=301)
    with pytest.raises(mod.ParentEnvelopeError, match="immutable players plan"):
        mod._create_lease(
            mgr,
            max_bytes=301,
            ttl_seconds=30,
            metadata=changed_player,
            require_context=True,
        )
    assert mgr.calls == 4


def test_parent_envelope_accepts_season_fields(shared_mod):
    context = _sofascore_context(
        run_id="manual__season-fields::season_fields", budget=100
    )
    plan, _ = shared_mod._signed_allocation_from_request(context, max_bytes=100)

    envelope = shared_mod._parent_envelope_ledger().register(plan)

    assert envelope.phase == "season_fields"
    assert envelope.phase_cap_bytes == 100


@pytest.mark.parametrize("first,second", [("season", "season_fields"), ("season_fields", "season")])
def test_parent_envelope_sums_independent_season_phase_plans(shared_mod, first, second):
    base = "manual__independent-season-phases"
    for phase in (first, second):
        context = _sofascore_context(run_id=f"{base}::{phase}", budget=100)
        plan, _ = shared_mod._signed_allocation_from_request(context, max_bytes=100)
        envelope = shared_mod._parent_envelope_ledger().register(plan)

    assert envelope.parent_cap_bytes == 200
    assert envelope.parent_spent_provider_bytes == 0


def test_parent_envelope_rejects_mislabeled_season_fields(shared_mod):
    context = _sofascore_context(
        run_id="manual__bad-season-fields::season_fields", budget=100
    )
    original = context["allocation"]
    allocation = WorkloadAllocation(
        allocation_id=original["allocation_id"],
        task_id=original["task_id"],
        scope="match",
        workload_class=original["class"],
        batch_index=original["batch_index"],
        units=tuple(original["units"]),
        budget_bytes=original["budget"],
    )
    plan = _signed_plan(
        artifact_id="a" * 64,
        dag_id=context["dag_id"],
        run_id=context["run_id"],
        player_universe_ids=(),
        allocations=(allocation,),
        control_token="c" * 32,
    )

    with pytest.raises(shared_mod.ParentEnvelopeError, match="season/season_fields phase plan"):
        shared_mod._parent_envelope_ledger().register(plan)


def test_target_first_noop_season_is_allowed_but_late_season_cannot_expand(mod):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    mod.SOFASCORE_DAGRUN_BUDGET_BYTES = 500
    base = "manual__target-first"
    target_context = _sofascore_context(run_id=f"{base}::targets", budget=500)
    target = mod._create_lease(
        mgr,
        max_bytes=500,
        ttl_seconds=30,
        metadata=target_context,
        require_context=True,
    )
    assert target.parent_run_cap_bytes == 500
    asyncio.run(mod._close_lease(target))

    with pytest.raises(mod.ParentEnvelopeError, match="target-first"):
        mod._create_lease(
            mgr,
            max_bytes=100,
            ttl_seconds=30,
            metadata=_sofascore_context(run_id=f"{base}::season", budget=100),
            require_context=True,
        )
    assert mgr.calls == 1


def test_later_player_phase_cannot_be_followed_by_a_new_match_phase(mod):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    mod.SOFASCORE_DAGRUN_BUDGET_BYTES = 200
    base = "manual__player-first"
    player = mod._create_lease(
        mgr,
        max_bytes=100,
        ttl_seconds=30,
        metadata=_sofascore_context(
            run_id=f"{base}::players",
            budget=100,
        ),
        require_context=True,
    )
    asyncio.run(mod._close_lease(player))

    with pytest.raises(mod.ParentEnvelopeError, match="cannot expand"):
        mod._create_lease(
            mgr,
            max_bytes=100,
            ttl_seconds=30,
            metadata=_sofascore_context(
                run_id=f"{base}::targets",
                budget=100,
            ),
            require_context=True,
        )
    assert mgr.calls == 1


@pytest.mark.parametrize(
    "phase,bad_scope",
    [("season", "match"), ("targets", "player"), ("players", "match")],
)
def test_parent_envelope_rejects_mislabeled_phase_allocations(mod, phase, bad_scope):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    mod.SOFASCORE_DAGRUN_BUDGET_BYTES = 100
    context = _sofascore_context(
        run_id=f"manual__bad-phase-{phase}::{phase}", budget=100
    )
    original = context["allocation"]
    allocation = WorkloadAllocation(
        allocation_id=original["allocation_id"],
        task_id=original["task_id"],
        scope=bad_scope,
        workload_class=original["class"],
        batch_index=original["batch_index"],
        units=tuple(original["units"]),
        budget_bytes=original["budget"],
    )
    plan = _signed_plan(
        artifact_id="a" * 64,
        dag_id=context["dag_id"],
        run_id=context["run_id"],
        player_universe_ids=(("1",) if bad_scope == "player" else ()),
        allocations=(allocation,),
        control_token="c" * 32,
    )
    context.update(
        scope=bad_scope,
        workload_plan=plan.to_dict(),
        allocation=allocation.to_dict(),
    )
    with pytest.raises(mod.ParentEnvelopeError, match="phase plan"):
        mod._create_lease(
            mgr,
            max_bytes=100,
            ttl_seconds=30,
            metadata=context,
            require_context=True,
        )
    assert mgr.calls == 0


def test_sofascore_source_cannot_bypass_budget_with_another_dag_id(mod):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    mod.SOFASCORE_DAGRUN_BUDGET_BYTES = 4096

    with pytest.raises(ValueError, match="source does not match dag_id"):
        mod._create_lease(
            mgr,
            max_bytes=4096,
            ttl_seconds=30,
            metadata=_sofascore_context(dag_id="dag_ingest_fbref"),
            require_context=True,
        )

    assert mgr.calls == 0


def test_all_mens_backfill_dag_uses_the_signed_sofascore_lane():
    mod = _load_shared_module()
    assert mod._source_for_dag("dag_backfill_sofascore_all_mens") == "sofascore"
    mod.SOFASCORE_DAGRUN_BUDGET_BYTES = 1234
    assert mod._dagrun_budget_bytes("dag_backfill_sofascore_all_mens") == 1234


def test_static_policy_authorizes_production_and_its_absence_fails_closed(shared_mod):
    """#1245: the paid canary is gone; the shipped policy is the signer."""

    mgr = _FakeManager(
        [
            "http://u:p@pool.invalid:10000",
            "http://u:p@pool.invalid:10001",
        ]
    )
    shared_mod.SOFASCORE_DAGRUN_BUDGET_BYTES = 0
    shared_mod.SOFASCORE_BUDGET_ARTIFACT_ID = ""

    with pytest.raises(RuntimeError, match="static workload policy required"):
        shared_mod._create_lease(
            mgr,
            max_bytes=4096,
            ttl_seconds=30,
            metadata=_sofascore_context(),
            require_context=True,
        )

    policy = shared_mod.load_static_workload_policy(SHIPPED_WORKLOAD_POLICY)
    match_policy = policy.classes[MATCH_WORKLOAD_CLASS]
    assert match_policy.sample_count == 0
    shared_mod.SOFASCORE_DAGRUN_BUDGET_BYTES = match_policy.hard_task_bytes
    shared_mod.SOFASCORE_BUDGET_ARTIFACT_ID = policy.artifact_id
    production = shared_mod._create_lease(
        mgr,
        max_bytes=match_policy.hard_task_bytes,
        ttl_seconds=30,
        metadata=_sofascore_context(
            budget=match_policy.hard_task_bytes,
            artifact_id=policy.artifact_id,
        ),
        require_context=True,
    )
    assert production.source == "sofascore"
    assert production.report()["budget_artifact_id"] == policy.artifact_id


def test_gateway_main_boots_the_static_policy_and_then_issues_a_paid_lease(
    shared_mod, monkeypatch, tmp_path, caplog
):
    """#1245 criterion: no measured artifact anywhere on the boot path.

    Everything below runs the real ``main()`` of ``scripts/proxy_filter``:
    the CLI pin, the policy load and the listener bootstrap.  Only the
    socket, the proxy pool and the signal loop are stubbed.
    """

    policy_id = hashlib.sha256(SHIPPED_WORKLOAD_POLICY.read_bytes()).hexdigest()
    args = SimpleNamespace(
        source_mode="shared-no-whoscored",
        listen="127.0.0.1:0",
        proxy_file=str(tmp_path / "unused-proxies.txt"),
        blocklist=None,
        out=str(tmp_path / "meter.json"),
        pidfile=str(tmp_path / "filter.pid"),
        sofascore_budget_artifact=str(SHIPPED_WORKLOAD_POLICY),
        dagrun_budget_bytes=8_000_000,
    )
    monkeypatch.setattr(
        shared_mod.argparse.ArgumentParser, "parse_args", lambda self: args
    )

    monkeypatch.setattr(
        shared_mod,
        "_residential_manager",
        lambda **kwargs: (SimpleNamespace(total_count=1), "test pool"),
    )

    class Server:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

    class StopEvent:
        def set(self):
            return None

        async def wait(self):
            return None

    async def start_server(*_args, **_kwargs):
        return Server()

    monkeypatch.setattr(shared_mod.asyncio, "start_server", start_server)
    monkeypatch.setattr(shared_mod.asyncio, "Event", StopEvent)
    monkeypatch.setattr(
        shared_mod.asyncio,
        "get_running_loop",
        lambda: SimpleNamespace(add_signal_handler=lambda *a: None),
    )
    monkeypatch.setattr(
        shared_mod.asyncio, "ensure_future", lambda coro: coro.close()
    )
    monkeypatch.setenv("PROXY_FILTER_CONTROL_TOKEN", shared_mod.CONTROL_TOKEN)
    monkeypatch.setenv("SOFASCORE_PROXY_BUDGET_ARTIFACT_ID", policy_id)

    asyncio.run(shared_mod.main())

    # The gateway is up on a policy that carries no measurement evidence.
    assert shared_mod.SOFASCORE_BUDGET_ARTIFACT_ID == policy_id
    assert shared_mod.SOFASCORE_DAGRUN_BUDGET_BYTES >= 8_000_000
    health = shared_mod._service_health_report(SimpleNamespace(total_count=1))
    assert health["sofascore_paid_enabled"] is True
    assert health["sofascore_budget_artifact_id"] == policy_id
    assert not [key for key in health if key.startswith("sofascore_canary")]

    # ...and it hands out a real paid lease for the production lane.
    policy = shared_mod.load_static_workload_policy(SHIPPED_WORKLOAD_POLICY)
    match_policy = policy.classes[MATCH_WORKLOAD_CLASS]
    lease = shared_mod._create_lease(
        _FakeManager(
            [
                "http://u:p@pool.invalid:10000",
                "http://u:p@pool.invalid:10001",
            ]
        ),
        max_bytes=match_policy.hard_task_bytes,
        ttl_seconds=30,
        metadata=_sofascore_context(
            # The ``::targets`` phase picks MATCH_WORKLOAD_CLASS, a class the
            # shipped policy really declares — not the synthetic season shape
            # the generic fixture would build by default.
            run_id="scheduled__2026-09-03::targets",
            budget=match_policy.hard_task_bytes,
            artifact_id=policy_id,
        ),
        require_context=True,
    )
    assert lease.source == "sofascore"
    assert lease.workload_plan.allocations[0].workload_class in policy.classes
    assert lease.report()["budget_artifact_id"] == policy_id


def test_players_lane_dag_is_inside_the_paid_sofascore_allowlist(shared_mod):
    """#1245 unblocks #1244: the players lane must be able to take a lease."""

    assert shared_mod._source_for_dag("dag_players_sofascore_all_mens") == "sofascore"
    assert shared_mod._source_for_dag("dag_players_sofascore_unknown") == ""

    policy = shared_mod.load_static_workload_policy(SHIPPED_WORKLOAD_POLICY)
    player_policy = policy.classes[PLAYER_WORKLOAD_CLASS]
    mgr = _FakeManager(
        [
            "http://u:p@pool.invalid:10000",
            "http://u:p@pool.invalid:10001",
        ]
    )
    shared_mod.SOFASCORE_DAGRUN_BUDGET_BYTES = player_policy.hard_task_bytes
    shared_mod.SOFASCORE_BUDGET_ARTIFACT_ID = policy.artifact_id
    # The lane does not merely resolve to a source: it takes a real paid lease.
    lease = shared_mod._create_lease(
        mgr,
        max_bytes=player_policy.hard_task_bytes,
        ttl_seconds=30,
        metadata=_sofascore_context(
            dag_id="dag_players_sofascore_all_mens",
            run_id="scheduled__2026-09-03::players",
            task_id="capture_player_batch_00000",
            budget=player_policy.hard_task_bytes,
            artifact_id=policy.artifact_id,
        ),
        require_context=True,
    )
    assert lease.source == "sofascore"
    assert lease.dag_id == "dag_players_sofascore_all_mens"
    assert lease.report()["budget_artifact_id"] == policy.artifact_id

    with pytest.raises(ValueError, match="closed source allowlist"):
        shared_mod._create_lease(
            mgr,
            max_bytes=4096,
            ttl_seconds=30,
            metadata={
                "dag_id": "dag_players_sofascore_unknown",
                "run_id": "run",
                "task_id": "task",
                "canonical_url": "https://www.sofascore.com/",
            },
            require_context=True,
        )


def test_sofascore_lease_pins_upstream_and_uses_basic_token_auth(mod, caplog):
    mgr = _FakeManager(
        [
            "http://provider-user:provider-pass@pool.invalid:10000",
            "http://provider-user:provider-pass@pool.invalid:10001",
        ]
    )
    mod.SOFASCORE_DAGRUN_BUDGET_BYTES = 4096
    lease = mod._create_lease(
        mgr,
        max_bytes=4096,
        ttl_seconds=30,
        metadata=_sofascore_context(),
        require_context=True,
    )
    encoded = base64.b64encode(f"lease:{lease.token}".encode()).decode()

    assert lease.upstream[1] == 10000
    assert mod._lease_from_proxy_authorization(f"Basic {encoded}") is lease
    assert mod._lease_from_proxy_authorization("Basic bm9wZTpub3Bl") is None
    assert mgr.calls == 1
    assert lease.report()["source"] == "sofascore"
    assert lease.report()["upstream_fingerprint"]
    assert lease.token not in repr(lease)
    assert "provider-user" not in repr(lease)
    assert "provider-pass" not in repr(lease)
    assert "provider-user" not in caplog.text
    assert "provider-pass" not in caplog.text
    assert lease.token not in caplog.text
    report_path = Path(mod.LEDGER_PATH).with_name("report.json")
    mod._dump(str(report_path), quiet=True)
    serialized_report = report_path.read_text()
    assert "provider-user" not in serialized_report
    assert "provider-pass" not in serialized_report
    assert lease.token not in serialized_report


def test_v1_lease_control_contract_returns_token_and_authenticated_stats(mod):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    mod.SOFASCORE_DAGRUN_BUDGET_BYTES = 4096
    mod.SOFASCORE_BUDGET_ARTIFACT_ID = "a" * 64
    request = json.dumps(
        {
            **_sofascore_context(),
            "max_bytes": 4096,
            "ttl_seconds": 30,
        }
    ).encode()

    class Reader:
        async def readexactly(self, length):
            assert length == len(request)
            return request

    class Writer:
        def __init__(self):
            self.payload = bytearray()

        def write(self, value):
            self.payload.extend(value)

        async def drain(self):
            return None

        def close(self):
            return None

    created_writer = Writer()
    handled = asyncio.run(
        mod._handle_control(
            "POST",
            "/v1/leases",
            {
                "content-length": str(len(request)),
                "x-proxy-control-token": mod.CONTROL_TOKEN,
            },
            Reader(),
            created_writer,
            mgr,
        )
    )
    created_head, created_body = bytes(created_writer.payload).split(b"\r\n\r\n", 1)
    created = json.loads(created_body)
    assert handled is True
    assert b"201 Created" in created_head
    assert created["proxy_url"] == "http://proxy_filter:8900"
    assert created["token"]
    assert "upstream" not in created

    stats_writer = Writer()
    asyncio.run(
        mod._handle_control(
            "GET",
            f"/v1/leases/{created['id']}/stats",
            {
                "authorization": f"Bearer {created['token']}",
                "x-proxy-control-token": mod.CONTROL_TOKEN,
            },
            Reader(),
            stats_writer,
            mgr,
        )
    )
    _, stats_body = bytes(stats_writer.payload).split(b"\r\n\r\n", 1)
    stats = json.loads(stats_body)
    assert stats["source"] == "sofascore"
    assert stats["total_bytes"] == 0
    assert stats["dagrun_budget_bytes"] == 4096
    assert stats["budget_artifact_id"] == "a" * 64
    assert created["token"] not in stats_body.decode()





def test_campaign_control_framing_rejects_duplicate_headers(mod):
    with pytest.raises(ValueError, match="ambiguous"):
        mod._strict_control_header_map(
            [b"Content-Length: 1\r\n", b"Content-Length: 2\r\n"]
        )


def test_common_control_token_cannot_impersonate_a_transfermarkt_dag(mod):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    mod.TRANSFERMARKT_DAGRUN_BUDGET_BYTES = 15_728_640
    request = json.dumps(
        {
            "dag_id": "dag_ingest_transfermarkt",
            "run_id": "manual__one",
            "task_id": "run_transfermarkt",
            "canonical_url": "https://www.transfermarkt.com/x",
            "max_bytes": 1_000,
            "ttl_seconds": 30,
        }
    ).encode()

    class Reader:
        async def readexactly(self, length):
            assert length == len(request)
            return request

    class Writer:
        def __init__(self):
            self.payload = bytearray()

        def write(self, value):
            self.payload.extend(value)

        async def drain(self):
            return None

        def close(self):
            return None

    writer = Writer()
    asyncio.run(
        mod._handle_control(
            "POST",
            "/v1/leases",
            {
                "content-length": str(len(request)),
                "x-proxy-control-token": mod.CONTROL_TOKEN,
            },
            Reader(),
            writer,
            mgr,
        )
    )
    head, body = bytes(writer.payload).split(b"\r\n\r\n", 1)

    assert b"401 Unauthorized" in head
    assert json.loads(body)["error"] == "invalid control token"
    assert mod.LEASES == {}
    assert mgr.calls == 0


def test_transfermarkt_backfill_request_permit_endpoint_is_source_authenticated(mod):
    mod.TRANSFERMARKT_BACKFILL_DAGRUN_BUDGET_BYTES = 10_000
    mod.TRANSFERMARKT_BACKFILL_PROXY_MANAGER = _FakeManager(
        ["http://u:p@backfill.invalid:10000"]
    )
    mod.TRANSFERMARKT_REQUEST_PERMITS = mod.TransfermarktRequestPermitController(
        requests_per_minute=12,
        clock=lambda: 100.0,
    )
    acquire_payload = {
        "dag_id": "dag_backfill_transfermarkt",
        "run_id": "scheduled__history",
        "request_id": "scope-1-attempt-1",
    }

    class Reader:
        def __init__(self, body):
            self.body = body

        async def readexactly(self, length):
            assert length == len(self.body)
            return self.body

    class Writer:
        def __init__(self):
            self.payload = bytearray()

        def write(self, value):
            self.payload.extend(value)

        async def drain(self):
            return None

        def close(self):
            return None

    async def invoke(token, payload, path="/v1/transfermarkt/request-permits"):
        request = json.dumps(payload).encode()
        writer = Writer()
        handled = await mod._handle_control(
            "POST",
            path,
            {
                "content-length": str(len(request)),
                "x-proxy-control-token": token,
            },
            Reader(request),
            writer,
            object(),
        )
        return handled, bytes(writer.payload)

    handled, rejected = asyncio.run(
        invoke(mod.TRANSFERMARKT_CONTROL_TOKEN, acquire_payload)
    )
    assert handled is True
    assert b"401 Unauthorized" in rejected

    handled, accepted = asyncio.run(
        invoke(mod.TRANSFERMARKT_BACKFILL_CONTROL_TOKEN, acquire_payload)
    )
    head, body = accepted.split(b"\r\n\r\n", 1)
    assert handled is True
    assert b"200 OK" in head
    document = json.loads(body)
    assert document["traffic_class"] == "transfermarkt_backfill"
    assert document["granted"] is True
    assert len(document["permit_id"]) == 64
    assert len(document["permit_token"]) >= 32

    consume_payload = {
        **acquire_payload,
        "permit_id": document["permit_id"],
        "permit_token": document["permit_token"],
    }
    consume_path = "/v1/transfermarkt/request-permits/consume"
    handled, consumed = asyncio.run(
        invoke(
            mod.TRANSFERMARKT_BACKFILL_CONTROL_TOKEN,
            consume_payload,
            consume_path,
        )
    )
    assert handled is True
    assert b"200 OK" in consumed
    assert json.loads(consumed.split(b"\r\n\r\n", 1)[1])["consumed"] is True

    _, reused = asyncio.run(
        invoke(
            mod.TRANSFERMARKT_BACKFILL_CONTROL_TOKEN,
            consume_payload,
            consume_path,
        )
    )
    assert b"409 Conflict" in reused
    assert b"request_permit_rejected" in reused

    _, rebound = asyncio.run(
        invoke(
            mod.TRANSFERMARKT_BACKFILL_CONTROL_TOKEN,
            {**consume_payload, "run_id": "different-run"},
            consume_path,
        )
    )
    assert b"409 Conflict" in rebound


def test_transfermarkt_backfill_request_permit_is_fail_closed_without_pool(mod):
    mod.TRANSFERMARKT_BACKFILL_DAGRUN_BUDGET_BYTES = 10_000
    mod.TRANSFERMARKT_BACKFILL_PROXY_MANAGER = None
    request = json.dumps(
        {
            "dag_id": "dag_backfill_transfermarkt",
            "run_id": "scheduled__history",
            "request_id": "scope-1-attempt-1",
        }
    ).encode()

    class Reader:
        async def readexactly(self, length):
            return request

    class Writer:
        def __init__(self):
            self.payload = bytearray()

        def write(self, value):
            self.payload.extend(value)

        async def drain(self):
            return None

        def close(self):
            return None

    writer = Writer()
    asyncio.run(
        mod._handle_control(
            "POST",
            "/v1/transfermarkt/request-permits",
            {
                "content-length": str(len(request)),
                "x-proxy-control-token": (mod.TRANSFERMARKT_BACKFILL_CONTROL_TOKEN),
            },
            Reader(),
            writer,
            object(),
        )
    )
    assert b"503 Service Unavailable" in writer.payload
    assert b"request_permit_unavailable" in writer.payload


def test_fbref_auth_check_proves_meter_config_without_paid_lease(mod):
    mgr = _FakeManager(
        [
            "http://u:p@pool.invalid:10000",
            "http://u:p@pool.invalid:10001",
        ]
    )
    mod.DAILY_BUDGET_BYTES = 300_000_000
    mod.DAGRUN_BUDGET_BYTES = 104_857_600
    mod.URL_BUDGET_BYTES = 104_857_600
    mod.MAX_LEASE_BYTES = 104_857_600
    mod.MAX_LEASE_TTL_SECONDS = 7200
    mod.MAX_ACTIVE_LEASES = 1
    mod.LEASE_PROXY_URL = "http://fbref_proxy_filter:8900"

    class Reader:
        async def readexactly(self, _length):
            raise AssertionError("auth check must not read a request body")

    class Writer:
        def __init__(self):
            self.payload = bytearray()

        def write(self, value):
            self.payload.extend(value)

        async def drain(self):
            return None

        def close(self):
            return None

    writer = Writer()
    handled = asyncio.run(
        mod._handle_control(
            "GET",
            "/v1/auth-check",
            {"x-proxy-control-token": mod.CONTROL_TOKEN},
            Reader(),
            writer,
            mgr,
        )
    )
    head, body = bytes(writer.payload).split(b"\r\n\r\n", 1)
    report = json.loads(body)

    assert handled is True
    assert b"200 OK" in head
    assert report["meter"] == "proxy_filter_provider_path_v2"
    assert report["fbref_source_ready"] is True
    assert report["configured_pool_count"] == 2
    assert report["max_active_leases"] == 1
    assert mod.LEASES == {}
    assert mgr.calls == 0


def test_lease_creation_rejects_missing_control_token_without_state(mod):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])

    class Reader:
        async def readexactly(self, length):
            raise AssertionError("unauthorized body must not be read")

    class Writer:
        def __init__(self):
            self.payload = bytearray()

        def write(self, value):
            self.payload.extend(value)

        async def drain(self):
            return None

        def close(self):
            return None

    writer = Writer()
    asyncio.run(
        mod._handle_control(
            "POST", "/v1/leases", {"content-length": "1"}, Reader(), writer, mgr
        )
    )

    assert b"401 Unauthorized" in writer.payload
    assert mod.LEASES == {}
    assert mgr.calls == 0


def test_sofascore_lease_host_scope_is_fail_closed(mod):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    mod.SOFASCORE_DAGRUN_BUDGET_BYTES = 4096
    production = mod._create_lease(
        mgr,
        max_bytes=4096,
        ttl_seconds=30,
        metadata=_sofascore_context(),
        require_context=True,
    )

    assert mod._lease_host_allowed(production, "www.sofascore.com") is True
    assert mod._lease_host_allowed(production, "api.sofascore.com") is True
    assert mod._lease_host_allowed(production, "challenges.cloudflare.com") is True
    assert mod._lease_host_allowed(production, "evil.example") is False
    # Production leases MUST reach the geoip exit-probe host (#951): Camoufox's
    # geoip=True resolves the residential exit IP via api.ipify.org at browser
    # startup; blocking it aborted every production capture with InvalidProxy
    # before any data flowed. The canary lease already reaches it, so the
    # measured budget already carries the probe cost.
    assert mod._lease_host_allowed(production, "api.ipify.org") is True
    # Scope stays fail-closed: only the single exit-probe host is opened — the
    # other IP-echo fallbacks and arbitrary hosts remain blocked.
    assert mod._lease_host_allowed(production, "ipinfo.io") is False
    assert mod._lease_host_allowed(production, "checkip.amazonaws.com") is False


def test_authenticated_proxy_listener_rejects_missing_lease_before_dial(mod):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])

    class Reader:
        def __init__(self):
            self.lines = [
                b"CONNECT www.sofascore.com:443 HTTP/1.1\r\n",
                b"Host: www.sofascore.com:443\r\n",
                b"\r\n",
            ]

        async def readline(self):
            return self.lines.pop(0)

    class Writer:
        def __init__(self):
            self.payload = bytearray()

        def write(self, value):
            self.payload.extend(value)

        async def drain(self):
            return None

        def close(self):
            return None

    writer = Writer()
    asyncio.run(mod.handle(Reader(), writer, mgr, require_lease=True))

    assert b"407 Proxy Authentication Required" in writer.payload
    assert mgr.calls == 0


@pytest.mark.parametrize(
    "extra_headers",
    [
        [b"X-Oversized: " + b"x" * (8 * 1024) + b"\r\n"],
        [b"X-Many: value\r\n"] * 65,
        [b"X-Aggregate: " + b"x" * 8000 + b"\r\n"] * 5,
    ],
    ids=("line", "count", "aggregate"),
)
def test_oversized_unauthenticated_head_is_rejected_before_provider_dial(
    mod, monkeypatch, extra_headers
):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    reader = _ClientConnectReader(
        [b"CONNECT www.whoscored.com:443 HTTP/1.1\r\n", *extra_headers, b"\r\n"]
    )
    writer = _ClientWriter()

    async def forbidden_dial(*args, **kwargs):
        raise AssertionError("invalid unauthenticated head must never dial provider")

    monkeypatch.setattr(mod, "_open_upstream_connection", forbidden_dial)
    asyncio.run(mod.handle(reader, writer, mgr, require_lease=False))

    assert b"431 Request Header Fields Too Large" in writer.payload
    assert writer.closed is True
    assert mgr.calls == 0


def test_incomplete_unauthenticated_head_is_rejected_before_provider_dial(
    mod, monkeypatch
):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    reader = _ClientConnectReader(
        [
            b"CONNECT www.whoscored.com:443 HTTP/1.1\r\n",
            b"Host: www.whoscored.com:443\r\n",
            b"",
        ]
    )
    writer = _ClientWriter()

    async def forbidden_dial(*args, **kwargs):
        raise AssertionError("incomplete unauthenticated head must never dial provider")

    monkeypatch.setattr(mod, "_open_upstream_connection", forbidden_dial)
    asyncio.run(mod.handle(reader, writer, mgr, require_lease=False))

    assert b"400 Bad Request" in writer.payload
    assert writer.closed is True
    assert mgr.calls == 0


def test_slow_unauthenticated_head_times_out_before_provider_dial(mod, monkeypatch):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    monkeypatch.setattr(mod, "CLIENT_HEAD_TIMEOUT_SECONDS", 0.01)

    class SlowReader:
        def __init__(self):
            self.first = True

        async def readline(self):
            if self.first:
                self.first = False
                return b"CONNECT www.whoscored.com:443 HTTP/1.1\r\n"
            await asyncio.Event().wait()

    writer = _ClientWriter()

    async def forbidden_dial(*args, **kwargs):
        raise AssertionError("timed-out unauthenticated head must never dial provider")

    monkeypatch.setattr(mod, "_open_upstream_connection", forbidden_dial)
    asyncio.run(mod.handle(SlowReader(), writer, mgr, require_lease=False))

    assert b"408 Request Timeout" in writer.payload
    assert writer.closed is True
    assert mgr.calls == 0


def test_preauth_connection_limit_rejects_without_waiting_or_dialing(mod):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    writer = _ClientWriter()

    async def exercise():
        mod._CLIENT_HEAD_SLOTS = asyncio.BoundedSemaphore(1)
        await mod._CLIENT_HEAD_SLOTS.acquire()
        try:
            await mod.handle(
                _ClientConnectReader(
                    [b"CONNECT www.whoscored.com:443 HTTP/1.1\r\n", b"\r\n"]
                ),
                writer,
                mgr,
                require_lease=False,
            )
        finally:
            mod._CLIENT_HEAD_SLOTS.release()

    asyncio.run(exercise())

    assert b"503 Service Unavailable" in writer.payload
    assert writer.closed is True
    assert mgr.calls == 0


def test_non_sofascore_leases_can_run_concurrently_up_to_configured_limit(mod):
    mgr = _FakeManager(
        [
            "http://u:p@pool.invalid:10000",
            "http://u:p@pool.invalid:10001",
            "http://u:p@pool.invalid:10002",
        ]
    )
    mod.MAX_ACTIVE_LEASES = 2
    mod.TRANSFERMARKT_DAGRUN_BUDGET_BYTES = 15_728_640
    first = mod._create_lease(
        mgr,
        max_bytes=1000,
        ttl_seconds=30,
        metadata={
            "dag_id": "dag_ingest_transfermarkt",
            "run_id": "run-a",
            "task_id": "task-a",
            "canonical_url": "https://www.transfermarkt.com/a",
        },
        require_context=True,
    )
    second = mod._create_lease(
        mgr,
        max_bytes=1000,
        ttl_seconds=30,
        metadata={
            "dag_id": "dag_ingest_transfermarkt",
            "run_id": "run-b",
            "task_id": "task-b",
            "canonical_url": "https://www.transfermarkt.com/b",
        },
        require_context=True,
    )

    assert first.source == "transfermarkt"
    assert second.source == "transfermarkt"
    assert mgr.calls == 2
    with pytest.raises(RuntimeError, match="concurrency"):
        mod._create_lease(
            mgr,
            max_bytes=1000,
            ttl_seconds=30,
            metadata={
                "dag_id": "dag_ingest_transfermarkt",
                "run_id": "run-c",
                "task_id": "task-c",
                "canonical_url": "https://www.transfermarkt.com/c",
            },
            require_context=True,
        )


def test_sofascore_lane_admits_up_to_its_own_ceiling(shared_mod):
    """Полоса истории (#1248): три скоупа батча держат аренды разом, четвёртый — 429.

    До ступени 1 per-source guard был безусловным (одна живая аренда `sofascore` на шлюз),
    поэтому два из трёх mapped-скоупов всегда получали «SofaScore paid-proxy concurrency
    limit reached» и клетка «3 скоупа × 20 req/мин» была недостижима.

    Фикстура `shared_mod` — боевой `scripts/proxy_filter`, который и запускают три
    шлюза SofaScore; замороженная копия FBref (`mod`) остаётся сериальной."""
    mgr = _FakeManager(
        [
            "http://u:p@pool.invalid:10000",
            "http://u:p@pool.invalid:10001",
        ]
    )
    shared_mod.MAX_ACTIVE_LEASES = 4
    shared_mod.SOFASCORE_MAX_ACTIVE_LEASES = 3
    shared_mod.SOFASCORE_DAGRUN_BUDGET_BYTES = 4096
    for index in range(3):
        shared_mod._create_lease(
            mgr,
            max_bytes=4096,
            ttl_seconds=30,
            metadata=_sofascore_context(run_id=f"run-{index}::season"),
            require_context=True,
        )
    with pytest.raises(RuntimeError, match="SofaScore paid-proxy concurrency"):
        shared_mod._create_lease(
            mgr,
            max_bytes=4096,
            ttl_seconds=30,
            metadata=_sofascore_context(run_id="run-3::season"),
            require_context=True,
        )


def test_sofascore_production_and_canary_are_each_serial(mod):
    mgr = _FakeManager(
        [
            "http://u:p@pool.invalid:10000",
            "http://u:p@pool.invalid:10001",
        ]
    )
    mod.MAX_ACTIVE_LEASES = 4
    mod.SOFASCORE_DAGRUN_BUDGET_BYTES = 4096
    first = mod._create_lease(
        mgr,
        max_bytes=4096,
        ttl_seconds=30,
        metadata=_sofascore_context(),
        require_context=True,
    )
    with pytest.raises(RuntimeError, match="SofaScore paid-proxy concurrency"):
        mod._create_lease(
            mgr,
            max_bytes=4096,
            ttl_seconds=30,
            metadata=_sofascore_context(run_id="another-run::season"),
            require_context=True,
        )
    first.closed = True

    mod.SOFASCORE_CANARY_HARD_CAP_BYTES = 4096
    mod.SOFASCORE_CANARY_POLICY_ID = mod._canary_policy_id(4096)
    canary = mod._create_lease(
        mgr,
        max_bytes=4096,
        ttl_seconds=30,
        metadata=_sofascore_canary_context(),
        require_context=True,
    )
    with pytest.raises(RuntimeError, match="isolated serial"):
        mod.TRANSFERMARKT_DAGRUN_BUDGET_BYTES = 15_728_640
        mod._create_lease(
            mgr,
            max_bytes=1000,
            ttl_seconds=30,
            metadata={
                "dag_id": "dag_ingest_transfermarkt",
                "run_id": "run",
                "task_id": "task",
                "canonical_url": "https://www.transfermarkt.com/",
            },
            require_context=True,
        )
    assert canary.source == "sofascore_canary"


def test_exit_probe_host_is_available_to_sofascore_leases_not_anonymous(mod):
    mgr = _FakeManager(
        [
            "http://u:p@pool.invalid:10000",
            "http://u:p@pool.invalid:10001",
        ]
    )
    mod.SOFASCORE_DAGRUN_BUDGET_BYTES = 4096
    production = mod._create_lease(
        mgr,
        max_bytes=4096,
        ttl_seconds=30,
        metadata=_sofascore_context(),
        require_context=True,
    )
    production.closed = True
    mod.SOFASCORE_CANARY_HARD_CAP_BYTES = 4096
    mod.SOFASCORE_CANARY_POLICY_ID = mod._canary_policy_id(4096)
    canary = mod._create_lease(
        mgr,
        max_bytes=4096,
        ttl_seconds=30,
        metadata=_sofascore_canary_context(),
        require_context=True,
    )

    # The geoip exit-probe host is reachable by BOTH sofascore lease kinds
    # (#951): canary measured it, and production needs it for Camoufox
    # geoip=True at browser startup. An anonymous (no-lease) caller stays blocked.
    assert mod._lease_host_allowed(canary, "api.ipify.org") is True
    assert mod._lease_host_allowed(production, "api.ipify.org") is True
    assert mod._lease_host_allowed(None, "api.ipify.org") is False
    assert mod._lease_host_allowed(production, "www.sofascore.com") is True


def test_sofascore_dagrun_budget_is_shared_without_legacy_url_truncation(mod):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    mod.SOFASCORE_DAGRUN_BUDGET_BYTES = 1000
    mod.URL_BUDGET_BYTES = 100  # legacy per-page cap must not cut warmed capture
    context = _sofascore_context(budget=1000)
    first = mod._create_lease(
        mgr,
        max_bytes=1000,
        ttl_seconds=30,
        metadata=context,
        require_context=True,
    )
    assert first.max_bytes == 1000
    assert first.report()["url_budget_bytes"] == 1000
    first_request = mod._begin_endpoint_request(first, "event")
    mod._account_lease_bytes(first, "www.sofascore.com", "down", 600)
    mod._finish_endpoint_request(first, first_request)
    asyncio.run(
        mod._close_lease(
            first,
            endpoint_request_provider_bytes={"event": [600]},
            completed=False,
        )
    )

    retry_context = {**context, "attempt_id": "2", "try_number": 2}
    second = mod._create_lease(
        mgr,
        max_bytes=1000,
        ttl_seconds=30,
        metadata=retry_context,
        require_context=True,
    )
    assert second.max_bytes == 400
    second_request = mod._begin_endpoint_request(second, "event")
    mod._account_lease_bytes(second, "www.sofascore.com", "up", 400)
    mod._finish_endpoint_request(second, second_request)
    asyncio.run(
        mod._close_lease(
            second,
            endpoint_request_provider_bytes={"event": [400]},
            completed=False,
        )
    )

    with pytest.raises(RuntimeError, match="budget exhausted"):
        mod._create_lease(
            mgr,
            max_bytes=1,
            ttl_seconds=30,
            metadata={**context, "attempt_id": "3", "try_number": 3},
            require_context=True,
        )


def test_close_ack_waits_for_tunnels_reservations_and_durable_ledger(mod):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    mod.SOFASCORE_DAGRUN_BUDGET_BYTES = 1000
    lease = mod._create_lease(
        mgr,
        max_bytes=1000,
        ttl_seconds=30,
        metadata=_sofascore_context(),
        require_context=True,
    )
    lease.active_tunnels = 1
    lease.reserved_bytes = 10

    class Tunnel:
        def close(self):
            lease.active_tunnels = 0

    lease.tunnel_writers.add(Tunnel())

    pending = asyncio.run(mod._close_lease(lease))

    assert pending["closed"] is True
    assert pending["close_complete"] is False
    assert pending["active_tunnels"] == 0
    assert pending["reserved_bytes"] == 10
    assert lease.close_recorded is False

    lease.active_tunnels = 0
    lease.reserved_bytes = 0
    complete = asyncio.run(mod._close_lease(lease))

    assert complete["close_complete"] is True
    assert complete["active_tunnels"] == 0
    assert complete["reserved_bytes"] == 0
    assert lease.close_recorded is True


def test_lease_pump_pre_reads_only_the_remaining_provider_window(mod):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    mod.SOFASCORE_DAGRUN_BUDGET_BYTES = 12
    lease = mod._create_lease(
        mgr,
        max_bytes=12,
        ttl_seconds=30,
        metadata=_sofascore_context(),
        require_context=True,
    )
    mod._begin_endpoint_request(lease, "event")

    class Reader:
        def __init__(self):
            self.payload = b"x" * 20
            self.read_sizes = []

        async def read(self, size):
            self.read_sizes.append(size)
            chunk, self.payload = self.payload[:size], self.payload[size:]
            return chunk

    class Writer:
        def __init__(self):
            self.writes = []
            self.closed = False

        def write(self, chunk):
            self.writes.append(chunk)

        async def drain(self):
            return None

        def close(self):
            self.closed = True

    reader = Reader()
    writer = Writer()
    asyncio.run(
        mod._pump(
            reader,
            writer,
            "www.sofascore.com",
            defaultdict(int),
            lease=lease,
            direction="down",
        )
    )

    # A provider read may never reserve the whole bidirectional tail while the
    # client upload leg is active. The fair window is recomputed after every
    # exact chunk and converges on the final hard-cap byte.
    assert reader.read_sizes == [6, 3, 2, 1]
    assert len(reader.payload) == 8
    assert b"".join(writer.writes) == b"x" * 12
    assert lease.down_bytes == 12
    assert lease.total_bytes == lease.max_bytes
    assert lease.budget_exceeded is True
    assert writer.closed is True


def test_blocking_client_leg_cannot_hold_provider_read_reservation(mod):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    lease = _make_fbref_lease(mod, mgr, max_bytes=64)
    provider_payload = b"provider-can-progress"

    class BlockingClientReader:
        def __init__(self, started, release):
            self.started = started
            self.release = release

        async def read(self, _size):
            self.started.set()
            await self.release.wait()
            return b""

    class ProviderReader:
        def __init__(self, eof):
            self.payload = provider_payload
            self.eof = eof

        async def read(self, size):
            if self.payload:
                chunk, self.payload = self.payload[:size], self.payload[size:]
                return chunk
            self.eof.set()
            return b""

    class Writer:
        def __init__(self):
            self.payload = bytearray()
            self.closed = False

        def write(self, chunk):
            self.payload.extend(chunk)

        async def drain(self):
            return None

        def close(self):
            self.closed = True

    async def scenario():
        client_started = asyncio.Event()
        release_client = asyncio.Event()
        provider_eof = asyncio.Event()
        client_writer = Writer()
        provider_writer = Writer()
        task = asyncio.create_task(
            mod._run_tunnel_pumps(
                BlockingClientReader(client_started, release_client),
                client_writer,
                ProviderReader(provider_eof),
                provider_writer,
                "www.fbref.com",
                lease=lease,
            )
        )
        await asyncio.wait_for(client_started.wait(), timeout=1)
        await asyncio.wait_for(provider_eof.wait(), timeout=1)
        # Let the down pump settle/release its EOF reservation while the local
        # client remains silent forever from the provider's perspective.
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert task.done() is False
        assert bytes(client_writer.payload) == provider_payload
        assert lease.down_bytes == len(provider_payload)
        assert lease.reserved_bytes == 0
        assert lease.accounting_uncertain is False
        release_client.set()
        await asyncio.wait_for(task, timeout=1)
        return client_writer, provider_writer

    client_writer, provider_writer = asyncio.run(scenario())

    assert client_writer.closed is True
    assert provider_writer.closed is True
    assert lease.usable is True
    assert lease.active_provider_readers == 0


# --- client hangup: provider tail is drained, not latched (shared module) ------
#
# These run against scripts/proxy_filter/filter_proxy.py (the SofaScore/WhoScored
# gateway), not the fbref copy loaded by the ``mod`` fixture.


def _shared_sofascore_lease(tmp_path, *, max_bytes=4096):
    mod = _load_shared_module()
    mod.LEDGER_PATH = str(tmp_path / "paid_requests.jsonl")
    mod.CONTROL_TOKEN = "c" * 32
    mod.SOFASCORE_BUDGET_ARTIFACT_ID = "a" * 64
    mod.SOFASCORE_ALLOCATION_LEDGER_PATH = str(tmp_path / "allocations.json")
    mod.SOFASCORE_ALLOCATION_WAL_PATH = str(tmp_path / "allocation-wal.jsonl")
    mod.SOFASCORE_ALLOCATION_LEDGER = None
    mod._SOFASCORE_ALLOCATION_LEDGER_KEY = None
    mod.SOFASCORE_PARENT_ENVELOPE_PATH = str(tmp_path / "parent-envelopes.json")
    mod.SOFASCORE_PARENT_ENVELOPE_LEDGER = None
    mod._SOFASCORE_PARENT_ENVELOPE_LEDGER_PATH = ""
    mod.SOURCE_MODE = "test-all"
    mod.SOFASCORE_DAGRUN_BUDGET_BYTES = max_bytes
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    lease = mod._create_lease(
        mgr,
        max_bytes=max_bytes,
        ttl_seconds=30,
        metadata=_sofascore_context(budget=max_bytes),
        require_context=True,
    )
    mod._begin_endpoint_request(lease, "event")
    return mod, lease


class _HangupClientWriter:
    """Client leg whose first ``drain`` fails like a TLS close_notify race."""

    def __init__(self):
        self.payload = bytearray()
        self.drain_calls = 0
        self.closed = False

    def write(self, chunk):
        self.payload.extend(chunk)

    async def drain(self):
        self.drain_calls += 1
        raise ConnectionResetError("client hung up")

    def close(self):
        self.closed = True


def test_shared_down_pump_drains_provider_tail_after_client_hangup(tmp_path):
    mod, lease = _shared_sofascore_lease(tmp_path)
    head = b"a" * 415
    tail = b"b" * 31

    class Reader:
        def __init__(self):
            self.chunks = [head, tail, b""]
            self.read_calls = 0

        async def read(self, size):
            self.read_calls += 1
            return self.chunks.pop(0)

    reader = Reader()
    writer = _HangupClientWriter()
    asyncio.run(
        mod._pump(
            reader,
            writer,
            "www.sofascore.com",
            defaultdict(int),
            lease=lease,
            direction="down",
        )
    )

    # Every provider byte was read to EOF and billed exactly; the dead client
    # got only the chunk that was in flight when it hung up.
    assert reader.read_calls == 3
    assert writer.drain_calls == 1
    assert bytes(writer.payload) == head
    assert writer.closed is True
    assert lease.down_bytes == len(head) + len(tail)
    assert lease.provider_reserved_bytes == 0
    assert lease.reserved_bytes == 0
    assert lease.accounting_uncertain is False
    assert lease.closed is False


def test_shared_down_pump_latches_when_provider_stalls_after_client_hangup(
    tmp_path,
):
    mod, lease = _shared_sofascore_lease(tmp_path)
    mod.LEASE_CLIENT_HANGUP_DRAIN_SECONDS = 0.05
    head = b"a" * 415

    class Reader:
        def __init__(self):
            self.chunks = [head]
            self.read_calls = 0

        async def read(self, size):
            self.read_calls += 1
            if self.chunks:
                return self.chunks.pop(0)
            await asyncio.Event().wait()

    reader = Reader()
    writer = _HangupClientWriter()
    started = time.monotonic()
    asyncio.run(
        mod._pump(
            reader,
            writer,
            "www.sofascore.com",
            defaultdict(int),
            lease=lease,
            direction="down",
        )
    )

    # No observed EOF: the unread provider tail is unknowable, so the lease
    # latches as before — but only after the bounded drain window, not the TTL.
    assert time.monotonic() - started < 5
    assert reader.read_calls == 2
    assert lease.down_bytes == len(head)
    assert lease.accounting_uncertain is True
    assert lease.usable is False
    assert writer.closed is True


def test_shared_up_pump_half_closes_provider_until_down_pump_finishes(tmp_path):
    mod, lease = _shared_sofascore_lease(tmp_path)
    provider_payload = b"provider-tail-after-client-eof"

    class ClientReader:
        async def read(self, size):
            return b""

    class ProviderReader:
        def __init__(self):
            self.chunks = [provider_payload, b""]

        async def read(self, size):
            await asyncio.sleep(0)
            return self.chunks.pop(0)

    class ProviderWriter(_FakeUpstreamWriter):
        def __init__(self):
            super().__init__()
            self.events = []

        def can_write_eof(self):
            return True

        def write_eof(self):
            self.events.append("eof")

        def close(self):
            self.events.append("close")
            super().close()

    client_writer = _FakeUpstreamWriter()
    provider_writer = ProviderWriter()
    asyncio.run(
        mod._run_tunnel_pumps(
            ClientReader(),
            client_writer,
            ProviderReader(),
            provider_writer,
            "www.sofascore.com",
            lease=lease,
        )
    )

    # Client EOF half-closes the provider leg so its tail and FIN still arrive;
    # the socket is fully closed only once both pumps have finished.
    assert provider_writer.events == ["eof", "close"]
    assert bytes(client_writer.data) == provider_payload
    assert client_writer.closed is True
    assert lease.down_bytes == len(provider_payload)
    assert lease.accounting_uncertain is False
    assert lease.reserved_bytes == 0


def test_concurrent_provider_readers_keep_aggregate_upload_headroom(mod):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    lease = _make_fbref_lease(mod, mgr, max_bytes=12)

    class BlockingProviderReader:
        def __init__(self, index, started, release):
            self.index = index
            self.started = started
            self.release = release

        async def read(self, _size):
            await self.started.put(self.index)
            await self.release.wait()
            return b""

    class Writer:
        def __init__(self):
            self.closed = False

        def write(self, _chunk):
            raise AssertionError("EOF-only provider reader must not write")

        async def drain(self):
            return None

        def close(self):
            self.closed = True

    async def scenario():
        started = asyncio.Queue()
        releases = [asyncio.Event() for _ in range(3)]
        writers = [Writer() for _ in range(3)]
        tasks = [
            asyncio.create_task(
                mod._pump(
                    BlockingProviderReader(index, started, releases[index]),
                    writers[index],
                    "www.fbref.com",
                    defaultdict(int),
                    lease=lease,
                    direction="down",
                )
            )
            for index in range(3)
        ]
        observed = [await asyncio.wait_for(started.get(), timeout=1) for _ in range(3)]
        # Every provider reader may progress, but their aggregate pre-read
        # escrow leaves the exact N+1 share for an upload on this lease.
        assert lease.active_provider_readers == 3
        assert lease.provider_reserved_bytes == 9
        assert lease.reserved_bytes == 9
        assert mod._lease_remaining(lease) == 3
        for index in observed:
            releases[index].set()
        await asyncio.wait_for(asyncio.gather(*tasks), timeout=1)
        return observed, writers

    observed, writers = asyncio.run(scenario())

    assert sorted(observed) == [0, 1, 2]
    assert all(writer.closed for writer in writers)
    assert lease.provider_reserved_bytes == 0
    assert lease.reserved_bytes == 0
    assert lease.accounting_uncertain is False
    assert lease.usable is True


def test_fbref_report_exposes_every_idle_proof_counter(mod):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    lease = _make_fbref_lease(mod, mgr, max_bytes=100)
    lease.active_provider_readers = 1
    lease.provider_reserved_bytes = 7
    lease.staged_client_bytes = 5

    report = lease.report()

    assert report["active_provider_readers"] == 1
    assert report["provider_reserved_bytes"] == 7
    assert report["pending_client_hellos"] == 0
    assert report["staged_client_bytes"] == 5


def test_fbref_upload_is_visible_as_staged_until_metered_write_finishes(mod):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    lease = _make_fbref_lease(mod, mgr, max_bytes=100)

    class Reader:
        def __init__(self):
            self.calls = 0

        async def read(self, _size):
            self.calls += 1
            return b"hello" if self.calls == 1 else b""

    class Writer:
        def __init__(self, entered, release):
            self.entered = entered
            self.release = release
            self.closed = False

        def write(self, _chunk):
            return None

        async def drain(self):
            self.entered.set()
            await self.release.wait()

        def close(self):
            self.closed = True

    async def scenario():
        entered = asyncio.Event()
        release = asyncio.Event()
        writer = Writer(entered, release)
        task = asyncio.create_task(
            mod._pump(
                Reader(),
                writer,
                "www.fbref.com",
                defaultdict(int),
                lease=lease,
                direction="up",
            )
        )
        await asyncio.wait_for(entered.wait(), timeout=1)
        assert lease.staged_client_bytes == 5
        release.set()
        await asyncio.wait_for(task, timeout=1)
        return writer

    writer = asyncio.run(scenario())

    assert lease.staged_client_bytes == 0
    assert lease.up_bytes == 5
    assert writer.closed is True


def test_cross_lease_provider_reservations_leave_shared_upload_headroom(mod):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    mod.DAILY_BUDGET_BYTES = 12
    mod.DAGRUN_BUDGET_BYTES = 12
    mod.URL_BUDGET_BYTES = 12
    mod.MAX_LEASE_BYTES = 12
    mod.MAX_ACTIVE_LEASES = 4
    mod.TRANSFERMARKT_DAGRUN_BUDGET_BYTES = 12
    leases = tuple(
        mod._create_lease(
            mgr,
            max_bytes=12,
            ttl_seconds=30,
            metadata={
                "dag_id": "dag_ingest_transfermarkt",
                "run_id": f"run-{suffix}",
                "task_id": f"task-{suffix}",
                "canonical_url": f"https://www.transfermarkt.com/{suffix}",
            },
            require_context=True,
        )
        for suffix in ("a", "b", "c", "d")
    )
    first = leases[0]

    class BlockingProviderReader:
        def __init__(self, started, release):
            self.started = started
            self.release = release

        async def read(self, _size):
            self.started.set()
            await self.release.wait()
            return b""

    class UploadReader:
        def __init__(self):
            self.chunks = [b"xy", b""]

        async def read(self, _size):
            return self.chunks.pop(0)

    class Writer:
        def __init__(self):
            self.payload = bytearray()
            self.closed = False

        def write(self, chunk):
            self.payload.extend(chunk)

        async def drain(self):
            return None

        def close(self):
            self.closed = True

    async def scenario():
        started = [asyncio.Event() for _ in leases]
        release = [asyncio.Event() for _ in leases]
        down_writers = [Writer() for _ in leases]
        down_tasks = [
            asyncio.create_task(
                mod._pump(
                    BlockingProviderReader(started[index], release[index]),
                    down_writers[index],
                    "www.transfermarkt.com",
                    defaultdict(int),
                    lease=lease,
                    direction="down",
                )
            )
            for index, lease in enumerate(leases)
        ]
        await asyncio.gather(
            *(asyncio.wait_for(event.wait(), timeout=1) for event in started)
        )
        assert mod._ACTIVE_PROVIDER_READERS == 4
        assert mod._daily_reserved_bytes == 10
        assert all(mod._lease_remaining(lease) == 2 for lease in leases)

        upload_writer = Writer()
        await asyncio.wait_for(
            mod._pump(
                UploadReader(),
                upload_writer,
                "www.transfermarkt.com",
                defaultdict(int),
                lease=first,
                direction="up",
            ),
            timeout=1,
        )
        assert bytes(upload_writer.payload) == b"xy"
        assert all(task.done() is False for task in down_tasks)

        for event in release:
            event.set()
        await asyncio.wait_for(asyncio.gather(*down_tasks), timeout=1)
        return upload_writer, down_writers

    upload_writer, down_writers = asyncio.run(scenario())

    assert upload_writer.closed is True
    assert all(writer.closed for writer in down_writers)
    assert first.up_bytes == 2
    assert all(lease.reserved_bytes == 0 for lease in leases)
    assert all(lease.provider_reserved_bytes == 0 for lease in leases)
    assert all(lease.accounting_uncertain is False for lease in leases)
    assert mod._ACTIVE_PROVIDER_READERS == 0


def test_staged_client_upload_waits_for_temporary_shared_reservation(mod):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    lease = _make_fbref_lease(mod, mgr, max_bytes=12)
    external_reservation = mod._reserve_lease_bytes(lease, 8)
    assert external_reservation == 8

    class Reader:
        def __init__(self):
            self.chunks = [b"abcdef", b""]

        async def read(self, _size):
            return self.chunks.pop(0)

    class Writer:
        def __init__(self, first_write):
            self.payload = bytearray()
            self.first_write = first_write
            self.closed = False

        def write(self, chunk):
            self.payload.extend(chunk)
            self.first_write.set()

        async def drain(self):
            return None

        def close(self):
            self.closed = True

    async def scenario():
        first_write = asyncio.Event()
        writer = Writer(first_write)
        task = asyncio.create_task(
            mod._pump(
                Reader(),
                writer,
                "www.fbref.com",
                defaultdict(int),
                lease=lease,
                direction="up",
            )
        )
        await asyncio.wait_for(first_write.wait(), timeout=1)
        # Four bytes fit now; the ordered two-byte tail must wait for the
        # unrelated in-flight reservation instead of poisoning the lease.
        await asyncio.sleep(0)
        assert bytes(writer.payload) == b"abcd"
        assert task.done() is False
        assert lease.budget_exceeded is False
        assert lease.accounting_uncertain is False
        mod._release_lease_reservation(lease, external_reservation)
        await asyncio.wait_for(task, timeout=1)
        return writer

    writer = asyncio.run(scenario())

    assert bytes(writer.payload) == b"abcdef"
    assert writer.closed is True
    assert lease.up_bytes == 6
    assert lease.reserved_bytes == 0
    assert lease.usable is True


def test_provider_connect_head_is_bounded_before_read_and_counted_exactly(mod):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    mod.SOFASCORE_DAGRUN_BUDGET_BYTES = 8
    lease = mod._create_lease(
        mgr,
        max_bytes=8,
        ttl_seconds=30,
        metadata=_sofascore_context(),
        require_context=True,
    )
    mod._begin_endpoint_request(lease, "event")

    class Reader:
        def __init__(self):
            self.payload = bytearray(b"HTTP/1.1 200 OK\r\n\r\n")
            self.reads = 0

        async def read(self, size):
            self.reads += 1
            chunk = bytes(self.payload[:size])
            del self.payload[:size]
            return chunk

    reader = Reader()
    with pytest.raises(RuntimeError, match="over-budget"):
        asyncio.run(
            mod._read_metered_provider_head(
                reader,
                lease,
                "www.sofascore.com",
            )
        )

    assert reader.reads == 8
    assert lease.down_bytes == 8
    assert lease.budget_exceeded is True


def test_durable_lease_ledger_restores_daily_and_dagrun_exact_bytes(mod):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    mod.SOFASCORE_DAGRUN_BUDGET_BYTES = 4096
    lease = mod._create_lease(
        mgr,
        max_bytes=4096,
        ttl_seconds=30,
        metadata=_sofascore_context(),
        require_context=True,
    )
    mod._begin_endpoint_request(lease, "event")
    mod._account_lease_bytes(lease, "www.sofascore.com", "up", 125)
    mod._account_lease_bytes(lease, "www.sofascore.com", "down", 875)

    mod._run_up_bytes.clear()
    mod._run_down_bytes.clear()
    mod._url_up_bytes.clear()
    mod._url_down_bytes.clear()
    mod._daily_day = ""
    mod._daily_up_bytes = mod._daily_down_bytes = 0
    restored = mod._restore_budget_ledger(mod.LEDGER_PATH, restore_daily=True)

    assert restored == 2
    assert mod._run_total_bytes(lease.dagrun_key) == 1000
    assert mod._daily_total_bytes() == 1000
    assert Path(mod.LEDGER_PATH).stat().st_mode & 0o777 == 0o600
    ledger = Path(mod.LEDGER_PATH).read_text()
    assert lease.token not in ledger
    assert "u:p" not in ledger


def test_daily_budget_caps_lease_and_blocks_followup_before_upstream_pick(mod):
    mgr = _FakeManager(
        [
            "http://u:p@pool.invalid:10000",
            "http://u:p@pool.invalid:10001",
        ]
    )
    mod.DAILY_BUDGET_BYTES = 10
    mod.SOFASCORE_DAGRUN_BUDGET_BYTES = 100
    lease = mod._create_lease(
        mgr,
        max_bytes=100,
        ttl_seconds=30,
        metadata=_sofascore_context(),
        require_context=True,
    )
    mod._begin_endpoint_request(lease, "event")
    assert lease.max_bytes == 10
    mod._account_lease_bytes(lease, "www.sofascore.com", "down", 10)
    lease.closed = True

    with pytest.raises(RuntimeError, match="daily paid-proxy budget exhausted"):
        mod._create_lease(
            mgr,
            max_bytes=1,
            ttl_seconds=30,
            metadata=_sofascore_context(task_id="retry"),
            require_context=True,
        )
    assert mgr.calls == 1


def test_corrupt_durable_lease_ledger_fails_closed(mod):
    Path(mod.LEDGER_PATH).write_text("{broken\n")

    with pytest.raises(RuntimeError, match="line 1"):
        mod._restore_budget_ledger(mod.LEDGER_PATH, restore_daily=True)


def test_sensitive_query_values_are_redacted_before_report_and_ledger(mod):
    canonical = mod._canonical_url(
        "https://www.sofascore.com/api/v1/x?token=secret&a=1&api_key=also-secret"
    )

    assert canonical == (
        "https://www.sofascore.com/api/v1/x?"
        "a=1&api_key=%5BREDACTED%5D&token=%5BREDACTED%5D"
    )
    assert "secret" not in canonical


# --- shipped blocklist safety -------------------------------------------------


def test_shipped_blocklist_blocks_adtech_but_not_cf_or_sites(mod):
    # Arrange — load the real config the filter ships with
    mod.BLOCKLIST = mod._load_blocklist(str(_BLOCKLIST_PATH))
    assert mod.BLOCKLIST, "shipped blocklist must not be empty"
    # Assert — must keep CF + the scraped sites alive
    for keep in (
        "challenges.cloudflare.com",
        "sofifa.com",
        "cdn.sofifa.net",
        "www.whoscored.com",
        "cdn.whoscored.com",
        "www.google.com",
        "fonts.googleapis.com",
        "fonts.gstatic.com",
    ):
        assert mod._is_blocked(keep) is False, f"{keep} must NOT be blocked"
    # Assert — must drop the heavy ad-tech seen in the observe run
    for drop in (
        "securepubads.g.doubleclick.net",
        "www.googletagmanager.com",
        "ib.adnxs.com",
        "connect.facebook.net",
        "cdn.intergient.com",
        "pluggedlabs.com",
        "cdn.tagdeliver.com",
        "mtalk.google.com",
        "android.clients.google.com",
        "content-autofill.googleapis.com",
    ):
        assert mod._is_blocked(drop) is True, f"{drop} must be blocked"


# --- dead residential exit failover (#946) -----------------------------------
#
# An immediate empty EOF/reset is provably free of provider response read-ahead
# and may fail over.  A silent accepted connection is different: its timeout can
# hide bytes in transport read-ahead, so it must revoke the lease and retain the
# remaining escrow.  These tests exercise both sides of that boundary.


class _FakeUpstreamReader:
    """Minimal StreamReader: serves ``read(n)`` from a buffer, optionally
    blocking forever once the buffer drains (a dead but connected exit)."""

    def __init__(self, data=b"", *, block_when_empty=False):
        self.buf = bytearray(data)
        self.block_when_empty = block_when_empty

    async def read(self, size):
        if not self.buf:
            if self.block_when_empty:
                await asyncio.Event().wait()
            return b""
        chunk = bytes(self.buf[:size])
        del self.buf[:size]
        return chunk


class _FakeUpstreamWriter:
    def __init__(self):
        self.data = bytearray()
        self.closed = False

    def write(self, chunk):
        self.data.extend(chunk)

    async def drain(self):
        return None

    def close(self):
        self.closed = True


class _ClientConnectReader:
    """Client leg of one CONNECT: hands back the request head, then EOF for the
    (empty) client->upstream tunnel payload."""

    def __init__(self, header_lines, tunnel_payload=b""):
        self.lines = deque(header_lines)
        self.tunnel_payload = bytearray(tunnel_payload)

    async def readline(self):
        return self.lines.popleft() if self.lines else b""

    async def read(self, size):
        chunk = bytes(self.tunnel_payload[:size])
        del self.tunnel_payload[:size]
        return chunk


class _YieldingClientConnectReader(_ClientConnectReader):
    """Model a client read that yields while the provider pump starts."""

    async def read(self, size):
        await asyncio.sleep(0)
        return await super().read(size)


class _ClientWriter:
    def __init__(self):
        self.payload = bytearray()
        self.closed = False

    def write(self, chunk):
        self.payload.extend(chunk)

    async def drain(self):
        return None

    def close(self):
        self.closed = True


def _make_sofascore_lease(mod, mgr, *, budget=4096, endpoint="event"):
    mod.LEASES.clear()
    mod.LEASE_TOKENS.clear()
    mod.up_bytes = defaultdict(int)
    mod.down_bytes = defaultdict(int)
    mod._daily_day = ""
    mod._daily_up_bytes = mod._daily_down_bytes = 0
    mod.SOFASCORE_DAGRUN_BUDGET_BYTES = budget
    lease = mod._create_lease(
        mgr,
        max_bytes=budget,
        ttl_seconds=30,
        metadata=_sofascore_context(budget=budget),
        require_context=True,
    )
    mod._begin_endpoint_request(lease, endpoint)
    return lease


def _connect_header_lines(lease, host="www.sofascore.com"):
    encoded = base64.b64encode(f"lease:{lease.token}".encode()).decode()
    return [
        f"CONNECT {host}:443 HTTP/1.1\r\n".encode(),
        f"Host: {host}:443\r\n".encode(),
        f"Proxy-Authorization: Basic {encoded}\r\n".encode(),
        b"\r\n",
    ]


def _expected_connect_head(host="www.sofascore.com"):
    auth = base64.b64encode(b"u:p").decode()
    return (
        f"CONNECT {host}:443 HTTP/1.1\r\n".encode()
        + f"Host: {host}:443\r\n".encode()
        + f"Proxy-Authorization: Basic {auth}\r\n\r\n".encode()
    )


def _tls_client_hello(
    *,
    sni_names=("www.whoscored.com",),
    extra_extensions=(),
    split_at=None,
):
    extensions = []
    if sni_names is not None:
        entries = b"".join(
            b"\x00"
            + len(name.encode("ascii")).to_bytes(2, "big")
            + name.encode("ascii")
            for name in sni_names
        )
        server_names = len(entries).to_bytes(2, "big") + entries
        extensions.append(
            b"\x00\x00" + len(server_names).to_bytes(2, "big") + server_names
        )
    for extension_type, extension_data in extra_extensions:
        extensions.append(
            int(extension_type).to_bytes(2, "big")
            + len(extension_data).to_bytes(2, "big")
            + extension_data
        )
    encoded_extensions = b"".join(extensions)
    body = (
        b"\x03\x03"
        + b"\x11" * 32
        + b"\x00"
        + b"\x00\x02\x13\x01"
        + b"\x01\x00"
        + len(encoded_extensions).to_bytes(2, "big")
        + encoded_extensions
    )
    handshake = b"\x01" + len(body).to_bytes(3, "big") + body
    fragments = (
        (handshake,)
        if split_at is None
        else (handshake[:split_at], handshake[split_at:])
    )
    return b"".join(
        b"\x16\x03\x01" + len(fragment).to_bytes(2, "big") + fragment
        for fragment in fragments
    )


def _oversized_fragmented_client_hello():
    handshake = b"\x01" + (65_531).to_bytes(3, "big") + b"\x00" * 65_531
    fragments = (
        handshake[:16_384],
        handshake[16_384:32_768],
        handshake[32_768:49_152],
        handshake[49_152:],
    )
    return b"".join(
        b"\x16\x03\x01" + len(fragment).to_bytes(2, "big") + fragment
        for fragment in fragments
    )


def _shrink_failover_timeouts(mod, monkeypatch):
    monkeypatch.setattr(mod, "LEASE_PROVIDER_HEAD_TIMEOUT_SECONDS", 0.02, raising=False)
    monkeypatch.setattr(
        mod, "LEASE_UPSTREAM_CONNECT_TIMEOUT_SECONDS", 0.02, raising=False
    )


def _relax_provider_head_timeout(mod, monkeypatch, seconds=1.5):
    """Undo the 20 ms head deadline of ``_shrink_failover_timeouts``.

    The dead-exit fakes hand back their whole response at once, so only the
    dial needs to be short there.  A loaded CI runner can spend longer than
    20 ms inside the byte-metered head read and latch ``provider_head_timeout``
    instead of the behaviour under test (#1247 A2).  Scenarios where the head
    deadline *is* the subject keep the shrunk value.
    """

    monkeypatch.setattr(
        mod, "LEASE_PROVIDER_HEAD_TIMEOUT_SECONDS", seconds, raising=False
    )


def _patch_upstream_opener(mod, monkeypatch, fake_open):
    # ``_open_upstream_connection`` is the #946 test seam; also patch the raw
    # asyncio symbol so the pre-#946 code (which lacks the seam) still exercises
    # the hang and fails by TimeoutError rather than skipping the dial.
    monkeypatch.setattr(mod, "_open_upstream_connection", fake_open, raising=False)
    monkeypatch.setattr(mod.asyncio, "open_connection", fake_open)


def test_lease_connect_failover_repins_immediate_eof_and_tunnels(mod, monkeypatch):
    mgr = _FakeManager(
        ["http://u:p@pool.invalid:10000", "http://u:p@pool.invalid:10001"]
    )
    lease = _make_sofascore_lease(mod, mgr)
    expires_before = lease.expires_at
    _shrink_failover_timeouts(mod, monkeypatch)

    dead_writer = _FakeUpstreamWriter()
    live_writer = _FakeUpstreamWriter()
    live_head = b"HTTP/1.1 200 Connection established\r\n\r\n"
    tunnel = b"hello-tunnel"
    opens = []

    async def fake_open(host, port):
        opens.append((host, port))
        if len(opens) == 1:
            return _FakeUpstreamReader(b""), dead_writer
        return _FakeUpstreamReader(live_head + tunnel), live_writer

    _patch_upstream_opener(mod, monkeypatch, fake_open)

    client_writer = _ClientWriter()
    asyncio.run(
        asyncio.wait_for(
            mod.handle(
                _YieldingClientConnectReader(_connect_header_lines(lease)),
                client_writer,
                mgr,
                require_lease=True,
            ),
            2.0,
        )
    )

    head = _expected_connect_head()
    assert b"200 Connection established" in bytes(client_writer.payload)
    assert bytes(client_writer.payload).endswith(tunnel)
    assert lease.upstream == ("pool.invalid", 10001, "u", "p")
    assert lease.upstream_repins == 1
    assert dead_writer.data == head
    assert live_writer.data == head
    assert dead_writer.closed is True
    # up == both CONNECT heads (one billed to the dead exit, one to the live
    # exit); down == the live exit's response head + tunnel payload only.
    assert lease.up_bytes == 2 * len(head)
    assert lease.down_bytes == len(live_head) + len(tunnel)
    assert lease.expires_at == expires_before
    assert lease.report()["upstream_repins"] == 1
    assert lease.active_tunnels == 0
    # M1: no failed attempt may leave its writer behind in tunnel_writers.
    assert lease.tunnel_writers == set()


def test_transfermarkt_backfill_failover_never_draws_from_production_pool(
    mod,
    monkeypatch,
):
    production_mgr = _FakeManager(
        [
            "http://u:p@production.invalid:10000",
            "http://u:p@production.invalid:10001",
        ]
    )
    backfill_mgr = _FakeManager(
        [
            "http://u:p@backfill.invalid:20000",
            "http://u:p@backfill.invalid:20001",
        ]
    )
    mod.TRANSFERMARKT_BACKFILL_PROXY_MANAGER = backfill_mgr
    mod.TRANSFERMARKT_BACKFILL_DAGRUN_BUDGET_BYTES = 10_000
    mod.URL_BUDGET_BYTES = 10_000
    lease = mod._create_lease(
        production_mgr,
        max_bytes=4096,
        ttl_seconds=30,
        metadata={
            "dag_id": "dag_backfill_transfermarkt",
            "run_id": "scheduled__history",
            "task_id": "capture_scope",
            "canonical_url": "https://www.transfermarkt.com/history",
        },
        require_context=True,
    )
    mod._begin_endpoint_request(lease, "players")
    _shrink_failover_timeouts(mod, monkeypatch)

    dead_writer = _FakeUpstreamWriter()
    live_writer = _FakeUpstreamWriter()
    live_head = b"HTTP/1.1 200 Connection established\r\n\r\n"
    opens = []

    async def fake_open(host, port):
        opens.append((host, port))
        if len(opens) == 1:
            return _FakeUpstreamReader(b""), dead_writer
        return _FakeUpstreamReader(live_head), live_writer

    _patch_upstream_opener(mod, monkeypatch, fake_open)
    client_writer = _ClientWriter()
    asyncio.run(
        asyncio.wait_for(
            mod.handle(
                _YieldingClientConnectReader(
                    _connect_header_lines(
                        lease,
                        host="www.transfermarkt.com",
                    )
                ),
                client_writer,
                production_mgr,
                require_lease=True,
            ),
            2.0,
        )
    )

    assert b"200 Connection established" in bytes(client_writer.payload)
    assert production_mgr.calls == 0
    assert backfill_mgr.calls == 2
    assert opens == [
        ("backfill.invalid", 20000),
        ("backfill.invalid", 20001),
    ]
    assert lease.upstream == ("backfill.invalid", 20001, "u", "p")
    assert lease.upstream_repins == 1


def test_reservation_waiter_wakes_when_peer_accounting_becomes_uncertain(mod):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    lease = _make_sofascore_lease(mod, mgr)

    async def exercise():
        reservation = mod._reserve_lease_bytes(lease, lease.max_bytes)
        assert reservation > 0
        waiter = asyncio.create_task(mod._wait_for_reservation_turnover(lease))
        await asyncio.sleep(0)
        assert waiter.done() is False
        mod._latch_lease_accounting_uncertainty(lease)
        assert await asyncio.wait_for(waiter, 0.1) is None
        assert mod._RESERVATION_TURNOVER_WAITERS == set()
        assert lease.reserved_bytes == reservation
        assert lease.accounting_uncertain is True

    asyncio.run(exercise())


def test_fbref_never_repins_after_paid_connect_upload(mod, monkeypatch):
    mgr = _FakeManager(["http://u:p@pool.invalid:10001"])
    now = mod._wall_time()
    lease = mod.Lease(
        lease_id="fbref-one-attempt",
        token="secret",
        upstream=("pool.invalid", 10000, "u", "p"),
        created_at=now,
        expires_at=now + 30,
        max_bytes=4096,
        dag_id="dag_ingest_fbref",
        run_id="run",
        source="fbref",
    )
    _shrink_failover_timeouts(mod, monkeypatch)
    dead_writer = _FakeUpstreamWriter()

    async def fake_open(host, port):
        return _FakeUpstreamReader(b"", block_when_empty=True), dead_writer

    _patch_upstream_opener(mod, monkeypatch, fake_open)

    with pytest.raises(mod.UpstreamHeadTimeout):
        asyncio.run(
            mod._open_lease_upstream_tunnel(
                lease,
                mgr,
                target="www.fbref.com:443",
                host="www.fbref.com",
            )
        )

    auth = base64.b64encode(b"u:p").decode()
    expected = (
        b"CONNECT www.fbref.com:443 HTTP/1.1\r\n"
        b"Host: www.fbref.com:443\r\n"
        + f"Proxy-Authorization: Basic {auth}\r\n\r\n".encode()
    )
    assert dead_writer.data == expected
    assert dead_writer.closed is True
    assert lease.up_bytes == len(expected)
    assert lease.down_bytes == 0
    assert lease.upstream_repins == 0
    assert lease.upstream == ("pool.invalid", 10000, "u", "p")
    assert mgr.calls == 0


def test_fbref_never_retries_zero_byte_tcp_dial_failure(mod, monkeypatch):
    mgr = _FakeManager(["http://u:p@pool.invalid:10001"])
    now = mod._wall_time()
    lease = mod.Lease(
        lease_id="fbref-one-dial",
        token="secret",
        upstream=("pool.invalid", 10000, "u", "p"),
        created_at=now,
        expires_at=now + 30,
        max_bytes=4096,
        dag_id="dag_ingest_fbref",
        run_id="run",
        source="fbref",
    )
    _shrink_failover_timeouts(mod, monkeypatch)
    opens = []

    async def fake_open(host, port):
        opens.append((host, port))
        raise OSError("TCP dial failed")

    _patch_upstream_opener(mod, monkeypatch, fake_open)

    with pytest.raises(OSError, match="TCP dial failed"):
        asyncio.run(
            mod._open_lease_upstream_tunnel(
                lease,
                mgr,
                target="www.fbref.com:443",
                host="www.fbref.com",
            )
        )

    assert opens == [("pool.invalid", 10000)]
    assert lease.total_bytes == 0
    assert lease.upstream_repins == 0
    assert lease.upstream == ("pool.invalid", 10000, "u", "p")
    assert mgr.calls == 0
    assert mod._upstream_identity(lease.upstream) in mod._fbref_failed_until


def test_lease_connect_failover_is_refused_after_first_provider_payload_byte(
    mod, monkeypatch
):
    mgr = _FakeManager(
        ["http://u:p@pool.invalid:10000", "http://u:p@pool.invalid:10001"]
    )
    lease = _make_sofascore_lease(mod, mgr)
    # A single down byte already arrived on the pinned exit. A later silent read
    # must retain escrow and fail closed rather than silently re-pin.
    mod._account_lease_bytes(lease, "www.sofascore.com", "down", 1)
    _shrink_failover_timeouts(mod, monkeypatch)

    async def fake_open(host, port):
        return _FakeUpstreamReader(b"", block_when_empty=True), _FakeUpstreamWriter()

    _patch_upstream_opener(mod, monkeypatch, fake_open)

    client_writer = _ClientWriter()
    asyncio.run(
        asyncio.wait_for(
            mod.handle(
                _ClientConnectReader(_connect_header_lines(lease)),
                client_writer,
                mgr,
                require_lease=True,
            ),
            2.0,
        )
    )

    assert b"502 Bad Gateway" in bytes(client_writer.payload)
    assert lease.upstream_repins == 0
    assert lease.upstream == ("pool.invalid", 10000, "u", "p")
    assert lease.usable is False
    assert lease.accounting_uncertain is True
    assert lease.reserved_bytes > 0
    assert lease.active_tunnels == 0
    assert lease.tunnel_writers == set()
    assert mgr.calls == 1


def test_failover_redraws_past_the_exit_that_just_failed(mod, monkeypatch):
    # The pool draw is random, so a re-pin can hand back the exact exit that
    # just closed without a byte. The failover must re-draw (bounded) until the
    # replacement differs from the failed one.
    mgr = _FakeManager(
        [
            "http://u:p@pool.invalid:10000",  # initial pin (dies)
            "http://u:p@pool.invalid:10000",  # first re-draw: same dead exit
            "http://u:p@pool.invalid:10001",  # second re-draw: fresh exit
        ]
    )
    lease = _make_sofascore_lease(mod, mgr)
    _shrink_failover_timeouts(mod, monkeypatch)

    live_head = b"HTTP/1.1 200 Connection established\r\n\r\n"
    opens = []

    async def fake_open(host, port):
        opens.append((host, port))
        if len(opens) == 1:
            return _FakeUpstreamReader(b""), _FakeUpstreamWriter()
        return _FakeUpstreamReader(live_head), _FakeUpstreamWriter()

    _patch_upstream_opener(mod, monkeypatch, fake_open)

    client_writer = _ClientWriter()
    asyncio.run(
        asyncio.wait_for(
            mod.handle(
                _ClientConnectReader(_connect_header_lines(lease)),
                client_writer,
                mgr,
                require_lease=True,
            ),
            2.0,
        )
    )

    assert b"200 Connection established" in bytes(client_writer.payload)
    assert lease.upstream == ("pool.invalid", 10001, "u", "p")
    assert lease.upstream_repins == 1  # one failover, even with the extra draw
    assert mgr.calls == 3
    assert opens[-1] == ("pool.invalid", 10001)


def test_provider_head_timeout_accounts_prefix_and_retains_unknown_escrow(
    mod, monkeypatch
):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    lease = _make_sofascore_lease(mod, mgr)

    class Reader:
        def __init__(self):
            self.remaining = bytearray(b"HELLO")

        async def read(self, size):
            if self.remaining:
                chunk = bytes(self.remaining[:1])
                del self.remaining[:1]
                return chunk
            await asyncio.Event().wait()

    with pytest.raises(mod.UpstreamHeadTimeout):
        asyncio.run(
            asyncio.wait_for(
                mod._read_metered_provider_head(
                    Reader(),
                    lease,
                    "www.sofascore.com",
                    timeout_seconds=0.02,
                ),
                2.0,
            )
        )

    assert lease.down_bytes == 5
    assert lease.reserved_bytes == 4_091
    assert lease.accounting_uncertain is True
    assert lease.usable is False


def test_upstream_eof_before_any_head_byte_triggers_failover(mod, monkeypatch):
    mgr = _FakeManager(
        ["http://u:p@pool.invalid:10000", "http://u:p@pool.invalid:10001"]
    )
    lease = _make_sofascore_lease(mod, mgr)
    _shrink_failover_timeouts(mod, monkeypatch)

    live_head = b"HTTP/1.1 200 Connection established\r\n\r\n"
    opens = []

    async def fake_open(host, port):
        opens.append((host, port))
        if len(opens) == 1:
            # Immediate EOF before any head byte: a closed/reset exit.
            return _FakeUpstreamReader(b""), _FakeUpstreamWriter()
        return _FakeUpstreamReader(live_head), _FakeUpstreamWriter()

    _patch_upstream_opener(mod, monkeypatch, fake_open)

    client_writer = _ClientWriter()
    asyncio.run(
        asyncio.wait_for(
            mod.handle(
                _ClientConnectReader(_connect_header_lines(lease)),
                client_writer,
                mgr,
                require_lease=True,
            ),
            2.0,
        )
    )

    assert b"200 Connection established" in bytes(client_writer.payload)
    assert lease.upstream_repins == 1
    assert lease.upstream == ("pool.invalid", 10001, "u", "p")


def test_lease_failover_does_not_mint_second_lease_or_bypass_serial_limit(
    mod, monkeypatch
):
    mgr = _FakeManager(
        ["http://u:p@pool.invalid:10000", "http://u:p@pool.invalid:10001"]
    )
    lease = _make_sofascore_lease(mod, mgr)
    _shrink_failover_timeouts(mod, monkeypatch)

    live_head = b"HTTP/1.1 200 Connection established\r\n\r\n"
    opens = []
    observed = {}

    async def fake_open(host, port):
        opens.append((host, port))
        if len(opens) == 1:
            observed["leases_during"] = len(mod.LEASES)
            try:
                mod._create_lease(
                    mgr,
                    max_bytes=4096,
                    ttl_seconds=30,
                    metadata=_sofascore_context(run_id="concurrent__x::season"),
                    require_context=True,
                )
                observed["second"] = "MINTED"
            except RuntimeError as exc:
                observed["second"] = str(exc)
            return _FakeUpstreamReader(b""), _FakeUpstreamWriter()
        return _FakeUpstreamReader(live_head), _FakeUpstreamWriter()

    _patch_upstream_opener(mod, monkeypatch, fake_open)

    client_writer = _ClientWriter()
    asyncio.run(
        asyncio.wait_for(
            mod.handle(
                _ClientConnectReader(_connect_header_lines(lease)),
                client_writer,
                mgr,
                require_lease=True,
            ),
            2.0,
        )
    )

    assert observed["leases_during"] == 1
    assert "concurrency" in observed["second"]
    assert len(mod.LEASES) == 1
    assert lease.upstream_repins == 1


# --- metered SofaScore registry discovery (#946) ------------------------------


def _discovery_context(run_id="discovery__20260714T000000Z"):
    return {
        "dag_id": "dag_discover_sofascore_registry",
        "run_id": run_id,
        "task_id": "discover_sofascore_registry",
        "canonical_url": "https://api.sofascore.com/",
        "source": "sofascore_discovery",
        "scope": "discovery",
    }


def _all_mens_metadata_context(run_id="manual__all-men-metadata"):
    context = _discovery_context(run_id=run_id)
    context.update({
        "dag_id": "dag_backfill_sofascore_all_mens",
        "task_id": "run_historical_scope",
    })
    return context


def test_discovery_lease_is_refused_until_a_cap_is_authorized(mod):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])

    assert mod.SOFASCORE_DISCOVERY_DAGRUN_BUDGET_BYTES == 0
    assert mod._source_for_dag("dag_discover_sofascore_registry") == (
        "sofascore_discovery"
    )
    with pytest.raises(RuntimeError, match="discovery lease unavailable"):
        mod._create_lease(
            mgr,
            max_bytes=1_000_000,
            ttl_seconds=3600,
            metadata=_discovery_context(),
            require_context=True,
        )


def test_authorized_discovery_lease_is_capped_by_its_dagrun_budget(mod):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    mod.SOFASCORE_DISCOVERY_DAGRUN_BUDGET_BYTES = 12 * 1024 * 1024

    lease = mod._create_lease(
        mgr,
        max_bytes=8 * 1024 * 1024,
        ttl_seconds=3600,
        metadata=_discovery_context(),
        require_context=True,
    )

    assert lease.source == "sofascore_discovery"
    assert lease.max_bytes == 8 * 1024 * 1024
    report = lease.report()
    assert report["dagrun_budget_bytes"] == 12 * 1024 * 1024
    # Discovery carries no signed plan, no allocation and no canary artifact.
    assert report["plan_digest"] == ""
    assert report["allocation_id"] == ""
    assert report["budget_artifact_id"] == ""
    # WhoScored remains zero until a signed campaign supplies exact caps.


def test_all_mens_metadata_uses_discovery_budget_without_losing_dag_identity(
    tmp_path
):
    mod = _load_shared_module()
    mod.LEDGER_PATH = str(tmp_path / "paid_requests.jsonl")
    mod.SOURCE_MODE = "test-all"
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    mod.SOFASCORE_DISCOVERY_DAGRUN_BUDGET_BYTES = 12 * 1024 * 1024

    lease = mod._create_lease(
        mgr,
        max_bytes=8 * 1024 * 1024,
        ttl_seconds=3600,
        metadata=_all_mens_metadata_context(),
        require_context=True,
    )

    assert lease.source == "sofascore_discovery"
    assert lease.dag_id == "dag_backfill_sofascore_all_mens"
    assert lease.run_id == "manual__all-men-metadata"
    assert mod._source_for_dag(lease.dag_id) == "sofascore"


def test_all_mens_refresh_dag_uses_signed_and_discovery_lanes_like_backfill(
    tmp_path
):
    mod = _load_shared_module()
    assert mod._source_for_dag("dag_refresh_sofascore_all_mens") == "sofascore"
    mod.SOFASCORE_DAGRUN_BUDGET_BYTES = 1234
    assert mod._dagrun_budget_bytes("dag_refresh_sofascore_all_mens") == 1234

    mod.LEDGER_PATH = str(tmp_path / "paid_requests.jsonl")
    mod.SOURCE_MODE = "test-all"
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    mod.SOFASCORE_DISCOVERY_DAGRUN_BUDGET_BYTES = 12 * 1024 * 1024
    context = _all_mens_metadata_context(run_id="manual__all-men-refresh")
    context.update({
        "dag_id": "dag_refresh_sofascore_all_mens",
        "task_id": "refresh_season_schedules",
    })

    lease = mod._create_lease(
        mgr,
        max_bytes=8 * 1024 * 1024,
        ttl_seconds=3600,
        metadata=context,
        require_context=True,
    )

    assert lease.source == "sofascore_discovery"
    assert lease.dag_id == "dag_refresh_sofascore_all_mens"
    # Admission sized this lease with the DISCOVERY cap, so every runtime check
    # has to read the same number.  ``_lease_dagrun_budget_bytes`` fell through
    # to ``_dagrun_budget_bytes(lease.dag_id)`` instead — and this DAG is in
    # ``SOFASCORE_DAG_IDS`` but NOT in ``SOFASCORE_DISCOVERY_DAG_IDS``, so the
    # sweep was metered against ``SOFASCORE_DAGRUN_BUDGET_BYTES``: the biggest
    # single workload class of the canary artifact, ~1.2 MiB against the tens
    # of MB a sweep needs.  The lane was cut off a few dozen pages in on every
    # run, for ever, and the bytes it did spend were charged to the production
    # SofaScore DagRun cap while the discovery cap was never enforced at all
    # (code review of PR #1216).
    assert mod._lease_dagrun_budget_bytes(lease) == 12 * 1024 * 1024
    assert lease.report()["dagrun_budget_bytes"] == 12 * 1024 * 1024


def test_shared_sofascore_discovery_allows_camoufox_exit_probe():
    mod = _load_shared_module()
    discovery = SimpleNamespace(source="sofascore_discovery")

    assert mod._lease_host_allowed(discovery, "api.ipify.org", 443) is True
    assert mod._lease_host_allowed(discovery, "api.ipify.org", 80) is False


def test_discovery_lease_is_not_truncated_by_the_2mb_per_url_ceiling(mod):
    # Every discovery request hits one canonical API origin, so the legacy
    # per-URL ceiling would strangle a scan into 2 MB no matter its DagRun cap.
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    mod.URL_BUDGET_BYTES = 2_000_000
    mod.SOFASCORE_DISCOVERY_DAGRUN_BUDGET_BYTES = 16 * 1024 * 1024

    lease = mod._create_lease(
        mgr,
        max_bytes=8 * 1024 * 1024,
        ttl_seconds=3600,
        metadata=_discovery_context(),
        require_context=True,
    )

    assert lease.max_bytes == 8 * 1024 * 1024 > 2_000_000
    assert mod._lease_url_budget_bytes(lease) == 16 * 1024 * 1024
    assert lease.report()["url_budget_bytes"] == 16 * 1024 * 1024
    # And the whole-scan ceiling still applies across consecutive leases.
    mod._account_lease_bytes(lease, "api.sofascore.com", "down", 8 * 1024 * 1024)
    lease.closed = True
    second = mod._create_lease(
        mgr,
        max_bytes=8 * 1024 * 1024,
        ttl_seconds=3600,
        metadata=_discovery_context(),
        require_context=True,
    )
    assert second.max_bytes == 8 * 1024 * 1024
    mod._account_lease_bytes(second, "api.sofascore.com", "down", 8 * 1024 * 1024)
    second.closed = True
    with pytest.raises(RuntimeError, match="budget exhausted"):
        mod._create_lease(
            mgr,
            max_bytes=1024,
            ttl_seconds=3600,
            metadata=_discovery_context(),
            require_context=True,
        )


def test_discovery_scan_is_serial(mod):
    mgr = _FakeManager(
        ["http://u:p@pool.invalid:10000", "http://u:p@pool.invalid:10001"]
    )
    mod.MAX_ACTIVE_LEASES = 4
    mod.SOFASCORE_DISCOVERY_DAGRUN_BUDGET_BYTES = 12 * 1024 * 1024

    first = mod._create_lease(
        mgr,
        max_bytes=1_000_000,
        ttl_seconds=3600,
        metadata=_discovery_context(),
        require_context=True,
    )
    with pytest.raises(RuntimeError, match="discovery paid-proxy concurrency"):
        mod._create_lease(
            mgr,
            max_bytes=1_000_000,
            ttl_seconds=3600,
            metadata=_discovery_context(run_id="discovery__other"),
            require_context=True,
        )

    first.closed = True
    rotated = mod._create_lease(
        mgr,
        max_bytes=1_000_000,
        ttl_seconds=3600,
        metadata=_discovery_context(),
        require_context=True,
    )
    # The next lease in the same scan is pinned to a fresh residential exit.
    assert rotated.upstream[1] == 10001


def test_discovery_source_cannot_be_claimed_by_another_dag(mod):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    mod.SOFASCORE_DISCOVERY_DAGRUN_BUDGET_BYTES = 12 * 1024 * 1024

    with pytest.raises(ValueError, match="source does not match dag_id"):
        mod._create_lease(
            mgr,
            max_bytes=1_000_000,
            ttl_seconds=3600,
            metadata={
                **_discovery_context(),
                "dag_id": "dag_ingest_sofascore",
            },
            require_context=True,
        )


def test_discovery_budget_is_reported_by_health_and_defaults_to_disabled():
    compose = _COMPOSE_PATH.read_text()
    service = compose.split("  proxy_filter:\n", 1)[1].split("\n  caddy:\n", 1)[0]
    source = _SCRIPT_PATH.read_text()

    assert "--sofascore-discovery-dagrun-budget-bytes" in service
    assert "${PROXY_FILTER_SOFASCORE_DISCOVERY_DAGRUN_BUDGET_BYTES:-0}" in service
    assert '"sofascore_discovery_enabled"' in source
    assert '"sofascore_discovery_dagrun_budget_bytes"' in source
    env_example = (REPO_ROOT / ".env.example").read_text()
    assert "PROXY_FILTER_SOFASCORE_DISCOVERY_DAGRUN_BUDGET_BYTES=0" in env_example


# --- FBref browser-phase lease cap extension ---------------------------------


def _fbref_context(**values):
    context = {
        "source": "fbref",
        "dag_id": "dag_ingest_fbref",
        "run_id": "manual__fbref-cap",
        "task_id": "run_live_waves",
        "canonical_url": "https://fbref.com/en/",
    }
    context.update(values)
    return context


def _make_fbref_lease(mod, mgr, *, max_bytes=1000):
    mod.DAILY_BUDGET_BYTES = 5000
    mod.DAGRUN_BUDGET_BYTES = 5000
    mod.URL_BUDGET_BYTES = 5000
    mod.MAX_LEASE_BYTES = 5000
    return mod._create_lease(
        mgr,
        max_bytes=max_bytes,
        ttl_seconds=30,
        metadata=_fbref_context(),
        require_context=True,
    )


def test_fbref_selector_distinguishes_username_and_skips_failed_identity(mod):
    mgr = _FakeManager(
        [
            "http://session-a:password-a@POOL.invalid:10000",
            "http://session-b:password-b@pool.invalid:10000",
        ]
    )

    first = mod._fbref_select_upstream(mgr)
    mod._record_fbref_upstream_failure(first)
    second = mod._fbref_select_upstream(mgr)

    assert first[:2] == second[:2]
    assert first[2] != second[2]
    assert mod._fbref_upstream_fingerprint(first) != mod._fbref_upstream_fingerprint(second)


def test_fbref_selector_is_bounded_and_rejects_one_entry_until_cooldown(mod):
    mgr = _FakeManager(["http://private-user:private-pass@pool.invalid:10000"])
    first = mod._fbref_select_upstream(mgr)
    mod._record_fbref_upstream_failure(first)

    with pytest.raises(mod.FBrefUpstreamUnavailable, match="upstream unavailable"):
        mod._fbref_select_upstream(mgr)

    assert mgr.calls <= mgr.total_count


def test_fbref_selector_treats_host_case_duplicate_as_same_identity(mod):
    mgr = _FakeManager(
        [
            "http://same-user:password-a@POOL.invalid:10000",
            "http://same-user:password-b@pool.INVALID:10000",
        ]
    )
    first = mod._fbref_select_upstream(mgr)
    mod._record_fbref_upstream_failure(first)

    with pytest.raises(mod.FBrefUpstreamUnavailable):
        mod._fbref_select_upstream(mgr)


def test_fbref_selector_stops_after_every_unique_identity_is_unhealthy(mod):
    mgr = _FakeManager(
        [
            "http://session-a:password-a@pool.invalid:10000",
            "http://session-b:password-b@pool.invalid:10001",
        ]
    )
    first = mod._fbref_select_upstream(mgr)
    mod._record_fbref_upstream_failure(first)
    second = mod._fbref_select_upstream(mgr)
    mod._record_fbref_upstream_failure(second)

    with pytest.raises(mod.FBrefUpstreamUnavailable):
        mod._fbref_select_upstream(mgr)

    assert len(mod._fbref_failed_until) == 2
    assert mgr.calls == 0


def test_fbref_one_entry_reuses_only_after_cooldown(mod, monkeypatch):
    now = [1000.0]
    monkeypatch.setattr(mod, "_wall_time", lambda: now[0])
    mgr = _FakeManager(["http://private-user:private-pass@pool.invalid:10000"])
    first = mod._fbref_select_upstream(mgr)
    mod._record_fbref_upstream_failure(first)

    with pytest.raises(mod.FBrefUpstreamUnavailable):
        mod._fbref_select_upstream(mgr)
    now[0] += mod.FBREF_UPSTREAM_COOLDOWN_SECONDS

    assert mod._upstream_identity(mod._fbref_select_upstream(mgr)) == (
        mod._upstream_identity(first)
    )
    assert mod._fbref_failed_until == {}


def test_fbref_selector_skips_manager_banned_entries_and_bounds_state(mod):
    class Candidate:
        def __init__(self, username, *, banned=False):
            self.host = "pool.invalid"
            self.port = 10000
            self.username = username
            self.password = "not-for-output"
            self.is_banned = banned

    class Manager:
        _proxies = [Candidate("banned-user", banned=True), Candidate("healthy-user")]
        total_count = 2

    selected = mod._fbref_select_upstream(Manager())
    assert selected[2] == "healthy-user"
    mod._fbref_failed_until[("removed.invalid", 9, "removed-user")] = 9999999999.0
    mod._record_fbref_upstream_failure(selected)

    with pytest.raises(mod.FBrefUpstreamUnavailable):
        mod._fbref_select_upstream(Manager())

    assert set(mod._fbref_failed_until) == {mod._upstream_identity(selected)}


def test_fbref_failure_log_and_error_are_session_hash_only(mod, caplog):
    upstream = ("192.0.2.44", 10000, "private-user", "private-password")
    with caplog.at_level("WARNING"):
        mod._record_fbref_upstream_failure(upstream)
    rendered = caplog.text + repr(mod.FBrefUpstreamUnavailable())

    assert mod._fbref_upstream_fingerprint(upstream) in rendered
    for secret in ("192.0.2.44", "private-user", "private-password", "http://"):
        assert secret not in rendered


def test_fbref_lease_report_returns_only_session_hash(mod):
    mgr = _FakeManager(
        ["http://private-user:private-pass@pool.invalid:10000"]
    )
    lease = _make_fbref_lease(mod, mgr)
    report = lease.report()
    rendered = repr(report)

    assert report["upstream_fingerprint"] == mod._fbref_upstream_fingerprint(
        lease.upstream
    )
    for secret in ("pool.invalid", "private-user", "private-pass", "http://"):
        assert secret not in rendered


def test_non_fbref_fingerprint_and_random_selection_contract_are_unchanged(mod):
    first = ("pool.invalid", 10000, "session-a", "password-a")
    second = ("pool.invalid", 10000, "session-b", "password-b")
    mgr = _FakeManager(
        [
            "http://session-a:password-a@pool.invalid:10000",
            "http://session-b:password-b@pool.invalid:10000",
        ]
    )

    assert mod._upstream_fingerprint(first) == mod._upstream_fingerprint(second)
    assert mod._pick_upstream(mgr)[2] == "session-a"
    assert mod._pick_upstream(mgr)[2] == "session-b"
    assert mgr.calls == 2


def test_all_unhealthy_fbref_pool_returns_redacted_503_not_budget_429(mod):
    mgr = _FakeManager(
        ["http://private-user:private-pass@pool.invalid:10000"]
    )
    failed = mod._fbref_select_upstream(mgr)
    mod._record_fbref_upstream_failure(failed)
    mod.DAILY_BUDGET_BYTES = 5000
    mod.DAGRUN_BUDGET_BYTES = 5000
    mod.URL_BUDGET_BYTES = 5000
    mod.MAX_LEASE_BYTES = 5000
    request = json.dumps(
        {
            **_fbref_context(),
            "max_bytes": 1000,
            "ttl_seconds": 30,
        }
    ).encode()

    class Reader:
        async def readexactly(self, length):
            assert length == len(request)
            return request

    class Writer:
        def __init__(self):
            self.payload = bytearray()

        def write(self, value):
            self.payload.extend(value)

        async def drain(self):
            return None

        def close(self):
            return None

    writer = Writer()
    handled = asyncio.run(
        mod._handle_control(
            "POST",
            "/v1/leases",
            {
                "content-length": str(len(request)),
                "x-proxy-control-token": mod.CONTROL_TOKEN,
            },
            Reader(),
            writer,
            mgr,
        )
    )
    payload = bytes(writer.payload)

    assert handled is True
    assert b"503 Service Unavailable" in payload
    assert b'"code":"upstream_unavailable"' in payload
    assert b"429 Too Many Requests" not in payload
    for secret in (b"pool.invalid", b"private-user", b"private-pass", b"http://"):
        assert secret not in payload


def test_uncertain_fbref_lease_settles_conservatively_and_frees_slot(mod):
    mod.MAX_ACTIVE_LEASES = 1
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    lease = _make_fbref_lease(mod, mgr)
    daily_before = mod._daily_total_bytes()
    assert mod._reserve_lease_bytes(lease, 64) == 64
    mod._settle_observed_lease_bytes(
        lease,
        reservation=64,
        host="pool.invalid",
        direction="down",
        count=7,
        force_uncertain=True,
    )
    assert lease.accounting_uncertain is True
    assert lease.closed is True
    assert lease.down_bytes == 7
    assert lease.reserved_bytes == 57

    mod._reap_expired_leases()

    # The exact prefix plus the unproven remainder are charged once each.
    assert lease.reserved_bytes == 0
    assert lease.down_bytes == 64
    assert mod._daily_total_bytes() == daily_before + 64
    assert lease.accounting_uncertain is True  # forensic latch is permanent
    events = [
        json.loads(line) for line in Path(mod.LEDGER_PATH).read_text().splitlines()
    ]
    lease_byte_events = [
        event
        for event in events
        if event.get("event_type") == "bytes"
        and event.get("lease_id") == lease.lease_id
    ]
    assert [event.get("bytes") for event in lease_byte_events] == [7, 57]
    # The single concurrency slot is free again.
    second = mod._create_lease(
        mgr,
        max_bytes=100,
        ttl_seconds=30,
        metadata=_fbref_context(),
        require_context=True,
    )
    assert second.lease_id != lease.lease_id


def test_cancelled_fbref_reader_reap_holds_slot_until_all_lifecycle_clears(mod):
    mod.MAX_ACTIVE_LEASES = 1
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    lease = _make_fbref_lease(mod, mgr)
    assert mod._reserve_lease_bytes(lease, 64) == 64
    lease.provider_reserved_bytes = 64
    lease.active_provider_readers = 1
    lease.accounting_uncertain = True
    lease.closed = True

    mod._reap_expired_leases()

    assert lease.reserved_bytes == 64
    assert lease.provider_reserved_bytes == 64
    with pytest.raises(RuntimeError, match="concurrency"):
        mod._create_lease(
            mgr,
            max_bytes=100,
            ttl_seconds=30,
            metadata=_fbref_context(),
            require_context=True,
        )

    # Model the provider-reader task's cancellation finally block. The reaper
    # may conservatively charge and release its stranded escrow only now.
    lease.active_provider_readers = 0
    mod._reap_expired_leases()

    assert lease.reserved_bytes == 0
    assert lease.provider_reserved_bytes == 0
    second = mod._create_lease(
        mgr,
        max_bytes=100,
        ttl_seconds=30,
        metadata=_fbref_context(),
        require_context=True,
    )
    assert second.lease_id != lease.lease_id


@pytest.mark.parametrize(
    "field",
    [
        "active_provider_readers",
        "provider_reserved_bytes",
        "staged_client_bytes",
    ],
)
def test_expired_fbref_lifecycle_field_keeps_the_serial_slot(mod, field):
    mod.MAX_ACTIVE_LEASES = 1
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    lease = _make_fbref_lease(mod, mgr)
    lease.closed = True
    lease.expires_at = time.time() - 1
    setattr(lease, field, 1)

    with pytest.raises(RuntimeError, match="concurrency"):
        mod._create_lease(
            mgr,
            max_bytes=100,
            ttl_seconds=30,
            metadata=_fbref_context(),
            require_context=True,
        )


def test_uncertain_fbref_lease_never_retries_ambiguous_ledger_append(mod, monkeypatch):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    lease = _make_fbref_lease(mod, mgr)
    assert mod._reserve_lease_bytes(lease, 64) == 64
    original_append = mod._append_budget_event

    def fail_append(*_args, **_kwargs):
        raise OSError("simulated ambiguous fsync failure")

    monkeypatch.setattr(mod, "_append_budget_event", fail_append)
    with pytest.raises(RuntimeError, match="durable paid byte accounting failed"):
        mod._settle_observed_lease_bytes(
            lease,
            reservation=64,
            host="pool.invalid",
            direction="down",
            count=7,
            force_uncertain=True,
        )

    assert lease.accounting_uncertain is True
    assert lease.paid_ledger_uncertain is True
    assert lease.down_bytes == 7
    assert lease.reserved_bytes == 64

    # Even if the filesystem starts working, the ambiguous event is never
    # retried and the slot stays fail-closed for operator recovery.
    monkeypatch.setattr(mod, "_append_budget_event", original_append)
    mod._reap_expired_leases()
    mod._reap_expired_leases()
    assert lease.down_bytes == 7
    assert lease.reserved_bytes == 64
    events = [
        json.loads(line) for line in Path(mod.LEDGER_PATH).read_text().splitlines()
    ]
    assert not any(
        event.get("event_type") == "bytes" and event.get("lease_id") == lease.lease_id
        for event in events
    )


def test_fbref_absolute_http_replaces_browser_lease_auth_with_provider_auth(
    mod, monkeypatch
):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    lease = _make_fbref_lease(mod, mgr)
    client_auth = base64.b64encode(f"lease:{lease.token}".encode()).decode()
    provider_auth = base64.b64encode(b"u:p").decode()
    target = "http://www.fbref.com/en/"
    upstream_reader = _FakeUpstreamReader(
        b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n\r\n"
    )
    upstream_writer = _FakeUpstreamWriter()

    async def fake_open(host, port):
        assert (host, port) == ("pool.invalid", 10000)
        return upstream_reader, upstream_writer

    monkeypatch.setattr(mod, "_open_upstream_connection", fake_open)
    client_writer = _ClientWriter()
    asyncio.run(
        mod.handle(
            _ClientConnectReader(
                [
                    f"GET {target} HTTP/1.1\r\n".encode(),
                    b"Host: www.fbref.com\r\n",
                    b"User-Agent: browser-test\r\n",
                    f"Proxy-Authorization: Basic {client_auth}\r\n".encode(),
                    b"\r\n",
                ]
            ),
            client_writer,
            mgr,
            require_lease=True,
        )
    )

    forwarded = bytes(upstream_writer.data)
    assert forwarded == (
        f"GET {target} HTTP/1.1\r\n".encode()
        + b"Host: www.fbref.com\r\n"
        + b"User-Agent: browser-test\r\n"
        + b"Connection: close\r\n"
        + b"Proxy-Connection: close\r\n"
        + f"Proxy-Authorization: Basic {provider_auth}\r\n\r\n".encode()
    )
    assert forwarded.count(b"Proxy-Authorization:") == 1
    assert client_auth.encode() not in forwarded
    assert lease.token.encode() not in forwarded
    assert b"lease:" not in forwarded
    assert lease.active_tunnels == 0
    assert lease.tunnel_writers == set()


def test_fbref_drained_lease_extension_is_durable_before_cap_mutation(mod):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    lease = _make_fbref_lease(mod, mgr)
    mod._account_lease_bytes(lease, "www.fbref.com", "down", 200)

    report = mod._extend_fbref_lease(lease, 3000)

    assert lease.max_bytes == 3000
    assert report["max_bytes"] == 3000
    events = [
        json.loads(line) for line in Path(mod.LEDGER_PATH).read_text().splitlines()
    ]
    extended = events[-1]
    assert extended["event_type"] == "lease_extended"
    assert extended["previous_max_bytes"] == 1000
    assert extended["max_bytes"] == 3000
    assert extended["lease_total_bytes"] == 200


@pytest.mark.parametrize(
    "state",
    [
        "active_tunnels",
        "reserved_bytes",
        "active_provider_readers",
        "provider_reserved_bytes",
        "staged_client_bytes",
        "accounting_uncertain",
        "current_request_id",
        "current_endpoint",
        "closed",
        "expired",
    ],
)
def test_fbref_lease_extension_refuses_non_idle_or_closed_state(mod, state):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    lease = _make_fbref_lease(mod, mgr)
    if state == "expired":
        lease.expires_at = 0
    elif state in {"current_request_id", "current_endpoint"}:
        setattr(lease, state, "request-1")
    else:
        setattr(lease, state, 1 if state != "closed" else True)

    with pytest.raises(RuntimeError):
        mod._extend_fbref_lease(lease, 2000)

    assert lease.max_bytes == 1000


def test_fbref_lease_extension_rejects_shared_budget_overcommit(mod):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    lease = _make_fbref_lease(mod, mgr)
    mod._account_lease_bytes(lease, "www.fbref.com", "down", 200)
    mod._run_down_bytes[lease.dagrun_key] += 3500

    with pytest.raises(RuntimeError, match="remaining shared budget"):
        mod._extend_fbref_lease(lease, 1600)

    assert mod._fbref_lease_extension_ceiling(lease) == 1500
    assert lease.max_bytes == 1000


def test_fbref_lease_extension_ledger_failure_leaves_old_hard_cap(mod, monkeypatch):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    lease = _make_fbref_lease(mod, mgr)

    def fail_ledger(*_args, **_kwargs):
        raise OSError("fsync failed")

    monkeypatch.setattr(mod, "_append_budget_event", fail_ledger)

    with pytest.raises(OSError, match="fsync failed"):
        mod._extend_fbref_lease(lease, 2000)

    assert lease.max_bytes == 1000


def test_fbref_extend_control_requires_both_control_and_lease_tokens(mod):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    lease = _make_fbref_lease(mod, mgr)
    request = json.dumps({"max_bytes": 2000}).encode()

    class Reader:
        async def readexactly(self, length):
            assert length == len(request)
            return request

    class Writer:
        def __init__(self):
            self.payload = bytearray()

        def write(self, value):
            self.payload.extend(value)

        async def drain(self):
            return None

        def close(self):
            return None

    for headers in (
        {"authorization": f"Bearer {lease.token}"},
        {"x-proxy-control-token": mod.CONTROL_TOKEN, "authorization": "Bearer bad"},
    ):
        writer = Writer()
        asyncio.run(
            mod._handle_control(
                "POST",
                f"/v1/leases/{lease.lease_id}/extend",
                {"content-length": str(len(request)), **headers},
                Reader(),
                writer,
                mgr,
            )
        )
        assert b"401 Unauthorized" in writer.payload
        assert lease.max_bytes == 1000

    writer = Writer()
    asyncio.run(
        mod._handle_control(
            "POST",
            f"/v1/leases/{lease.lease_id}/extend",
            {
                "content-length": str(len(request)),
                "x-proxy-control-token": mod.CONTROL_TOKEN,
                "authorization": f"Bearer {lease.token}",
            },
            Reader(),
            writer,
            mgr,
        )
    )
    head, body = bytes(writer.payload).split(b"\r\n\r\n", 1)
    assert b"200 OK" in head
    assert json.loads(body)["max_bytes"] == 2000
    assert lease.max_bytes == 2000


def test_fbref_proxy_hard_stops_an_oversized_browser_phase_transfer(mod):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    lease = _make_fbref_lease(mod, mgr, max_bytes=12)

    class Reader:
        def __init__(self):
            self.payload = b"x" * 20
            self.read_sizes = []

        async def read(self, size):
            self.read_sizes.append(size)
            chunk, self.payload = self.payload[:size], self.payload[size:]
            return chunk

    class Writer:
        def __init__(self):
            self.writes = []
            self.closed = False

        def write(self, chunk):
            self.writes.append(chunk)

        async def drain(self):
            return None

        def close(self):
            self.closed = True

    reader = Reader()
    writer = Writer()
    asyncio.run(
        mod._pump(
            reader,
            writer,
            "www.fbref.com",
            defaultdict(int),
            lease=lease,
            direction="down",
        )
    )

    assert reader.read_sizes == [6, 3, 2, 1]
    assert reader.payload == b"x" * 8
    assert b"".join(writer.writes) == b"x" * 12
    assert lease.total_bytes == lease.max_bytes == 12
    assert lease.budget_exceeded is True
    assert writer.closed is True


def _append_wal_attempt(mod, lease_id, *, finished):
    mod._append_allocation_wal(
        "claim_intent",
        lease_id,
        workload_plan={"plan": lease_id},
        allocation_id=f"alloc-{lease_id}",
        claim_token="t" * 16,
    )
    mod._append_allocation_wal(
        "endpoint_started", lease_id, request_id="r1", endpoint="lineups"
    )
    mod._append_allocation_wal(
        "endpoint_finished",
        lease_id,
        request_id="r1",
        endpoint="lineups",
        provider_bytes=100,
    )
    if finished:
        mod._append_allocation_wal("allocation_finished", lease_id)
    else:
        mod._append_allocation_wal(
            "endpoint_started", lease_id, request_id="r2", endpoint="event"
        )


def test_shared_wal_compaction_keeps_only_open_attempts(tmp_path):
    mod = _load_shared_module()
    wal_path = tmp_path / "allocation-wal.jsonl"
    mod.SOFASCORE_ALLOCATION_WAL_PATH = str(wal_path)
    backup = tmp_path / "allocation-wal.jsonl.compacted.bak"

    # Nothing to compact yet: neither file is touched.
    assert mod._compact_allocation_wal(set()) == (0, 0)
    assert not wal_path.exists() and not backup.exists()

    _append_wal_attempt(mod, "lease-done-1", finished=True)
    _append_wal_attempt(mod, "lease-open", finished=False)
    _append_wal_attempt(mod, "lease-done-2", finished=True)
    original_lines = wal_path.read_bytes().splitlines()
    before = mod._read_allocation_wal()
    open_ids = {lease_id for lease_id, s in before.items() if not s["finished"]}
    assert open_ids == {"lease-open"}

    assert mod._compact_allocation_wal(open_ids) == (12, 4)

    kept_lines = wal_path.read_bytes().splitlines()
    assert kept_lines == [
        line for line in original_lines if b'"lease_id":"lease-open"' in line
    ]
    assert mod._read_allocation_wal() == {"lease-open": before["lease-open"]}
    assert wal_path.stat().st_mode & 0o777 == 0o600
    assert backup.read_bytes().splitlines() == original_lines
    assert backup.stat().st_mode & 0o777 == 0o600

    # Idempotent: a second start with the same open set rewrites nothing.
    assert mod._compact_allocation_wal(open_ids) == (4, 4)
    assert wal_path.read_bytes().splitlines() == kept_lines
    assert backup.read_bytes().splitlines() == original_lines
    assert mod._read_allocation_wal() == {"lease-open": before["lease-open"]}


# --- #1247 A2: latch reason + dead-exit failover on the first tunnel ---------
#
# The shared runtime (``shared_mod``) is the SofaScore production path; ``mod``
# is the frozen FBref copy and must not carry these contracts.


_DEAD_EXIT_HEAD = (
    b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 11\r\nConnection: close\r\n\r\n"
)
_DEAD_EXIT_RESPONSE = _DEAD_EXIT_HEAD + b"dead-exit!!"
_LIVE_CONNECT_HEAD = b"HTTP/1.1 200 Connection established\r\n\r\n"


def test_latch_records_reason_in_lease_report_and_log(shared_mod, caplog):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    lease = _make_sofascore_lease(shared_mod, mgr)

    with caplog.at_level("CRITICAL"):
        shared_mod._latch_lease_accounting_uncertainty(lease, reason="unit_probe")

    assert lease.accounting_uncertain is True
    assert lease.accounting_uncertain_reason == "unit_probe"
    assert lease.report()["accounting_uncertain_reason"] == "unit_probe"
    assert "escrow is retained; reason=unit_probe" in caplog.text


def test_latch_reason_first_writer_wins(shared_mod, caplog):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    lease = _make_sofascore_lease(shared_mod, mgr)

    with caplog.at_level("CRITICAL"):
        shared_mod._latch_lease_accounting_uncertainty(lease, reason="first_cause")
        shared_mod._latch_lease_accounting_uncertainty(lease, reason="second_cause")

    assert lease.accounting_uncertain_reason == "first_cause"
    assert "second_cause" not in caplog.text
    latched = [
        record
        for record in caplog.records
        if record.levelname == "CRITICAL"
        and "escrow is retained" in record.getMessage()
    ]
    assert len(latched) == 1


def test_first_tunnel_dead_exit_connect_rejection_fails_over_without_latch(
    shared_mod, monkeypatch, caplog
):
    # Decodo's dead exit answers the very first CONNECT with a small non-TLS
    # error page and closes (up 164 -> down 251 -> CRITICAL in ~30 ms). The
    # whole response is observable, so the lease re-pins instead of latching.
    mgr = _FakeManager(
        ["http://u:p@pool.invalid:10000", "http://u:p@pool.invalid:10001"]
    )
    lease = _make_sofascore_lease(shared_mod, mgr)
    _shrink_failover_timeouts(shared_mod, monkeypatch)
    _relax_provider_head_timeout(shared_mod, monkeypatch)

    opens = []

    async def fake_open(host, port):
        opens.append((host, port))
        if len(opens) == 1:
            return _FakeUpstreamReader(_DEAD_EXIT_RESPONSE), _FakeUpstreamWriter()
        return _FakeUpstreamReader(_LIVE_CONNECT_HEAD), _FakeUpstreamWriter()

    _patch_upstream_opener(shared_mod, monkeypatch, fake_open)

    client_writer = _ClientWriter()
    with caplog.at_level("WARNING"):
        asyncio.run(
            asyncio.wait_for(
                shared_mod.handle(
                    _ClientConnectReader(_connect_header_lines(lease)),
                    client_writer,
                    mgr,
                    require_lease=True,
                ),
                2.0,
            )
        )

    assert b"200 Connection established" in bytes(client_writer.payload)
    assert lease.accounting_uncertain is False
    assert lease.usable is True
    assert lease.upstream_repins == 1
    assert lease.upstream == ("pool.invalid", 10001, "u", "p")
    assert lease.down_bytes == len(_DEAD_EXIT_RESPONSE) + len(_LIVE_CONNECT_HEAD)
    assert lease.reserved_bytes == 0
    assert "dead exit on first tunnel" in caplog.text


def test_dead_exit_body_by_content_length_without_eof_fails_over(
    shared_mod, monkeypatch, caplog
):
    # The exit does not close the socket, but its Content-Length proves the
    # tail: the response is fully observed and the lease may still re-pin.
    mgr = _FakeManager(
        ["http://u:p@pool.invalid:10000", "http://u:p@pool.invalid:10001"]
    )
    lease = _make_sofascore_lease(shared_mod, mgr)
    _shrink_failover_timeouts(shared_mod, monkeypatch)
    _relax_provider_head_timeout(shared_mod, monkeypatch)

    opens = []

    async def fake_open(host, port):
        opens.append((host, port))
        if len(opens) == 1:
            return (
                _FakeUpstreamReader(_DEAD_EXIT_RESPONSE, block_when_empty=True),
                _FakeUpstreamWriter(),
            )
        return _FakeUpstreamReader(_LIVE_CONNECT_HEAD), _FakeUpstreamWriter()

    _patch_upstream_opener(shared_mod, monkeypatch, fake_open)

    client_writer = _ClientWriter()
    with caplog.at_level("WARNING"):
        asyncio.run(
            asyncio.wait_for(
                shared_mod.handle(
                    _ClientConnectReader(_connect_header_lines(lease)),
                    client_writer,
                    mgr,
                    require_lease=True,
                ),
                2.0,
            )
        )

    assert b"200 Connection established" in bytes(client_writer.payload)
    assert lease.accounting_uncertain is False
    assert lease.usable is True
    assert lease.upstream_repins == 1
    assert lease.down_bytes == len(_DEAD_EXIT_RESPONSE) + len(_LIVE_CONNECT_HEAD)
    assert "dead exit on first tunnel" in caplog.text


def test_dead_exit_failover_is_refused_after_first_provider_payload_byte(
    shared_mod, monkeypatch
):
    # Not the first tunnel any more: the dead-exit policy is byte-based, so a
    # rejected CONNECT still latches — now with an attributable reason.
    mgr = _FakeManager(
        ["http://u:p@pool.invalid:10000", "http://u:p@pool.invalid:10001"]
    )
    lease = _make_sofascore_lease(shared_mod, mgr)
    shared_mod._account_lease_bytes(lease, "www.sofascore.com", "down", 1)
    _shrink_failover_timeouts(shared_mod, monkeypatch)
    _relax_provider_head_timeout(shared_mod, monkeypatch)

    async def fake_open(host, port):
        return _FakeUpstreamReader(_DEAD_EXIT_RESPONSE), _FakeUpstreamWriter()

    _patch_upstream_opener(shared_mod, monkeypatch, fake_open)

    client_writer = _ClientWriter()
    asyncio.run(
        asyncio.wait_for(
            shared_mod.handle(
                _ClientConnectReader(_connect_header_lines(lease)),
                client_writer,
                mgr,
                require_lease=True,
            ),
            2.0,
        )
    )

    assert b"502 Bad Gateway" in bytes(client_writer.payload)
    assert lease.accounting_uncertain is False
    assert lease.provider_rejected_connects == 1
    assert lease.down_bytes == 1 + len(_DEAD_EXIT_RESPONSE)
    assert lease.upstream_repins == 0
    assert lease.upstream == ("pool.invalid", 10000, "u", "p")


def test_dead_exit_response_over_cap_keeps_latch(shared_mod, monkeypatch, caplog):
    # An unbounded error page is not a dead-exit signature: stop reading at the
    # cap and retain every unproven escrow byte.
    mgr = _FakeManager(
        ["http://u:p@pool.invalid:10000", "http://u:p@pool.invalid:10001"]
    )
    lease = _make_sofascore_lease(shared_mod, mgr, budget=65536)
    _shrink_failover_timeouts(shared_mod, monkeypatch)
    _relax_provider_head_timeout(shared_mod, monkeypatch)

    head = b"HTTP/1.1 502 Bad Gateway\r\nConnection: close\r\n\r\n"

    async def fake_open(host, port):
        return _FakeUpstreamReader(head + b"x" * 2000), _FakeUpstreamWriter()

    _patch_upstream_opener(shared_mod, monkeypatch, fake_open)

    client_writer = _ClientWriter()
    with caplog.at_level("WARNING"):
        asyncio.run(
            asyncio.wait_for(
                shared_mod.handle(
                    _ClientConnectReader(_connect_header_lines(lease)),
                    client_writer,
                    mgr,
                    require_lease=True,
                ),
                2.0,
            )
        )

    assert lease.accounting_uncertain is True
    assert lease.accounting_uncertain_reason == "provider_connect_rejected_502"
    assert lease.upstream_repins == 0
    assert (
        lease.down_bytes
        <= len(head) + shared_mod.DEAD_EXIT_RESPONSE_MAX_BYTES
    )
    assert "did not end within" in caplog.text


def test_dead_exit_response_without_eof_keeps_latch(shared_mod, monkeypatch):
    # No Content-Length and no close: the tail stays unprovable, so the lease
    # must latch instead of re-pinning onto an unknown provider bill.
    mgr = _FakeManager(
        ["http://u:p@pool.invalid:10000", "http://u:p@pool.invalid:10001"]
    )
    lease = _make_sofascore_lease(shared_mod, mgr)
    _shrink_failover_timeouts(shared_mod, monkeypatch)
    _relax_provider_head_timeout(shared_mod, monkeypatch)
    monkeypatch.setattr(
        shared_mod, "LEASE_CLIENT_HANGUP_DRAIN_SECONDS", 0.02, raising=False
    )

    head = b"HTTP/1.1 502 Bad Gateway\r\nConnection: close\r\n\r\n"

    async def fake_open(host, port):
        return (
            _FakeUpstreamReader(head + b"partial", block_when_empty=True),
            _FakeUpstreamWriter(),
        )

    _patch_upstream_opener(shared_mod, monkeypatch, fake_open)

    client_writer = _ClientWriter()
    asyncio.run(
        asyncio.wait_for(
            shared_mod.handle(
                _ClientConnectReader(_connect_header_lines(lease)),
                client_writer,
                mgr,
                require_lease=True,
            ),
            2.0,
        )
    )

    assert lease.accounting_uncertain is True
    assert lease.accounting_uncertain_reason == "provider_connect_rejected_502"
    assert lease.upstream_repins == 0


def _dead_exit_handle(shared_mod, lease, mgr):
    client_writer = _ClientWriter()
    asyncio.run(
        asyncio.wait_for(
            shared_mod.handle(
                _ClientConnectReader(_connect_header_lines(lease)),
                client_writer,
                mgr,
                require_lease=True,
            ),
            2.0,
        )
    )
    return client_writer


# --- #1389-B: upstream failure class, connect_rejected, tunnels, /health ----


def _make_transfermarkt_lease(mod, mgr, *, budget=4096):
    mod.LEASES.clear()
    mod.LEASE_TOKENS.clear()
    mod.TRANSFERMARKT_DAGRUN_BUDGET_BYTES = budget
    return mod._create_lease(
        mgr,
        max_bytes=budget,
        ttl_seconds=30,
        metadata={
            "dag_id": "dag_ingest_transfermarkt",
            "run_id": "run-1389b",
            "task_id": "capture",
            "canonical_url": "https://www.transfermarkt.com/x",
        },
        require_context=True,
    )


def _ledger_events(mod):
    path = Path(mod.LEDGER_PATH)
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines() if line]


def _tm_connect(mod, lease, mgr, host="www.transfermarkt.com"):
    client_writer = _ClientWriter()
    asyncio.run(
        asyncio.wait_for(
            mod.handle(
                _ClientConnectReader(_connect_header_lines(lease, host=host)),
                client_writer,
                mgr,
                require_lease=True,
            ),
            2.0,
        )
    )
    return client_writer


def _socket_connect(mod, lease, mgr, host="www.transfermarkt.com"):
    """Drive one CONNECT through a real local socket and read until EOF.

    A real transport drops bytes written after ``close()``, so this proves the
    classed 502 is queued before any latch closes the client leg.
    """

    async def scenario():
        server = await asyncio.start_server(
            lambda r, w: mod.handle(r, w, mgr, require_lease=True),
            "127.0.0.1",
            0,
        )
        port = server.sockets[0].getsockname()[1]
        async with server:
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            writer.write(b"".join(_connect_header_lines(lease, host=host)))
            await writer.drain()
            data = await asyncio.wait_for(reader.read(), 2.0)
            writer.close()
            return data

    return asyncio.run(scenario())


def test_upstream_407_is_classified_to_client_and_ledger(shared_mod, monkeypatch):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    lease = _make_transfermarkt_lease(shared_mod, mgr)
    _relax_provider_head_timeout(shared_mod, monkeypatch)

    async def fake_open(host, port):
        return (
            _FakeUpstreamReader(
                b"HTTP/1.1 407 Proxy Authentication Required\r\n\r\n"
            ),
            _FakeUpstreamWriter(),
        )

    # Only the gateway seam: the test itself dials the local server for real.
    monkeypatch.setattr(shared_mod, "_open_upstream_connection", fake_open)
    payload = _socket_connect(shared_mod, lease, mgr)

    assert payload.startswith(b"HTTP/1.1 502 Bad Gateway (upstream=407)\r\n")
    assert b"X-Proxy-Upstream-Status: 407\r\n" in payload
    assert payload.endswith(b"\r\n\r\n407")
    rejected = [
        e for e in _ledger_events(shared_mod) if e["event_type"] == "connect_rejected"
    ]
    assert [e["reason"] for e in rejected] == ["407"]
    assert rejected[0]["lease_id"] == lease.lease_id
    assert lease.tunnels_total == 0


def test_upstream_head_timeout_is_classified_as_timeout(shared_mod, monkeypatch):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    lease = _make_transfermarkt_lease(shared_mod, mgr)
    _shrink_failover_timeouts(shared_mod, monkeypatch)

    async def fake_open(host, port):
        return (
            _FakeUpstreamReader(block_when_empty=True),
            _FakeUpstreamWriter(),
        )

    monkeypatch.setattr(shared_mod, "_open_upstream_connection", fake_open)
    payload = _socket_connect(shared_mod, lease, mgr)

    assert lease.accounting_uncertain_reason == "provider_head_timeout"
    assert payload.startswith(b"HTTP/1.1 502 Bad Gateway (upstream=timeout)\r\n")
    assert b"X-Proxy-Upstream-Status: timeout\r\n" in payload
    assert [
        e["reason"]
        for e in _ledger_events(shared_mod)
        if e["event_type"] == "connect_rejected"
    ] == ["timeout"]
    assert shared_mod._dead_exit_count() == 1


def test_lease_closed_counts_successful_tunnels(shared_mod, monkeypatch):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    lease = _make_transfermarkt_lease(shared_mod, mgr)
    _relax_provider_head_timeout(shared_mod, monkeypatch)

    async def fake_open(host, port):
        return _FakeUpstreamReader(_LIVE_CONNECT_HEAD), _FakeUpstreamWriter()

    _patch_upstream_opener(shared_mod, monkeypatch, fake_open)
    for _ in range(3):
        payload = bytes(_tm_connect(shared_mod, lease, mgr).payload)
        assert payload.startswith(b"HTTP/1.1 200 Connection established")
    assert lease.report()["tunnels_total"] == 3

    asyncio.run(shared_mod._close_lease(lease, completed=True))

    closed = [
        e for e in _ledger_events(shared_mod) if e["event_type"] == "lease_closed"
    ]
    assert [e["tunnels_total"] for e in closed] == [3]


@pytest.mark.parametrize(
    ("pool", "dead", "ratio", "pool_status"),
    [(2, 1, 0.5, "ok"), (3, 2, 1 / 3, "degraded"), (0, 0, None, "ok")],
)
def test_health_reports_live_exit_share(shared_mod, pool, dead, ratio, pool_status):
    shared_mod.DEAD_EXITS.clear()
    for index in range(dead):
        shared_mod._mark_exit_dead(("pool.invalid", 10000 + index, "u", "p"))

    health = shared_mod._service_health_report(SimpleNamespace(total_count=pool))

    assert health["status"] == "ok"
    assert health["configured_pool_count"] == pool
    assert health["live_exit_count"] == pool - dead
    assert health["dead_exit_count"] == dead
    assert health["live_exit_ratio"] == ratio
    assert health["exit_pool_status"] == pool_status


def test_refused_dial_and_non_200_connect_mark_exits_dead(shared_mod, monkeypatch):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    shared_mod.DEAD_EXITS.clear()
    lease = _make_transfermarkt_lease(shared_mod, mgr)
    _relax_provider_head_timeout(shared_mod, monkeypatch)

    async def refused(host, port):
        raise ConnectionRefusedError("refused")

    _patch_upstream_opener(shared_mod, monkeypatch, refused)
    payload = bytes(_tm_connect(shared_mod, lease, mgr).payload)

    assert b"502 Bad Gateway (upstream=dial_error)" in payload
    health = shared_mod._service_health_report(mgr)
    assert (health["dead_exit_count"], health["live_exit_ratio"]) == (1, 0.0)
    assert health["exit_pool_status"] == "degraded"

    shared_mod.DEAD_EXITS.clear()
    mgr2 = _FakeManager(["http://u:p@pool.invalid:10001", "http://u:p@pool.invalid:10002"])
    lease2 = _make_transfermarkt_lease(shared_mod, mgr2)

    async def rejecting(host, port):
        return (
            _FakeUpstreamReader(b"HTTP/1.1 502 Bad Gateway\r\n\r\n"),
            _FakeUpstreamWriter(),
        )

    _patch_upstream_opener(shared_mod, monkeypatch, rejecting)
    _tm_connect(shared_mod, lease2, mgr2)

    health = shared_mod._service_health_report(mgr2)
    assert (health["dead_exit_count"], health["live_exit_ratio"]) == (1, 0.5)
    assert health["status"] == "ok"


def test_backfill_pool_failures_do_not_count_against_production_pool(
    shared_mod, monkeypatch
):
    production_mgr = _FakeManager(["http://u:p@production.invalid:10000"])
    backfill_mgr = _FakeManager(["http://u:p@backfill.invalid:10000"])
    shared_mod.DEAD_EXITS.clear()
    shared_mod.URL_BUDGET_BYTES = 24 * 1024 * 1024
    shared_mod.TRANSFERMARKT_BACKFILL_DAGRUN_BUDGET_BYTES = 4096
    shared_mod.TRANSFERMARKT_BACKFILL_PROXY_MANAGER = backfill_mgr
    lease = shared_mod._create_lease(
        backfill_mgr,
        max_bytes=4096,
        ttl_seconds=30,
        metadata={
            "dag_id": "dag_backfill_transfermarkt",
            "run_id": "scheduled__history",
            "task_id": "capture_scope",
            "canonical_url": "https://www.transfermarkt.com/history",
        },
    )
    assert lease.source == "transfermarkt_backfill"

    async def refused(host, port):
        raise ConnectionRefusedError("refused")

    _patch_upstream_opener(shared_mod, monkeypatch, refused)
    payload = bytes(_tm_connect(shared_mod, lease, backfill_mgr).payload)

    assert b"502 Bad Gateway (upstream=dial_error)" in payload
    health = shared_mod._service_health_report(production_mgr)
    assert health["dead_exit_count"] == 0
    assert health["live_exit_ratio"] == 1.0
    assert health["exit_pool_status"] == "ok"


def test_lease_ttl_timeout_is_not_blamed_on_the_exit(shared_mod, monkeypatch):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    shared_mod.DEAD_EXITS.clear()
    lease = _make_transfermarkt_lease(shared_mod, mgr)
    _relax_provider_head_timeout(shared_mod, monkeypatch)
    lease.expires_at = shared_mod._wall_time() + 0.05

    async def fake_open(host, port):
        return _FakeUpstreamReader(block_when_empty=True), _FakeUpstreamWriter()

    monkeypatch.setattr(shared_mod, "_open_upstream_connection", fake_open)
    payload = _socket_connect(shared_mod, lease, mgr)

    assert payload.startswith(
        b"HTTP/1.1 502 Bad Gateway (upstream=lease_expired)\r\n"
    )
    assert shared_mod.DEAD_EXITS == {}


def test_successful_connect_clears_the_dead_mark(shared_mod, monkeypatch):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    shared_mod.DEAD_EXITS.clear()
    shared_mod._mark_exit_dead(("pool.invalid", 10000, "u", "p"))
    lease = _make_transfermarkt_lease(shared_mod, mgr)
    _relax_provider_head_timeout(shared_mod, monkeypatch)

    async def fake_open(host, port):
        return _FakeUpstreamReader(_LIVE_CONNECT_HEAD), _FakeUpstreamWriter()

    _patch_upstream_opener(shared_mod, monkeypatch, fake_open)
    payload = bytes(_tm_connect(shared_mod, lease, mgr).payload)

    assert payload.startswith(b"HTTP/1.1 200 Connection established")
    assert shared_mod.DEAD_EXITS == {}


def test_lease_closed_during_dial_gets_no_200_and_no_pumps(shared_mod, monkeypatch):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    lease = _make_transfermarkt_lease(shared_mod, mgr)
    _relax_provider_head_timeout(shared_mod, monkeypatch)
    upstream_writer = _FakeUpstreamWriter()

    class ClosingReader(_FakeUpstreamReader):
        async def read(self, size):
            # _close_lease/reaper lands while the provider head is in flight.
            lease.closed = True
            return await super().read(size)

    async def fake_open(host, port):
        return ClosingReader(_LIVE_CONNECT_HEAD), upstream_writer

    _patch_upstream_opener(shared_mod, monkeypatch, fake_open)
    client_writer = _ClientWriter()
    asyncio.run(
        asyncio.wait_for(
            shared_mod.handle(
                _ClientConnectReader(
                    _connect_header_lines(lease, host="www.transfermarkt.com"),
                    tunnel_payload=b"client-bytes",
                ),
                client_writer,
                mgr,
                require_lease=True,
            ),
            2.0,
        )
    )

    assert b"200 Connection established" not in bytes(client_writer.payload)
    assert client_writer.closed is True
    assert upstream_writer.closed is True
    assert b"client-bytes" not in bytes(upstream_writer.data)
    assert lease.tunnels_total == 0


def test_first_tunnel_dead_exit_class_is_the_provider_code(shared_mod, monkeypatch):
    mgr = _FakeManager(
        ["http://u:p@pool.invalid:10000", "http://u:p@pool.invalid:10001"]
    )
    lease = _make_sofascore_lease(shared_mod, mgr)
    _shrink_failover_timeouts(shared_mod, monkeypatch)
    _relax_provider_head_timeout(shared_mod, monkeypatch)

    async def fake_open(host, port):
        return _FakeUpstreamReader(_DEAD_EXIT_RESPONSE), _FakeUpstreamWriter()

    _patch_upstream_opener(shared_mod, monkeypatch, fake_open)
    payload = bytes(_dead_exit_handle(shared_mod, lease, mgr).payload)

    assert b"502 Bad Gateway (upstream=502)\r\n" in payload
    assert b"dead_exit" not in payload


def test_dead_exit_memory_expires_after_ttl(shared_mod, monkeypatch):
    shared_mod.DEAD_EXITS.clear()
    shared_mod._mark_exit_dead(("pool.invalid", 10000, "u", "p"))
    now = shared_mod.time.monotonic()
    monkeypatch.setattr(
        shared_mod.time,
        "monotonic",
        lambda: now + shared_mod.DEAD_EXIT_TTL_SECONDS + 1,
    )

    health = shared_mod._service_health_report(SimpleNamespace(total_count=1))

    assert health["dead_exit_count"] == 0
    assert health["live_exit_ratio"] == 1.0


@pytest.mark.parametrize(
    "framing",
    [
        b"Content-Length: 11\r\nContent-Length: 11\r\n",
        b"Content-Length: 11\r\nTransfer-Encoding: chunked\r\n",
        b"Content-Length: 0\r\nTransfer-Encoding: chunked\r\n",
        b"Content-Length: +11\r\n",
    ],
    ids=("duplicate", "chunked-with-length", "chunked-zero-length", "non-numeric"),
)
def test_dead_exit_ambiguous_body_framing_keeps_latch(
    shared_mod, monkeypatch, framing
):
    # A repeated/non-numeric Content-Length or any Transfer-Encoding is not a
    # proof of the tail: without a provider EOF the escrow must stay retained.
    mgr = _FakeManager(
        ["http://u:p@pool.invalid:10000", "http://u:p@pool.invalid:10001"]
    )
    lease = _make_sofascore_lease(shared_mod, mgr)
    _shrink_failover_timeouts(shared_mod, monkeypatch)
    _relax_provider_head_timeout(shared_mod, monkeypatch)
    monkeypatch.setattr(
        shared_mod, "LEASE_CLIENT_HANGUP_DRAIN_SECONDS", 0.02, raising=False
    )

    response = (
        b"HTTP/1.1 502 Bad Gateway\r\n" + framing + b"Connection: close\r\n\r\n"
        b"dead-exit!!"
    )

    async def fake_open(host, port):
        return (
            _FakeUpstreamReader(response, block_when_empty=True),
            _FakeUpstreamWriter(),
        )

    _patch_upstream_opener(shared_mod, monkeypatch, fake_open)

    client_writer = _dead_exit_handle(shared_mod, lease, mgr)

    assert b"502 Bad Gateway" in bytes(client_writer.payload)
    assert lease.accounting_uncertain is True
    assert lease.accounting_uncertain_reason == "provider_connect_rejected_502"
    assert lease.upstream_repins == 0


def test_two_drained_dead_exits_in_a_row_each_get_the_full_byte_cap(
    shared_mod, monkeypatch, caplog
):
    # The response cap is per attempt. Two 600-byte rejections must both be
    # drained and re-pinned; a per-call cap would latch on the second one.
    mgr = _FakeManager(
        [
            "http://u:p@pool.invalid:10000",
            "http://u:p@pool.invalid:10001",
            "http://u:p@pool.invalid:10002",
        ]
    )
    lease = _make_sofascore_lease(shared_mod, mgr, budget=65536)
    _shrink_failover_timeouts(shared_mod, monkeypatch)
    _relax_provider_head_timeout(shared_mod, monkeypatch)

    dead = (
        b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 600\r\n"
        b"Connection: close\r\n\r\n" + b"d" * 600
    )
    assert len(dead) > shared_mod.DEAD_EXIT_RESPONSE_MAX_BYTES // 2
    opens = []

    async def fake_open(host, port):
        opens.append((host, port))
        if len(opens) <= 2:
            return _FakeUpstreamReader(dead, block_when_empty=True), _FakeUpstreamWriter()
        return _FakeUpstreamReader(_LIVE_CONNECT_HEAD), _FakeUpstreamWriter()

    _patch_upstream_opener(shared_mod, monkeypatch, fake_open)

    with caplog.at_level("WARNING"):
        client_writer = _dead_exit_handle(shared_mod, lease, mgr)

    assert b"200 Connection established" in bytes(client_writer.payload)
    assert lease.accounting_uncertain is False
    assert lease.usable is True
    assert lease.upstream_repins == 2
    assert lease.upstream == ("pool.invalid", 10002, "u", "p")
    assert lease.down_bytes == 2 * len(dead) + len(_LIVE_CONNECT_HEAD)
    assert "did not end within" not in caplog.text


def test_dead_exit_body_length_refuses_a_length_int_cannot_parse(shared_mod):
    # ``isdigit()`` accepts a digit run past CPython's int() limit, where int()
    # raises ValueError out of the tunnel opener without latching anything.
    huge = str(10**9) + "0" * 5000
    assert huge.isdigit()
    lines = [b"Content-Length: " + huge.encode()]
    assert shared_mod._dead_exit_body_length(lines) is None
    assert shared_mod._dead_exit_body_length([b"Content-Length: 600"]) == 600


def test_dead_exit_head_over_cap_keeps_latch_even_with_empty_body(
    shared_mod, monkeypatch
):
    # A head larger than the per-attempt ceiling must not buy a re-pin just
    # because Content-Length proves the body is empty.
    mgr = _FakeManager(
        ["http://u:p@pool.invalid:10000", "http://u:p@pool.invalid:10001"]
    )
    lease = _make_sofascore_lease(shared_mod, mgr, budget=65536)
    _shrink_failover_timeouts(shared_mod, monkeypatch)
    _relax_provider_head_timeout(shared_mod, monkeypatch)

    padding = b"X-Pad: " + b"p" * 1200 + b"\r\n"
    response = (
        b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n"
        + padding
        + b"Connection: close\r\n\r\n"
    )
    assert len(response) > shared_mod.DEAD_EXIT_RESPONSE_MAX_BYTES

    async def fake_open(host, port):
        return _FakeUpstreamReader(response), _FakeUpstreamWriter()

    _patch_upstream_opener(shared_mod, monkeypatch, fake_open)

    client_writer = _dead_exit_handle(shared_mod, lease, mgr)

    assert b"502 Bad Gateway" in bytes(client_writer.payload)
    assert lease.accounting_uncertain is True
    assert lease.accounting_uncertain_reason == "provider_connect_rejected_502"
    assert lease.upstream_repins == 0


def test_drained_dead_exit_does_not_block_a_later_empty_eof_failover(
    shared_mod, monkeypatch
):
    # After a fully metered rejection the lease owns no unproven byte, so the
    # next exit's empty EOF must still be allowed to re-pin.
    mgr = _FakeManager(
        [
            "http://u:p@pool.invalid:10000",
            "http://u:p@pool.invalid:10001",
            "http://u:p@pool.invalid:10002",
        ]
    )
    lease = _make_sofascore_lease(shared_mod, mgr, budget=65536)
    _shrink_failover_timeouts(shared_mod, monkeypatch)
    _relax_provider_head_timeout(shared_mod, monkeypatch)

    opens = []

    async def fake_open(host, port):
        opens.append((host, port))
        if len(opens) == 1:
            return _FakeUpstreamReader(_DEAD_EXIT_RESPONSE), _FakeUpstreamWriter()
        if len(opens) == 2:
            # A closed/reset exit: EOF before any head byte.
            return _FakeUpstreamReader(b""), _FakeUpstreamWriter()
        return _FakeUpstreamReader(_LIVE_CONNECT_HEAD), _FakeUpstreamWriter()

    _patch_upstream_opener(shared_mod, monkeypatch, fake_open)
    client_writer = _dead_exit_handle(shared_mod, lease, mgr)

    assert b"200 Connection established" in bytes(client_writer.payload)
    assert lease.accounting_uncertain is False
    assert lease.usable is True
    assert lease.upstream_repins == 2
    assert lease.upstream == ("pool.invalid", 10002, "u", "p")


def test_pump_cancellation_is_named_in_the_latch_reason(shared_mod):
    # The pump's ``finally`` latches before the caller can attribute a
    # cancellation, and first-cause-wins then freezes that reason: it must name
    # the real cause instead of claiming nothing was swallowed.
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    lease = _make_sofascore_lease(shared_mod, mgr)
    # Every remaining byte is reserved elsewhere, so the down pump parks in
    # _wait_for_reservation_turnover with the lease still usable.
    shared_mod._reserve_lease_bytes(lease, shared_mod._lease_remaining(lease))

    async def scenario():
        task = asyncio.ensure_future(
            shared_mod._pump(
                _FakeUpstreamReader(b"", block_when_empty=True),
                _ClientWriter(),
                "www.sofascore.com",
                {},
                lease=lease,
                direction="down",
            )
        )
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(asyncio.wait_for(scenario(), 2.0))

    assert lease.accounting_uncertain is True
    assert lease.accounting_uncertain_reason == (
        "pump_exit_without_provider_eof:CancelledError"
    )


def test_dead_exit_failover_refuses_when_another_tunnel_billed_bytes(
    shared_mod, monkeypatch
):
    # The proof is "this call metered every byte the lease was charged". Bytes
    # billed by a concurrent tunnel while the rejection is drained were never
    # proven here, so they must refuse the re-pin instead of certifying it.
    mgr = _FakeManager(
        ["http://u:p@pool.invalid:10000", "http://u:p@pool.invalid:10001"]
    )
    lease = _make_sofascore_lease(shared_mod, mgr)
    _shrink_failover_timeouts(shared_mod, monkeypatch)
    _relax_provider_head_timeout(shared_mod, monkeypatch)

    class _ForeignBillingReader(_FakeUpstreamReader):
        """Another tunnel on the same lease bills 37 bytes mid-drain."""

        def __init__(self, data):
            super().__init__(data)
            self.charged = False

        async def read(self, size):
            chunk = await super().read(size)
            if chunk and not self.charged and not self.buf:
                self.charged = True
                shared_mod._account_lease_bytes(
                    lease, "www.sofascore.com", "down", 37
                )
            return chunk

    opens = []

    async def fake_open(host, port):
        opens.append((host, port))
        if len(opens) == 1:
            return _ForeignBillingReader(_DEAD_EXIT_RESPONSE), _FakeUpstreamWriter()
        return _FakeUpstreamReader(_LIVE_CONNECT_HEAD), _FakeUpstreamWriter()

    _patch_upstream_opener(shared_mod, monkeypatch, fake_open)

    client_writer = _dead_exit_handle(shared_mod, lease, mgr)

    assert b"502 Bad Gateway" in bytes(client_writer.payload)
    assert lease.upstream_repins == 0
    assert lease.upstream == ("pool.invalid", 10000, "u", "p")
    assert opens == [("pool.invalid", 10000)]


# --- #1387: isolated Transfermarkt gateway (--source-mode transfermarkt-only) --

_TM_ONLY_ARGV = [
    "filter_proxy.py",
    "--source-mode",
    "transfermarkt-only",
    "--listen",
    "127.0.0.1:0",
    "--lease-listen",
    "",
    "--max-lease-mb",
    "24",
    "--max-lease-ttl-seconds",
    "3600",
    "--max-active-leases",
    "4",
]


def _boot_transfermarkt_only(shared_mod, monkeypatch, tmp_path, extra_argv=(), env=None):
    """Run the real ``main()`` with real argparse; stub only sockets and pool."""

    argv = [
        *_TM_ONLY_ARGV,
        "--out",
        str(tmp_path / "bytes.json"),
        "--pidfile",
        str(tmp_path / "filter.pid"),
        "--ledger",
        str(tmp_path / "paid_requests.jsonl"),
        "--transfermarkt-permit-state",
        str(tmp_path / "transfermarkt_request_permits.json"),
        *extra_argv,
    ]
    monkeypatch.setattr(shared_mod.sys, "argv", argv)

    monkeypatch.setattr(
        shared_mod,
        "_residential_manager",
        lambda **kwargs: (SimpleNamespace(total_count=2), "test pool"),
    )

    class Server:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

    class StopEvent:
        def set(self):
            return None

        async def wait(self):
            return None

    async def start_server(*_args, **_kwargs):
        return Server()

    monkeypatch.setattr(shared_mod.asyncio, "start_server", start_server)
    monkeypatch.setattr(shared_mod.asyncio, "Event", StopEvent)
    monkeypatch.setattr(
        shared_mod.asyncio,
        "get_running_loop",
        lambda: SimpleNamespace(add_signal_handler=lambda *a: None),
    )
    monkeypatch.setattr(
        shared_mod.asyncio, "ensure_future", lambda coro: coro.close()
    )
    monkeypatch.setenv("PROXY_FILTER_CONTROL_TOKEN", "c" * 32)
    monkeypatch.setenv("TM_PROXY_CONTROL_TOKEN", "t" * 32)
    monkeypatch.delenv("TM_BACKFILL_PROXY_CONTROL_TOKEN", raising=False)
    monkeypatch.delenv("TRANSFERMARKT_BACKFILL_PROXY_POOL_JSON", raising=False)
    for name, value in (env or {}).items():
        monkeypatch.setenv(name, value)
    asyncio.run(shared_mod.main())


def _tm_metadata(dag_id="dag_ingest_transfermarkt"):
    return {
        "dag_id": dag_id,
        "run_id": "scheduled__2026-09-25T04:00:00+00:00",
        "task_id": "run_scope",
        "canonical_url": "https://www.transfermarkt.com/x",
    }


def test_transfermarkt_reserved_streams_survive_restart_and_lease_rotation(shared_mod, tmp_path):
    from scrapers.transfermarkt.streams import TransfermarktStreams
    clock = [0.0]
    path = str(tmp_path / 'streams.json')
    controller = shared_mod.TransfermarktStreamPermitController(
        streams=TransfermarktStreams(history_streams=1), state_path=path,
        clock=lambda: clock[0])

    def request(stream, request_id):
        return controller.request(stream_id=stream,
            traffic_class='transfermarkt' if stream == 'current-0' else 'transfermarkt_backfill',
            dag_id='dag_ingest_transfermarkt' if stream == 'current-0' else 'dag_backfill_transfermarkt',
            run_id='run', request_id=request_id)

    clock[0] = 5
    first = request('history-0', 'old-lease')
    assert first.granted
    assert request('current-0', 'current').granted
    clock[0] = 6
    assert not request('history-0', 'renewed-lease').granted
    clock[0] = 7
    controller = shared_mod.TransfermarktStreamPermitController(
        streams=TransfermarktStreams(history_streams=1), state_path=path,
        clock=lambda: clock[0])
    assert not request('history-0', 'after-restart').granted
    clock[0] = 12
    assert request('history-0', 'after-restart').granted


@pytest.mark.parametrize('status,challenge', [(403, False), (429, False), (405, True)])
def test_transfermarkt_site_feedback_requires_consumed_stream_permit(shared_mod, tmp_path, status, challenge):
    from scrapers.transfermarkt.streams import TransfermarktStreams
    clock = [0.0]
    controller = shared_mod.TransfermarktStreamPermitController(
        streams=TransfermarktStreams(history_streams=1), state_path=str(tmp_path / 'rate.json'),
        clock=lambda: clock[0])
    context = dict(stream_id='history-0', traffic_class='transfermarkt_backfill',
                   dag_id='dag_backfill_transfermarkt', run_id='run', request_id='first')
    clock[0] = 5
    decision = controller.request(**context)
    with pytest.raises(shared_mod.TransfermarktPermitError):
        controller.report_block(stream_id='history-0', permit_id=decision.permit_id,
                                status=status, challenge=challenge)
    controller.consume(**context, permit_id=decision.permit_id, permit_token=decision.permit_token)
    controller.report_block(stream_id='history-0', permit_id=decision.permit_id,
                            status=status, challenge=challenge)
    assert controller.rate.slow['history-0'] == 1805
    assert controller.rate.slow['current-0'] == 0
    # Repeated feedback cannot manufacture a series of three site failures.
    for _ in range(3):
        controller.report_block(stream_id='history-0', permit_id=decision.permit_id,
                                status=status, challenge=challenge)
    if challenge:
        # A human-verification reply holds every stream; repeating it adds nothing.
        assert controller.stop.reason == 'human_verification'
        assert set(controller.rate.pause.values()) == {10805}
    else:
        assert controller.rate.pause['history-0'] == 0
        assert not controller.stop.active
    restarted = shared_mod.TransfermarktStreamPermitController(
        streams=controller.streams, state_path=controller.state_path, clock=lambda: clock[0])
    assert restarted.rate.slow['history-0'] == 1805
    assert restarted.stop.active is challenge


def _stopped_controller(shared_mod, tmp_path, clock, *, reason='addresses_exhausted'):
    """A source held for the given reason by the site's own reported answers."""
    from scrapers.transfermarkt.streams import TransfermarktStreams

    controller = shared_mod.TransfermarktStreamPermitController(
        streams=TransfermarktStreams(history_streams=1), state_path=str(tmp_path / 'stop.json'),
        clock=lambda: clock[0])
    context = dict(stream_id='history-0', traffic_class='transfermarkt_backfill',
                   dag_id='dag_backfill_transfermarkt', run_id='run', request_id='refused-0')
    clock[0] = 5
    for number in range(4 if reason == 'addresses_exhausted' else 1):
        if number:
            # A refused address halves the stream: wait for its slowed interval.
            context['request_id'] = f'refused-{number}'
            clock[0] = controller.rate.ready_at('history-0', clock[0])
        decision = controller.request(**context)
        assert decision.granted
        controller.consume(**context, permit_id=decision.permit_id, permit_token=decision.permit_token)
        controller.report_block(stream_id='history-0', permit_id=decision.permit_id, status=403,
                                challenge=reason == 'human_verification')
    assert controller.stop.reason == reason and not controller.stop.probing
    return controller, controller.stop.until


def _current(request_id):
    return dict(stream_id='current-0', traffic_class='transfermarkt',
                dag_id='dag_ingest_transfermarkt', run_id='run', request_id=request_id)


def test_transfermarkt_source_stop_holds_every_stream_then_admits_one_probe(shared_mod, tmp_path):
    clock = [0.0]
    controller, until = _stopped_controller(shared_mod, tmp_path, clock)
    # Three refusals only slow the stream; the fourth holds the source.
    assert clock[0] == 5 + 3 * 10 and until == clock[0] + 3 * 60 * 60
    assert set(controller.rate.pause.values()) == {until}
    # No stream is granted during the hold, and a caller learns when it ends.
    clock[0] = until - 1
    waiting = controller.request(**_current('waiting'))
    assert not waiting.granted and not waiting.probe and waiting.retry_after_seconds == 1
    # The oldest waiting request becomes the one probe.
    clock[0] = until
    probe = controller.request(**_current('waiting'))
    assert probe.granted and probe.probe
    assert controller.stop.probing and controller.stop.probe_permit_id == probe.permit_id
    # While the probe is out, every stream waits for its answer.
    assert set(controller.rate.pause.values()) == {until + controller.stop.PROBE_TIMEOUT_SECONDS}
    other = controller.request(**_current('other'))
    assert not other.granted and not other.probe
    controller.consume(**_current('waiting'), permit_id=probe.permit_id, permit_token=probe.permit_token)
    with pytest.raises(shared_mod.TransfermarktPermitError, match='probe permit'):
        controller.report_probe_passed(stream_id='current-0', permit_id=other.permit_id)
    controller.report_probe_passed(stream_id='current-0', permit_id=probe.permit_id)
    assert not controller.stop.active and not controller.stop.probing
    assert set(controller.rate.pause.values()) == {until}
    clock[0] = until + 10
    following = controller.request(**_current('other'))
    assert following.granted and not following.probe


def test_transfermarkt_refused_probe_holds_longer_and_stops_probing_after_three(shared_mod, tmp_path):
    clock = [0.0]
    controller, until = _stopped_controller(shared_mod, tmp_path, clock)
    holds = []
    for number in (1, 2):
        clock[0] = until
        name = f'probe-{number}'
        probe = controller.request(**_current(name))
        assert probe.granted and probe.probe
        context = _current(name)
        controller.consume(**context, permit_id=probe.permit_id, permit_token=probe.permit_token)
        controller.report_block(stream_id='current-0', permit_id=probe.permit_id, status=403, challenge=False)
        assert controller.stop.failed_probes == number and not controller.stop.probing
        holds.append(controller.stop.until - until)
        # The held time and the count survive a restart.
        restarted = shared_mod.TransfermarktStreamPermitController(
            streams=controller.streams, state_path=controller.state_path, clock=lambda: clock[0])
        assert restarted.stop.until == controller.stop.until
        assert restarted.stop.failed_probes == number
        until = controller.stop.until
    assert holds == [6 * 60 * 60, 12 * 60 * 60]
    clock[0] = until
    last = controller.request(**_current('probe-3'))
    assert last.granted and last.probe
    controller.consume(**_current('probe-3'), permit_id=last.permit_id, permit_token=last.permit_token)
    controller.report_block(stream_id='current-0', permit_id=last.permit_id, status=429, challenge=False)
    assert controller.stop.needs_owner and controller.stop.failed_probes == 3
    # Three refusals end automatic probing: nothing is granted until the owner acts,
    # and a week later a caller is still told to wait instead of spinning.
    clock[0] = controller.stop.until - 1
    assert not controller.request(**_current('never-probed')).granted
    clock[0] = controller.stop.until + 1
    week_later = controller.request(**_current('week-later'))
    assert not week_later.granted and week_later.retry_after_seconds > 0
    assert controller.paused_until('current-0') > clock[0]
    restarted = shared_mod.TransfermarktStreamPermitController(
        streams=controller.streams, state_path=controller.state_path, clock=lambda: clock[0])
    assert restarted.stop.needs_owner
    controller.resume_by_owner()
    assert not controller.stop.active
    clock[0] += 10
    # The oldest waiting request is served first, as after any other pause.
    assert controller.request(**_current('never-probed')).granted
    with pytest.raises(shared_mod.TransfermarktPermitError, match='no source stop'):
        controller.resume_by_owner()


def _live_probe(controller, clock, name):
    """Take the one probe of a held source on a fresh request and consume it."""
    probe = controller.request(**_current(name))
    assert probe.granted and probe.probe
    context = _current(name)
    controller.consume(**context, permit_id=probe.permit_id, permit_token=probe.permit_token)
    assert controller.stop.probing and controller.stop.probe_sent
    return probe, context


def test_transfermarkt_unsent_and_unreported_probes_do_not_end_a_hold_by_themselves(shared_mod, tmp_path):
    clock = [0.0]
    controller, until = _stopped_controller(shared_mod, tmp_path, clock)
    granted = shared_mod.TransfermarktRequestPermitController.GRANTED_TTL_SECONDS
    timeout = controller.stop.PROBE_TIMEOUT_SECONDS
    # An old gateway ignores the stop record and still honours the held pause.
    old = shared_mod.TransfermarktRequestPermitController(state_path=controller.state_path,
                                                          clock=lambda: clock[0])
    clock[0] = until - 1
    assert not controller.request(**_current('older')).granted
    assert not old.request(traffic_class='transfermarkt', dag_id='dag_ingest_transfermarkt',
                           run_id='run', request_id='legacy').granted
    # The probe goes to the caller asking then, not to an older waiting ticket.
    clock[0] = until
    abandoned = controller.request(**_current('abandoned'))
    assert abandoned.granted and abandoned.probe and not controller.stop.probe_sent
    assert not controller.request(**_current('older')).granted
    # A probe granted but never sent is no probe. While its grant could still be
    # used nothing else is granted; afterwards the stop stands and a probe is due again.
    clock[0] = until + granted - 1
    assert not controller.request(**_current('waiting')).granted
    clock[0] = until + granted
    assert controller.stop.active
    waiting, context = _live_probe(controller, clock, 'waiting')
    assert waiting.permit_id != abandoned.permit_id
    # A probe that was sent and never reported is no evidence of a refusal.
    clock[0] = until + granted + timeout - 1
    assert not controller.request(**_current('after')).granted
    clock[0] = until + granted + timeout
    following = controller.request(**_current('after'))
    assert following.granted and not following.probe and not controller.stop.active


def test_transfermarkt_a_challenge_on_the_probe_counts_as_its_refusal(shared_mod, tmp_path):
    clock = [0.0]
    controller, until = _stopped_controller(shared_mod, tmp_path, clock)
    holds = []
    for number, (status, challenge) in enumerate([(405, True), (202, True), (403, False)], start=1):
        clock[0] = until
        probe, _context = _live_probe(controller, clock, f'probe-{number}')
        controller.report_block(stream_id='current-0', permit_id=probe.permit_id,
                                status=status, challenge=challenge)
        assert controller.stop.failed_probes == number and not controller.stop.probing
        holds.append(controller.stop.until - until)
        until = controller.stop.until
    assert holds == [6 * 60 * 60, 12 * 60 * 60, 7 * 24 * 60 * 60]
    assert controller.stop.needs_owner


@pytest.mark.parametrize('failed_file', ['.source-stop', '.refusals', '.streams-v2'])
def test_transfermarkt_feedback_retried_after_a_failed_write_arms_the_stop_once(
        shared_mod, monkeypatch, tmp_path, failed_file):
    from scrapers.transfermarkt.streams import TransfermarktStreams, calendar_day

    clock = [0.0]
    path = str(tmp_path / ('uncertain' + failed_file + '.json'))
    controller = shared_mod.TransfermarktStreamPermitController(
        streams=TransfermarktStreams(), state_path=path, clock=lambda: clock[0])
    context = _current('attempt')
    clock[0] = 5
    ticket = controller.request(**context)
    controller.consume(**context, permit_id=ticket.permit_id, permit_token=ticket.permit_token)
    original = shared_mod._atomic_private_bytes
    failures = [1]

    def fail_once(target, *args, **kwargs):
        if str(target).endswith(failed_file) and failures[0]:
            failures[0] -= 1
            raise OSError('injected write failure')
        return original(target, *args, **kwargs)

    monkeypatch.setattr(shared_mod, '_atomic_private_bytes', fail_once)
    # The caller is not acknowledged until every state file is durable.
    with pytest.raises(RuntimeError, match='write failed'):
        controller.report_block(stream_id='current-0', permit_id=ticket.permit_id,
                                status=405, challenge=True)
    monkeypatch.setattr(shared_mod, '_atomic_private_bytes', original)
    controller.report_block(stream_id='current-0', permit_id=ticket.permit_id,
                            status=405, challenge=True)
    assert controller.stop.active and controller.stop.reason == 'human_verification'
    # Applied once, whatever came of the writes: one refusal, one stop.
    assert controller.refusals.days == {calendar_day(5): {'requests': 1, 'refusals': 1}}
    restarted = shared_mod.TransfermarktStreamPermitController(
        streams=controller.streams, state_path=path, clock=lambda: clock[0])
    assert restarted.stop.active and restarted.stop.until == controller.stop.until
    assert restarted.refusals.days == {calendar_day(5): {'requests': 1, 'refusals': 1}}


def test_transfermarkt_a_restart_restates_a_hold_whose_pause_was_not_written(shared_mod, monkeypatch, tmp_path):
    from scrapers.transfermarkt.streams import TransfermarktStreams

    clock = [0.0]
    path = str(tmp_path / 'hold-without-pause.json')
    controller = shared_mod.TransfermarktStreamPermitController(
        streams=TransfermarktStreams(), state_path=path, clock=lambda: clock[0])
    context = _current('attempt')
    clock[0] = 5
    ticket = controller.request(**context)
    controller.consume(**context, permit_id=ticket.permit_id, permit_token=ticket.permit_token)
    original = shared_mod._atomic_private_bytes

    def no_pause_file(target, *args, **kwargs):
        if str(target).endswith('.streams-v2'):
            raise OSError('injected write failure')
        return original(target, *args, **kwargs)

    monkeypatch.setattr(shared_mod, '_atomic_private_bytes', no_pause_file)
    with pytest.raises(RuntimeError, match='write failed'):
        controller.report_block(stream_id='current-0', permit_id=ticket.permit_id,
                                status=405, challenge=True)
    monkeypatch.setattr(shared_mod, '_atomic_private_bytes', original)
    # The stop record reached the disk, the pause did not: the restart re-states the hold.
    restarted = shared_mod.TransfermarktStreamPermitController(
        streams=controller.streams, state_path=path, clock=lambda: clock[0])
    until = controller.stop.until
    assert restarted.stop.until == until
    clock[0] = until - 1
    assert not restarted.request(**_current('after-restart')).granted


def test_transfermarkt_a_grant_made_before_a_stop_buys_no_request(shared_mod, tmp_path):
    from scrapers.transfermarkt.streams import TransfermarktStreams

    clock = [0.0]
    controller = shared_mod.TransfermarktStreamPermitController(
        streams=TransfermarktStreams(history_streams=1), state_path=str(tmp_path / 'revoked.json'),
        clock=lambda: clock[0])
    clock[0] = 5
    early = controller.request(**_current('early'))
    assert early.granted            # granted on the current stream, not yet consumed
    held = dict(stream_id='history-0', traffic_class='transfermarkt_backfill',
                dag_id='dag_backfill_transfermarkt', run_id='run', request_id='refused-0')
    for number in range(4):
        held['request_id'] = f'refused-{number}'
        if number:
            clock[0] = controller.rate.ready_at('history-0', clock[0])
        ticket = controller.request(**held)
        controller.consume(**held, permit_id=ticket.permit_id, permit_token=ticket.permit_token)
        controller.report_block(stream_id='history-0', permit_id=ticket.permit_id, status=403, challenge=False)
    assert controller.stop.active and controller.stop.reason == 'addresses_exhausted'
    with pytest.raises(shared_mod.TransfermarktPermitError, match='the source is held'):
        controller.consume(**_current('early'), permit_id=early.permit_id, permit_token=early.permit_token)
    again = controller.request(**_current('early'))
    assert not again.granted and again.retry_after_seconds > 0 and not again.probe


def test_transfermarkt_a_refusal_is_counted_on_the_day_of_its_request(shared_mod, tmp_path):
    from datetime import datetime, timezone

    from scrapers.transfermarkt.streams import TransfermarktStreams, calendar_day

    night = datetime(2026, 11, 27, 21, 0, 0, tzinfo=timezone.utc).timestamp()   # midnight in Moscow
    clock = [0.0]
    path = str(tmp_path / 'around-midnight.json')
    controller = shared_mod.TransfermarktStreamPermitController(
        streams=TransfermarktStreams(), state_path=path, clock=lambda: clock[0])
    context = _current('late')
    clock[0] = night - 1
    ticket = controller.request(**context)
    controller.consume(**context, permit_id=ticket.permit_id, permit_token=ticket.permit_token)
    clock[0] = night + 1
    controller.report_block(stream_id='current-0', permit_id=ticket.permit_id, status=403, challenge=False)
    # The request and its refusal share a day, so no day can refuse more than it asked.
    assert controller.refusals.days == {calendar_day(night - 1): {'requests': 1, 'refusals': 1}}
    assert calendar_day(night) != calendar_day(night - 1)
    restarted = shared_mod.TransfermarktStreamPermitController(
        streams=controller.streams, state_path=path, clock=lambda: clock[0])
    assert restarted.refusals.rate(calendar_day(night - 1)) == {'requests': 1, 'refusals': 1, 'per_100': 100.0}


def test_transfermarkt_owner_resume_survives_a_failed_write_and_a_retry(shared_mod, monkeypatch, tmp_path):
    clock = [0.0]
    controller, _until = _stopped_controller(shared_mod, tmp_path, clock)
    original = shared_mod._atomic_private_bytes

    def no_pause_file(target, *args, **kwargs):
        if str(target).endswith('.streams-v2'):
            raise OSError('injected write failure')
        return original(target, *args, **kwargs)

    monkeypatch.setattr(shared_mod, '_atomic_private_bytes', no_pause_file)
    with pytest.raises(RuntimeError, match='write failed'):
        controller.resume_by_owner()
    # Nothing on disk says the stop is over, so a restart still holds the source.
    monkeypatch.setattr(shared_mod, '_atomic_private_bytes', original)
    restarted = shared_mod.TransfermarktStreamPermitController(
        streams=controller.streams, state_path=controller.state_path, clock=lambda: clock[0])
    assert restarted.stop.active
    controller.resume_by_owner()          # the first process retries
    assert not controller.stop.active
    restarted.resume_by_owner()           # a restarted one can as well
    assert not restarted.stop.active
    clock[0] += 5
    final = shared_mod.TransfermarktStreamPermitController(
        streams=controller.streams, state_path=controller.state_path, clock=lambda: clock[0])
    assert not final.stop.active and max(final.rate.pause.values()) <= clock[0]
    with pytest.raises(shared_mod.TransfermarktPermitError, match='no source stop'):
        final.resume_by_owner()


def test_transfermarkt_nothing_held_reports_no_pause_to_waiting_callers(shared_mod, tmp_path):
    from scrapers.transfermarkt.streams import TransfermarktStreams

    clock = [0.0]
    controller = shared_mod.TransfermarktStreamPermitController(
        streams=TransfermarktStreams(), state_path=str(tmp_path / 'idle.json'), clock=lambda: clock[0])
    clock[0] = 5
    assert controller.request(**_current('first')).granted
    clock[0] = 6
    # A caller waiting only for the stream's own pace is told no pause: the present
    # moment would read as a pause to a caller whose clock runs behind.
    paced = controller.request(**_current('paced'))
    assert not paced.granted and paced.retry_after_seconds == 4
    assert controller.paused_until('current-0') == 0.0


def test_transfermarkt_a_probe_whose_send_was_not_recorded_is_not_heard(shared_mod, monkeypatch, tmp_path):
    from scrapers.transfermarkt.streams import calendar_day

    clock = [0.0]
    controller, until = _stopped_controller(shared_mod, tmp_path, clock)
    clock[0] = until
    probe = controller.request(**_current('probe'))
    assert probe.granted and probe.probe and not controller.stop.probe_sent
    before = {day: dict(entry) for day, entry in controller.refusals.days.items()}
    original = shared_mod._atomic_private_bytes

    def no_stop_file(target, *args, **kwargs):
        if str(target).endswith('.source-stop'):
            raise OSError('injected write failure')
        return original(target, *args, **kwargs)

    monkeypatch.setattr(shared_mod, '_atomic_private_bytes', no_stop_file)
    # The caller is refused the consume and sends nothing.
    with pytest.raises(RuntimeError, match='write failed'):
        controller.consume(**_current('probe'), permit_id=probe.permit_id, permit_token=probe.permit_token)
    assert controller.stop.active and controller.stop.probing and not controller.stop.probe_sent
    # The permit made no request, so it takes no feedback: neither a pass nor a refusal.
    with pytest.raises(shared_mod.TransfermarktPermitError):
        controller.report_probe_passed(stream_id='current-0', permit_id=probe.permit_id)
    with pytest.raises(shared_mod.TransfermarktPermitError):
        controller.report_block(stream_id='current-0', permit_id=probe.permit_id,
                                status=403, challenge=False)
    assert controller.refusals.days == before and controller.stop.active
    monkeypatch.setattr(shared_mod, '_atomic_private_bytes', original)
    # The permit is spent and nothing went out: the stop stands, and a new request is the probe.
    clock[0] = until + shared_mod.TransfermarktRequestPermitController.GRANTED_TTL_SECONDS
    second, _context = _live_probe(controller, clock, 'second')
    assert second.permit_id != probe.permit_id and controller.stop.active
    # Only the request that was sent is counted, on its own day.
    assert controller.refusals.days == {
        **before, calendar_day(clock[0]): {
            'requests': before.get(calendar_day(clock[0]), {}).get('requests', 0) + 1,
            'refusals': before.get(calendar_day(clock[0]), {}).get('refusals', 0)}}


def test_transfermarkt_a_probe_grant_whose_record_failed_leaves_no_trace(shared_mod, monkeypatch, tmp_path):
    clock = [0.0]
    controller, until = _stopped_controller(shared_mod, tmp_path, clock)
    original = shared_mod._atomic_private_bytes
    failures = [1]

    def fail_streams_once(target, *args, **kwargs):
        if str(target).endswith('.streams-v2') and failures[0]:
            failures[0] -= 1
            raise OSError('injected write failure')
        return original(target, *args, **kwargs)

    monkeypatch.setattr(shared_mod, '_atomic_private_bytes', fail_streams_once)
    clock[0] = until
    with pytest.raises(RuntimeError, match='write failed'):
        controller.request(**_current('unlucky'))
    unlucky = next(value for key, value in controller._tickets.items() if key[3] == 'unlucky')
    assert unlucky.granted_at is None and not unlucky.probe
    assert controller.stop.active and not controller.stop.probing
    monkeypatch.setattr(shared_mod, '_atomic_private_bytes', original)
    clock[0] = until + 5
    # Later requests are answered rather than failing, and a live request is the probe.
    live, context = _live_probe(controller, clock, 'live')
    assert live.permit_id != unlucky.permit_id
    assert not controller.request(**_current('unlucky')).granted
    controller.report_probe_passed(stream_id='current-0', permit_id=live.permit_id)
    clock[0] += 10
    later = controller.request(**_current('unlucky'))
    assert later.granted and later.permit_id == unlucky.permit_id and not later.probe


def test_transfermarkt_human_verification_reply_holds_the_source_at_once(shared_mod, tmp_path):
    from scrapers.transfermarkt.streams import TransfermarktStreams

    clock = [0.0]
    controller = shared_mod.TransfermarktStreamPermitController(
        streams=TransfermarktStreams(), state_path=str(tmp_path / 'challenge.json'),
        clock=lambda: clock[0])
    context = _current('captcha')
    clock[0] = 5
    ticket = controller.request(**context)
    controller.consume(**context, permit_id=ticket.permit_id, permit_token=ticket.permit_token)
    controller.report_block(stream_id='current-0', permit_id=ticket.permit_id, status=405, challenge=True)
    assert controller.stop.reason == 'human_verification'
    assert set(controller.rate.pause.values()) == {5 + 3 * 60 * 60}
    # Repeating the feedback of one attempt adds nothing to the hold.
    controller.report_block(stream_id='current-0', permit_id=ticket.permit_id, status=405, challenge=True)
    assert controller.stop.until == 5 + 3 * 60 * 60
    assert set(controller.rate.pause.values()) == {5 + 3 * 60 * 60}


def test_transfermarkt_three_refusals_slow_the_stream_without_holding_the_source(shared_mod, tmp_path):
    from scrapers.transfermarkt.streams import TransfermarktStreams

    clock = [0.0]
    controller = shared_mod.TransfermarktStreamPermitController(
        streams=TransfermarktStreams(), state_path=str(tmp_path / 'three.json'),
        clock=lambda: clock[0])
    clock[0] = 5
    for number in range(3):
        context = _current(f'refused-{number}')
        if number:
            clock[0] = controller.rate.ready_at('current-0', clock[0])
        ticket = controller.request(**context)
        controller.consume(**context, permit_id=ticket.permit_id, permit_token=ticket.permit_token)
        assert controller.report_block(stream_id='current-0', permit_id=ticket.permit_id,
                                       status=403, challenge=False) is None
        assert not controller.stop.active and set(controller.rate.pause.values()) == {0}


@pytest.mark.parametrize('damage', ['truncated', 'version', 'reason', 'extra'])
def test_transfermarkt_corrupt_source_stop_record_fails_closed(shared_mod, tmp_path, damage):
    from scrapers.transfermarkt.streams import TransfermarktStreams

    controller, _until = _stopped_controller(shared_mod, tmp_path, [0.0])
    record = Path(controller.stop_path)
    payload = json.loads(record.read_text())
    if damage == 'truncated':
        record.write_text(record.read_text()[:-3])
    elif damage == 'version':
        record.write_text(json.dumps({**payload, 'schema_version': 2}))
    elif damage == 'reason':
        record.write_text(json.dumps({**payload, 'reason': 'blocked'}))
    else:
        record.write_text(json.dumps({**payload, 'note': 'extra'}))
    with pytest.raises(RuntimeError, match='source stop state is corrupt'):
        shared_mod.TransfermarktStreamPermitController(
            streams=TransfermarktStreams(history_streams=1), state_path=controller.state_path,
            clock=lambda: 0)


def test_transfermarkt_refusals_are_counted_per_day_and_survive_a_restart(shared_mod, tmp_path):
    from scrapers.transfermarkt.streams import TransfermarktStreams, calendar_day

    clock = [0.0]
    controller = shared_mod.TransfermarktStreamPermitController(
        streams=TransfermarktStreams(), state_path=str(tmp_path / 'counters.json'),
        clock=lambda: clock[0])
    shared_mod.TRANSFERMARKT_REQUEST_PERMITS = controller
    day = calendar_day(5)
    assert controller.refusals.rate(day) is None   # no request, no rate
    clock[0] = 5
    first = controller.request(**_current('one'))
    controller.consume(**_current('one'), permit_id=first.permit_id, permit_token=first.permit_token)
    # A plain 405 is one exit's answer, not the source refusing the request.
    controller.report_block(stream_id='current-0', permit_id=first.permit_id, status=405, challenge=False)
    assert controller.refusals.rate(day) == {'requests': 1, 'refusals': 0, 'per_100': 0.0}
    clock[0] = 15
    second = controller.request(**_current('two'))
    controller.consume(**_current('two'), permit_id=second.permit_id, permit_token=second.permit_token)
    controller.report_block(stream_id='current-0', permit_id=second.permit_id, status=403, challenge=False)
    controller.report_block(stream_id='current-0', permit_id=second.permit_id, status=403, challenge=False)
    assert controller.refusals.rate(day) == {'requests': 2, 'refusals': 1, 'per_100': 50.0}
    restarted = shared_mod.TransfermarktStreamPermitController(
        streams=controller.streams, state_path=controller.state_path, clock=lambda: clock[0])
    assert restarted.refusals.rate(day) == {'requests': 2, 'refusals': 1, 'per_100': 50.0}
    shared_mod.TRANSFERMARKT_REQUEST_PERMITS = restarted
    shared_mod.TRANSFERMARKT_STREAMS = restarted.streams
    assert shared_mod._transfermarkt_permit_health()['transfermarkt_source_refusals'] == {
        day: {'requests': 2, 'refusals': 1, 'per_100': 50.0}}


def test_transfermarkt_corrupt_refusal_counters_fail_closed(shared_mod, tmp_path):
    from scrapers.transfermarkt.streams import TransfermarktStreams

    controller = shared_mod.TransfermarktStreamPermitController(
        streams=TransfermarktStreams(), state_path=str(tmp_path / 'counters.json'), clock=lambda: 0)
    Path(controller.refusals_path).write_text('{"schema_version": 1, "days": {"x": 1}}')
    with pytest.raises(RuntimeError, match='refusal counters are corrupt'):
        shared_mod.TransfermarktStreamPermitController(
            streams=controller.streams, state_path=controller.state_path, clock=lambda: 0)


def test_transfermarkt_stream_slots_and_exits_do_not_steal_current(shared_mod, monkeypatch, tmp_path):
    _boot_transfermarkt_only(shared_mod, monkeypatch, tmp_path,
                            ['--transfermarkt-history-streams', '2'])
    mgr = _FakeManager(['http://u:p@pool.invalid:10000',
                        'http://u:p@pool.invalid:10001',
                        'http://u:p@pool.invalid:10002',
                        'http://u:p@pool.invalid:10003'])
    shared_mod.TRANSFERMARKT_BACKFILL_PROXY_MANAGER = mgr
    history = []
    for i in range(2):
        history.append(shared_mod._create_lease(mgr, max_bytes=1000, ttl_seconds=60,
            metadata={**_tm_metadata('dag_backfill_transfermarkt'), 'stream_id': f'history-{i}'}))
    current = shared_mod._create_lease(mgr, max_bytes=1000, ttl_seconds=60,
                                     metadata=_tm_metadata())
    assert current.stream_id == 'current-0'
    assert len({lease.upstream for lease in (*history, current)}) == 3
    with pytest.raises(RuntimeError, match='concurrency'):
        shared_mod._create_lease(mgr, max_bytes=1000, ttl_seconds=60,
                                metadata=_tm_metadata('dag_backfill_transfermarkt'))
    # Rotate an exhausted history lease; stream's rate identity is unchanged.
    history[0].closed = True
    replacement = shared_mod._create_lease(mgr, max_bytes=1000, ttl_seconds=60,
        metadata={**_tm_metadata('dag_backfill_transfermarkt'), 'stream_id': 'history-0'})
    assert replacement.stream_id == history[0].stream_id
    assert replacement.upstream not in {current.upstream, history[1].upstream}


def test_transfermarkt_dead_or_occupied_exit_is_never_reissued(shared_mod, monkeypatch, tmp_path):
    _boot_transfermarkt_only(shared_mod, monkeypatch, tmp_path)
    mgr = _FakeManager(['http://u:p@pool.invalid:10000', 'http://u:p@pool.invalid:10001'])
    shared_mod._mark_exit_dead(('pool.invalid', 10000, 'u', 'p'))
    lease = shared_mod._create_lease(mgr, max_bytes=1000, ttl_seconds=60,
                                    metadata=_tm_metadata())
    assert lease.upstream[1] == 10001
    with pytest.raises(RuntimeError, match='unoccupied live'):
        shared_mod._pick_transfermarkt_upstream(mgr)


def test_transfermarkt_history_stays_disabled_even_if_token_configured(shared_mod, monkeypatch, tmp_path):
    _boot_transfermarkt_only(shared_mod, monkeypatch, tmp_path)
    mgr = _FakeManager(['http://u:p@pool.invalid:10000'])
    shared_mod.TRANSFERMARKT_BACKFILL_CONTROL_TOKEN = 'h' * 32
    shared_mod.TRANSFERMARKT_BACKFILL_PROXY_MANAGER = mgr
    assert not shared_mod._service_health_report(mgr)['transfermarkt_backfill_paid_enabled']
    with pytest.raises(RuntimeError, match='concurrency'):
        shared_mod._create_lease(mgr, max_bytes=1000, ttl_seconds=60,
                                metadata=_tm_metadata('dag_backfill_transfermarkt'))
    assert mgr.calls == 0


def test_transfermarkt_history_dead_exit_does_not_degrade_reserved_current(shared_mod, monkeypatch):
    monkeypatch.setattr(shared_mod, 'SOURCE_MODE', shared_mod.TRANSFERMARKT_ONLY_SOURCE_MODE)
    current = _FakeManager(['http://u:p@current.invalid:10000'])
    history = _FakeManager(['http://u:p@history.invalid:10001'])
    monkeypatch.setattr(shared_mod, 'TRANSFERMARKT_BACKFILL_PROXY_MANAGER', history)
    shared_mod._mark_exit_dead(('history.invalid', 10001, 'u', 'p'),
                               lease=SimpleNamespace(source='transfermarkt_backfill'))
    health = shared_mod._service_health_report(current)
    assert health['live_exit_count'] == 1
    assert health['dead_exit_count'] == 0
    assert health['exit_pool_status'] == 'ok'
    assert shared_mod._dead_exit_count() == 1
    with pytest.raises(RuntimeError, match='unoccupied live'):
        shared_mod._pick_transfermarkt_upstream(history)
    assert shared_mod._pick_transfermarkt_upstream(current)[1] == 10000


@pytest.mark.parametrize('lease', [None, SimpleNamespace(source='transfermarkt')])
def test_transfermarkt_current_dead_exit_still_degrades_current_and_expires(shared_mod, monkeypatch, lease):
    monkeypatch.setattr(shared_mod, 'SOURCE_MODE', shared_mod.TRANSFERMARKT_ONLY_SOURCE_MODE)
    clock = [10.0]
    monkeypatch.setattr(shared_mod.time, 'monotonic', lambda: clock[0])
    current = _FakeManager(['http://u:p@current.invalid:10000'])
    shared_mod._mark_exit_dead(('current.invalid', 10000, 'u', 'p'), lease=lease)
    health = shared_mod._service_health_report(current)
    assert health['live_exit_count'] == 0 and health['dead_exit_count'] == 1
    assert health['exit_pool_status'] == 'degraded'
    clock[0] += shared_mod.DEAD_EXIT_TTL_SECONDS
    assert shared_mod._service_health_report(current)['live_exit_count'] == 1
    assert shared_mod.DEAD_EXITS == {}
    assert shared_mod.DEAD_EXIT_SOURCES == {}


def test_shared_dead_exit_health_retains_existing_global_contract(shared_mod, monkeypatch):
    monkeypatch.setattr(shared_mod, 'SOURCE_MODE', 'shared-no-whoscored')
    current = _FakeManager(['http://u:p@current.invalid:10000'])
    shared_mod._mark_exit_dead(('history.invalid', 10001, 'u', 'p'),
                               lease=SimpleNamespace(source='transfermarkt_backfill'))
    assert shared_mod._dead_exit_count() == 0
    shared_mod._mark_exit_dead(('another.invalid', 10002, 'u', 'p'))
    assert shared_mod._service_health_report(current)['live_exit_count'] == 0


def test_transfermarkt_rate_file_remains_readable_by_legacy_gateway(shared_mod, tmp_path):
    from scrapers.transfermarkt.streams import TransfermarktStreams
    clock = [0.0]
    path = str(tmp_path / 'rollback.json')
    controller = shared_mod.TransfermarktStreamPermitController(
        streams=TransfermarktStreams(history_streams=1), state_path=path, clock=lambda: clock[0])
    context = dict(stream_id='history-0', traffic_class='transfermarkt_backfill',
        dag_id='dag_backfill_transfermarkt', run_id='r', request_id='a')
    clock[0] = 5
    ticket = controller.request(**context)
    controller.consume(**context, permit_id=ticket.permit_id, permit_token=ticket.permit_token)
    controller.report_block(stream_id='history-0', permit_id=ticket.permit_id, status=403, challenge=False)
    clock[0] = 6
    old = shared_mod.TransfermarktRequestPermitController(state_path=path, clock=lambda: clock[0])
    assert not old.request(traffic_class='transfermarkt', dag_id='dag_ingest_transfermarkt',
                           run_id='r', request_id='rollback').granted
    assert json.loads(Path(path).read_text())['schema_version'] == 1
    # Reloading v2 does not turn the conservative rollback fence into a
    # 30-minute outage of the unblocked current stream.
    new = shared_mod.TransfermarktStreamPermitController(
        streams=controller.streams, state_path=path, clock=lambda: clock[0])
    assert new.rate.ready_at('current-0', 6) == 11
    assert new.rate.slow['history-0'] == 1805


def test_transfermarkt_failed_sidecar_write_keeps_rollback_fence_and_feedback_once(shared_mod, monkeypatch, tmp_path):
    from scrapers.transfermarkt.streams import TransfermarktStreams
    clock = [0.0]
    path = str(tmp_path / 'uncertain-feedback.json')
    controller = shared_mod.TransfermarktStreamPermitController(
        streams=TransfermarktStreams(history_streams=1), state_path=path, clock=lambda: clock[0])
    context = dict(stream_id='history-0', traffic_class='transfermarkt_backfill',
                   dag_id='dag_backfill_transfermarkt', run_id='r', request_id='a')
    clock[0] = 5
    ticket = controller.request(**context)
    controller.consume(**context, permit_id=ticket.permit_id, permit_token=ticket.permit_token)
    original = shared_mod._atomic_private_bytes
    failures = [2]
    def fail_sidecar(target, *args, **kwargs):
        if str(target).endswith('.streams-v2') and failures[0]:
            failures[0] -= 1
            raise OSError('injected sidecar failure')
        return original(target, *args, **kwargs)
    monkeypatch.setattr(shared_mod, '_atomic_private_bytes', fail_sidecar)
    for _ in range(2):
        with pytest.raises(RuntimeError, match='state write failed'):
            controller.report_block(stream_id='history-0', permit_id=ticket.permit_id,
                                    status=403, challenge=False)
    # No successful response acknowledged the uncertain write, but the old
    # gateway already has the conservative durable fence before v2 is retried.
    clock[0] = 10
    old = shared_mod.TransfermarktRequestPermitController(state_path=path, clock=lambda: clock[0])
    assert not old.request(traffic_class='transfermarkt', dag_id='dag_ingest_transfermarkt',
                           run_id='r', request_id='rollback').granted
    controller.report_block(stream_id='history-0', permit_id=ticket.permit_id,
                            status=403, challenge=False)
    assert controller.rate.blocks == [('history-0', 5.0)]
    assert controller.rate.pause['history-0'] == 0
    assert controller.rate.slow['history-0'] == 1805
    new = shared_mod.TransfermarktStreamPermitController(
        streams=controller.streams, state_path=path, clock=lambda: clock[0])
    assert new.rate.blocks == [('history-0', 5.0)]
    assert new.rate.slow['history-0'] == 1805


def test_transfermarkt_missing_pause_key_is_corruption(shared_mod, tmp_path):
    from scrapers.transfermarkt.streams import TransfermarktStreams
    path = str(tmp_path / 'missing-key.json')
    controller = shared_mod.TransfermarktStreamPermitController(
        streams=TransfermarktStreams(history_streams=1), state_path=path, clock=lambda: 0)
    payload = json.loads(Path(controller.stream_state_path).read_text())
    del payload['rate']['pause']['history-0']
    Path(controller.stream_state_path).write_text(json.dumps(payload))
    with pytest.raises(RuntimeError, match='state is corrupt'):
        shared_mod.TransfermarktStreamPermitController(
            streams=controller.streams, state_path=path, clock=lambda: 5)


def test_transfermarkt_stream_control_binds_lease_and_feedback(shared_mod, monkeypatch, tmp_path):
    from scrapers.transfermarkt.streams import TransfermarktStreams
    clock = [0.0]
    _boot_transfermarkt_only(shared_mod, monkeypatch, tmp_path)
    monkeypatch.setattr(shared_mod, '_wall_time', lambda: clock[0])
    shared_mod.TRANSFERMARKT_REQUEST_PERMITS = shared_mod.TransfermarktStreamPermitController(
        streams=TransfermarktStreams(), state_path=str(tmp_path / 'control-rate.json'),
        clock=lambda: clock[0])
    mgr = _FakeManager(['http://u:p@pool.invalid:10000'])
    lease = shared_mod._create_lease(mgr, max_bytes=1000, ttl_seconds=60,
                                    metadata=_tm_metadata())

    def invoke(payload, suffix=''):
        data = json.dumps(payload).encode()
        class Reader:
            async def readexactly(self, length):
                return data
        class Writer:
            def __init__(self):
                self.payload = bytearray()
            def write(self, value):
                self.payload.extend(value)
            async def drain(self):
                pass
            def close(self):
                pass
        writer = Writer()
        asyncio.run(shared_mod._handle_control('POST',
            '/v1/transfermarkt/request-permits' + suffix,
            {'content-length': str(len(data)), 'x-proxy-control-token': 't' * 32},
            Reader(), writer, mgr))
        head, body = bytes(writer.payload).split(b'\r\n\r\n', 1)
        return int(head.split()[1]), json.loads(body)

    payload = dict(dag_id=lease.dag_id, run_id=lease.run_id, request_id='attempt',
                   lease_id=lease.lease_id, lease_token=lease.token)
    assert invoke({**payload, 'lease_token': 'wrong'})[0] == 409
    # A genuine gateway 429 means pending, not a site failure.
    assert invoke(payload)[0] == 429
    assert shared_mod.TRANSFERMARKT_REQUEST_PERMITS.rate.blocks == []
    clock[0] = 5
    status, decision = invoke(payload)
    assert status == 200
    proof = dict(permit_id=decision['permit_id'], permit_token=decision['permit_token'])
    assert invoke({**payload, **proof}, '/consume')[0] == 200
    feedback = {**payload, 'permit_id': decision['permit_id'], 'status': 429, 'challenge': False}
    assert invoke(feedback, '/site-block')[0] == 200
    assert shared_mod.TRANSFERMARKT_REQUEST_PERMITS.rate.slow['current-0'] == 1805
    assert invoke({**feedback, 'request_id': 'other-attempt'}, '/site-block')[0] == 409


def test_transfermarkt_probe_feedback_and_owner_resume_are_controlled(shared_mod, monkeypatch, tmp_path):
    from scrapers.transfermarkt.streams import TransfermarktStreams
    clock = [0.0]
    _boot_transfermarkt_only(shared_mod, monkeypatch, tmp_path)
    monkeypatch.setattr(shared_mod, '_wall_time', lambda: clock[0])
    controller = shared_mod.TransfermarktStreamPermitController(
        streams=TransfermarktStreams(), state_path=str(tmp_path / 'stop-control.json'),
        clock=lambda: clock[0])
    shared_mod.TRANSFERMARKT_REQUEST_PERMITS = controller
    mgr = _FakeManager(['http://u:p@pool.invalid:10000'])
    lease = shared_mod._create_lease(mgr, max_bytes=1000, ttl_seconds=60, metadata=_tm_metadata())

    def invoke(path, payload, token='t' * 32):
        data = json.dumps(payload).encode()
        class Reader:
            async def readexactly(self, length):
                return data
        class Writer:
            def __init__(self):
                self.payload = bytearray()
            def write(self, value):
                self.payload.extend(value)
            async def drain(self):
                pass
            def close(self):
                pass
        writer = Writer()
        asyncio.run(shared_mod._handle_control('POST', path,
            {'content-length': str(len(data)), 'x-proxy-control-token': token},
            Reader(), writer, mgr))
        head, body = bytes(writer.payload).split(b'\r\n\r\n', 1)
        return int(head.split()[1]), json.loads(body)

    permits = '/v1/transfermarkt/request-permits'
    held = dict(dag_id=lease.dag_id, run_id=lease.run_id, request_id='attempt',
                lease_id=lease.lease_id, lease_token=lease.token)
    clock[0] = 5
    status, decision = invoke(permits, held)
    assert status == 200 and decision['probe'] is False
    consumed = {**held, 'permit_id': decision['permit_id'], 'permit_token': decision['permit_token']}
    assert invoke(permits + '/consume', consumed)[0] == 200
    heard = {**held, 'permit_id': decision['permit_id']}
    assert invoke(permits + '/probe-ok', heard)[0] == 409  # no probe is out
    clock[0] = 6
    status, paced = invoke(permits, {**held, 'request_id': 'paced'})
    assert (status, paced['paused_until_epoch'], paced['retry_after_seconds']) == (429, 0.0, 4)
    assert invoke(permits + '/site-block', {**heard, 'status': 405, 'challenge': True})[0] == 200
    assert controller.stop.reason == 'human_verification'
    # Nothing is granted until the hold ends; the one probe then reports back.
    # A lease cannot outlive the hold, so the probe arrives on a fresh one.
    probe_request = {**held, 'request_id': 'probe'}
    assert invoke(permits, probe_request)[0] == 429
    clock[0] = controller.stop.until
    fresh = shared_mod._create_lease(mgr, max_bytes=1000, ttl_seconds=60, metadata=_tm_metadata())
    probe_request.update(lease_id=fresh.lease_id, lease_token=fresh.token)
    status, probe = invoke(permits, probe_request)
    assert status == 200 and probe['probe'] is True
    answer = {**probe_request, 'permit_id': probe['permit_id'], 'event': 'probe_ok'}
    assert invoke(permits + '/probe-ok', answer)[0] == 400  # no extra field is accepted
    answer = {**probe_request, 'permit_id': probe['permit_id']}
    assert invoke(permits + '/probe-ok', {**answer, 'lease_token': 'wrong'})[0] == 409
    assert invoke(permits + '/probe-ok', answer)[0] == 409  # the probe permit is not consumed yet
    assert invoke(permits + '/consume', {**probe_request, 'permit_id': probe['permit_id'],
                                         'permit_token': probe['permit_token']})[0] == 200
    assert invoke(permits + '/probe-ok', {**answer, 'permit_id': decision['permit_id']})[0] == 409
    assert invoke(permits + '/probe-ok', answer) == (200, {'recorded': True})
    assert not controller.stop.active
    # Only the owner's control token lifts a stop that is held.
    resume = '/v1/transfermarkt/source-stop/resume'
    assert invoke(resume, {})[0] == 409
    clock[0] += 5
    renewed = {**held, 'request_id': 'again', 'lease_id': fresh.lease_id, 'lease_token': fresh.token}
    status, decision = invoke(permits, renewed)
    assert status == 200 and decision['probe'] is False
    assert invoke(permits + '/consume', {**renewed, 'permit_id': decision['permit_id'],
                                         'permit_token': decision['permit_token']})[0] == 200
    assert invoke(permits + '/site-block', {**renewed, 'permit_id': decision['permit_id'],
                                            'status': 403, 'challenge': True})[0] == 200
    assert controller.stop.active
    assert invoke(resume, {'force': True})[0] == 400
    # A valid token of another class is refused as a token, not as a wrong contour.
    monkeypatch.setattr(shared_mod, 'CONTROL_TOKEN', 'g' * 32)
    assert invoke(resume, {}, token='g' * 32) == (401, {'error': 'invalid control token'})
    assert invoke(resume, {}, token='x' * 32)[0] == 401
    assert invoke(resume, {}) == (200, {'resumed': True})
    assert not controller.stop.active


def test_transfermarkt_only_boots_without_budget_flags(
    shared_mod, monkeypatch, tmp_path
):
    _boot_transfermarkt_only(shared_mod, monkeypatch, tmp_path)

    assert shared_mod.SOURCE_MODE == "transfermarkt-only"
    assert shared_mod.DAILY_BUDGET_BYTES is None
    assert shared_mod.TRANSFERMARKT_DAGRUN_BUDGET_BYTES is None
    assert shared_mod.TRANSFERMARKT_BACKFILL_DAGRUN_BUDGET_BYTES is None
    assert shared_mod.URL_BUDGET_BYTES is None
    assert shared_mod.MAX_LEASE_BYTES == 24 * 1024 * 1024
    assert shared_mod.TRANSFERMARKT_REQUEST_PERMITS.state_path == str(
        tmp_path / "transfermarkt_request_permits.json"
    )


def test_manual_registry_uses_existing_current_stream_and_lease_cap(
    shared_mod, monkeypatch, tmp_path
):
    _boot_transfermarkt_only(shared_mod, monkeypatch, tmp_path)
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    metadata = _tm_metadata("dag_discover_transfermarkt_registry_manual")
    metadata["run_id"] = "manual__approved-registry"
    lease = shared_mod._create_lease(
        mgr, max_bytes=24 * 1024 * 1024, ttl_seconds=3600,
        metadata=metadata, require_context=True,
    )
    assert lease.source == "transfermarkt"
    assert lease.stream_id == "current-0"
    assert lease.max_bytes == shared_mod.MAX_LEASE_BYTES == 24 * 1024 * 1024
    assert lease.dag_id == metadata["dag_id"]
    # A new DAG identity must not create another paid stream alongside current.
    with pytest.raises(RuntimeError, match="reserved stream concurrency limit"):
        shared_mod._create_lease(
            mgr, max_bytes=4096, ttl_seconds=60,
            metadata=_tm_metadata(), require_context=True,
        )


def test_transfermarkt_only_lease_is_bounded_by_the_lease_cap_alone(
    shared_mod, monkeypatch, tmp_path
):
    _boot_transfermarkt_only(shared_mod, monkeypatch, tmp_path)
    # A shared-mode gateway would refuse or shrink this lease: yesterday's
    # daily/DagRun/URL counters are far beyond the old 8 MB/2 MB ceilings.
    run_key = f"dag_ingest_transfermarkt/{_tm_metadata()['run_id']}"
    shared_mod._daily_day = shared_mod._utc_day()
    shared_mod._daily_down_bytes = 10 * 1024**3
    shared_mod._run_down_bytes[run_key] = 5 * 1024**3
    shared_mod._url_down_bytes[(run_key, "https://www.transfermarkt.com/x")] = (
        5 * 1024**3
    )
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])

    lease = shared_mod._create_lease(
        mgr,
        max_bytes=24 * 1024 * 1024,
        ttl_seconds=3600,
        metadata=_tm_metadata(),
        require_context=True,
    )

    assert lease.max_bytes == 24 * 1024 * 1024
    assert shared_mod._lease_remaining(lease) == 24 * 1024 * 1024
    assert lease.report()["dagrun_budget_bytes"] is None
    assert lease.report()["url_budget_bytes"] is None
    control = shared_mod._control_report(lease)
    assert "daily_budget_bytes" not in control
    assert "daily_total_bytes" not in control
    with pytest.raises(ValueError, match="max_bytes must be in"):
        shared_mod._create_lease(
            mgr,
            max_bytes=24 * 1024 * 1024 + 1,
            ttl_seconds=3600,
            metadata=_tm_metadata(),
            require_context=True,
        )


@pytest.mark.parametrize(
    "dag_id", ["dag_ingest_sofascore", "dag_ingest_fbref", "dag_ingest_whoscored"]
)
def test_transfermarkt_only_rejects_foreign_lease_with_403(
    shared_mod, monkeypatch, tmp_path, dag_id
):
    _boot_transfermarkt_only(shared_mod, monkeypatch, tmp_path)
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    request = json.dumps(
        {**_tm_metadata(dag_id), "max_bytes": 1_000, "ttl_seconds": 30}
    ).encode()

    class Reader:
        async def readexactly(self, length):
            return request

    class Writer:
        def __init__(self):
            self.payload = bytearray()

        def write(self, value):
            self.payload.extend(value)

        async def drain(self):
            return None

        def close(self):
            return None

    writer = Writer()
    asyncio.run(
        shared_mod._handle_control(
            "POST",
            "/v1/leases",
            {
                "content-length": str(len(request)),
                "x-proxy-control-token": "c" * 32,
            },
            Reader(),
            writer,
            mgr,
        )
    )
    head, body = bytes(writer.payload).split(b"\r\n\r\n", 1)

    assert b"403" in head.split(b"\r\n", 1)[0]
    assert json.loads(body)["code"] == "source_rejected"
    assert shared_mod.LEASES == {}
    assert mgr.calls == 0
    with pytest.raises(ValueError, match="rejects every other source|WhoScored leases"):
        shared_mod._create_lease(
            mgr,
            max_bytes=1_000,
            ttl_seconds=30,
            metadata=_tm_metadata(dag_id),
        )


def test_transfermarkt_only_health_has_no_budget_keys(
    shared_mod, monkeypatch, tmp_path
):
    _boot_transfermarkt_only(shared_mod, monkeypatch, tmp_path)

    health = shared_mod._service_health_report(SimpleNamespace(total_count=2))

    assert health["source_mode"] == "transfermarkt-only"
    assert health["status"] == "ok"
    assert health["transfermarkt_paid_enabled"] is True
    assert health["transfermarkt_backfill_paid_enabled"] is False
    assert health["max_lease_bytes"] == 24 * 1024 * 1024
    assert health["live_exit_count"] == 2
    assert not [key for key in health if "budget_bytes" in key]
    assert not [key for key in health if key.startswith("daily_")]
    assert json.loads(json.dumps(health)) == health


@pytest.mark.parametrize(
    "flag",
    [
        ["--daily-budget-mb", "400"],
        ["--dagrun-budget-bytes", "8000000"],
        ["--transfermarkt-dagrun-budget-bytes", "352321536"],
        ["--transfermarkt-backfill-dagrun-budget-bytes", "1"],
        ["--url-budget-bytes", "2000000"],
        ["--url-budget", "2000000"],
    ],
)
def test_transfermarkt_only_forbids_budget_flags(
    shared_mod, monkeypatch, tmp_path, flag
):
    with pytest.raises(SystemExit, match="forbids byte budget flags"):
        _boot_transfermarkt_only(shared_mod, monkeypatch, tmp_path, flag)


def test_transfermarkt_only_requires_lease_cap_token_and_permit_state(
    shared_mod, monkeypatch, tmp_path
):
    with pytest.raises(SystemExit, match="budgets must be positive"):
        _boot_transfermarkt_only(
            shared_mod, monkeypatch, tmp_path, ["--max-lease-mb", "0"]
        )
    with pytest.raises(SystemExit, match="requires --transfermarkt-permit-state"):
        _boot_transfermarkt_only(
            shared_mod, monkeypatch, tmp_path, ["--transfermarkt-permit-state", ""]
        )
    monkeypatch.setattr(shared_mod.sys, "argv", [*_TM_ONLY_ARGV])
    monkeypatch.setenv("PROXY_FILTER_CONTROL_TOKEN", "c" * 32)
    monkeypatch.setenv("TM_PROXY_CONTROL_TOKEN", "")

    with pytest.raises(SystemExit, match="TM_PROXY_CONTROL_TOKEN"):
        asyncio.run(shared_mod.main())


@pytest.mark.parametrize("flag", ["--daily-budget-mb", "--max-lease-mb"])
def test_shared_mode_still_requires_positive_budgets(
    shared_mod, monkeypatch, flag
):
    monkeypatch.setattr(
        shared_mod.sys,
        "argv",
        ["filter_proxy.py", "--source-mode", "shared-no-whoscored", flag, "0"],
    )
    monkeypatch.setenv("PROXY_FILTER_CONTROL_TOKEN", "c" * 32)

    with pytest.raises(SystemExit, match="budgets must be positive"):
        asyncio.run(shared_mod.main())


def test_transfermarkt_only_authenticates_before_rejecting_a_foreign_source(
    shared_mod, monkeypatch, tmp_path
):
    """#1387 /code-review: an unauthenticated caller gets 401, never 403."""
    _boot_transfermarkt_only(shared_mod, monkeypatch, tmp_path)
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    request = json.dumps(
        {**_tm_metadata("dag_ingest_sofascore"), "source": "sofascore",
         "max_bytes": 1_000, "ttl_seconds": 30}
    ).encode()

    class Reader:
        async def readexactly(self, length):
            return request

    class Writer:
        def __init__(self):
            self.payload = bytearray()

        def write(self, value):
            self.payload.extend(value)

        async def drain(self):
            return None

        def close(self):
            return None

    writer = Writer()
    asyncio.run(
        shared_mod._handle_control(
            "POST",
            "/v1/leases",
            {"content-length": str(len(request)), "x-proxy-control-token": "t" * 32},
            Reader(),
            writer,
            mgr,
        )
    )
    head, body = bytes(writer.payload).split(b"\r\n\r\n", 1)
    assert b"401" in head.split(b"\r\n", 1)[0]
    assert "source_rejected" not in body.decode()
    assert mgr.calls == 0


def test_transfermarkt_only_backfill_token_requires_backfill_pool(
    shared_mod, monkeypatch, tmp_path
):
    with pytest.raises(SystemExit, match="TRANSFERMARKT_BACKFILL_PROXY_POOL_JSON is empty"):
        _boot_transfermarkt_only(
            shared_mod, monkeypatch, tmp_path,
            env={"TM_BACKFILL_PROXY_CONTROL_TOKEN": "b" * 32},
        )


# --- #1388: provider CONNECT refusal is counted, not accounting uncertainty --


def test_tm_connect_502_is_provider_rejected_not_uncertain(
    shared_mod, monkeypatch, caplog
):
    # Decodo refuses the CONNECT before any tunnel exists and closes: the
    # whole rejection is metered, so the lease is not latched (#1388).
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    lease = _make_transfermarkt_lease(shared_mod, mgr)
    # Keep-alive lease that already billed an earlier tunnel (the field case).
    shared_mod._account_lease_bytes(lease, "www.transfermarkt.com", "down", 10)
    _relax_provider_head_timeout(shared_mod, monkeypatch)
    shared_mod.PROVIDER_REJECTED_CONNECTS.clear()

    async def fake_open(host, port):
        return _FakeUpstreamReader(_DEAD_EXIT_RESPONSE), _FakeUpstreamWriter()

    _patch_upstream_opener(shared_mod, monkeypatch, fake_open)
    with caplog.at_level("WARNING"):
        client_writer = _tm_connect(shared_mod, lease, mgr)

    payload = bytes(client_writer.payload)
    assert payload.startswith(b"HTTP/1.1 502 Bad Gateway (upstream=502)\r\n")
    assert lease.accounting_uncertain is False
    assert lease.accounting_uncertain_reason == ""
    assert lease.usable is True
    assert lease.provider_rejected_connects == 1
    assert lease.report()["provider_rejected_connects"] == 1
    assert shared_mod.PROVIDER_REJECTED_CONNECTS["502"] == 1
    assert lease.upstream_repins == 0
    assert lease.down_bytes == 10 + len(_DEAD_EXIT_RESPONSE)
    assert lease.reserved_bytes == 0
    assert "accounting is uncertain" not in caplog.text
    assert not [r for r in caplog.records if r.levelname == "CRITICAL"]
    rejected = [
        e for e in _ledger_events(shared_mod) if e["event_type"] == "connect_rejected"
    ]
    assert [(e["reason"], e["classification"]) for e in rejected] == [
        ("502", "provider_rejected")
    ]
    health = shared_mod._service_health_report(mgr)
    assert health["provider_rejected_connects"] == {"502": 1}


def test_tm_connect_502_with_unproven_tail_stays_uncertain(shared_mod, monkeypatch):
    # No Content-Length and no EOF: provider bytes may hide in read-ahead, so
    # this is real uncertainty and still latches as before.
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    lease = _make_transfermarkt_lease(shared_mod, mgr)
    _relax_provider_head_timeout(shared_mod, monkeypatch)
    monkeypatch.setattr(
        shared_mod, "LEASE_CLIENT_HANGUP_DRAIN_SECONDS", 0.02, raising=False
    )
    shared_mod.PROVIDER_REJECTED_CONNECTS.clear()
    head = b"HTTP/1.1 502 Bad Gateway\r\nConnection: close\r\n\r\n"

    async def fake_open(host, port):
        return (
            _FakeUpstreamReader(head + b"partial", block_when_empty=True),
            _FakeUpstreamWriter(),
        )

    _patch_upstream_opener(shared_mod, monkeypatch, fake_open)
    client_writer = _tm_connect(shared_mod, lease, mgr)

    assert b"502 Bad Gateway" in bytes(client_writer.payload)
    assert lease.accounting_uncertain is True
    assert lease.accounting_uncertain_reason == "provider_connect_rejected_502"
    assert lease.provider_rejected_connects == 0
    assert not shared_mod.PROVIDER_REJECTED_CONNECTS


def test_tm_provider_break_mid_tunnel_stays_uncertain(shared_mod, monkeypatch):
    # The tunnel was established and the provider reset mid-response: the
    # billed tail is unknowable, so the lease latches exactly as before.
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    lease = _make_transfermarkt_lease(shared_mod, mgr)
    _relax_provider_head_timeout(shared_mod, monkeypatch)
    shared_mod.PROVIDER_REJECTED_CONNECTS.clear()

    class _ResettingReader(_FakeUpstreamReader):
        async def read(self, size):
            if not self.buf:
                raise ConnectionResetError("provider reset mid-tunnel")
            return await super().read(size)

    async def fake_open(host, port):
        return (
            _ResettingReader(_LIVE_CONNECT_HEAD + b"\x16\x03\x03partial"),
            _FakeUpstreamWriter(),
        )

    _patch_upstream_opener(shared_mod, monkeypatch, fake_open)
    client_writer = _ClientWriter()

    async def scenario():
        try:
            await asyncio.wait_for(
                shared_mod.handle(
                    _ClientConnectReader(_connect_header_lines(lease, host="www.transfermarkt.com")),
                    client_writer,
                    mgr,
                    require_lease=True,
                ),
                2.0,
            )
        except ConnectionResetError:
            pass

    asyncio.run(scenario())

    assert b"200 Connection established" in bytes(client_writer.payload)
    assert lease.accounting_uncertain is True
    assert lease.accounting_uncertain_reason == "provider_read_error"
    assert lease.provider_rejected_connects == 0
    assert not shared_mod.PROVIDER_REJECTED_CONNECTS


def test_sofascore_1365_charge_failure_keeps_exception_chain(shared_mod, monkeypatch):
    lease = _make_sofascore_lease(shared_mod, _FakeManager(["http://u:p@pool.invalid:10000"]))
    def fail(*args):
        try:
            raise OSError("disk quota exceeded")
        except OSError as exc:
            raise RuntimeError("durable paid byte accounting failed") from exc
    monkeypatch.setattr(shared_mod, "_account_lease_bytes", fail)
    with pytest.raises(RuntimeError):
        shared_mod._settle_observed_lease_bytes(lease, reservation=10, host="www.sofascore.com", direction="down", count=10)
    report = lease.report()
    assert report["accounting_uncertain_error_type"] == "RuntimeError"
    assert "disk quota exceeded" in report["accounting_uncertain_error"]
    assert report["accounting_uncertain_reason"] == "ledger_charge_failed"


def test_sofascore_1365_endpoint_path_is_in_durable_records(shared_mod):
    lease = _make_sofascore_lease(shared_mod, _FakeManager(["http://u:p@pool.invalid:10000"]))
    shared_mod._finish_endpoint_request(lease, lease.current_request_id)
    boundary = shared_mod._begin_endpoint_request(lease, "event", endpoint_path="/api/v1/event/123?token=secret")
    shared_mod._account_lease_bytes(lease, "www.sofascore.com", "down", 7)
    shared_mod._finish_endpoint_request(lease, boundary)
    events = [json.loads(line) for line in Path(shared_mod.LEDGER_PATH).read_text().splitlines()]
    byte_event = next(e for e in reversed(events) if e["event_type"] == "bytes")
    assert byte_event["endpoint_path"] == "/api/v1/event/123"
    assert byte_event["request_id"] == boundary
    assert "secret" not in Path(shared_mod.LEDGER_PATH).read_text()


def test_sofascore_1365_reaper_retries_only_terminal_wal(shared_mod, monkeypatch):
    lease = _make_sofascore_lease(shared_mod, _FakeManager(["http://u:p@pool.invalid:10000"]))
    shared_mod._latch_lease_accounting_uncertainty(lease, reason="test")
    lease.latched_at -= shared_mod.LATCHED_SLOT_RECLAIM_GRACE_SECONDS + 1
    append = shared_mod._append_allocation_wal
    failed = False
    def fail_once(kind, *args, **kwargs):
        nonlocal failed
        if kind == "allocation_finished" and not failed:
            failed = True
            raise OSError("WAL disk failure")
        return append(kind, *args, **kwargs)
    monkeypatch.setattr(shared_mod, "_append_allocation_wal", fail_once)
    assert shared_mod._reap_expired_leases() == 0
    assert lease.allocation_finish_persisted is True
    assert lease.allocation_finished is False
    assert shared_mod._reap_expired_leases() == 1
    assert lease.allocation_finished is True
    snap = shared_mod._allocation_ledger().snapshot(lease.workload_plan)
    allocation = snap["allocations"][lease.allocation_id]
    assert len(allocation["lease_stats"]) == 1
    assert allocation["spent_provider_bytes"] == 0
    assert allocation["completed"] is False


def test_sofascore_1365_claim_replace_then_fsync_failure_rolls_back_durably(shared_mod, monkeypatch):
    shared_mod.SOFASCORE_DAGRUN_BUDGET_BYTES = 1000
    ledger = shared_mod._allocation_ledger()
    original = ledger._write
    fail = True
    def write_then_fail(value):
        nonlocal fail
        original(value)
        if fail:
            fail = False
            raise OSError("directory fsync failure after replace")
    monkeypatch.setattr(ledger, "_write", write_then_fail)
    manager = _FakeManager(["http://u:p@pool.invalid:10000"])
    with pytest.raises(shared_mod._AccountingUnavailable):
        shared_mod._create_lease(manager, max_bytes=1000, ttl_seconds=30, metadata=_sofascore_context(budget=1000), require_context=True)
    assert manager.calls == 0
    assert not shared_mod._PENDING_CLAIM_ROLLBACKS
    assert all(v["finished"] for v in shared_mod._read_allocation_wal().values())
    persisted = json.loads(Path(shared_mod.SOFASCORE_ALLOCATION_LEDGER_PATH).read_text())
    assert all(a["active_claim"] is None for run in persisted["runs"].values() for a in run["allocations"].values())
    lease = shared_mod._create_lease(manager, max_bytes=1000, ttl_seconds=30, metadata=_sofascore_context(budget=1000), require_context=True)
    assert lease.max_bytes == 1000


def test_sofascore_1365_synthetic_tail_has_durable_owner_and_immutable_observations(shared_mod):
    lease = _make_sofascore_lease(shared_mod, _FakeManager(["http://u:p@pool.invalid:10000"]))
    endpoint = lease.current_endpoint
    shared_mod._account_lease_bytes(lease, "www.sofascore.com", "down", 100)
    shared_mod._finish_endpoint_request(lease, lease.current_request_id)
    shared_mod._begin_endpoint_request(lease, endpoint, endpoint_path="/api/v1/event/1")
    lease.current_request_is_tail = True
    shared_mod._account_lease_bytes(lease, "www.sofascore.com", "down", 10)
    shared_mod._begin_endpoint_request(lease, "statistics", endpoint_path="/api/v1/event/1/statistics")
    assert lease.endpoint_request_provider_bytes[endpoint] == [100, 10]
    shared_mod._account_lease_bytes(lease, "www.sofascore.com", "down", 20)
    shared_mod._finish_endpoint_request(lease, lease.current_request_id)
    assert lease.total_bytes == 130
    assert lease.endpoint_request_provider_bytes["statistics"] == [20]
    assert lease.accounting_uncertain is False
    assert sum(sum(v) for v in lease.endpoint_request_provider_bytes.values()) == lease.total_bytes


def test_sofascore_1365_size_ceiling_refuses_new_lease_before_provider(shared_mod, monkeypatch):
    shared_mod.SOURCE_MODE = "sofascore-only"
    shared_mod.SOFASCORE_DAGRUN_BUDGET_BYTES = 1000
    monkeypatch.setattr(shared_mod, "_sofascore_registry_bytes", lambda: shared_mod.SOFASCORE_REGISTRY_LIMIT_BYTES)
    manager = _FakeManager(["http://u:p@pool.invalid:10000"])
    with pytest.raises(shared_mod._AccountingUnavailable, match="safe size"):
        shared_mod._create_lease(manager, max_bytes=1000, ttl_seconds=30, metadata=_sofascore_context(budget=1000), require_context=True)
    assert manager.calls == 0
    assert not shared_mod.LEASES


def test_sofascore_1365_real_cli_accepts_dedicated_mode():
    import subprocess
    import sys
    result = subprocess.run(
        [sys.executable, "-B", str(_SHARED_SCRIPT_PATH), "--source-mode", "sofascore-only", "--help"],
        capture_output=True, text=True, check=False,
    )
    assert result.returncode == 0, result.stderr


def test_sofascore_1365_every_lane_starts_dedicated_mode():
    services = yaml.safe_load(_SOFASCORE_GATEWAY_COMPOSE_PATH.read_text())["services"]
    for name in ("sofascore_proxy_filter", "sofascore_gw_history", "sofascore_gw_players"):
        command = services[name]["command"]
        assert "--source-mode" in command, name
        assert command[command.index("--source-mode") + 1] == "sofascore-only", name


def test_sofascore_1365_control_tail_drain_then_complete_preserves_exact_map(shared_mod):
    manager = _FakeManager(["http://u:p@pool.invalid:10000"])
    lease = _make_sofascore_lease(shared_mod, manager)
    shared_mod._finish_endpoint_request(lease, lease.current_request_id)
    lease.endpoint_request_provider_bytes.clear()
    class Reader:
        def __init__(self, body):
            self.body = json.dumps(body).encode()
        async def readexactly(self, count):
            assert count == len(self.body)
            return self.body
    async def control(method, path, body={}):
        reader = Reader(body)
        writer = _ClientWriter()
        await shared_mod._handle_control(method, path, {"x-proxy-control-token": shared_mod.CONTROL_TOKEN, "authorization": f"Bearer {lease.token}", "content-length": str(len(reader.body))}, reader, writer, manager)
        head, payload = bytes(writer.payload).split(b"\r\n\r\n", 1)
        return int(head.split()[1]), json.loads(payload)
    async def scenario():
        status, start = await control("POST", f"/v1/leases/{lease.lease_id}/endpoints", {"endpoint": "event", "endpoint_path": "/api/v1/event/1", "retain_tail_owner": True})
        assert status == 201 and start["stats"]["endpoint_request_provider_bytes"] == {}
        shared_mod._account_lease_bytes(lease, "www.sofascore.com", "down", 100)
        status, done = await control("DELETE", f"/v1/leases/{lease.lease_id}/endpoints/{start['request_id']}")
        assert status == 200 and done["endpoint_request_provider_bytes"] == {"event": [100]}
        assert lease.current_request_is_tail
        shared_mod._account_lease_bytes(lease, "www.sofascore.com", "down", 10)
        status, start_b = await control("POST", f"/v1/leases/{lease.lease_id}/endpoints", {"endpoint": "statistics", "endpoint_path": "/api/v1/event/1/statistics", "retain_tail_owner": True})
        assert status == 201 and start_b["stats"]["endpoint_request_provider_bytes"] == {"event": [100, 10]}
        shared_mod._account_lease_bytes(lease, "www.sofascore.com", "down", 20)
        await control("DELETE", f"/v1/leases/{lease.lease_id}/endpoints/{start_b['request_id']}")
        shared_mod._account_lease_bytes(lease, "www.sofascore.com", "down", 5)
        status, drained = await control("POST", f"/v1/leases/{lease.lease_id}/drain")
        assert status == 200 and drained["closed"]
        assert not lease.allocation_finished
        expected = {"event": [100, 10], "statistics": [20, 5]}
        assert drained["endpoint_request_provider_bytes"] == expected
        status, closed = await control("DELETE", f"/v1/leases/{lease.lease_id}/close", {"endpoint_request_provider_bytes": expected, "completed": True})
        assert status == 200 and closed["close_complete"]
        assert closed["total_bytes"] == 135
        assert lease.allocation_finished
        assert not lease.accounting_uncertain
        snap = shared_mod._allocation_ledger().snapshot(lease.workload_plan)
        assert snap["allocations"][lease.allocation_id]["completed"] is True
    asyncio.run(scenario())


def test_sofascore_1365_endpoint_diagnostic_failure_does_not_repeat_wal(shared_mod, monkeypatch):
    lease = _make_sofascore_lease(shared_mod, _FakeManager(["http://u:p@pool.invalid:10000"]))
    shared_mod._account_lease_bytes(lease, "www.sofascore.com", "down", 13)
    append = shared_mod._append_budget_event
    def fail(kind, *args, **kwargs):
        if kind == "endpoint_finished":
            raise OSError("diagnostic disk failure")
        return append(kind, *args, **kwargs)
    monkeypatch.setattr(shared_mod, "_append_budget_event", fail)
    boundary = lease.current_request_id
    assert shared_mod._finish_endpoint_request(lease, boundary) == 13
    assert lease.current_request_id == ""
    with pytest.raises(ValueError, match="stale"):
        shared_mod._finish_endpoint_request(lease, boundary)
    state = shared_mod._read_allocation_wal()[lease.lease_id]
    assert state["observations"] == {"event": [13]}
    assert state["active_request_id"] == ""
    shared_mod._finish_sofascore_claim(lease, completed=False)
    assert shared_mod._read_allocation_wal()[lease.lease_id]["finished"]


@pytest.mark.parametrize("fault", ["partial_write", "fsync"])
def test_sofascore_1365_failed_wal_candidate_is_rolled_back_before_retry(shared_mod, monkeypatch, fault):
    lease = _make_sofascore_lease(shared_mod, _FakeManager(["http://u:p@pool.invalid:10000"]))
    shared_mod._account_lease_bytes(lease, "www.sofascore.com", "down", 13)
    original = Path(shared_mod.SOFASCORE_ALLOCATION_WAL_PATH).read_bytes()
    write = shared_mod.os.write
    fsync = shared_mod.os.fsync
    calls = 0
    def flaky_write(fd, data):
        nonlocal calls
        calls += 1
        if calls == 1:
            return write(fd, data[:len(data)//2])
        if calls == 2:
            raise OSError("partial WAL write failed")
        return write(fd, data)
    def flaky_fsync(fd):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise OSError("ambiguous WAL fsync failed")
        return fsync(fd)
    with monkeypatch.context() as patch:
        patch.setattr(shared_mod.os, "write" if fault == "partial_write" else "fsync", flaky_write if fault == "partial_write" else flaky_fsync)
        with pytest.raises(shared_mod._AccountingUnavailable):
            shared_mod._finish_endpoint_request(lease, lease.current_request_id)
    assert Path(shared_mod.SOFASCORE_ALLOCATION_WAL_PATH).read_bytes() == original
    assert lease.current_request_id
    shared_mod._finish_endpoint_request(lease, lease.current_request_id)
    assert shared_mod._read_allocation_wal()[lease.lease_id]["observations"] == {"event": [13]}


@pytest.mark.parametrize("stage", ["read", "write", "drain"])
def test_sofascore_1365_provider_io_failure_keeps_original_exception(shared_mod, stage):
    lease = _make_sofascore_lease(shared_mod, _FakeManager(["http://u:p@pool.invalid:10000"]))
    class Reader:
        async def read(self, _size):
            raise OSError("provider socket reset with diagnostic detail")
    class Writer:
        def write(self, _data):
            if stage == "write":
                raise OSError("provider write rejected with diagnostic detail")
        async def drain(self):
            if stage == "drain":
                raise OSError("provider drain failed with diagnostic detail")
        def close(self):
            pass
    async def scenario():
        if stage == "read":
            await shared_mod._pump(Reader(), Writer(), "www.sofascore.com", defaultdict(int), lease=lease, direction="down")
        else:
            with pytest.raises(OSError):
                await shared_mod._write_upstream(Writer(), b"payload", lease=lease, host="www.sofascore.com", direction="up")
    asyncio.run(scenario())
    report = lease.report()
    assert report["accounting_uncertain_error_type"] == "OSError"
    assert "diagnostic detail" in report["accounting_uncertain_error"]
    assert report["accounting_uncertain_reason"] == f"provider_{stage}_error"


def test_sofascore_1365_recovery_attributes_exact_tail_after_unacknowledged_finish(shared_mod):
    lease = _make_sofascore_lease(shared_mod, _FakeManager(["http://u:p@pool.invalid:10000"]))
    shared_mod._account_lease_bytes(lease, "www.sofascore.com", "down", 13)
    shared_mod._append_allocation_wal("endpoint_finished", lease.lease_id, request_id=lease.current_request_id, endpoint="event", provider_bytes=13)
    # Disk retained a complete failed finish; the in-process old owner counted
    # one more byte before revocation. Its exact journal survives the crash.
    shared_mod._account_lease_bytes(lease, "www.sofascore.com", "down", 1)
    shared_mod._RESTORED_ALLOCATION_LEASE_BYTES[lease.lease_id] = 14
    assert shared_mod._recover_allocation_wal() == 1
    snap = shared_mod._allocation_ledger().snapshot(lease.workload_plan)
    allocation = snap["allocations"][lease.allocation_id]
    assert allocation["spent_provider_bytes"] == 14
    assert allocation["active_claim"] is None
    assert allocation["lease_stats"][0]["endpoint_request_provider_bytes"] == {"event": [13, 1]}


def test_sofascore_1365_pending_wal_rollback_blocks_compaction_and_appends(shared_mod, monkeypatch):
    lease = _make_sofascore_lease(shared_mod, _FakeManager(["http://u:p@pool.invalid:10000"]))
    fsync = shared_mod.os.fsync
    with monkeypatch.context() as patch:
        def fail(_fd):
            raise OSError("persistent disk fault")
        patch.setattr(shared_mod.os, "fsync", fail)
        with pytest.raises(shared_mod._AccountingUnavailable):
            shared_mod._append_allocation_wal("allocation_finished", lease.lease_id)
        assert shared_mod._ALLOCATION_WAL_PENDING_ROLLBACK is not None
        assert shared_mod._compact_sofascore_registry(shared_mod.SOFASCORE_ALLOCATION_WAL_PATH, kind="wal") is None
        with pytest.raises(shared_mod._AccountingUnavailable):
            shared_mod._append_allocation_wal("allocation_finished", lease.lease_id)
    shared_mod._repair_allocation_wal_append()
    assert shared_mod._ALLOCATION_WAL_PENDING_ROLLBACK is None
    assert shared_mod._read_allocation_wal()[lease.lease_id]["finished"] is False


def test_sofascore_1365_partial_paid_diagnostic_is_repaired_before_next_byte(shared_mod, monkeypatch):
    lease = _make_sofascore_lease(shared_mod, _FakeManager(["http://u:p@pool.invalid:10000"]))
    shared_mod._account_lease_bytes(lease, "www.sofascore.com", "down", 13)
    write = shared_mod.os.write
    calls = 0
    def flaky(fd, data):
        nonlocal calls
        calls += 1
        if calls == 2:  # authoritative WAL succeeds first
            return write(fd, data[:len(data)//2])
        if calls == 3:
            raise OSError("partial paid diagnostic failure")
        return write(fd, data)
    with monkeypatch.context() as patch:
        patch.setattr(shared_mod.os, "write", flaky)
        shared_mod._finish_endpoint_request(lease, lease.current_request_id)
    assert shared_mod._PAID_LEDGER_PENDING_APPEND is None
    shared_mod._begin_endpoint_request(lease, "statistics")
    shared_mod._account_lease_bytes(lease, "www.sofascore.com", "down", 7)
    events = [json.loads(line) for line in Path(shared_mod.LEDGER_PATH).read_bytes().splitlines()]
    assert sum(e.get("bytes", 0) for e in events if e["event_type"] == "bytes") == 20
    assert sum(e["event_type"] == "endpoint_finished" for e in events) == 1
    assert shared_mod._read_allocation_wal()[lease.lease_id]["observations"] == {"event": [13]}


@pytest.mark.parametrize("event_type", ["bytes", "endpoint_finished"])
def test_sofascore_1365_pending_paid_append_blocks_io_and_repairs_once(shared_mod, monkeypatch, event_type):
    lease = _make_sofascore_lease(shared_mod, _FakeManager(["http://u:p@pool.invalid:10000"]))
    write = shared_mod.os.write
    calls = 0
    def persistent_fault(fd, data):
        nonlocal calls
        calls += 1
        if calls == 1:
            return write(fd, data[:len(data)//2])
        raise OSError("persistent paid append failure")
    with monkeypatch.context() as patch:
        patch.setattr(shared_mod.os, "write", persistent_fault)
        with pytest.raises(OSError):
            shared_mod._append_budget_event(event_type, lease, direction="down", bytes=13)
        assert shared_mod._PAID_LEDGER_PENDING_APPEND is not None
        with pytest.raises(OSError):
            shared_mod._reserve_lease_bytes(lease, 1)
        assert lease.reserved_bytes == 0
        with pytest.raises(OSError):
            shared_mod._append_budget_event("lease_closed", lease)
    shared_mod._repair_paid_ledger_append()
    assert shared_mod._PAID_LEDGER_PENDING_APPEND is None
    shared_mod._repair_paid_ledger_append()
    events = [json.loads(line) for line in Path(shared_mod.LEDGER_PATH).read_bytes().splitlines()]
    assert sum(e["event_type"] == event_type for e in events) == 1


def test_sofascore_1365_head_timeout_keeps_original_cause(shared_mod):
    lease = _make_sofascore_lease(shared_mod, _FakeManager(["http://u:p@pool.invalid:10000"]))
    class Reader:
        async def read(self, _size):
            try:
                raise OSError("provider poll failed with original detail")
            except OSError as cause:
                raise TimeoutError("CONNECT head deadline expired") from cause
    with pytest.raises(shared_mod.UpstreamHeadTimeout):
        asyncio.run(shared_mod._read_metered_provider_head(Reader(), lease, "www.sofascore.com", timeout_seconds=1))
    report = lease.report()
    assert report["accounting_uncertain_error_type"] == "TimeoutError"
    assert "CONNECT head deadline expired" in report["accounting_uncertain_error"]
    assert "provider poll failed with original detail" in report["accounting_uncertain_error"]


@pytest.mark.parametrize("source,dag_id", [("fbref", "dag_ingest_fbref"), ("transfermarkt", "dag_ingest_transfermarkt"), ("whoscored", "dag_ingest_whoscored")])
def test_sofascore_1365_dedicated_service_rejects_other_sources(shared_mod, source, dag_id):
    shared_mod.SOURCE_MODE = "sofascore-only"
    manager = _FakeManager(["http://u:p@pool.invalid:10000"])
    with pytest.raises(ValueError, match="dedicated SofaScore|WhoScored leases"):
        shared_mod._create_lease(manager, max_bytes=1000, ttl_seconds=30,
            metadata={"source":source, "dag_id":dag_id, "run_id":"r", "task_id":"t", "canonical_url":"https://example.invalid/"}, require_context=True)
    assert manager.calls == 0


def test_sofascore_1365_registry_size_includes_archives_and_generations(shared_mod, tmp_path):
    for name, count in (("paid_requests.jsonl", 13), ("paid_requests.jsonl.forensics-" + "a"*64 + ".jsonl.gz", 17), ("old.bak", 19), (".registry-test.tmp", 23)):
        (tmp_path / name).write_bytes(b"x" * count)
    assert shared_mod._sofascore_registry_bytes() == 72


def test_active_compaction_cannot_trip_lease_pressure(shared_mod, tmp_path, monkeypatch):
    from scripts.proxy_filter import sofascore_registry as registry

    path = tmp_path / "paid.jsonl"
    row = {"event_type": "bytes", "source": "sofascore", "occurred_at": "2026-11-04T00:00:00Z",
           "lease_id": "l", "direction": "down", "bytes": 13, "padding": "x" * 1000}
    path.write_text((json.dumps(row) + "\n") * 30)
    shared_mod.LEDGER_PATH = str(path)
    shared_mod.SOURCE_MODE = "sofascore-only"
    shared_mod.SOFASCORE_DAGRUN_BUDGET_BYTES = 1000
    manager = _FakeManager(["http://u:p@pool.invalid:10000"])
    committed = shared_mod._sofascore_registry_bytes()
    original = registry._expanded_events
    observed = []

    def inspect_during_scan(*args):
        temporaries = [p for p in tmp_path.glob(".registry-*.tmp") if not p.name.startswith(".registry-forensics-")]
        assert temporaries
        # Mimic a large in-flight gzip snapshot without changing input data.
        with temporaries[-1].open("ab") as stream:
            stream.truncate(61_000_000)
        observed.append(shared_mod._sofascore_registry_bytes())
        lease = shared_mod._create_lease(manager, max_bytes=1000, ttl_seconds=30,
            metadata=_sofascore_context(budget=1000), require_context=True)
        assert lease.max_bytes == 1000
        with temporaries[-1].open("r+b") as stream:
            stream.truncate(0)
        yield from original(*args)

    monkeypatch.setattr(registry, "_expanded_events", inspect_during_scan)
    registry.compact(str(path), shared_mod._REGISTRY_LOCK, kind="paid",
                     now=datetime(2026, 11, 5, tzinfo=timezone.utc))
    assert observed == [committed]
    assert manager.calls == 1
    monkeypatch.setattr(registry, "_expanded_events", original)
    assert sum(e["bytes"] for e in registry.iter_events(path) if e["event_type"] == "bytes") == 13 * 30


def test_registry_pressure_forcing_is_bounded_but_hard_limit_retries(shared_mod, monkeypatch):
    shared_mod.SOURCE_MODE = "sofascore-only"
    monkeypatch.setattr(shared_mod, "_repair_paid_ledger_append", lambda: None)
    size = [shared_mod.SOFASCORE_REGISTRY_COMPACT_BYTES + 700_000]
    clock = [1000.0]
    monkeypatch.setattr(shared_mod, "_sofascore_registry_bytes", lambda: size[0])
    monkeypatch.setattr(shared_mod.time, "monotonic", lambda: clock[0])
    calls = []
    monkeypatch.setattr(shared_mod, "_compact_registry", lambda *a, **k: calls.append(k["force"]))
    shared_mod._compact_sofascore_registry("paid.jsonl", kind="paid")
    clock[0] += 5
    shared_mod._compact_sofascore_registry("paid.jsonl", kind="paid")
    clock[0] += 300
    shared_mod._compact_sofascore_registry("paid.jsonl", kind="paid")
    size[0] = shared_mod.SOFASCORE_REGISTRY_LIMIT_BYTES
    shared_mod._compact_sofascore_registry("paid.jsonl", kind="paid")
    assert calls == [True, False, True, True]


@pytest.mark.parametrize("offset,expected_force", [(-1, False), (0, True), (16_013_623, True)])
@pytest.mark.parametrize("kind", ["paid", "wal"])
def test_sofascore_paid_rotation_uses_aggregate_pressure(shared_mod, monkeypatch, offset, expected_force, kind):
    size = shared_mod.SOFASCORE_REGISTRY_COMPACT_BYTES + offset
    shared_mod.SOURCE_MODE = "sofascore-only"
    monkeypatch.setattr(shared_mod, "_repair_paid_ledger_append", lambda: None)
    measured = []
    def registry_bytes():
        measured.append(size)
        return size
    monkeypatch.setattr(shared_mod, "_sofascore_registry_bytes", registry_bytes)
    calls = []
    monkeypatch.setattr(shared_mod, "_compact_registry", lambda *a, **k: calls.append(k) or None)
    shared_mod._compact_sofascore_registry(f"{kind}.jsonl", kind=kind)
    assert calls[0].get("force", False) is expected_force
    assert measured == [size]


def test_sofascore_paid_rotation_rechecks_pressure_after_reduction(shared_mod, monkeypatch):
    shared_mod.SOURCE_MODE = "sofascore-only"
    monkeypatch.setattr(shared_mod, "_repair_paid_ledger_append", lambda: None)
    sizes = iter([shared_mod.SOFASCORE_REGISTRY_LIMIT_BYTES + 13_623, shared_mod.SOFASCORE_REGISTRY_COMPACT_BYTES - 1_047_523])
    monkeypatch.setattr(shared_mod, "_sofascore_registry_bytes", lambda: next(sizes))
    calls = []
    monkeypatch.setattr(shared_mod, "_compact_registry", lambda *a, **k: calls.append(k.get("force", False)))
    shared_mod._compact_sofascore_registry("paid.jsonl", kind="paid")
    shared_mod._compact_sofascore_registry("paid.jsonl", kind="paid")
    assert calls == [True, False]


def test_other_sources_do_not_force_pressure_rotation(shared_mod, monkeypatch):
    monkeypatch.setattr(shared_mod, "_repair_paid_ledger_append", lambda: None)
    monkeypatch.setattr(shared_mod, "_sofascore_registry_bytes", lambda: pytest.fail("unrelated pressure scan"))
    calls = []
    monkeypatch.setattr(shared_mod, "_compact_registry", lambda *a, **k: calls.append(k.get("force", False)))
    shared_mod.SOURCE_MODE = "shared"
    shared_mod._compact_sofascore_registry("paid.jsonl", kind="paid")
    shared_mod._compact_sofascore_registry("wal.jsonl", kind="wal")
    assert calls == [False, False]


def test_sofascore_aggregate_pressure_compacts_same_day_paid_tail(shared_mod, monkeypatch, tmp_path):
    from datetime import datetime, timezone
    from scripts.proxy_filter import sofascore_registry as registry

    now = datetime.now(timezone.utc)
    path = tmp_path / "paid.jsonl"
    row = {"event_type": "bytes", "source": "sofascore", "occurred_at": now.isoformat(),
           "lease_id": "lease", "run_id": "run", "direction": "down", "bytes": 13, "padding": "x" * 1000}
    path.write_text(json.dumps(row) + "\n")
    registry.compact(str(path), shared_mod._REGISTRY_LOCK, kind="paid", now=now)
    with path.open("a") as out:
        out.write((json.dumps(row) + "\n") * 12)
    (tmp_path / "allocations.json").write_bytes(b"x" * 12_000)
    monkeypatch.setattr(registry, "REGISTRY_LIMIT_BYTES", 20_000)
    monkeypatch.setattr(shared_mod, "SOFASCORE_REGISTRY_LIMIT_BYTES", 20_000)
    monkeypatch.setattr(shared_mod, "SOFASCORE_REGISTRY_COMPACT_BYTES", 18_000)
    monkeypatch.setattr(shared_mod, "_repair_paid_ledger_append", lambda: None)
    shared_mod.SOURCE_MODE = "sofascore-only"
    shared_mod.LEDGER_PATH = str(path)
    assert path.stat().st_size < registry.PAID_TRIGGER_BYTES
    assert shared_mod._sofascore_registry_bytes() > shared_mod.SOFASCORE_REGISTRY_LIMIT_BYTES
    assert registry.compact(str(path), shared_mod._REGISTRY_LOCK, kind="paid", now=now) is None
    result = shared_mod._compact_sofascore_registry(str(path), kind="paid")
    assert result is not None
    assert shared_mod._sofascore_registry_bytes() < shared_mod.SOFASCORE_REGISTRY_LIMIT_BYTES
    assert sum(e["bytes"] for e in registry.iter_events(path) if e["event_type"] == "bytes") == 13 * 13


def test_sofascore_pressure_cleans_orphan_without_rewriting_compact_journal(shared_mod, monkeypatch, tmp_path):
    from datetime import datetime, timezone
    from scripts.proxy_filter import sofascore_registry as registry

    now = datetime.now(timezone.utc)
    path = tmp_path / "paid.jsonl"
    path.write_text(json.dumps({"event_type": "bytes", "source": "sofascore", "occurred_at": now.isoformat(),
                                "lease_id": "lease", "direction": "down", "bytes": 13}) + "\n")
    registry.compact(str(path), shared_mod._REGISTRY_LOCK, kind="paid", now=now)
    committed = {p.name: p.read_bytes() for p in tmp_path.iterdir()}
    orphan = tmp_path / (path.name + ".forensics-" + "b" * 64 + ".jsonl.gz")
    orphan.write_bytes(b"x" * 30_000)
    monkeypatch.setattr(registry, "REGISTRY_LIMIT_BYTES", 20_000)
    monkeypatch.setattr(shared_mod, "SOFASCORE_REGISTRY_LIMIT_BYTES", 20_000)
    monkeypatch.setattr(shared_mod, "SOFASCORE_REGISTRY_COMPACT_BYTES", 18_000)
    monkeypatch.setattr(shared_mod, "_repair_paid_ledger_append", lambda: None)
    monkeypatch.setattr(shared_mod, "_compact_registry", lambda *a, **k: registry.compact(*a, **k, now=now))
    shared_mod.SOURCE_MODE = "sofascore-only"
    shared_mod.LEDGER_PATH = str(path)
    assert shared_mod._sofascore_registry_bytes() > shared_mod.SOFASCORE_REGISTRY_LIMIT_BYTES
    assert shared_mod._compact_sofascore_registry(str(path), kind="paid") is None
    assert not orphan.exists()
    assert {p.name: p.read_bytes() for p in tmp_path.iterdir()} == committed
    assert shared_mod._sofascore_registry_bytes() < shared_mod.SOFASCORE_REGISTRY_LIMIT_BYTES


def test_sofascore_1365_real_startup_recovers_before_both_compactions(shared_mod, monkeypatch, tmp_path):
    calls = []
    monkeypatch.setattr(shared_mod, "_restore_budget_ledger", lambda *a, **k: calls.append("restore") or 0)
    monkeypatch.setattr(shared_mod, "_recover_allocation_wal", lambda: calls.append("recover") or 0)
    monkeypatch.setattr(shared_mod, "_compact_sofascore_registry", lambda path, kind: calls.append(kind))
    monkeypatch.setattr(shared_mod, "_compact_allocation_wal", lambda *a: pytest.fail("legacy startup compaction"))
    _boot_transfermarkt_only(shared_mod, monkeypatch, tmp_path,
        extra_argv=("--source-mode", "sofascore-only", "--sofascore-allocation-wal", str(tmp_path / "wal.jsonl")))
    assert shared_mod.SOURCE_MODE == "sofascore-only"
    assert calls == ["restore", "recover", "wal", "paid"]


def test_sofascore_1365_periodic_dump_runs_real_registry_rotations(shared_mod, monkeypatch, tmp_path):
    shared_mod.SOURCE_MODE = "sofascore-only"
    calls = []
    ticks = iter([0, shared_mod.LEDGER_FLUSH_INTERVAL_SECONDS + 1, shared_mod.LEDGER_FLUSH_INTERVAL_SECONDS + 1])
    monkeypatch.setattr(shared_mod, "time", SimpleNamespace(monotonic=lambda: next(ticks)))
    sleeps = 0
    async def sleep(_interval):
        nonlocal sleeps
        sleeps += 1
        if sleeps > 1:
            raise asyncio.CancelledError
    monkeypatch.setattr(shared_mod.asyncio, "sleep", sleep)
    for name in ("_reap_expired_leases", "_dump", "_repair_paid_ledger_append", "_repair_allocation_wal_append", "_flush_ledgers", "_repair_failed_claim_creations"):
        monkeypatch.setattr(shared_mod, name, lambda *a, **k: None)
    monkeypatch.setattr(shared_mod, "_compact_sofascore_registry", lambda path, kind: calls.append((path, kind)))
    async def direct(func, *args, **kwargs):
        return func(*args, **kwargs)
    monkeypatch.setattr(shared_mod.asyncio, "to_thread", direct)
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(shared_mod._periodic_dump(str(tmp_path / "bytes.json")))
    assert calls == [(shared_mod.SOFASCORE_ALLOCATION_WAL_PATH, "wal"), (shared_mod.LEDGER_PATH, "paid")]


def test_sofascore_1365_real_cli_rejects_anonymous_paid_path(shared_mod, monkeypatch):
    monkeypatch.setattr(shared_mod.sys, "argv", ["filter_proxy.py", "--source-mode", "sofascore-only", "--allow-legacy-noauth"])
    with pytest.raises(SystemExit, match="forbidden.*sofascore-only"):
        asyncio.run(shared_mod.main())


def test_sofascore_1365_real_startup_rejects_missing_forensic_snapshot(shared_mod, monkeypatch, tmp_path):
    path = tmp_path / "paid_requests.jsonl"
    digest = "a" * 64
    path.write_text(json.dumps({"event_type":"forensic_checkpoint", "schema_version":1, "source":"sofascore", "archive":f"paid_requests.jsonl.forensics-{digest}.jsonl.gz", "sha256":digest, "events_count":1, "uncompressed_bytes":100}) + "\n")
    monkeypatch.setattr(shared_mod, "_recover_allocation_wal", lambda: pytest.fail("must fail before recovery and listeners"))
    with pytest.raises(RuntimeError, match="missing SofaScore forensic snapshot"):
        _boot_transfermarkt_only(shared_mod, monkeypatch, tmp_path, extra_argv=("--source-mode", "sofascore-only"))


def test_history_pressure_reclaims_small_wal_and_archives_old_daily_sums(shared_mod, monkeypatch, tmp_path):
    from scripts.proxy_filter import sofascore_registry as registry
    from tests.unit.scripts.test_sofascore_registry import event, totals, write

    now = datetime.now(timezone.utc)
    shared_mod.SOURCE_MODE = "sofascore-only"
    path = Path(shared_mod.LEDGER_PATH)
    wal = Path(shared_mod.SOFASCORE_ALLOCATION_WAL_PATH)
    old = (now - timedelta(days=30)).date().isoformat() + "T00:00:00+00:00"
    # Already compacted sums: no padding and no repeated recovery keys.
    rows = [{k: value for k, value in event(occurred_at=old, lease_id=f"l{i}",
              run_id=f"r{i // 2}", direction="up" if i % 2 else "down").items()
             if k in (*registry.RECOVERY_FIELDS, "event_type", "occurred_at", "bytes")}
            for i in range(3000)]
    rows += [event(occurred_at=now.isoformat(), padding=""),
             event(event_type="endpoint_finished", occurred_at=now.isoformat(), request_id="week", padding="")]
    write(path, rows)
    done = [event(event_type="claim_intent", lease_id="done", padding="x" * 1000) for _ in range(1500)]
    done.append(event(event_type="allocation_finished", lease_id="done", padding=""))
    pending = event(event_type="claim_intent", lease_id="pending", padding="")
    write(wal, done + [pending])
    pending_raw = wal.read_bytes().splitlines(keepends=True)[-1]
    assert wal.stat().st_size < registry.WAL_TRIGGER_BYTES
    # Use a sparse unchanged state file; retain the real 240/256 MB limits.
    target_size = shared_mod.SOFASCORE_REGISTRY_LIMIT_BYTES + 1_017_183
    with (tmp_path / "allocations.json").open("wb") as out:
        out.truncate(target_size - shared_mod._sofascore_registry_bytes())
    assert shared_mod._sofascore_registry_bytes() == target_size

    def restore():
        for name in ("_run_up_bytes", "_run_down_bytes", "_url_up_bytes", "_url_down_bytes"):
            getattr(shared_mod, name).clear()
        shared_mod._daily_up_bytes = shared_mod._daily_down_bytes = 0
        shared_mod._restore_budget_ledger(str(path))
        return [dict(getattr(shared_mod, name)) for name in (
            "_run_up_bytes", "_run_down_bytes", "_url_up_bytes", "_url_down_bytes",
            "_RESTORED_ALLOCATION_LEASE_BYTES", "_RESTORED_PARENT_PHASE_BYTES")] + [
                shared_mod._daily_up_bytes, shared_mod._daily_down_bytes]

    expected = restore()
    ticks = iter([0, shared_mod.LEDGER_FLUSH_INTERVAL_SECONDS + 1])
    monkeypatch.setattr(shared_mod, "time", SimpleNamespace(
        monotonic=lambda: next(ticks, shared_mod.LEDGER_FLUSH_INTERVAL_SECONDS + 1)))
    sleeps = 0
    async def sleep(_interval):
        nonlocal sleeps
        sleeps += 1
        if sleeps > 1:
            raise asyncio.CancelledError
    monkeypatch.setattr(shared_mod.asyncio, "sleep", sleep)
    for name in ("_reap_expired_leases", "_dump", "_repair_paid_ledger_append", "_repair_allocation_wal_append", "_flush_ledgers", "_repair_failed_claim_creations"):
        monkeypatch.setattr(shared_mod, name, lambda *a, **k: None)
    async def direct(func, *args, **kwargs):
        return func(*args, **kwargs)
    monkeypatch.setattr(shared_mod.asyncio, "to_thread", direct)
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(shared_mod._periodic_dump(str(tmp_path / "bytes.json")))
    assert wal.read_bytes() == pending_raw
    assert shared_mod._sofascore_registry_bytes() < shared_mod.SOFASCORE_REGISTRY_LIMIT_BYTES
    assert totals(registry.iter_events(path)) == totals(rows)
    assert len([e for e in map(json.loads, path.read_text().splitlines()) if e["event_type"] == "bytes"]) == 0
    assert any(e.get("request_id") == "week" for e in registry.iter_events(path))
    assert restore() == expected
    # A daily refresh/restart retains all archived lease/run/URL/phase counters.
    registry.compact(str(path), shared_mod._REGISTRY_LOCK, kind="paid", now=now + timedelta(days=1))
    assert restore() == expected
    assert totals(registry.iter_events(path)) == totals(rows)


# --- #1788: discovery must count any provably complete CONNECT refusal ---


def _make_discovery_lease(mod, manager):
    mod.SOFASCORE_DISCOVERY_DAGRUN_BUDGET_BYTES = 8192
    return mod._create_lease(
        manager, max_bytes=4096, ttl_seconds=30,
        metadata=_discovery_context(), require_context=True,
    )


def _close_discovery_control(mod, lease, manager):
    writer = _ClientWriter()
    asyncio.run(mod._handle_control(
        "DELETE", f"/v1/leases/{lease.lease_id}/close",
        {"x-proxy-control-token": mod.CONTROL_TOKEN,
         "authorization": f"Bearer {lease.token}"},
        _FakeUpstreamReader(), writer, manager,
    ))
    head, body = bytes(writer.payload).split(b"\r\n\r\n", 1)
    return int(head.split()[1]), json.loads(body)


@pytest.mark.parametrize("code", [502, 522, 407, 403, 503])
@pytest.mark.parametrize("framing", ["length", "eof"])
@pytest.mark.parametrize("previous_tunnel", [False, True])
def test_discovery_connect_refusal_complete_closes_exactly(
    shared_mod, monkeypatch, code, framing, previous_tunnel
):
    # Production compaction and checkpoint-aware replay are enabled together.
    shared_mod.SOURCE_MODE = "sofascore-only"
    manager = _FakeManager(["http://u:p@pool.invalid:10000"])
    lease = _make_discovery_lease(shared_mod, manager)
    _relax_provider_head_timeout(shared_mod, monkeypatch)
    writers = []
    body = b"provider refused"
    head = f"HTTP/1.1 {code} Provider Refusal\r\n".encode()
    if framing == "length":
        head += f"Content-Length: {len(body)}\r\n".encode()
    response = head + b"\r\n" + body
    responses = deque()
    if previous_tunnel:
        responses.append(_LIVE_CONNECT_HEAD + b"earlier tunnel payload")
    responses.append(response)

    async def fake_open(host, port):
        writer = _FakeUpstreamWriter()
        writers.append(writer)
        return _FakeUpstreamReader(
            responses.popleft(), block_when_empty=framing == "length" and len(writers) > int(previous_tunnel)
        ), writer

    _patch_upstream_opener(shared_mod, monkeypatch, fake_open)
    if previous_tunnel:
        earlier = _dead_exit_handle(shared_mod, lease, manager)
        assert b"earlier tunnel payload" in earlier.payload
        assert lease.tunnels_total == 1
    prior_up, prior_down = lease.up_bytes, lease.down_bytes
    client = _dead_exit_handle(shared_mod, lease, manager)
    status, report = _close_discovery_control(shared_mod, lease, manager)

    assert status == 200, report
    assert report["close_complete"] is True
    assert lease.accounting_uncertain is False
    assert lease.accounting_uncertain_reason == ""
    assert bytes(client.payload).startswith(f"HTTP/1.1 502 Bad Gateway (upstream={code})\r\n".encode())
    assert bytes(client.payload).split(b"\r\n\r\n", 1)[1] == str(code).encode()
    assert lease.up_bytes == prior_up + len(_expected_connect_head())
    assert lease.down_bytes == prior_down + len(response)
    assert bytes(writers[-1].data) == _expected_connect_head()
    assert lease.provider_rejected_connects == 1
    assert lease.upstream_repins == 0
    assert len(writers) == 1 + int(previous_tunnel)
    assert all(writer.closed for writer in writers)
    assert lease.active_tunnels == lease.reserved_bytes == 0
    assert not lease.tunnel_writers
    events = _ledger_events(shared_mod)
    assert any(e["event_type"] == "connect_rejected" and e["classification"] == "provider_rejected" for e in events)
    expected = (lease.up_bytes, lease.down_bytes)
    for compact in (False, True):
        if compact:
            shared_mod._compact_registry(shared_mod.LEDGER_PATH, shared_mod._REGISTRY_LOCK, kind="paid", force=True)
        shared_mod._run_up_bytes.clear()
        shared_mod._run_down_bytes.clear()
        shared_mod._restore_budget_ledger(shared_mod.LEDGER_PATH)
        assert (shared_mod._run_up_bytes[lease.dagrun_key], shared_mod._run_down_bytes[lease.dagrun_key]) == expected


@pytest.mark.parametrize("code", [502, 522, 407, 403, 503])
@pytest.mark.parametrize("failure", ["no_eof", "timeout", "reset", "over_cap", "ambiguous", "tunnel_reset", "truncated_length"])
def test_discovery_connect_unproven_response_keeps_latch(shared_mod, monkeypatch, code, failure):
    manager = _FakeManager(["http://u:p@pool.invalid:10000"])
    lease = _make_discovery_lease(shared_mod, manager)
    _relax_provider_head_timeout(shared_mod, monkeypatch)
    monkeypatch.setattr(shared_mod, "LEASE_CLIENT_HANGUP_DRAIN_SECONDS", 0.02)
    head = f"HTTP/1.1 {code} Provider Refusal\r\n".encode()
    if failure == "ambiguous":
        head += b"Content-Length: 7\r\nContent-Length: 8\r\n"
    if failure == "truncated_length":
        head += b"Content-Length: 8\r\n"
    response = head + b"\r\npartial"
    if failure == "over_cap":
        monkeypatch.setattr(shared_mod, "DEAD_EXIT_RESPONSE_MAX_BYTES", len(response) - 1)
    if failure == "tunnel_reset":
        response = _LIVE_CONNECT_HEAD + b"partial"

    class Reader(_FakeUpstreamReader):
        async def read(self, size):
            if not self.buf:
                if failure in {"reset", "tunnel_reset"}:
                    raise ConnectionResetError("provider reset")
                if failure == "timeout":
                    raise asyncio.TimeoutError()
            return await super().read(size)

    writer = _FakeUpstreamWriter()

    async def fake_open(host, port):
        return Reader(response, block_when_empty=True), writer

    _patch_upstream_opener(shared_mod, monkeypatch, fake_open)
    try:
        client = _dead_exit_handle(shared_mod, lease, manager)
    except ConnectionResetError:
        assert failure == "tunnel_reset"
    assert lease.accounting_uncertain is True
    assert lease.provider_rejected_connects == 0
    assert lease.upstream_repins == 0
    assert writer.closed
    assert lease.active_tunnels == 0
    status, report = _close_discovery_control(shared_mod, lease, manager)
    assert status == 409 and report["code"] == "lease_close_pending"
    reason = lease.accounting_uncertain_reason
    _dead_exit_handle(shared_mod, lease, manager)
    assert lease.accounting_uncertain is True
    assert lease.accounting_uncertain_reason == reason


@pytest.mark.parametrize("module_fixture", ["mod", "shared_mod"])
def test_sofascore_admission_keeps_signed_run_budget(request, module_fixture):
    module = request.getfixturevalue(module_fixture)
    module.SOFASCORE_DAGRUN_BUDGET_BYTES = 100
    lease = module._create_lease(
        _FakeManager(["http://u:p@pool.invalid:10000"]),
        max_bytes=1000,
        ttl_seconds=30,
        metadata=_sofascore_context(budget=1000),
        require_context=True,
    )
    assert lease.max_bytes == 1000
    assert lease.report()["dagrun_budget_bytes"] == 1000


# #2167: durable parent retirement follows allocation retirement, not age alone.
def _parent_retirement_fixture(module):
    module.SOURCE_MODE = "sofascore-only"
    module.SOFASCORE_DAGRUN_BUDGET_BYTES = 1000
    context = _sofascore_context(run_id="scheduled__retirement::season", budget=1000)
    plan, _ = module._signed_allocation_from_request(context, max_bytes=1000)
    parent = module._parent_envelope_ledger()
    parent.register(plan)
    parent.consume(dag_id=plan.dag_id, base_run_id="scheduled__retirement",
                   phase="season", phase_plan_digest=plan.plan_digest, provider_bytes=100)
    parent.flush()
    allocations = module._allocation_ledger()
    allocations.snapshot(plan)
    key = allocations._run_key(plan)
    run = allocations._load()["runs"][key]
    run.update(compacted=True, compacted_at=(datetime.now(timezone.utc) - timedelta(days=31)).isoformat())
    allocations.flush(force=True)
    assert key in json.loads(allocations.path.read_text())["retired_runs"]
    return parent, allocations, plan


def test_parent_retirement_rejects_old_and_new_phase_after_restart_and_legacy_read(shared_mod):
    parent, allocations, plan = _parent_retirement_fixture(shared_mod)
    shared_mod._flush_ledgers()
    stored = json.loads(Path(parent.path).read_text())
    (marker,) = stored["runs"].values()
    assert marker["retired"] is True
    assert marker["spent_provider_bytes"] == 100
    assert "phases" not in marker
    assert parent.retire(allocations.retired_run_keys()) == 0
    legacy = _load_module()  # Frozen pre-retirement parent reader used by FBref.
    for reader in (shared_mod, legacy):
        restarted = reader.ParentRunEnvelopeLedger(parent.path)
        for phase in ("season", "targets", "players"):
            context = _sofascore_context(run_id=f"scheduled__retirement::{phase}", budget=1000)
            retry, _ = shared_mod._signed_allocation_from_request(context, max_bytes=1000)
            with pytest.raises(reader.ParentEnvelopeError):
                restarted.register(retry)
    restarted = shared_mod.ParentRunEnvelopeLedger(parent.path)
    assert restarted.replay({(plan.dag_id, "scheduled__retirement"): {"season": 100}}) == 0
    manager = _FakeManager(["http://u:p@pool.invalid:10000"])
    with pytest.raises(shared_mod.ParentEnvelopeError, match="retired"):
        shared_mod._create_lease(manager, max_bytes=1000, ttl_seconds=30,
                                metadata=_sofascore_context(run_id="scheduled__retirement::targets", budget=1000),
                                require_context=True)
    assert manager.calls == 0


def test_parent_retirement_keeps_unregistered_or_live_allocation_phases(shared_mod):
    parent, allocations, plan = _parent_retirement_fixture(shared_mod)
    context = _sofascore_context(run_id="scheduled__retirement::targets", budget=1000)
    target, _ = shared_mod._signed_allocation_from_request(context, max_bytes=1000)
    parent.register(target)
    before = Path(parent.path).read_bytes()
    # No allocation record for targets: absence is not proof of retirement.
    assert parent.retire(allocations.retired_run_keys()) == 0
    assert Path(parent.path).read_bytes() == before
    # Even an inconsistent retired marker cannot retire a still-present run.
    allocations.snapshot(target)
    payload = allocations._load()
    target_key = allocations._run_key(target)
    payload["retired_runs"][target_key] = datetime.now(timezone.utc).isoformat()
    payload["runs"][target_key]["allocations"][target.allocations[0].allocation_id]["active_claim"] = {"lease_id": "active"}
    allocations._write(payload)
    assert target_key not in allocations.retired_run_keys()
    assert parent.retire(allocations.retired_run_keys()) == 0
    assert Path(parent.path).read_bytes() == before


def test_parent_retirement_ignores_unpersisted_allocation_markers(shared_mod):
    parent, allocations, plan = _parent_retirement_fixture(shared_mod)
    # Remove the proof on disk while leaving the in-memory retired map intact.
    disk = json.loads(allocations.path.read_text())
    disk["retired_runs"] = {}
    allocations._write(disk)
    assert allocations._load()["retired_runs"]
    assert allocations.retired_run_keys() == frozenset()
    assert parent.retire(allocations.retired_run_keys()) == 0
    assert parent.register(plan).parent_spent_provider_bytes == 100


def test_parent_retirement_write_failure_keeps_full_budget(shared_mod, monkeypatch):
    parent, allocations, plan = _parent_retirement_fixture(shared_mod)
    before = Path(parent.path).read_bytes()
    with monkeypatch.context() as patch:
        patch.setattr(parent, "_write", lambda _: (_ for _ in ()).throw(OSError("disk")))
        with pytest.raises(OSError, match="disk"):
            parent.retire(allocations.retired_run_keys())
    assert Path(parent.path).read_bytes() == before
    with pytest.raises(shared_mod.ParentEnvelopeError, match="retired"):
        parent.register(plan)
    assert parent.dirty
    assert parent.flush()
    (marker,) = json.loads(Path(parent.path).read_text())["runs"].values()
    assert marker["retired"] and marker["spent_provider_bytes"] == 100


def test_parent_retirement_rejects_corrupt_allocation_retirement_map(shared_mod):
    parent, allocations, _ = _parent_retirement_fixture(shared_mod)
    before = Path(parent.path).read_bytes()
    disk = json.loads(allocations.path.read_text())
    disk["retired_runs"] = ["not a durable map"]
    allocations._write(disk)
    with pytest.raises(shared_mod.AllocationAccountingError, match="retired"):
        allocations.retired_run_keys()
    assert Path(parent.path).read_bytes() == before


def test_parent_retirement_post_replace_failure_cannot_reopen_a_new_phase(shared_mod, monkeypatch):
    parent, allocations, _ = _parent_retirement_fixture(shared_mod)
    original_write = parent._write
    def installed_then_failed(payload):
        original_write(payload)
        raise OSError("directory fsync after replace")
    with monkeypatch.context() as patch:
        patch.setattr(parent, "_write", installed_then_failed)
        with pytest.raises(OSError, match="directory fsync"):
            parent.retire(allocations.retired_run_keys())
    context = _sofascore_context(run_id="scheduled__retirement::players", budget=1000)
    plan, _ = shared_mod._signed_allocation_from_request(context, max_bytes=1000)
    with pytest.raises(shared_mod.ParentEnvelopeError, match="retired"):
        parent.register(plan)
    assert parent.dirty
    assert parent.flush()
    (marker,) = json.loads(Path(parent.path).read_text())["runs"].values()
    assert marker["retired"] and marker["spent_provider_bytes"] == 100


# --- Phase 1B gateway core hardening regressions -----------------------------


def test_transfermarkt_only_forbids_allow_legacy_noauth(shared_mod, monkeypatch, tmp_path):
    with pytest.raises(SystemExit, match="allow-legacy-noauth"):
        _boot_transfermarkt_only(
            shared_mod,
            monkeypatch,
            tmp_path,
            extra_argv=("--allow-legacy-noauth",),
        )


@pytest.mark.parametrize(
    "host",
    [
        "",
        "localhost",
        "sub.localhost",
        "metadata.local",
        "host.internal",
        "127.0.0.1",
        "169.254.169.254",
        "10.0.0.1",
        "172.16.0.1",
        "192.168.1.1",
        "::1",
        "[::1]",
        "::ffff:127.0.0.1",
    ],
)
def test_unauthenticated_listener_blocks_non_public_targets(shared_mod, host):
    assert shared_mod._lease_host_allowed(None, host, 443) is False


def test_unauthenticated_listener_allows_public_target(shared_mod):
    assert shared_mod._lease_host_allowed(None, "example.com", 443) is True


def test_plain_http_forces_connection_close_and_closes_writers_on_429(
    shared_mod, monkeypatch
):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    lease = _make_fbref_lease(shared_mod, mgr, max_bytes=1000)
    client_auth = base64.b64encode(f"lease:{lease.token}".encode()).decode()
    upstream_writer = _FakeUpstreamWriter()
    upstream_reader = _FakeUpstreamReader(
        b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n\r\n"
    )

    async def fake_open(host, port):
        return upstream_reader, upstream_writer

    monkeypatch.setattr(shared_mod, "_open_upstream_connection", fake_open)
    client_writer = _ClientWriter()
    asyncio.run(
        shared_mod.handle(
            _ClientConnectReader(
                [
                    b"GET http://www.fbref.com/en/ HTTP/1.1\r\n",
                    b"Host: www.fbref.com\r\n",
                    b"Connection: keep-alive\r\n",
                    b"Proxy-Connection: keep-alive\r\n",
                    b"Keep-Alive: timeout=5, max=100\r\n",
                    f"Proxy-Authorization: Basic {client_auth}\r\n".encode(),
                    b"\r\n",
                ]
            ),
            client_writer,
            mgr,
            require_lease=True,
        )
    )
    forwarded = bytes(upstream_writer.data)
    assert b"keep-alive" not in forwarded.lower()
    assert b"Connection: close\r\nProxy-Connection: close\r\n" in forwarded

    upstream_writer_429 = _FakeUpstreamWriter()
    client_writer_429 = _ClientWriter()

    async def refuse_write(*_args, **_kwargs):
        return False

    async def open_429(*_args):
        return upstream_reader, upstream_writer_429

    monkeypatch.setattr(shared_mod, "_open_upstream_connection", open_429)
    monkeypatch.setattr(shared_mod, "_write_upstream", refuse_write)
    asyncio.run(
        shared_mod.handle(
            _ClientConnectReader(
                [
                    b"GET http://www.fbref.com/en/ HTTP/1.1\r\n",
                    b"Host: www.fbref.com\r\n",
                    f"Proxy-Authorization: Basic {client_auth}\r\n".encode(),
                    b"\r\n",
                ]
            ),
            client_writer_429,
            mgr,
            require_lease=True,
        )
    )
    assert b"429 Too Many Requests" in bytes(client_writer_429.payload)
    assert upstream_writer_429.closed is True
    assert client_writer_429.closed is True


def test_utc_day_rollover_preserves_active_daily_reservations(shared_mod, monkeypatch):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    lease = _make_fbref_lease(shared_mod, mgr, max_bytes=1000)
    shared_mod._daily_day = "2026-12-08"
    shared_mod._daily_up_bytes = 500
    shared_mod._daily_down_bytes = 200
    assert shared_mod._reserve_lease_bytes(lease, 128) == 128
    assert shared_mod._daily_reserved_bytes == 128

    monkeypatch.setattr(shared_mod, "_utc_day", lambda: "2026-12-09")
    shared_mod._refresh_daily_counter()
    assert shared_mod._daily_day == "2026-12-09"
    assert shared_mod._daily_up_bytes == 0
    assert shared_mod._daily_down_bytes == 0
    assert shared_mod._daily_reserved_bytes == 128


def test_wait_for_reservation_turnover_has_bounded_ceiling(shared_mod, monkeypatch):
    assert shared_mod.LEASE_RESERVATION_TURNOVER_TIMEOUT_SECONDS == 5.0
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    lease = _make_sofascore_lease(shared_mod, mgr, budget=4096)
    lease.expires_at = shared_mod._wall_time() + 3600.0
    monkeypatch.setattr(shared_mod, "LEASE_RESERVATION_TURNOVER_TIMEOUT_SECONDS", 0.05)

    async def exercise():
        with pytest.raises(TimeoutError):
            await shared_mod._wait_for_reservation_turnover(lease)

    asyncio.run(exercise())


def test_concurrent_sofascore_leases_share_parent_run_reservations_and_spend(shared_mod):
    shared_mod.SOURCE_MODE = "sofascore-only"
    shared_mod.SOFASCORE_MAX_ACTIVE_LEASES = 2
    shared_mod.SOFASCORE_DAGRUN_BUDGET_BYTES = 1000
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    meta_a = _sofascore_context(run_id="scheduled__conc::season", budget=1000, task_id="task_a")
    meta_b = _sofascore_context(run_id="scheduled__conc::season_fields", budget=1000, task_id="task_b")
    lease_a = shared_mod._create_lease(mgr, max_bytes=1000, ttl_seconds=30, metadata=meta_a, require_context=True)
    lease_b = shared_mod._create_lease(mgr, max_bytes=1000, ttl_seconds=30, metadata=meta_b, require_context=True)
    shared_mod._begin_endpoint_request(lease_a, "event")
    shared_mod._begin_endpoint_request(lease_b, "event")

    reserved = shared_mod._reserve_lease_bytes(lease_a, 700)
    assert reserved == 700
    assert shared_mod._parent_run_reserved_bytes[("dag_ingest_sofascore", "scheduled__conc")] == 700
    # When shared parent remaining drops below lease_b.max_bytes, lease_b sees lease_a's reservation.
    lease_b.parent_run_cap_bytes = 1200
    assert shared_mod._lease_remaining(lease_b) == 500

    shared_mod._account_lease_bytes(lease_a, "www.sofascore.com", "down", 400)
    assert lease_b.parent_run_spent_provider_bytes == lease_a.parent_run_spent_provider_bytes
    assert lease_b.parent_run_spent_provider_bytes == 400
    shared_mod._release_lease_reservation(lease_a, 700)
    assert shared_mod._parent_run_reserved_bytes[("dag_ingest_sofascore", "scheduled__conc")] == 0


def test_file_fallback_validates_entries_and_checks_backfill_overlap(
    shared_mod, monkeypatch, tmp_path
):
    bad_file = tmp_path / "bad_proxies.txt"
    bad_file.write_text("bad host name:10000:user:pass\n", encoding="utf-8")
    with pytest.raises(shared_mod.ProxyPoolConfigurationError, match="hostname"):
        shared_mod._residential_manager(
            proxy_pool_json=None,
            proxy_file=str(bad_file),
            allow_file_fallback=True,
        )

    dup_file = tmp_path / "dup_proxies.txt"
    dup_file.write_text(
        "pool.example:10000:user:pass1\npool.example:10000:user:pass2\n",
        encoding="utf-8",
    )
    with pytest.raises(shared_mod.ProxyPoolConfigurationError, match="duplicates"):
        shared_mod._residential_manager(
            proxy_pool_json=None,
            proxy_file=str(dup_file),
            allow_file_fallback=True,
        )

    good_file = tmp_path / "good_proxies.txt"
    good_file.write_text("pool.example:10000:shared-user:pass1\n", encoding="utf-8")
    backfill_json = json.dumps(
        [{"host": "pool.example", "port": 10000, "username": "shared-user", "password": "p"}]
    )
    real_manager = shared_mod._residential_manager

    def use_fallback_then_fail_overlap(**kwargs):
        if kwargs.get("proxy_pool_json") == backfill_json:
            raise AssertionError("overlap check must run before building backfill manager")
        return real_manager(
            proxy_pool_json=None,
            proxy_file=str(good_file),
            allow_file_fallback=True,
        )

    with monkeypatch.context() as patch:
        _boot_args = [
            "filter_proxy.py",
            "--source-mode",
            "transfermarkt-only",
            "--out",
            str(tmp_path / "bytes.json"),
            "--pidfile",
            str(tmp_path / "filter.pid"),
            "--ledger",
            str(tmp_path / "paid_requests.jsonl"),
            "--transfermarkt-permit-state",
            str(tmp_path / "tm_permits.json"),
        ]
        patch.setattr(shared_mod.sys, "argv", _boot_args)
        patch.setattr(shared_mod, "_residential_manager", use_fallback_then_fail_overlap)
        patch.setenv("PROXY_FILTER_CONTROL_TOKEN", "c" * 32)
        patch.setenv("TM_PROXY_CONTROL_TOKEN", "t" * 32)
        patch.setenv("PROXY_POOL_JSON", "")
        patch.setenv("TRANSFERMARKT_BACKFILL_PROXY_POOL_JSON", backfill_json)
        with pytest.raises(SystemExit, match="overlaps the production pool"):
            asyncio.run(shared_mod.main())


def test_dead_exit_unproven_tail_still_latches_if_lease_closes_concurrently(
    shared_mod, monkeypatch
):
    mgr = _FakeManager(
        ["http://u:p@pool.invalid:10000", "http://u:p@pool.invalid:10001"]
    )
    lease = _make_sofascore_lease(shared_mod, mgr, budget=65536)
    _shrink_failover_timeouts(shared_mod, monkeypatch)
    _relax_provider_head_timeout(shared_mod, monkeypatch)

    head = b"HTTP/1.1 502 Bad Gateway\r\nConnection: close\r\n\r\n"

    async def fake_open(host, port):
        return _FakeUpstreamReader(head + b"x" * 2000), _FakeUpstreamWriter()

    _patch_upstream_opener(shared_mod, monkeypatch, fake_open)
    original_drain = shared_mod._drain_dead_exit_response

    async def close_during_drain(*args, **kwargs):
        lease.closed = True
        return await original_drain(*args, **kwargs)

    monkeypatch.setattr(shared_mod, "_drain_dead_exit_response", close_during_drain)
    client_writer = _ClientWriter()
    asyncio.run(
        shared_mod.handle(
            _ClientConnectReader(_connect_header_lines(lease)),
            client_writer,
            mgr,
            require_lease=True,
        )
    )
    assert lease.accounting_uncertain is True
    assert lease.accounting_uncertain_reason == "provider_connect_rejected_502"
    assert client_writer.closed is True


def test_control_dispatch_gated_by_allow_control_and_origin_form(
    shared_mod, monkeypatch
):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    called = []

    async def fail_control(*_args, **_kwargs):
        called.append(True)
        return True

    monkeypatch.setattr(shared_mod, "_handle_control", fail_control)

    w1 = _ClientWriter()
    asyncio.run(
        shared_mod.handle(
            _ClientConnectReader([b"GET /health HTTP/1.1\r\n", b"\r\n"]),
            w1,
            mgr,
            require_lease=True,
            allow_control=False,
        )
    )
    assert called == []
    assert b"407 Proxy Authentication Required" in bytes(w1.payload)

    w2 = _ClientWriter()
    asyncio.run(
        shared_mod.handle(
            _ClientConnectReader(
                [b"GET http://example.com/v1/leases HTTP/1.1\r\n", b"\r\n"]
            ),
            w2,
            mgr,
            require_lease=True,
            allow_control=True,
        )
    )
    assert called == []
    assert b"407 Proxy Authentication Required" in bytes(w2.payload)


def test_safe_redaction_canonical_userinfo_trailing_dot_and_zero_port(shared_mod):
    shared_mod.CONTROL_TOKEN = "ctrl-secret-token-value-123456"
    shared_mod.TRANSFERMARKT_CONTROL_TOKEN = "tm-secret-token-value-123456"
    shared_mod.TRANSFERMARKT_BACKFILL_CONTROL_TOKEN = "tmbf-secret-token-value-1234"
    err = RuntimeError(
        "boom tm-secret-token-value-123456 and tmbf-secret-token-value-1234"
    )
    redacted = shared_mod._safe_accounting_exception(None, err)
    assert "tm-secret-token-value-123456" not in redacted
    assert "tmbf-secret-token-value-1234" not in redacted
    assert "[REDACTED]" in redacted

    canonical = shared_mod._canonical_url(
        "https://SecretUser:SecretPass@WWW.SofaScore.com:8443/api/v1?token=abc&x=1#frag"
    )
    assert canonical == "https://www.sofascore.com:8443/api/v1?token=%5BREDACTED%5D&x=1"
    assert "SecretUser" not in canonical and "SecretPass" not in canonical
    malformed = shared_mod._canonical_url(
        "https://SecretUser:SecretPass@example.com:badport/api/v1#frag"
    )
    assert malformed == "https://example.com:badport/api/v1"
    assert "SecretUser" not in malformed and "SecretPass" not in malformed

    shared_mod.BLOCKLIST = {"doubleclick.net"}
    assert shared_mod._is_blocked("doubleclick.net.") is True
    assert shared_mod._is_blocked("sub.doubleclick.net.") is True

    assert shared_mod._proxy_target_host_port("CONNECT", "example.com:0") == ("", 0)
    assert shared_mod._proxy_target_host_port("GET", "http://example.com:0/x") == ("", 0)


def test_non_sofascore_provider_connect_rejection_closes_client_socket(
    shared_mod, monkeypatch
):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    lease = _make_fbref_lease(shared_mod, mgr, max_bytes=4096)
    _shrink_failover_timeouts(shared_mod, monkeypatch)
    _relax_provider_head_timeout(shared_mod, monkeypatch)
    upstream_writer = _FakeUpstreamWriter()

    async def fake_open(host, port):
        return _FakeUpstreamReader(
            b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n"
        ), upstream_writer

    _patch_upstream_opener(shared_mod, monkeypatch, fake_open)
    client_writer = _ClientWriter()
    asyncio.run(
        shared_mod.handle(
            _ClientConnectReader(_connect_header_lines(lease, host="www.fbref.com")),
            client_writer,
            mgr,
            require_lease=True,
        )
    )
    assert lease.accounting_uncertain is True
    assert b"502 Bad Gateway" in bytes(client_writer.payload)
    assert upstream_writer.closed is True
    assert client_writer.closed is True


def test_wal_compaction_releases_registry_lock_during_scan_and_passes_retired_runs(
    shared_mod, monkeypatch, tmp_path
):
    observed = {}

    def fake_compact(path, lock, *, kind, **kwargs):
        if kind == "wal":
            # Simulate checking whether _REGISTRY_LOCK was held while invoking _compact_registry.
            acquired = shared_mod._REGISTRY_LOCK.acquire(blocking=False)
            if acquired:
                shared_mod._REGISTRY_LOCK.release()
            observed["wal_lock_free"] = acquired
            kwargs["before_replace"]()
            return {"kind": "wal"}
        observed["paid_retired"] = kwargs.get("retired_runs")
        return {"kind": "paid"}

    monkeypatch.setattr(shared_mod, "_compact_registry", fake_compact)
    monkeypatch.setattr(shared_mod, "_registry_force_due", lambda _p: False)
    monkeypatch.setattr(shared_mod, "_repair_paid_ledger_append", lambda: None)
    shared_mod.SOFASCORE_ALLOCATION_LEDGER = SimpleNamespace(
        retired_run_keys=lambda: frozenset({"a" * 64})
    )

    assert shared_mod._compact_sofascore_registry(str(tmp_path / "wal.jsonl"), kind="wal") == {"kind": "wal"}
    assert observed["wal_lock_free"] is True

    # If a WAL rollback became pending mid-scan, before_replace aborts cleanly.
    shared_mod._ALLOCATION_WAL_PENDING_ROLLBACK = (0, b"x")
    try:
        def aborting_compact(path, lock, *, kind, **kwargs):
            kwargs["before_replace"]()
            return {"kind": "wal"}

        monkeypatch.setattr(shared_mod, "_compact_registry", aborting_compact)
        shared_mod._ALLOCATION_WAL_PENDING_ROLLBACK = None
        def race_compact(path, lock, *, kind, **kwargs):
            shared_mod._ALLOCATION_WAL_PENDING_ROLLBACK = (0, b"pending")
            kwargs["before_replace"]()
            return {"kind": "wal"}

        monkeypatch.setattr(shared_mod, "_compact_registry", race_compact)
        assert shared_mod._compact_sofascore_registry(str(tmp_path / "wal.jsonl"), kind="wal") is None
    finally:
        shared_mod._ALLOCATION_WAL_PENDING_ROLLBACK = None

    monkeypatch.setattr(shared_mod, "_compact_registry", fake_compact)
    assert shared_mod._compact_sofascore_registry(str(tmp_path / "paid.jsonl"), kind="paid") == {"kind": "paid"}
    assert observed["paid_retired"] == frozenset({"a" * 64})


def test_transfermarkt_exit_refusal_quarantines_single_exit_and_isolates_tmapi(
    shared_mod, monkeypatch, tmp_path
):
    from scrapers.transfermarkt.streams import TransfermarktStreams

    clock = [100.0]
    _boot_transfermarkt_only(shared_mod, monkeypatch, tmp_path)
    monkeypatch.setattr(shared_mod, "_wall_time", lambda: clock[0])
    monkeypatch.setattr(shared_mod, "WAF_EXITS", {})
    monkeypatch.setattr(shared_mod, "DEAD_EXITS", {})

    web_ctrl = shared_mod.TransfermarktStreamPermitController(
        streams=TransfermarktStreams(),
        state_path=str(tmp_path / "tm-permits.json"),
        clock=lambda: clock[0],
    )
    tmapi_ctrl = shared_mod.TransfermarktStreamPermitController(
        streams=TransfermarktStreams(),
        state_path=str(tmp_path / "tm-permits.json.tmapi"),
        clock=lambda: clock[0],
    )
    shared_mod.TRANSFERMARKT_REQUEST_PERMITS = web_ctrl
    shared_mod.TRANSFERMARKT_TMAPI_REQUEST_PERMITS = tmapi_ctrl

    pool = [
        "http://u:p@exit1.invalid:10001",
        "http://u:p@exit2.invalid:10002",
        "http://u:p@exit3.invalid:10003",
    ]
    mgr = _FakeManager(pool)

    def invoke(path, payload, token="t" * 32):
        data = json.dumps(payload).encode()

        class Reader:
            async def readexactly(self, length):
                return data

        class Writer:
            def __init__(self):
                self.payload = bytearray()

            def write(self, value):
                self.payload.extend(value)

            async def drain(self):
                pass

            def close(self):
                pass

        writer = Writer()
        asyncio.run(
            shared_mod._handle_control(
                "POST",
                path,
                {"content-length": str(len(data)), "x-proxy-control-token": token},
                Reader(),
                writer,
                mgr,
            )
        )
        head, body = bytes(writer.payload).split(b"\r\n\r\n", 1)
        return int(head.split()[1]), json.loads(body)

    # Strict validation on host-aware routes
    lease1 = shared_mod._create_lease(
        mgr, max_bytes=1000, ttl_seconds=60, metadata=_tm_metadata()
    )
    bad_req = dict(
        dag_id=lease1.dag_id,
        run_id=lease1.run_id,
        request_id="bad-host",
        lease_id=lease1.lease_id,
        lease_token=lease1.token,
        host="evil.example.com",
    )
    assert invoke("/v1/transfermarkt/request-permits/origin", bad_req)[0] == 400
    assert (
        invoke(
            "/v1/transfermarkt/request-permits/origin",
            {**bad_req, "host": "www.transfermarkt.com", "extra": 1},
        )[0]
        == 400
    )

    # 1st exit hits AWS WAF 202 on www.transfermarkt.com -> quarantined, NO 3h stop, NO slow
    clock[0] = 105.0
    web_req1 = dict(
        dag_id=lease1.dag_id,
        run_id=lease1.run_id,
        request_id="web-1",
        lease_id=lease1.lease_id,
        lease_token=lease1.token,
        host="www.transfermarkt.com",
    )
    st, dec1 = invoke("/v1/transfermarkt/request-permits/origin", web_req1)
    assert st == 200 and dec1["granted"] is True
    assert (
        invoke(
            "/v1/transfermarkt/request-permits/consume-origin",
            {**web_req1, "permit_id": dec1["permit_id"], "permit_token": dec1["permit_token"]},
        )[0]
        == 200
    )
    st, ref1 = invoke(
        "/v1/transfermarkt/request-permits/exit-refusal",
        {**web_req1, "permit_id": dec1["permit_id"], "status": 202, "challenge": True},
    )
    assert st == 200
    assert ref1 == {
        "recorded": True,
        "quarantined": True,
        "source_stopped": False,
        "distinct_exits": 1,
    }
    fp1 = shared_mod._upstream_fingerprint(lease1.upstream)
    assert (fp1, "web") in shared_mod.WAF_EXITS
    assert (fp1, "tmapi") not in shared_mod.WAF_EXITS
    assert shared_mod.DEAD_EXITS == {}
    assert not web_ctrl.stop.active
    assert web_ctrl.rate.slow["current-0"] == 0.0
    health = shared_mod._transfermarkt_permit_health()
    assert health["transfermarkt_waf_quarantined_exits"] == {"web": 1, "tmapi": 0}

    # Repeated feedback for same permit_id stays idempotent
    st, ref1_dup = invoke(
        "/v1/transfermarkt/request-permits/exit-refusal",
        {**web_req1, "permit_id": dec1["permit_id"], "status": 202, "challenge": True},
    )
    assert st == 200 and ref1_dup == ref1

    # Same exit fingerprint on a new permit does NOT count as 2 distinct exits
    clock[0] = 110.0
    web_req1b = {**web_req1, "request_id": "web-1b"}
    st, dec1b = invoke("/v1/transfermarkt/request-permits/origin", web_req1b)
    assert st == 200
    assert (
        invoke(
            "/v1/transfermarkt/request-permits/consume-origin",
            {**web_req1b, "permit_id": dec1b["permit_id"], "permit_token": dec1b["permit_token"]},
        )[0]
        == 200
    )
    st, ref1b = invoke(
        "/v1/transfermarkt/request-permits/exit-refusal",
        {**web_req1b, "permit_id": dec1b["permit_id"], "status": 405, "challenge": True},
    )
    assert st == 200 and ref1b["source_stopped"] is False and ref1b["distinct_exits"] == 1

    # Next web lease skips quarantined fp1
    lease1.closed = True
    for _ in range(10):
        picked = shared_mod._pick_transfermarkt_upstream(mgr, host_group="web")
        assert shared_mod._upstream_fingerprint(picked) != fp1

    # 2nd distinct exit hits challenge within 600s -> arms 3h human_verification stop on web ONLY
    lease2 = shared_mod._create_lease(
        mgr, max_bytes=1000, ttl_seconds=60, metadata=_tm_metadata()
    )
    assert shared_mod._upstream_fingerprint(lease2.upstream) != fp1
    clock[0] = 115.0
    web_req2 = dict(
        dag_id=lease2.dag_id,
        run_id=lease2.run_id,
        request_id="web-2",
        lease_id=lease2.lease_id,
        lease_token=lease2.token,
        host="www.transfermarkt.com",
    )
    st, dec2 = invoke("/v1/transfermarkt/request-permits/origin", web_req2)
    assert st == 200
    assert (
        invoke(
            "/v1/transfermarkt/request-permits/consume-origin",
            {**web_req2, "permit_id": dec2["permit_id"], "permit_token": dec2["permit_token"]},
        )[0]
        == 200
    )
    st, ref2 = invoke(
        "/v1/transfermarkt/request-permits/exit-refusal",
        {**web_req2, "permit_id": dec2["permit_id"], "status": 202, "challenge": True},
    )
    assert st == 200
    assert ref2 == {
        "recorded": True,
        "quarantined": True,
        "source_stopped": True,
        "distinct_exits": 2,
    }
    assert web_ctrl.stop.active and web_ctrl.stop.reason == "human_verification"
    assert not tmapi_ctrl.stop.active

    # While web is stopped, tmapi permits keep flowing at full speed AND fp1 is usable for tmapi
    lease2.closed = True
    tmapi_lease = shared_mod._create_lease(
        mgr,
        max_bytes=1000,
        ttl_seconds=60,
        metadata={**_tm_metadata(), "canonical_url": "https://tmapi.transfermarkt.technology/players?ids[]=1"},
    )
    clock[0] = 120.0
    tmapi_req = dict(
        dag_id=tmapi_lease.dag_id,
        run_id=tmapi_lease.run_id,
        request_id="tmapi-1",
        lease_id=tmapi_lease.lease_id,
        lease_token=tmapi_lease.token,
        host="tmapi.transfermarkt.technology",
    )
    st, dec_tm = invoke("/v1/transfermarkt/request-permits/origin", tmapi_req)
    assert st == 200 and dec_tm["granted"] is True
    assert (
        invoke(
            "/v1/transfermarkt/request-permits/consume-origin",
            {**tmapi_req, "permit_id": dec_tm["permit_id"], "permit_token": dec_tm["permit_token"]},
        )[0]
        == 200
    )
    # Non-challenge 429 on tmapi routes to tmapi_ctrl only (no 409 mismatch, web_ctrl untouched)
    st, tmapi_429 = invoke(
        "/v1/transfermarkt/request-permits/exit-refusal",
        {**tmapi_req, "permit_id": dec_tm["permit_id"], "status": 429, "challenge": False},
    )
    assert st == 200 and tmapi_429["source_stopped"] is False
    assert tmapi_ctrl.rate.slow["current-0"] == 1920.0
    assert web_ctrl.rate.slow["current-0"] == 0.0
    # Web stays paused
    assert (
        invoke(
            "/v1/transfermarkt/request-permits/origin",
            {**tmapi_req, "request_id": "web-blocked", "host": "www.transfermarkt.com"},
        )[0]
        == 429
    )

    # Probe refusal on web via /exit-refusal escalates via _probe_failed (never bypassed)
    tmapi_lease.closed = True
    clock[0] = web_ctrl.stop.until
    lease3 = shared_mod._create_lease(
        mgr, max_bytes=1000, ttl_seconds=60, metadata=_tm_metadata()
    )
    probe_req = dict(
        dag_id=lease3.dag_id,
        run_id=lease3.run_id,
        request_id="web-probe",
        lease_id=lease3.lease_id,
        lease_token=lease3.token,
        host="www.transfermarkt.com",
    )
    st, probe_dec = invoke("/v1/transfermarkt/request-permits/origin", probe_req)
    assert st == 200 and probe_dec["probe"] is True
    assert (
        invoke(
            "/v1/transfermarkt/request-permits/consume-origin",
            {**probe_req, "permit_id": probe_dec["permit_id"], "permit_token": probe_dec["permit_token"]},
        )[0]
        == 200
    )
    st, probe_ref = invoke(
        "/v1/transfermarkt/request-permits/exit-refusal",
        {**probe_req, "permit_id": probe_dec["permit_id"], "status": 202, "challenge": True},
    )
    assert st == 200 and probe_ref["source_stopped"] is True
    assert web_ctrl.stop.failed_probes == 1

    # Owner resume clears active stop AND recent challenge exits (next single exit does NOT re-stop)
    assert invoke("/v1/transfermarkt/source-stop/resume", {}) == (200, {"resumed": True})
    assert not web_ctrl.stop.active
    assert web_ctrl._recent_challenge_exits == {}
    assert invoke("/v1/transfermarkt/source-stop/resume", {})[0] == 409

    # Isolated tmapi stop (while web is healthy) must also be resumable via source-stop/resume
    lease3.closed = True
    clock[0] += 10.0
    tmapi_only_lease = shared_mod._create_lease(
        mgr,
        max_bytes=1000,
        ttl_seconds=60,
        metadata={**_tm_metadata(), "canonical_url": "https://tmapi.transfermarkt.technology/players?ids[]=2"},
    )
    tmapi_ctrl._stop(clock[0], "human_verification")
    assert tmapi_ctrl.stop.active and not web_ctrl.stop.active
    assert invoke("/v1/transfermarkt/source-stop/resume", {}) == (200, {"resumed": True})
    assert not tmapi_ctrl.stop.active
    tmapi_only_lease.closed = True


def test_transfermarkt_exit_refusal_stops_immediately_when_no_alternate_exit_left(
    shared_mod, monkeypatch, tmp_path
):
    from scrapers.transfermarkt.streams import TransfermarktStreams

    clock = [0.0]
    _boot_transfermarkt_only(shared_mod, monkeypatch, tmp_path)
    monkeypatch.setattr(shared_mod, "_wall_time", lambda: clock[0])
    monkeypatch.setattr(shared_mod, "WAF_EXITS", {})
    monkeypatch.setattr(shared_mod, "DEAD_EXITS", {})
    ctrl = shared_mod.TransfermarktStreamPermitController(
        streams=TransfermarktStreams(),
        state_path=str(tmp_path / "single-pool.json"),
        clock=lambda: clock[0],
    )
    shared_mod.TRANSFERMARKT_REQUEST_PERMITS = ctrl
    mgr = _FakeManager(["http://u:p@only-exit.invalid:10001"])
    lease = shared_mod._create_lease(
        mgr, max_bytes=1000, ttl_seconds=60, metadata=_tm_metadata()
    )
    clock[0] = 5.0
    payload = dict(
        dag_id=lease.dag_id,
        run_id=lease.run_id,
        request_id="only-1",
        lease_id=lease.lease_id,
        lease_token=lease.token,
        host="www.transfermarkt.com",
    )
    for suffix, extra in (("/origin", {}), ("/consume-origin", None), ("/exit-refusal", {"status": 202, "challenge": True})):
        body_dict = dict(payload)
        if extra is None:
            body_dict.update(permit_id=dec["permit_id"], permit_token=dec["permit_token"])
        elif extra:
            body_dict.update(permit_id=dec["permit_id"], **extra)
        data = json.dumps(body_dict).encode()

        class Reader:
            async def readexactly(self, length):
                return data

        class Writer:
            def __init__(self):
                self.payload = bytearray()

            def write(self, value):
                self.payload.extend(value)

            async def drain(self):
                pass

            def close(self):
                pass

        w = Writer()
        asyncio.run(
            shared_mod._handle_control(
                "POST",
                "/v1/transfermarkt/request-permits" + suffix,
                {"content-length": str(len(data)), "x-proxy-control-token": "t" * 32},
                Reader(),
                w,
                mgr,
            )
        )
        head, raw_body = bytes(w.payload).split(b"\r\n\r\n", 1)
        code = int(head.split()[1])
        parsed = json.loads(raw_body)
        assert code == 200
        if suffix == "/origin":
            dec = parsed
    assert parsed["source_stopped"] is True
    assert ctrl.stop.active and ctrl.stop.reason == "human_verification"


def test_sofascore_1365_finished_claim_latched_lease_releases_retained_reservation(shared_mod):
    mgr = _FakeManager(["http://u:p@pool.invalid:10000"])
    lease = _make_sofascore_lease(shared_mod, mgr, budget=65536)
    shared_mod._reserve_lease_bytes(lease, 65536)
    shared_mod._finish_endpoint_request(lease, lease.current_request_id)
    shared_mod._finish_sofascore_claim(lease, completed=False, reaped_after_latch=False)
    shared_mod._latch_lease_accounting_uncertainty(lease, reason="test_finished_claim")
    assert lease.allocation_finished is True
    assert lease.reserved_bytes == 65536
    snap = lease.report()
    assert snap["latched_at"] == lease.latched_at

    # Inside the grace window the retained reservation still stays held.
    assert shared_mod._reap_expired_leases() == 0
    assert lease.reserved_bytes == 65536

    # Ambiguous paid-ledger append stays fail-closed even past the grace window.
    lease.latched_at -= shared_mod.LATCHED_SLOT_RECLAIM_GRACE_SECONDS + 1
    lease.paid_ledger_uncertain = True
    assert shared_mod._reap_expired_leases() == 0
    assert lease.reserved_bytes == 65536

    # Past grace with clean paid-ledger accounting, even when allocation_finished
    # is already True, the reaper frees the retained concurrency reservation in-process.
    lease.paid_ledger_uncertain = False
    assert shared_mod._reap_expired_leases() == 1
    assert lease.reserved_bytes == 0
    assert lease.provider_reserved_bytes == 0
    assert shared_mod._daily_reserved_bytes == 0


def test_transfermarkt_tmapi_lane_coexists_with_web_and_enforces_origin_and_rpm(
    shared_mod, monkeypatch, tmp_path
):
    _boot_transfermarkt_only(
        shared_mod,
        monkeypatch,
        tmp_path,
        extra_argv=("--transfermarkt-tmapi-requests-per-minute", "18"),
    )
    mgr = _FakeManager(["http://u:p@pool1.invalid:10001", "http://u:p@pool2.invalid:10002"])
    web_meta = _tm_metadata()
    web_meta["canonical_url"] = "https://www.transfermarkt.com/ceapi/marketValueDevelopment/graph/7"
    tmapi_meta = _tm_metadata()
    tmapi_meta["canonical_url"] = "https://tmapi.transfermarkt.technology/players?ids%5B%5D=7"
    tmapi_meta["lane"] = "tmapi"

    web_lease = shared_mod._create_lease(
        mgr, max_bytes=1024 * 1024, ttl_seconds=300, metadata=web_meta, require_context=True
    )
    tmapi_lease = shared_mod._create_lease(
        mgr, max_bytes=1024 * 1024, ttl_seconds=300, metadata=tmapi_meta, require_context=True
    )
    assert web_lease.stream_id == "current-0" and web_lease.lane == "default"
    assert tmapi_lease.stream_id == "current-0" and tmapi_lease.lane == "tmapi"
    assert web_lease.upstream != tmapi_lease.upstream

    # Second web lease on default lane AND second tmapi lease on tmapi lane are both refused.
    with pytest.raises(RuntimeError, match="reserved stream concurrency limit"):
        shared_mod._create_lease(
            mgr, max_bytes=1024, ttl_seconds=60, metadata=web_meta, require_context=True
        )
    with pytest.raises(RuntimeError, match="reserved stream concurrency limit"):
        shared_mod._create_lease(
            mgr, max_bytes=1024, ttl_seconds=60, metadata=tmapi_meta, require_context=True
        )

    # tmapi lane cannot request web host tunnels or use a web canonical_url.
    assert shared_mod._lease_host_allowed(tmapi_lease, "tmapi.transfermarkt.technology", 443) is True
    assert shared_mod._lease_host_allowed(tmapi_lease, "www.transfermarkt.com", 443) is False
    bad_meta = dict(tmapi_meta, canonical_url="https://www.transfermarkt.com/")
    with pytest.raises(ValueError, match="tmapi canonical_url"):
        shared_mod._create_lease(
            mgr, max_bytes=1024, ttl_seconds=60, metadata=bad_meta, require_context=True
        )

    # tmapi controller paces at 18 rpm while web controller remains at 12 rpm.
    assert shared_mod.TRANSFERMARKT_TMAPI_REQUEST_PERMITS.requests_per_minute == 18
    assert shared_mod.TRANSFERMARKT_REQUEST_PERMITS.requests_per_minute == 12
    assert shared_mod._transfermarkt_permit_health()["transfermarkt_tmapi_requests_per_minute"] == 18
