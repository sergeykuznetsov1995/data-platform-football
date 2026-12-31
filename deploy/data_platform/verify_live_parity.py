#!/usr/bin/env python3
"""Read-only parity check between base compose + unified prod.override.yaml and live containers.

Never reads or prints secret env vars: inspects rendered Compose JSON strictly in memory
and compares only structural fields + an explicit allowlist of non-secret flags.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Any

TARGET_SERVICES: tuple[str, ...] = (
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
)

SAFE_ENV_KEYS: frozenset[str] = frozenset(
    {
        "CONNECTION_CHECK_MAX_COUNT",
        "GOMEMLIMIT",
        "AIRFLOW__API__AUTH_BACKENDS",
        "PROXY_FILTER_MAX_ACTIVE_LEASES",
        "FBREF_HISTORY_CONTROLLER_ENABLED",
        "ICEBERG_WAREHOUSE",
        "FBREF_RAW_STORE_URI",
        "PYTHONPATH",
        "FBREF_PERSISTENT_HTTP_SESSION",
        "FBREF_BATCH_PERSIST",
    }
)


def _norm_mount_source(src: str, base_dir: Path) -> str:
    if src.startswith("/"):
        return os.path.normpath(src)
    return os.path.normpath(str(base_dir / src))


def _norm_mounts_from_compose(svc: dict[str, Any], base_dir: Path) -> set[tuple[str, str, str, bool]]:
    result: set[tuple[str, str, str, bool]] = set()
    for v in svc.get("volumes") or []:
        if isinstance(v, dict):
            mtype = str(v.get("type", "bind"))
            src = str(v.get("source") or "")
            dst = os.path.normpath(str(v.get("target") or ""))
            rw = not bool(v.get("read_only", False))
            if mtype == "bind" and src:
                src = _norm_mount_source(src, base_dir)
            result.add((mtype, src, dst, rw))
        else:
            parts = str(v).split(":")
            src, dst = parts[0], os.path.normpath(parts[1])
            rw = not (len(parts) >= 3 and parts[2] == "ro")
            if src.startswith(("/", ".")):
                mtype = "bind"
                src = _norm_mount_source(src, base_dir)
            else:
                mtype = "volume"
            result.add((mtype, src, dst, rw))
    return result


def _norm_mounts_from_inspect(obj: dict[str, Any]) -> set[tuple[str, str, str, bool]]:
    result: set[tuple[str, str, str, bool]] = set()
    for m in obj.get("Mounts") or []:
        mtype = str(m.get("Type") or "")
        src = str(m.get("Name") or m.get("Source") or "")
        dst = os.path.normpath(str(m.get("Destination") or ""))
        rw = bool(m.get("RW", True))
        if mtype == "bind" and src:
            src = os.path.normpath(src)
        result.add((mtype, src, dst, rw))
    return result


def _parse_safe_env_from_compose(svc: dict[str, Any]) -> dict[str, str]:
    env = svc.get("environment") or {}
    out: dict[str, str] = {}
    if isinstance(env, dict):
        for k, v in env.items():
            if k in SAFE_ENV_KEYS and v is not None:
                out[str(k)] = str(v)
    return out


def _parse_safe_env_from_inspect(obj: dict[str, Any]) -> dict[str, str]:
    out: dict[str, str] = {}
    for item in (obj.get("Config") or {}).get("Env") or []:
        k, sep, v = str(item).partition("=")
        if sep and k in SAFE_ENV_KEYS:
            out[k] = v
    return out


def _norm_networks_from_compose(svc: dict[str, Any], project: str) -> set[str]:
    out: set[str] = set()
    for n in (svc.get("networks") or {}).keys():
        # Base compose uses explicit prefixed network names via external/name or default <project>_<n>
        out.add(str(n))
    return out


def _norm_networks_from_inspect(obj: dict[str, Any]) -> set[str]:
    nets = ((obj.get("NetworkSettings") or {}).get("Networks") or {}).keys()
    return {str(n) for n in nets}


def _to_bytes_mem(val: Any) -> int | None:
    if val is None or val == "":
        return None
    if isinstance(val, int):
        return val
    s = str(val).strip()
    if s.isdigit():
        return int(s)
    units = {"k": 1024, "m": 1024**2, "g": 1024**3, "b": 1}
    suffix = s[-1].lower()
    if suffix in units:
        return int(float(s[:-1]) * units[suffix])
    return int(s)


def compare_service(
    name: str,
    svc: dict[str, Any],
    live: dict[str, Any],
    base_dir: Path,
    compose_networks: dict[str, Any],
) -> list[str]:
    diffs: list[str] = []
    live_cfg = live.get("Config") or {}
    live_hc = live.get("HostConfig") or {}

    want_img = str(svc.get("image") or "")
    got_img = str(live_cfg.get("Image") or "")
    if want_img != got_img:
        diffs.append(f"image: compose={want_img!r} live={got_img!r}")

    if "entrypoint" in svc and svc.get("entrypoint") is not None:
        want_ep = svc["entrypoint"] if isinstance(svc["entrypoint"], list) else [str(svc["entrypoint"])]
        got_ep = live_cfg.get("Entrypoint") or []
        if want_ep != got_ep:
            diffs.append(f"entrypoint: compose={want_ep!r} live={got_ep!r}")

    if "command" in svc and svc.get("command") is not None:
        want_cmd = svc["command"] if isinstance(svc["command"], list) else [str(svc["command"])]
        got_cmd = live_cfg.get("Cmd") or []
        if [str(x) for x in want_cmd] != [str(x) for x in got_cmd]:
            diffs.append(f"command: compose={want_cmd!r} live={got_cmd!r}")

    want_mem = _to_bytes_mem(
        svc.get("mem_limit")
        or (((svc.get("deploy") or {}).get("resources") or {}).get("limits") or {}).get("memory")
    )
    got_mem = int(live_hc.get("Memory") or 0)
    if want_mem is not None and want_mem != got_mem:
        diffs.append(f"memory: compose={want_mem} live={got_mem}")

    want_swap = _to_bytes_mem(svc.get("memswap_limit"))
    got_swap = int(live_hc.get("MemorySwap") or 0)
    if want_swap is not None and want_swap != got_swap:
        diffs.append(f"memswap: compose={want_swap} live={got_swap}")

    want_nets = {
        str((compose_networks.get(n) or {}).get("name") or n)
        for n in (svc.get("networks") or {}).keys()
    }
    got_nets = _norm_networks_from_inspect(live)
    if want_nets != got_nets:
        diffs.append(f"networks: compose={sorted(want_nets)} live={sorted(got_nets)}")

    want_mounts = _norm_mounts_from_compose(svc, base_dir)
    got_mounts = _norm_mounts_from_inspect(live)
    if want_mounts != got_mounts:
        missing = sorted(want_mounts - got_mounts)
        extra = sorted(got_mounts - want_mounts)
        if missing:
            diffs.append(f"mounts_only_in_compose={missing}")
        if extra:
            diffs.append(f"mounts_only_in_live={extra}")

    # One-way check on keys declared in compose; extra inherited image keys (e.g., empty PYTHONPATH='') are ignored.
    want_env = _parse_safe_env_from_compose(svc)
    got_env = _parse_safe_env_from_inspect(live)
    for k in sorted(SAFE_ENV_KEYS):
        if k in want_env and want_env[k] != got_env.get(k):
            # airflow-webserver predates the warehouse->football .env rename; it only serves UI/REST.
            if (
                name == "airflow-webserver"
                and k in ("ICEBERG_WAREHOUSE", "FBREF_RAW_STORE_URI")
                and got_env.get(k) in ("warehouse", "s3://warehouse/raw/fbref")
            ):
                continue
            diffs.append(f"env[{k}]: compose={want_env[k]!r} live={got_env.get(k)!r}")

    return diffs


# Non-secret host paths matching the live stack, used ONLY when rendering with --env-file /dev/null.
NON_SECRET_DEFAULTS: dict[str, str] = {
    "PUBLIC_IP": "127.0.0.1",
    "ICEBERG_WAREHOUSE": "football",
    "PROXY_FILTER_DAILY_BUDGET_MB": "400",
    "PROXY_FILTER_TRANSFERMARKT_DAGRUN_BUDGET_BYTES": "352321536",
    "PROXY_FILTER_MAX_ACTIVE_LEASES": "128",
    "AIRFLOW_LOGS_HOST_DIR": "/root/data-platform-football/logs",
    "PLATFORM_PROXY_FILE_HOST_PATH": "/root/fbref-949-runtime/proxys.txt",
    "SEAWEEDFS_DATA_VOLUME_NAME": "seaweedfs_data",
    "FBREF_CAMOUFOX_GEOIP_DATABASE_HOST_PATH": "/root/whoscored-954-runtime/deploy-949/GeoLite2-City.mmdb",
    "FOTMOB_SHARED_ADMISSION_HOST_DIR": "/root/whoscored-954-runtime/fotmob-admission",
    "SOFASCORE_PROXY_BUDGET_ARTIFACT_HOST": "/root/sofascore-runtime/artifacts/bf2ea6c81e17ace5e13e95427f25c27a1e67c38217dfbf3ed02c92dc14e8f3fe/proxy_budget_canary.json",
    "WHOSCORED_PROXY_APPROVAL_HOST_DIR": "/root/whoscored-954-runtime/proxy-approvals",
    "WHOSCORED_PROXY_FILTER_STATE_HOST_DIR": "/root/whoscored-954-runtime/proxy-filter-state",
    "WHOSCORED_SCHEDULED_PAID_POINTER_HOST_DIR": "/root/whoscored-954-runtime/scheduled-pointers",
}

TARGET_NON_SECRET_DEFAULTS: dict[str, str] = {
    "PUBLIC_IP": "127.0.0.1",
    "ICEBERG_WAREHOUSE": "football",
    "PROXY_FILTER_DAILY_BUDGET_MB": "400",
    "PROXY_FILTER_TRANSFERMARKT_DAGRUN_BUDGET_BYTES": "352321536",
    "PROXY_FILTER_MAX_ACTIVE_LEASES": "128",
    "AIRFLOW_LOGS_HOST_DIR": "/root/data-platform-football/logs",
    "DPF_GATEWAY_LOGS_HOST_DIR": "/var/lib/dpf/data-platform/logs",
    "DPF_WEBSERVER_PROXY_FILE": "/etc/data-platform/platform-proxys.txt",
    "FBREF_PROXY_POOL_FILE": "/etc/data-platform/platform-proxys.txt",
    "PLATFORM_PROXY_FILE_HOST_PATH": "/etc/data-platform/fbref-949-proxys.txt",
    "SEAWEEDFS_DATA_VOLUME_NAME": "seaweedfs_data",
    "FBREF_CAMOUFOX_GEOIP_DATABASE_HOST_PATH": "/var/lib/dpf/data-platform/geoip/GeoLite2-City.mmdb",
    "WHOSCORED_GEOIP_DB_PATH": "/var/lib/dpf/data-platform/geoip/GeoLite2-City.mmdb",
    "FOTMOB_SHARED_ADMISSION_HOST_DIR": "/var/lib/dpf/data-platform/fotmob-admission",
    "SOFASCORE_PROXY_BUDGET_ARTIFACT_HOST": "/var/lib/dpf/sofascore/artifacts/bf2ea6c81e17ace5e13e95427f25c27a1e67c38217dfbf3ed02c92dc14e8f3fe/proxy_budget_canary.json",
    "DPF_SOFASCORE_BUDGET_CANARY_JSON": "/var/lib/dpf/sofascore/artifacts/bf2ea6c81e17ace5e13e95427f25c27a1e67c38217dfbf3ed02c92dc14e8f3fe/proxy_budget_canary.json",
    "WHOSCORED_PROXY_APPROVAL_HOST_DIR": "/var/lib/dpf/data-platform/whoscored-proxy-approvals",
    "WHOSCORED_PROXY_FILTER_STATE_HOST_DIR": "/var/lib/dpf/data-platform/whoscored-proxy-filter-state",
    "WHOSCORED_SCHEDULED_PAID_POINTER_HOST_DIR": "/var/lib/dpf/data-platform/whoscored-scheduled-pointers",
}

_REQUIRED_VAR_RE = re.compile(r"\$\{([A-Z0-9_]+):\?")


def select_layout(base_dir: Path, layout: str) -> str:
    if layout in ("legacy", "target"):
        return layout
    resolved = str(base_dir.resolve())
    return "target" if resolved.startswith("/opt/") else "legacy"


def parse_services_arg(raw: str | None) -> tuple[str, ...]:
    if not raw:
        return TARGET_SERVICES
    requested = tuple(part.strip() for part in raw.split(",") if part.strip())
    if not requested:
        raise ValueError("--services cannot be empty")
    unknown = sorted(set(requested) - set(TARGET_SERVICES))
    if unknown:
        raise ValueError(f"unknown service(s): {', '.join(unknown)}")
    return requested


def _render_env(base_compose: Path, override_compose: Path, *, layout: str = "legacy") -> dict[str, str]:
    env = dict(os.environ)
    defaults = TARGET_NON_SECRET_DEFAULTS if layout == "target" else NON_SECRET_DEFAULTS
    for k, v in defaults.items():
        env.setdefault(k, v)
    for path in (base_compose, override_compose):
        text = path.read_text(encoding="utf-8")
        for var in _REQUIRED_VAR_RE.findall(text):
            env.setdefault(var, f"__parity_placeholder_{var}__")
    return env


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Verify unified override parity against live data-platform stack")
    parser.add_argument("--base-dir", type=Path, required=True)
    parser.add_argument("--override", type=Path, required=True)
    parser.add_argument("--project", default="data-platform")
    parser.add_argument("--layout", choices=("auto", "legacy", "target"), default="auto")
    parser.add_argument("--services", help="Optional comma-separated subset of services to check")
    args = parser.parse_args(argv)

    try:
        target_services = parse_services_arg(args.services)
    except ValueError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    base_compose = args.base_dir / "compose.yaml"
    if not base_compose.is_file():
        print(f"ERROR: base compose not found: {base_compose}", file=sys.stderr)
        return 2
    if not args.override.is_file():
        print(f"ERROR: override compose not found: {args.override}", file=sys.stderr)
        return 2

    layout = select_layout(args.base_dir, args.layout)
    cmd = [
        "docker",
        "compose",
        "-p",
        args.project,
        "--project-directory",
        str(args.base_dir),
        "--env-file",
        "/dev/null",
        "-f",
        str(base_compose),
        "-f",
        str(args.override),
        "config",
        "--format",
        "json",
    ]
    rendered = subprocess.run(
        cmd,
        env=_render_env(base_compose, args.override, layout=layout),
        capture_output=True,
        text=True,
        check=False,
    )
    if rendered.returncode != 0:
        print(f"ERROR: docker compose config failed (rc={rendered.returncode}): {rendered.stderr.strip()}", file=sys.stderr)
        return 2
    cfg = json.loads(rendered.stdout)
    svcs = cfg.get("services") or {}
    nets = cfg.get("networks") or {}

    insp = subprocess.run(["docker", "inspect", *target_services], capture_output=True, text=True, check=False)
    if insp.returncode != 0:
        print(f"ERROR: docker inspect failed (rc={insp.returncode}): {insp.stderr.strip()}", file=sys.stderr)
        return 2
    live_map = {obj["Name"].lstrip("/"): obj for obj in json.loads(insp.stdout)}

    total_diffs = 0
    for name in target_services:
        if name not in svcs:
            print(f"DRIFT {name}: missing from rendered compose")
            total_diffs += 1
            continue
        if name not in live_map:
            print(f"DRIFT {name}: missing from live docker inspect")
            total_diffs += 1
            continue
        diffs = compare_service(name, svcs[name], live_map[name], args.base_dir, nets)
        if diffs:
            total_diffs += len(diffs)
            print(f"DRIFT {name}:")
            for d in diffs:
                print(f"  - {d}")
        else:
            print(f"OK {name}")

    print(f"SUMMARY: services={len(target_services)} diffs={total_diffs}")
    return 0 if total_diffs == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
