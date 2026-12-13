#!/usr/bin/env python3
"""Safe sweeper for stale ephemeral Iceberg __stg_ tables via Lakekeeper REST API.

Only targets active tables in ('bronze', 'ops') containing '__stg_', older than
min_age_days (default 7), and never touches 'fbref*' or '*_stage_*' permanent tables.
Supports --purge (?purgeRequested=true) and non-blocking flock concurrency guard.
"""
from __future__ import annotations

import argparse
from collections import Counter
from contextlib import contextmanager
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import urllib.error
import urllib.parse
import urllib.request


ALLOWED_NAMESPACES = ("bronze", "ops")
DEFAULT_STATUS_FILE = "/root/backups/platform/stage_cleanup_last.json"
DEFAULT_LOCK_FILE = "/root/backups/platform/.stage_cleanup.lock"
DEFAULT_LOCAL_LAKEKEEPER_URL = "http://127.0.0.1:8181"
SUBPROCESS_TIMEOUT_SEC = 30


def is_eligible_stale_stage(namespace, name):
    if namespace not in ALLOWED_NAMESPACES:
        return False
    if "__stg_" not in name:
        return False
    if name.startswith("fbref"):
        return False
    return True


def _run_psql_candidates(min_age_days, pg_container="postgres", timeout=SUBPROCESS_TIMEOUT_SEC):
    sql = (
        "SELECT n.namespace_name[1], t.name, to_char(t.created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') "
        "FROM tabular t "
        "JOIN namespace n ON n.namespace_id = t.namespace_id "
        "WHERE t.deleted_at IS NULL AND t.typ = 'table' "
        "AND n.namespace_name IN (ARRAY['bronze'], ARRAY['ops']) "
        "AND t.name COLLATE \"C\" LIKE '%__stg_%' "
        "AND NOT (t.name COLLATE \"C\" LIKE 'fbref%') "
        f"AND t.created_at < now() - interval '{int(min_age_days)} days' "
        "ORDER BY t.created_at ASC, t.name ASC;"
    )
    res = subprocess.run(
        [
            "docker",
            "exec",
            "-e",
            "PGOPTIONS=-c statement_timeout=25s",
            pg_container,
            "psql",
            "-U",
            "lakekeeper",
            "-d",
            "lakekeeper",
            "-AtF",
            "|",
            "-c",
            sql,
        ],
        capture_output=True,
        text=True,
        check=True,
        timeout=timeout,
    )
    rows = []
    for line in res.stdout.splitlines():
        line = line.strip()
        if not line:
            continue
        ns, name, created_at = line.split("|", 2)
        if is_eligible_stale_stage(ns, name):
            rows.append({"namespace": ns, "name": name, "created_at": created_at})
    return rows


def discover_lakekeeper_url(container="lakekeeper", probe_fn=None):
    explicit = os.environ.get("LAKEKEEPER_URL", "").strip()
    if explicit:
        return explicit.rstrip("/")

    if probe_fn is None:
        def probe_fn(url):
            with urllib.request.urlopen(f"{url}/health", timeout=3) as resp:
                return 200 <= int(resp.status) < 300

    try:
        if probe_fn(DEFAULT_LOCAL_LAKEKEEPER_URL):
            return DEFAULT_LOCAL_LAKEKEEPER_URL
    except Exception:
        pass

    out = subprocess.check_output(
        [
            "docker",
            "inspect",
            "--format",
            '{{range $k,$v := .NetworkSettings.Networks}}{{if eq $k "dp-backend"}}{{$v.IPAddress}}{{end}}{{end}}',
            container,
        ],
        text=True,
        timeout=SUBPROCESS_TIMEOUT_SEC,
    ).strip()
    if not out:
        out = subprocess.check_output(
            [
                "docker",
                "inspect",
                "--format",
                "{{range .NetworkSettings.Networks}}{{.IPAddress}} {{end}}",
                container,
            ],
            text=True,
            timeout=SUBPROCESS_TIMEOUT_SEC,
        ).strip().split()[0]
    return f"http://{out}:8181"


def discover_warehouse_id(lk_url, warehouse_name="football", http_get=None):
    if http_get is None:
        def http_get(url):
            with urllib.request.urlopen(url, timeout=15) as resp:
                return resp.read().decode("utf-8")

    data = json.loads(http_get(f"{lk_url}/management/v1/warehouse"))
    for wh in data.get("warehouses", []):
        if wh.get("name") == warehouse_name and wh.get("status") == "active":
            return wh["warehouse-id"]
    raise RuntimeError(f"active warehouse {warehouse_name!r} not found")


def delete_table_rest(lk_url, warehouse_id, namespace, table_name, *, purge=False):
    ns_q = urllib.parse.quote(namespace, safe="")
    tbl_q = urllib.parse.quote(table_name, safe="")
    suffix = "?purgeRequested=true" if purge else ""
    url = f"{lk_url}/catalog/v1/{warehouse_id}/namespaces/{ns_q}/tables/{tbl_q}{suffix}"
    req = urllib.request.Request(url, method="DELETE")
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            return int(resp.status)
    except urllib.error.HTTPError as err:
        return int(err.code)


@contextmanager
def _exclusive_lock(lock_file: str | Path | None):
    if not lock_file:
        yield
        return
    path = Path(lock_file)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(str(path), os.O_CREAT | os.O_RDWR, 0o600)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError(f"stage cleanup already running (lock: {path})") from exc
        yield
    finally:
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)


def run_cleanup(
    *,
    apply=False,
    purge=False,
    min_age_days=7,
    max_drops=500,
    status_file=DEFAULT_STATUS_FILE,
    lock_file=None,
    fetch_candidates=None,
    discover_lk=None,
    discover_wid=None,
    delete_fn=None,
):
    if min_age_days < 1:
        raise ValueError("min_age_days must be >= 1")
    if max_drops < 1:
        raise ValueError("max_drops must be >= 1")

    effective_lock = lock_file
    if apply and effective_lock is None:
        effective_lock = str(Path(status_file).with_name(".stage_cleanup.lock"))

    with _exclusive_lock(effective_lock if apply else None):
        fetch_candidates = fetch_candidates or (lambda days: _run_psql_candidates(days))
        candidates = [
            c
            for c in fetch_candidates(min_age_days)
            if is_eligible_stale_stage(c["namespace"], c["name"])
        ]
        by_base = Counter(
            f"{c['namespace']}.{c['name'].split('__stg_', 1)[0]}" for c in candidates
        )

        result = {
            "timestamp_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "apply": bool(apply),
            "purge": bool(purge),
            "min_age_days": int(min_age_days),
            "max_drops": int(max_drops),
            "candidates_total": len(candidates),
            "by_base_table": dict(sorted(by_base.items(), key=lambda kv: (-kv[1], kv[0]))),
            "deleted": 0,
            "already_gone": 0,
            "errors": [],
        }

        if apply and candidates:
            lk_url = (discover_lk or discover_lakekeeper_url)()
            wid = (discover_wid or discover_warehouse_id)(lk_url)

            def _invoke_delete(ns, tbl):
                if delete_fn is not None:
                    try:
                        return delete_fn(lk_url, wid, ns, tbl, purge=bool(purge))
                    except TypeError:
                        return delete_fn(lk_url, wid, ns, tbl)
                return delete_table_rest(lk_url, wid, ns, tbl, purge=bool(purge))

            for item in candidates[:max_drops]:
                code = _invoke_delete(item["namespace"], item["name"])
                if 200 <= code < 300:
                    result["deleted"] += 1
                elif code == 404:
                    result["already_gone"] += 1
                else:
                    result["errors"].append(
                        {
                            "namespace": item["namespace"],
                            "name": item["name"],
                            "status": code,
                        }
                    )

        if apply:
            status_path = Path(status_file)
            status_path.parent.mkdir(parents=True, exist_ok=True)
            tmp = status_path.with_name(f".{status_path.name}.{os.getpid()}")
            tmp.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
            os.chmod(tmp, 0o600)
            os.replace(tmp, status_path)

        return result


def parse_args(argv):
    parser = argparse.ArgumentParser(description="Clean up stale __stg_ Iceberg tables")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--dry-run",
        action="store_true",
        help="List candidates without deleting (default)",
    )
    mode.add_argument(
        "--apply",
        action="store_true",
        help="Delete stale __stg_ tables via Lakekeeper REST",
    )
    parser.add_argument(
        "--purge",
        action="store_true",
        help="Request underlying S3 stage file purge (?purgeRequested=true)",
    )
    parser.add_argument("--min-age-days", type=int, default=7)
    parser.add_argument("--max-drops", type=int, default=500)
    parser.add_argument("--status-file", default=DEFAULT_STATUS_FILE)
    parser.add_argument("--lock-file", default=None)
    return parser.parse_args(argv)


if __name__ == "__main__":
    args = parse_args(sys.argv[1:])
    summary = run_cleanup(
        apply=bool(args.apply),
        purge=bool(args.purge),
        min_age_days=args.min_age_days,
        max_drops=args.max_drops,
        status_file=args.status_file,
        lock_file=args.lock_file,
    )
    print(json.dumps(summary, indent=2))
    if summary["errors"]:
        sys.exit(1)
