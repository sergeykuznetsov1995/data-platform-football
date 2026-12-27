#!/usr/bin/env python3
"""Read-only CSV transport for legacy monitoring; installation is a separate step."""

import datetime
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

TIMEOUT_SECONDS = 870
# A source watchdog reads with its own account instead of the shared airflow
# principal, so the source's Trino meter can attribute that traffic (#2132, #2127).
# Only the name of the password variable crosses the host boundary; the value
# is read inside the target scheduler container, exactly like TRINO_PASSWORD.
IDENTITIES = {
    "src_clubelo": "TRINO_SRC_CLUBELO_PASSWORD",
    # Coverage report reads FotMob tables as src_fotmob so the FotMob load
    # meter does not count them as blocking platform operations (norm N5).
    "src_fotmob": "TRINO_SRC_FOTMOB_PASSWORD",
    "src_sofascore": "TRINO_PASSWORD",
}
IDENTITY_CONTAINERS = {
    "src_sofascore": "sofascore-airflow-scheduler",
}
DEFAULT_CONTAINER = "airflow-scheduler"
RECEIPT_JOBS = frozenset({"compaction", "janitor", "morning_report"})
RECEIPT_ROOTS_ENV = "TRINO_MONITOR_RECEIPT_ROOTS"
RECEIPT_JOB_ENV = "TRINO_MONITOR_RECEIPT_JOB"
QUERY_ID_RE = re.compile(r"[A-Za-z0-9_]+\Z")
FOTMOB_TABLE_RE = re.compile(r"fotmob_[a-z0-9_]+\Z")
# Execute outside the mounted application tree and never create bytecode there.
REMOTE_SCRIPT = r'''
import csv
from datetime import datetime, timezone
import io
import json
import os
import re
import sys
import trino

try:
    user = os.environ.get("TRINO_MONITOR_IDENTITY")
    if user:
        password_env = os.environ["TRINO_MONITOR_PASSWORD_ENV"]
        if password_env == "TRINO_PASSWORD" and os.environ.get("TRINO_USER") != user:
            raise ValueError("source credential mismatch")
        password = os.environ.get(password_env)
        if not password:
            raise ValueError("source credential unavailable")
    else:
        password = os.environ.get("TRINO_PASSWORD")
        user = os.environ.get("TRINO_USER", "airflow")
    connection = trino.dbapi.connect(
        host=os.environ.get("TRINO_HOST", "trino"),
        port=int(os.environ.get("TRINO_PORT", 8443 if password else 8080)),
        user=user, catalog="iceberg",
        http_scheme="https" if password else "http", verify=False,
        auth=trino.auth.BasicAuthentication(user, password) if password else None,
        request_timeout=30, max_attempts=1,
        session_properties={"enable_dynamic_filtering": "false",
                            "query_max_run_time": "840s"},
    )
    emit_meta = os.environ.get("TRINO_MONITOR_EMIT_META") == "1"
    query_id = None
    day_utc = None
    cursor = connection.cursor()
    try:
        cursor.execute(sys.argv[1])
        rows = cursor.fetchall()
        query_id = getattr(cursor, "query_id", None)
    finally:
        cursor.close()
    try:
        if emit_meta and isinstance(query_id, str) and re.fullmatch(r"[A-Za-z0-9_]+", query_id):
            now_utc = datetime.now(timezone.utc)
            near_midnight = (now_utc.hour == 23 and now_utc.minute >= 55) or (now_utc.hour == 0 and now_utc.minute < 5)
            if near_midnight or query_id[:8] != now_utc.strftime("%Y%m%d"):
                meta_cur = connection.cursor()
                try:
                    meta_cur.execute(
                        f"SELECT to_iso8601(\"end\" AT TIME ZONE 'UTC') "
                        f"FROM system.runtime.queries WHERE query_id = '{query_id}'"
                    )
                    meta_rows = meta_cur.fetchall()
                    if meta_rows and isinstance(meta_rows[0][0], str) and len(meta_rows[0][0]) >= 10:
                        day_utc = meta_rows[0][0][:10]
                except Exception:
                    day_utc = None
                finally:
                    meta_cur.close()
            else:
                day_utc = now_utc.date().isoformat()
            if day_utc:
                sys.stderr.write(json.dumps({
                    "query_id": query_id,
                    "user": str(user),
                    "day_utc": day_utc,
                }, sort_keys=True) + "\n")
    finally:
        connection.close()
    if not rows:
        raise ValueError("empty result")
    output = io.StringIO(newline="")
    csv.writer(output, quoting=csv.QUOTE_ALL, lineterminator="\n").writerows(rows)
    sys.stdout.write(output.getvalue())
except Exception:
    print("trino-monitor: query failed or returned no rows", file=sys.stderr)
    sys.exit(1)
'''


def validate_sql(sql):
    """Fail closed on unsupported syntax, writes, and opaque connector functions."""
    from sqlglot import exp
    from sqlglot.dialects.trino import Trino

    # Trino SHOW is opaque in sqlglot. Accept only this complete, bounded
    # grammar used by monitor fallbacks, never a generic SHOW prefix.
    identifier = r"[A-Za-z_][A-Za-z0-9_]*"
    show_tables = (rf"\s*SHOW\s+TABLES\s+FROM\s+{identifier}\.{identifier}"
                   r"(?:\s+LIKE\s+'(?:[^']|'')*')?\s*;?\s*")
    if re.fullmatch(show_tables, sql, flags=re.IGNORECASE):
        return

    class StrictTrino(Trino):
        class Parser(Trino.Parser):
            def _parse_command(self):
                # The default fallback logs SQL before returning a Command node.
                raise ValueError("unsupported command")

    statements = StrictTrino().parse(sql)
    if len(statements) != 1 or not isinstance(
        statements[0], (exp.Select, exp.Union, exp.Intersect, exp.Except)
    ):
        raise ValueError("one SELECT query required")
    for node in statements[0].walk():
        if isinstance(node, (exp.DDL, exp.DML, exp.Command, exp.Into, exp.Lock)):
            raise ValueError("write or unsupported operation")
        # Unknown/custom functions can have side effects. Namespaced functions and
        # connector table functions can submit arbitrary SQL to another database.
        if isinstance(node, exp.Anonymous) and node.name.lower() != "to_iso8601":
            raise ValueError("unknown function")
        if isinstance(node, exp.Dot) and isinstance(node.expression, exp.Func):
            raise ValueError("namespaced function")
        if isinstance(node, exp.Table) and not isinstance(node.this, exp.Identifier):
            raise ValueError("table function")


def _receipt_config(identity):
    """Opt-in maintenance receipt targets for shared-account monitoring runs."""
    if identity is not None:
        return (), None
    raw_roots = os.environ.get(RECEIPT_ROOTS_ENV, "").strip()
    job = os.environ.get(RECEIPT_JOB_ENV, "").strip()
    if not raw_roots or job not in RECEIPT_JOBS:
        return (), None
    roots = []
    for raw in raw_roots.split(":"):
        part = raw.strip()
        if not part:
            continue
        path = Path(part)
        if not path.is_absolute():
            continue
        if path not in roots:
            roots.append(path)
    return tuple(roots), job


def _extract_fotmob_read_operations(sql):
    """Pure AST extraction of FotMob scan_read ops matching load_meter P0-P4.

    Never executes external code from env-controlled paths. Returns () if the
    statement touches no FotMob bronze tables or uses constructs outside
    load_meter's P1 grammar (VALUES, comma joins, recursive CTEs, table
    modifiers) so a receipt is never emitted for a query load_meter marks
    unparsed.
    """
    from sqlglot import exp
    from sqlglot.dialects.trino import Trino
    from sqlglot.tokens import TokenType

    identifier = r"[A-Za-z_][A-Za-z0-9_]*"
    show_tables = (rf"\s*SHOW\s+TABLES\s+FROM\s+{identifier}\.{identifier}"
                   r"(?:\s+LIKE\s+'(?:[^']|'')*')?\s*;?\s*")
    if re.fullmatch(show_tables, sql, flags=re.IGNORECASE):
        return ()

    dialect = Trino()
    statements = dialect.parse(sql)
    if len(statements) != 1 or not isinstance(
        statements[0], (exp.Select, exp.Union, exp.Intersect, exp.Except)
    ):
        return ()
    root = statements[0]
    # Reject expression-level FROM tokens (EXTRACT(... FROM ...), TRIM(... FROM ...),
    # SUBSTRING(... FROM ...), IS DISTINCT FROM) that load_meter's raw FROM scanner
    # may mark unparsed, while allowing substr(x, 1, 4) and trim(x).
    from_tokens = sum(
        1 for tok in dialect.tokenize(sql) if tok.token_type == TokenType.FROM
    )
    from_clauses = sum(1 for _ in root.find_all(exp.From))
    if from_tokens != from_clauses:
        return ()
    for node in root.walk():
        if isinstance(
            node,
            (
                exp.Values,
                exp.TableSample,
                exp.MatchRecognize,
                exp.Unnest,
                exp.Lateral,
            ),
        ):
            return ()
        if isinstance(node, exp.With) and node.args.get("recursive"):
            return ()
        if isinstance(node, exp.CTE):
            alias = node.args.get("alias")
            if alias is not None and alias.args.get("columns"):
                return ()
            if not isinstance(node.this, (exp.Select, exp.Union, exp.Intersect, exp.Except)):
                return ()
        if isinstance(node, exp.Join):
            # load_meter rejects comma joins ("FROM a, b"); sqlglot marks them
            # with empty side/kind and no ON/USING clause.
            if (not node.args.get("side") and not node.args.get("kind")
                    and not node.args.get("on") and not node.args.get("using")):
                return ()
    cte_names = {
        cte.alias.lower()
        for cte in root.find_all(exp.CTE)
        if cte.alias
    }
    tables = set()
    for table in root.find_all(exp.Table):
        if not isinstance(table.this, exp.Identifier):
            return ()
        name = (table.name or "").lower()
        db = (table.db or "").lower()
        catalog = (table.catalog or "").lower()
        if not catalog and not db:
            if name in cte_names:
                continue
            return ()  # Unqualified non-CTE relation cannot be safely matched without discovery.
        full_catalog = catalog or "iceberg"
        if full_catalog == "iceberg" and db == "bronze" and FOTMOB_TABLE_RE.fullmatch(name):
            tables.add(f"iceberg.bronze.{name}")
    return tuple((table, "scan_read") for table in sorted(tables))


def _parse_meta(stderr_text):
    for line in reversed((stderr_text or "").splitlines()):
        stripped = line.strip()
        if not stripped.startswith("{"):
            continue
        try:
            meta = json.loads(stripped)
        except ValueError:
            continue
        if not isinstance(meta, dict) or set(meta) != {"query_id", "user", "day_utc"}:
            continue
        query_id = meta.get("query_id")
        user = meta.get("user")
        day_utc = meta.get("day_utc")
        if (not isinstance(query_id, str) or not QUERY_ID_RE.fullmatch(query_id)
                or user != "airflow" or not isinstance(day_utc, str)):
            continue
        try:
            if datetime.date.fromisoformat(day_utc).isoformat() != day_utc:
                continue
        except ValueError:
            continue
        return query_id, user, day_utc
    return None


def _append_receipt(root, receipt):
    if root.is_symlink() or not root.is_dir():
        return
    # SQL-only receipts do not match event-listener roots that expand *_current
    # views into physical io_input_tables (would fail receipt_query_mismatch).
    if (root / "load_meter_receiver.py").exists():
        return
    receipts_dir = root / "maintenance-receipts"
    if receipts_dir.is_symlink():
        return
    receipts_dir.mkdir(exist_ok=True)
    if receipts_dir.is_symlink() or not receipts_dir.is_dir():
        return
    day_utc = receipt["day_utc"]
    lock_path = receipts_dir / ".receipts.lock"
    target = receipts_dir / f"{day_utc}.json"
    lock_fd = os.open(lock_path, os.O_CREAT | os.O_APPEND | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
    with os.fdopen(lock_fd, "a", encoding="utf-8") as lock_file:
        fcntl.flock(lock_file, fcntl.LOCK_EX)
        try:
            if target.is_symlink():
                return
            if target.exists():
                read_fd = os.open(target, os.O_RDONLY | os.O_NOFOLLOW)
                with os.fdopen(read_fd, "r", encoding="utf-8") as src:
                    existing = json.load(src)
                if (not isinstance(existing, dict) or set(existing) != {"day_utc", "receipts"}
                        or existing.get("day_utc") != day_utc
                        or not isinstance(existing.get("receipts"), list)):
                    return
                receipts = existing["receipts"]
                if any(isinstance(item, dict) and item.get("query_id") == receipt["query_id"] for item in receipts):
                    return
                receipts.append(receipt)
                payload = existing
            else:
                payload = {"day_utc": day_utc, "receipts": [receipt]}
            text = json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2, allow_nan=False) + "\n"
            tmp_path = None
            try:
                with tempfile.NamedTemporaryFile(
                    mode="w", encoding="utf-8", dir=receipts_dir, prefix=".receipt-", delete=False
                ) as handle:
                    tmp_path = Path(handle.name)
                    handle.write(text)
                    handle.flush()
                    os.fsync(handle.fileno())
                os.replace(tmp_path, target)
            finally:
                if tmp_path is not None and tmp_path.exists():
                    tmp_path.unlink()
        finally:
            fcntl.flock(lock_file, fcntl.LOCK_UN)


def _record_receipts(sql, stderr_text, roots, job):
    """Best-effort #2346 receipt emission; never fails the caller's CSV query."""
    parsed_meta = _parse_meta(stderr_text)
    if parsed_meta is None:
        return
    query_id, user, day_utc = parsed_meta
    try:
        operations = _extract_fotmob_read_operations(sql)
    except Exception:
        return
    if not operations:
        return
    sql_sha256 = hashlib.sha256(sql.encode("utf-8")).hexdigest()
    receipt = {
        "day_utc": day_utc,
        "job": job,
        "evidence_ref": f"{job}/{query_id}",
        "query_id": query_id,
        "user": user,
        "sql_sha256": sql_sha256,
        "operations": [[table, op] for table, op in operations],
    }
    for root in roots:
        try:
            _append_receipt(root, receipt)
        except Exception:
            continue


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    identity = None
    if argv[:1] == ["--identity"]:
        if len(argv) != 3 or argv[1] not in IDENTITIES:
            print("usage: trino_monitor_ro.py [--identity NAME] SQL", file=sys.stderr)
            return 2
        identity, argv = argv[1], argv[2:]
    if len(argv) != 1:
        print("usage: trino_monitor_ro.py [--identity NAME] SQL", file=sys.stderr)
        return 2
    try:
        validate_sql(argv[0])
    except Exception:
        # Never echo SQL, parser exceptions, connection parameters, or credentials.
        print("trino-monitor: SQL rejected or SQL validator unavailable", file=sys.stderr)
        return 2
    receipt_roots, receipt_job = _receipt_config(identity)
    options = ([] if identity is None else
               ["--env", "TRINO_MONITOR_IDENTITY=" + identity,
                "--env", "TRINO_MONITOR_PASSWORD_ENV=" + IDENTITIES[identity]])
    if receipt_roots and receipt_job:
        options.extend(["--env", "TRINO_MONITOR_EMIT_META=1"])
    container = IDENTITY_CONTAINERS.get(identity, DEFAULT_CONTAINER) if identity is not None else DEFAULT_CONTAINER
    try:
        result = subprocess.run(
            ["docker", "exec", "--workdir", "/tmp", *options, container,
             "python", "-B", "-W", "ignore", "-c", REMOTE_SCRIPT, argv[0]],
            capture_output=True, text=True, timeout=TIMEOUT_SECONDS, check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        print("trino-monitor: transport unavailable or timed out", file=sys.stderr)
        return 1
    if receipt_roots and receipt_job:
        _record_receipts(argv[0], result.stderr, receipt_roots, receipt_job)
    if result.returncode or not result.stdout.strip():
        print("trino-monitor: query failed or returned no rows", file=sys.stderr)
        return 1
    sys.stdout.write(result.stdout)
    return 0


if __name__ == "__main__":
    sys.exit(main())
